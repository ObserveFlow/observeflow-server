package manage

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// Telemetry queries: the dashboard's logs, errors and overview, read from
// telemetry storage and combined with control-plane state (issue triage,
// services, alert rules). Traces and metrics are not ingested yet, so the
// figures that depend on them are zero.

// TimeRange is a query window, From inclusive and To exclusive.
type TimeRange struct {
	From, To time.Time
}

// Scope narrows telemetry to some services and environments; empty matches all.
type Scope struct {
	ServiceIDs   []string
	Environments []string
}

// EventPage is a page of events, newest first. Total is -1 when it is not
// counted (text searches).
type EventPage struct {
	Items      []event.Event
	Total      int64
	NextCursor string
}

// LogSeverities are the severities the dashboard knows, mildest first.
// "debug" and "fatal" are not reported by the SDK yet and never match.
var LogSeverities = []string{"debug", "info", "warn", "error", "fatal"}

var severityNames = map[event.Severity]string{
	event.SeverityInfo: "info", event.SeverityWarning: "warn", event.SeverityError: "error",
}

// SeverityName is the dashboard's name for s.
func SeverityName(s event.Severity) string { return severityNames[s] }

// severities maps dashboard names to event severities. A name with no
// counterpart maps to a severity no event has, so filtering by it alone
// finds nothing instead of everything.
func severities(names []string) []event.Severity {
	var out []event.Severity
	for _, n := range names {
		found := false
		for sev, name := range severityNames {
			if name == n {
				out = append(out, sev)
				found = true
			}
		}
		if !found {
			out = append(out, event.Severity(0))
		}
	}
	return out
}

// LogFilter selects log lines.
type LogFilter struct {
	TimeRange
	Scope
	Severities []string
	Text       string
	// TraceID and SpanID select the lines reported in one trace or span.
	TraceID, SpanID string
	Cursor          string
	Limit           int
}

const (
	defaultLogLimit   = 100
	maxLogLimit       = 200
	defaultIssueLimit = 50
	maxIssueLimit     = 200
	defaultEventLimit = 20
	maxEventLimit     = 100
	// maxIssueGroups bounds how many issues one query considers.
	maxIssueGroups = 5000
	trendBuckets   = 24
)

func limit(n, def, most int) int {
	if n <= 0 {
		return def
	}
	return min(n, most)
}

// telemetryQuery checks that a may read the project and returns the base query.
func (s *Service) telemetryQuery(ctx context.Context, a Actor, orgID, projectID control.ID) (telemetry.Query, control.Project, error) {
	_, p, err := s.project(ctx, a, orgID, projectID, control.RoleViewer)
	if err != nil {
		return telemetry.Query{}, p, err
	}
	return telemetry.Query{OrgID: orgID, ProjectID: projectID}, p, nil
}

// narrow returns base limited to a window and scope.
func narrow(base telemetry.Query, r TimeRange, sc Scope) telemetry.Query {
	base.From, base.To = r.From, r.To
	base.ServiceIDs, base.Environments = sc.ServiceIDs, sc.Environments
	return base
}

func encodeCursor(e event.Event) string {
	return strconv.FormatInt(e.Timestamp.UnixNano(), 10) + ":" + e.EventID
}

func decodeCursor(c string) (*telemetry.Cursor, error) {
	if c == "" {
		return nil, nil
	}
	ts, id, ok := strings.Cut(c, ":")
	n, err := strconv.ParseInt(ts, 10, 64)
	if !ok || err != nil {
		return nil, field("cursor", "invalid cursor; use the next_cursor of the previous page")
	}
	return &telemetry.Cursor{Timestamp: time.Unix(0, n).UTC(), EventID: id}, nil
}

func (s *Service) eventPage(ctx context.Context, a Actor, q telemetry.Query, cursor string, n int, count bool) (EventPage, error) {
	after, err := decodeCursor(cursor)
	if err != nil {
		return EventPage{}, err
	}
	// One extra event tells whether another page exists.
	items, err := s.tel(a).Events(ctx, q, after, n+1)
	if err != nil {
		return EventPage{}, err
	}
	page := EventPage{Items: items, Total: -1}
	if len(items) > n {
		page.Items = items[:n]
		page.NextCursor = encodeCursor(page.Items[n-1])
	}
	if count {
		if page.Total, err = s.tel(a).Count(ctx, q); err != nil {
			return EventPage{}, err
		}
	}
	return page, nil
}

// Logs returns log lines, newest first. Every event is a log line, errors
// included.
func (s *Service) Logs(ctx context.Context, a Actor, orgID, projectID control.ID, f LogFilter) (EventPage, error) {
	base, _, err := s.telemetryQuery(ctx, a, orgID, projectID)
	if err != nil {
		return EventPage{}, err
	}
	q := narrow(base, f.TimeRange, f.Scope)
	q.Severities = severities(f.Severities)
	q.Text = strings.TrimSpace(f.Text)
	q.TraceID, q.SpanID = strings.ToLower(f.TraceID), strings.ToLower(f.SpanID)
	return s.eventPage(ctx, a, q, f.Cursor, limit(f.Limit, defaultLogLimit, maxLogLimit), q.Text == "")
}

// Histogram is a set of series sharing time buckets.
type Histogram struct {
	Start    time.Time
	BucketMs int64
	Buckets  int
	// Series are in the order they should be drawn.
	Series []Series
}

type Series struct {
	Name   string
	Values []int64
}

// bucketSteps are the bucket widths charts use, as in the dashboard.
var bucketSteps = []time.Duration{
	10 * time.Second, 30 * time.Second, time.Minute, 5 * time.Minute, 10 * time.Minute, 15 * time.Minute,
	30 * time.Minute, time.Hour, 3 * time.Hour, 6 * time.Hour, 12 * time.Hour, 24 * time.Hour,
}

// bucketing picks the smallest standard width giving at most about target
// buckets across r, aligned to that width.
func bucketing(r TimeRange, target int) telemetry.Bucketing {
	raw := r.To.Sub(r.From) / time.Duration(target)
	width := bucketSteps[len(bucketSteps)-1]
	for _, s := range bucketSteps {
		if s >= raw {
			width = s
			break
		}
	}
	start := time.UnixMilli(r.From.UnixMilli() / width.Milliseconds() * width.Milliseconds()).UTC()
	n := int((r.To.Sub(start) + width - 1) / width)
	return telemetry.Bucketing{Start: start, Width: width, Count: max(n, 1)}
}

// BucketWidth is the chart bucket width for about target buckets across r.
func BucketWidth(r TimeRange, target int) time.Duration {
	return bucketing(r, target).Width
}

// LogHistogram counts log lines per bucket and severity.
func (s *Service) LogHistogram(ctx context.Context, a Actor, orgID, projectID control.ID, f LogFilter) (Histogram, error) {
	base, _, err := s.telemetryQuery(ctx, a, orgID, projectID)
	if err != nil {
		return Histogram{}, err
	}
	q := narrow(base, f.TimeRange, f.Scope)
	q.Severities = severities(f.Severities)
	b := bucketing(f.TimeRange, 60)
	counts, err := s.tel(a).Histogram(ctx, q, b, telemetry.GroupSeverity)
	if err != nil {
		return Histogram{}, err
	}
	h := Histogram{Start: b.Start, BucketMs: b.Width.Milliseconds(), Buckets: b.Count}
	for _, name := range LogSeverities {
		if len(f.Severities) > 0 && !slices.Contains(f.Severities, name) {
			continue
		}
		values := make([]int64, b.Count)
		for sev, n := range severityNames {
			if n == name && counts[sev.String()] != nil {
				values = counts[sev.String()]
			}
		}
		h.Series = append(h.Series, Series{Name: name, Values: values})
	}
	return h, nil
}

// Issue is a group of error events with its triage state.
type Issue struct {
	Fingerprint string
	ProjectID   control.ID
	ErrorType   string
	Message     string
	Culprit     string
	Status      control.IssueStatus
	Assignee    *control.User
	Unhandled   bool
	FirstSeen   time.Time
	LastSeen    time.Time
	// Count is the occurrences in the queried range; TotalCount, all
	// retained occurrences.
	Count        int64
	TotalCount   int64
	Services     []telemetry.ServiceRef
	Environments []string
	Trend        []int64
}

// IssueFilter selects issues.
type IssueFilter struct {
	TimeRange
	Scope
	Statuses []string
	Text     string
	// Sort is "last_seen" (default), "first_seen" or "count".
	Sort   string
	Cursor string
	Limit  int
}

type IssuePage struct {
	Items      []Issue
	Total      int
	NextCursor string
}

// issues builds the issues seen in q's range, with state and lifetime totals.
func (s *Service) issues(ctx context.Context, a Actor, q telemetry.Query, r TimeRange) ([]Issue, error) {
	b := telemetry.Bucketing{Start: r.From, Width: r.To.Sub(r.From) / trendBuckets, Count: trendBuckets}
	if b.Width <= 0 {
		b.Width = time.Nanosecond
	}
	groups, err := s.tel(a).Issues(ctx, q, b, maxIssueGroups)
	if err != nil || len(groups) == 0 {
		return nil, err
	}
	fps := make([]string, len(groups))
	for i, g := range groups {
		fps[i] = g.Fingerprint
	}
	totals, err := s.tel(a).IssueTotals(ctx, q.OrgID, q.ProjectID, fps)
	if err != nil {
		return nil, err
	}
	states, err := s.issueStates(ctx, a, q.OrgID, q.ProjectID, fps)
	if err != nil {
		return nil, err
	}
	users := map[control.ID]*control.User{}
	out := make([]Issue, len(groups))
	for i, g := range groups {
		it := Issue{
			Fingerprint: g.Fingerprint, ProjectID: q.ProjectID, ErrorType: g.Latest.ErrorType, Message: g.Latest.Message,
			Culprit: g.Latest.Culprit, Status: control.IssueUnresolved, Unhandled: g.Unhandled, LastSeen: g.Last,
			FirstSeen: g.Last, Count: g.Count, TotalCount: g.Count, Services: g.Services, Environments: g.Environments, Trend: g.Trend,
		}
		if t, ok := totals[g.Fingerprint]; ok {
			it.FirstSeen, it.LastSeen, it.TotalCount = t.First, t.Last, t.Count
		}
		if st, ok := states[g.Fingerprint]; ok {
			it.Status = st.Status
			if it.Assignee, err = s.assignee(ctx, a, users, st.AssigneeID); err != nil {
				return nil, err
			}
		}
		out[i] = it
	}
	return out, nil
}

func (s *Service) issueStates(ctx context.Context, a Actor, orgID, projectID control.ID, fps []string) (map[string]control.IssueState, error) {
	out := map[string]control.IssueState{}
	for chunk := range slices.Chunk(fps, 500) {
		list, err := s.ctl(a).IssueStates().List(ctx, orgID, projectID, chunk)
		if err != nil {
			return nil, err
		}
		for _, st := range list {
			out[st.Fingerprint] = st
		}
	}
	return out, nil
}

// assignee looks up a user once per request; deleted users show as nobody.
func (s *Service) assignee(ctx context.Context, a Actor, cache map[control.ID]*control.User, id control.ID) (*control.User, error) {
	if id == "" {
		return nil, nil
	}
	if u, ok := cache[id]; ok {
		return u, nil
	}
	u, err := s.ctl(a).Users().Get(ctx, id)
	if errors.Is(err, control.ErrNotFound) {
		cache[id] = nil
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	cache[id] = &u
	return &u, nil
}

// Issues lists the issues with occurrences in the range.
func (s *Service) Issues(ctx context.Context, a Actor, orgID, projectID control.ID, f IssueFilter) (IssuePage, error) {
	base, _, err := s.telemetryQuery(ctx, a, orgID, projectID)
	if err != nil {
		return IssuePage{}, err
	}
	offset := 0
	if f.Cursor != "" {
		if offset, err = strconv.Atoi(f.Cursor); err != nil || offset < 0 {
			return IssuePage{}, field("cursor", "invalid cursor; use the next_cursor of the previous page")
		}
	}
	all, err := s.issues(ctx, a, narrow(base, f.TimeRange, f.Scope), f.TimeRange)
	if err != nil {
		return IssuePage{}, err
	}
	text := strings.ToLower(strings.TrimSpace(f.Text))
	items := slices.DeleteFunc(all, func(it Issue) bool {
		if len(f.Statuses) > 0 && !slices.Contains(f.Statuses, string(it.Status)) {
			return true
		}
		return text != "" && !strings.Contains(strings.ToLower(it.ErrorType+" "+it.Message+" "+it.Culprit), text)
	})
	slices.SortStableFunc(items, func(x, y Issue) int {
		switch f.Sort {
		case "count":
			return cmp.Compare(y.Count, x.Count)
		case "first_seen":
			return y.FirstSeen.Compare(x.FirstSeen)
		default:
			return y.LastSeen.Compare(x.LastSeen)
		}
	})
	n := limit(f.Limit, defaultIssueLimit, maxIssueLimit)
	page := IssuePage{Total: len(items)}
	if offset < len(items) {
		page.Items = items[offset:min(offset+n, len(items))]
	}
	if offset+n < len(items) {
		page.NextCursor = strconv.Itoa(offset + n)
	}
	return page, nil
}

// Issue returns one issue; Count and Trend cover the range, in every
// service and environment.
func (s *Service) Issue(ctx context.Context, a Actor, orgID, projectID control.ID, fingerprint string, r TimeRange) (Issue, error) {
	base, _, err := s.telemetryQuery(ctx, a, orgID, projectID)
	if err != nil {
		return Issue{}, err
	}
	q := narrow(base, r, Scope{})
	q.Fingerprint = fingerprint
	found, err := s.issues(ctx, a, q, r)
	if err != nil {
		return Issue{}, err
	}
	if len(found) > 0 {
		return found[0], nil
	}
	// No occurrence in the range: describe it from its latest event.
	latest, err := s.tel(a).Events(ctx, telemetry.Query{OrgID: orgID, ProjectID: projectID, Fingerprint: fingerprint}, nil, 1)
	if err != nil {
		return Issue{}, err
	}
	if len(latest) == 0 {
		return Issue{}, notFound("error")
	}
	totals, err := s.tel(a).IssueTotals(ctx, orgID, projectID, []string{fingerprint})
	if err != nil {
		return Issue{}, err
	}
	e, t := latest[0], totals[fingerprint]
	it := Issue{
		Fingerprint: fingerprint, ProjectID: projectID, ErrorType: e.ErrorType, Message: e.Message, Culprit: e.Culprit,
		Status: control.IssueUnresolved, Unhandled: e.Unhandled, FirstSeen: t.First, LastSeen: t.Last, TotalCount: t.Count,
		Services: []telemetry.ServiceRef{{ID: e.ServiceID, Name: e.Source.Service}}, Environments: []string{e.Source.Environment},
		Trend: make([]int64, trendBuckets),
	}
	states, err := s.issueStates(ctx, a, orgID, projectID, []string{fingerprint})
	if err != nil {
		return Issue{}, err
	}
	if st, ok := states[fingerprint]; ok {
		it.Status = st.Status
		if it.Assignee, err = s.assignee(ctx, a, map[control.ID]*control.User{}, st.AssigneeID); err != nil {
			return Issue{}, err
		}
	}
	return it, nil
}

// IssueEventFilter selects one issue's events.
type IssueEventFilter struct {
	TimeRange
	Environments []string
	Cursor       string
	Limit        int
}

// IssueEvents returns an issue's occurrences, newest first.
func (s *Service) IssueEvents(ctx context.Context, a Actor, orgID, projectID control.ID, fingerprint string, f IssueEventFilter) (EventPage, error) {
	base, _, err := s.telemetryQuery(ctx, a, orgID, projectID)
	if err != nil {
		return EventPage{}, err
	}
	q := narrow(base, f.TimeRange, Scope{Environments: f.Environments})
	q.Fingerprint = fingerprint
	return s.eventPage(ctx, a, q, f.Cursor, limit(f.Limit, defaultEventLimit, maxEventLimit), true)
}

// Event returns one event of the project.
func (s *Service) Event(ctx context.Context, a Actor, orgID, projectID control.ID, eventID string) (event.Event, error) {
	if _, _, err := s.telemetryQuery(ctx, a, orgID, projectID); err != nil {
		return event.Event{}, err
	}
	e, err := s.tel(a).Event(ctx, orgID, projectID, eventID)
	if errors.Is(err, telemetry.ErrNotFound) {
		return event.Event{}, notFound("event")
	}
	return e, err
}

// OverviewTotals are the headline figures for a window. Requests, the error
// rate (of requests) and response times come from entry spans; traces are
// counted by their root spans. They are zero without traces.
type OverviewTotals struct {
	Errors        int64
	ErrorRate     float64
	Logs          int64
	Requests      int64
	AvgResponseMs float64
	Traces        int64
}

// ServiceHealth is one service's state in the window.
type ServiceHealth struct {
	ServiceID control.ID
	Name      string
	Language  string
	// Status, with requests from traces: "critical" above 5% failed
	// requests, "degraded" above 2% or a p95 over 1.5 s, else "healthy".
	// Without traces: "degraded" when errors were reported, "healthy" with
	// other events, and "no_data" with nothing.
	Status   string
	Events   int64
	Errors   int64
	LastSeen time.Time
	// Requests, ErrorRate (percent) and P95Ms come from entry spans.
	Requests  int64
	ErrorRate float64
	P95Ms     float64
}

type Overview struct {
	Totals, Previous OverviewTotals
	Errors           Histogram
	// Requests is requests per bucket and service, on Errors' buckets.
	Requests       []Series
	Health         []ServiceHealth
	CriticalIssues []Issue
	Alerts         []AlertEvent
}

func (s *Service) totals(ctx context.Context, a Actor, q telemetry.Query) (OverviewTotals, error) {
	var t OverviewTotals
	var err error
	if t.Logs, err = s.tel(a).Count(ctx, q); err != nil {
		return t, err
	}
	eq := q
	eq.ErrorsOnly = true
	if t.Errors, err = s.tel(a).Count(ctx, eq); err != nil {
		return t, err
	}
	err = s.requestTotals(ctx, a, q, &t)
	return t, err
}

// Overview summarizes a project for its home page.
func (s *Service) Overview(ctx context.Context, a Actor, orgID, projectID control.ID, r TimeRange, sc Scope) (Overview, error) {
	base, _, err := s.telemetryQuery(ctx, a, orgID, projectID)
	if err != nil {
		return Overview{}, err
	}
	q := narrow(base, r, sc)
	var o Overview
	if o.Totals, err = s.totals(ctx, a, q); err != nil {
		return o, err
	}
	span := r.To.Sub(r.From)
	if o.Previous, err = s.totals(ctx, a, narrow(base, TimeRange{From: r.From.Add(-span), To: r.From}, sc)); err != nil {
		return o, err
	}

	b := bucketing(r, 48)
	eq := q
	eq.ErrorsOnly = true
	errCounts, err := s.tel(a).Histogram(ctx, eq, b, telemetry.GroupNone)
	if err != nil {
		return o, err
	}
	o.Errors = Histogram{Start: b.Start, BucketMs: b.Width.Milliseconds(), Buckets: b.Count, Series: []Series{{Name: "errors", Values: orZeros(errCounts[""], b.Count)}}}
	if o.Requests, err = s.requestSeries(ctx, a, q, b); err != nil {
		return o, err
	}

	if o.Health, err = s.health(ctx, a, q, r); err != nil {
		return o, err
	}

	issues, err := s.issues(ctx, a, q, r)
	if err != nil {
		return o, err
	}
	issues = slices.DeleteFunc(issues, func(it Issue) bool {
		return it.Status != control.IssueUnresolved || !(it.Unhandled || it.Count > 20)
	})
	slices.SortStableFunc(issues, func(x, y Issue) int { return y.LastSeen.Compare(x.LastSeen) })
	o.CriticalIssues = issues[:min(len(issues), 6)]

	alerts, err := s.alertHistory(ctx, a, orgID, projectID, TimeRange{From: r.To.Add(-7 * 24 * time.Hour), To: r.To})
	if err != nil {
		return o, err
	}
	o.Alerts = alerts[:min(len(alerts), 6)]
	return o, nil
}

func orZeros(v []int64, n int) []int64 {
	if v == nil {
		return make([]int64, n)
	}
	return v
}

func (s *Service) health(ctx context.Context, a Actor, q telemetry.Query, r TimeRange) ([]ServiceHealth, error) {
	svcs, err := s.ctl(a).Services().ListByProject(ctx, q.OrgID, q.ProjectID)
	if err != nil {
		return nil, err
	}
	svcs = slices.DeleteFunc(svcs, func(svc control.Service) bool {
		return len(q.ServiceIDs) > 0 && !slices.Contains(q.ServiceIDs, svc.ID)
	})
	whole := telemetry.Bucketing{Start: r.From, Width: max(r.To.Sub(r.From), time.Nanosecond), Count: 1}
	events, err := s.tel(a).Histogram(ctx, q, whole, telemetry.GroupService)
	if err != nil {
		return nil, err
	}
	eq := q
	eq.ErrorsOnly = true
	errs, err := s.tel(a).Histogram(ctx, eq, whole, telemetry.GroupService)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(svcs))
	for i, svc := range svcs {
		ids[i] = svc.ID
	}
	seen, err := s.tel(a).LastSeen(ctx, q.OrgID, ids)
	if err != nil {
		return nil, err
	}
	reqs, err := s.sig(a).SpanStats(ctx, telemetry.SpanQuery{
		OrgID: q.OrgID, ProjectID: q.ProjectID, From: r.From, To: r.To, ServiceIDs: q.ServiceIDs, Environments: q.Environments, EntryOnly: true,
	}, whole, telemetry.GroupService)
	if err != nil {
		return nil, err
	}
	out := make([]ServiceHealth, len(svcs))
	for i, svc := range svcs {
		h := ServiceHealth{ServiceID: svc.ID, Name: svc.Name, Language: svc.Integration.Language, Status: "no_data", LastSeen: seen[svc.ID]}
		if c := events[svc.ID]; c != nil {
			h.Events = c[0]
		}
		if c := errs[svc.ID]; c != nil {
			h.Errors = c[0]
		}
		if st := reqs[svc.ID]; st != nil && st[0].Count > 0 {
			h.Requests = st[0].Count
			h.ErrorRate = round(float64(st[0].Errors)/float64(st[0].Count)*100, 2)
			h.P95Ms = round(st[0].P95, 1)
		}
		switch {
		case h.Requests > 0 && h.ErrorRate > 5:
			h.Status = "critical"
		case h.Requests > 0 && (h.ErrorRate > 2 || h.P95Ms > 1500):
			h.Status = "degraded"
		case h.Requests > 0:
			h.Status = "healthy"
		case h.Errors > 0:
			h.Status = "degraded"
		case h.Events > 0:
			h.Status = "healthy"
		}
		out[i] = h
	}
	return out, nil
}

// requestSeries counts requests per bucket for each service with traffic.
func (s *Service) requestSeries(ctx context.Context, a Actor, q telemetry.Query, b telemetry.Bucketing) ([]Series, error) {
	stats, err := s.sig(a).SpanStats(ctx, telemetry.SpanQuery{
		OrgID: q.OrgID, ProjectID: q.ProjectID, From: q.From, To: q.To, ServiceIDs: q.ServiceIDs, Environments: q.Environments, EntryOnly: true,
	}, b, telemetry.GroupService)
	if err != nil {
		return nil, err
	}
	svcs, err := s.serviceNames(ctx, a, q.OrgID, q.ProjectID, q.ServiceIDs)
	if err != nil {
		return nil, err
	}
	var out []Series
	for _, svc := range svcs {
		st := stats[svc.ID]
		if st == nil {
			continue
		}
		v := make([]int64, b.Count)
		for i, bk := range st {
			v[i] = bk.Count
		}
		out = append(out, Series{Name: svc.Name, Values: v})
	}
	return out, nil
}

// UsageDay is one UTC day of ingestion for an organization.
type UsageDay struct {
	Date    time.Time
	Logs    int64
	Errors  int64
	Spans   int64
	Metrics int64
}

// Usage returns what the organization sent per UTC day, oldest first,
// ending today.
func (s *Service) Usage(ctx context.Context, a Actor, orgID control.ID, days int) ([]UsageDay, error) {
	if _, err := s.member(ctx, a, orgID, control.RoleViewer); err != nil {
		return nil, err
	}
	days = min(max(days, 1), 31)
	today := s.now().Truncate(24 * time.Hour)
	b := telemetry.Bucketing{Start: today.AddDate(0, 0, -(days - 1)), Width: 24 * time.Hour, Count: days}
	q := telemetry.Query{OrgID: orgID, From: b.Start, To: today.Add(24 * time.Hour)}
	all, err := s.tel(a).Histogram(ctx, q, b, telemetry.GroupNone)
	if err != nil {
		return nil, err
	}
	q.ErrorsOnly = true
	errs, err := s.tel(a).Histogram(ctx, q, b, telemetry.GroupNone)
	if err != nil {
		return nil, err
	}
	logs, errCounts := orZeros(all[""], days), orZeros(errs[""], days)
	out := make([]UsageDay, days)
	for i := range out {
		day := TimeRange{From: b.Start.AddDate(0, 0, i), To: b.Start.AddDate(0, 0, i+1)}
		u := UsageDay{Date: day.From, Logs: logs[i], Errors: errCounts[i]}
		if u.Spans, err = s.sig(a).CountSpans(ctx, telemetry.SpanQuery{OrgID: orgID, From: day.From, To: day.To}); err != nil {
			return nil, err
		}
		if u.Metrics, err = s.sig(a).CountMetrics(ctx, telemetry.MetricQuery{OrgID: orgID, From: day.From, To: day.To}); err != nil {
			return nil, err
		}
		out[i] = u
	}
	return out, nil
}

// TestEvent stores a log line and an error from the service, as its SDK
// would, so onboarding can be checked without an application. It returns
// how many events were stored.
func (s *Service) TestEvent(ctx context.Context, a Actor, orgID, projectID, serviceID control.ID, envName string) (int, error) {
	_, svc, err := s.service(ctx, a, orgID, projectID, serviceID, control.RoleMember)
	if err != nil {
		return 0, err
	}
	if s.evw(a) == nil {
		return 0, &Error{Kind: KindUnavailable, Code: "unavailable", Message: "this server cannot store events"}
	}
	p, err := s.ctl(a).Projects().Get(ctx, orgID, projectID)
	if err != nil {
		return 0, fromStore(err, "project", nil)
	}
	envs, err := s.ctl(a).Environments().ListByService(ctx, orgID, serviceID)
	if err != nil {
		return 0, err
	}
	var env control.Environment
	for _, e := range envs {
		if (envName == "" && env.ID == "") || e.Name == envName {
			env = e
		}
	}
	if env.ID == "" {
		if envName != "" {
			return 0, field("environment", "the service has no environment with this name")
		}
		return 0, conflict("no_environment", "add an environment to the service first", nil)
	}
	now := s.now()
	mk := func(sev event.Severity, msg, errType string) event.Event {
		e := event.Event{
			EventID: uuid.NewV7().String(), Project: p.Slug, OrgID: orgID, ProjectID: projectID, ServiceID: svc.ID, EnvironmentID: env.ID,
			Source:    event.Source{Service: svc.Name, Environment: env.Name, SDKName: "observeflow-ui", SDKVersion: s.version},
			Timestamp: now, ReceivedAt: now, Severity: sev, Message: msg, ErrorType: errType,
			Attributes: []event.Attribute{{Key: "source", Value: "observeflow-ui test event"}, {Key: "user_id", Value: a.User.ID}},
		}
		event.Group(&e)
		return e
	}
	events := []event.Event{
		mk(event.SeverityInfo, "Test log from "+svc.Name, ""),
		mk(event.SeverityError, "Test error from "+svc.Name, "TestError"),
	}
	if err := s.evw(a).Process(ctx, events); err != nil {
		return 0, err
	}
	return len(events), nil
}

// lastSeen adds when each service last reported.
func (s *Service) lastSeen(ctx context.Context, a Actor, orgID control.ID, infos []ServiceInfo) error {
	ids := make([]string, len(infos))
	for i, in := range infos {
		ids[i] = in.ID
	}
	seen, err := s.tel(a).LastSeen(ctx, orgID, ids)
	if err != nil {
		return err
	}
	for i := range infos {
		infos[i].LastSeen = seen[infos[i].ID]
	}
	return nil
}

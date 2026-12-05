package httpapi

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/gin-gonic/gin"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/manage"
	telemetrymemory "github.com/ObserveFlow/observeflow-server/internal/processor/memory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control/memory"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// telemetryEnv is an API with telemetry storage, an admin signed in, and a
// project with one service ready to report.
type telemetryEnv struct {
	c       *client
	svc     *manage.Service
	events  *telemetrymemory.Store
	org     string
	user    string
	project Project
	service Service
	base    string // /orgs/{org}/projects/{project}
}

func newTelemetryEnv(t *testing.T, httpClient *http.Client) *telemetryEnv {
	return newTelemetryEnvWith(t, httpClient, false)
}

// newTelemetryEnvWith sets recorded to take alert history and rule states
// from incidents, as with the alert evaluator on.
func newTelemetryEnvWith(t *testing.T, httpClient *http.Client, recorded bool) *telemetryEnv {
	t.Helper()
	events := telemetrymemory.New()
	svc := manage.New(manage.Options{Store: memory.New(), Telemetry: events, Signals: events, Events: events, HTTPClient: httpClient, RecordedAlerts: recorded,
		Auth: config.Auth{SessionIdleTimeout: config.Duration(time.Hour), SessionAbsoluteTimeout: config.Duration(24 * time.Hour)}})
	api, err := New(Options{Service: svc})
	if err != nil {
		t.Fatal(err)
	}
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	api.Register(engine)
	ts := httptest.NewServer(engine)
	t.Cleanup(ts.Close)

	e := &telemetryEnv{c: newClient(t, ts), svc: svc, events: events}
	s := setupAdmin(t, e.c)
	e.org, e.user = s.Memberships[0].Organization.ID, s.User.ID
	e.c.must("POST", "/orgs/"+e.org+"/projects", projectRequest{Name: "Platform"}, &e.project, 201)
	e.c.must("POST", "/orgs/"+e.org+"/projects/"+e.project.ID+"/services",
		serviceRequest{Name: "booking-api", Language: "go", Environments: []string{"production", "staging"}}, &e.service, 201)
	e.base = "/orgs/" + e.org + "/projects/" + e.project.ID
	return e
}

// report stores an event from the service as ingest would.
func (e *telemetryEnv) report(t *testing.T, at time.Time, env string, sev event.Severity, msg, errType string, unhandled bool, fns ...string) event.Event {
	t.Helper()
	ev := event.Event{
		EventID: uuid.NewV7().String(), Project: e.project.Slug, OrgID: e.org, ProjectID: e.project.ID, ServiceID: e.service.ID,
		Source:    event.Source{Service: e.service.Name, Environment: env, AppVersion: "1.2.3", Hostname: "web-1", SDKName: "observeflow-go", SDKVersion: "0.1.0"},
		Timestamp: at.UTC(), ReceivedAt: at.UTC(), Severity: sev, Message: msg, ErrorType: errType, Unhandled: unhandled,
		Attributes: []event.Attribute{{Key: "user_id", Value: "u-42"}},
	}
	for _, fn := range fns {
		ev.Stack = append(ev.Stack, event.Frame{Function: fn, File: "booking/handler.go", Line: 88, InProject: true})
	}
	event.Group(&ev)
	if err := e.events.Process(t.Context(), []event.Event{ev}); err != nil {
		t.Fatal(err)
	}
	return ev
}

func window(from, to time.Time) string {
	return "from=" + strconv.FormatInt(from.UnixMilli(), 10) + "&to=" + strconv.FormatInt(to.UnixMilli(), 10)
}

func TestLogsOverHTTP(t *testing.T) {
	e := newTelemetryEnv(t, nil)
	now := time.Now()
	e.report(t, now.Add(-3*time.Minute), "production", event.SeverityInfo, "booking created", "", false)
	e.report(t, now.Add(-2*time.Minute), "staging", event.SeverityWarning, "slow query", "", false)
	crash := e.report(t, now.Add(-time.Minute), "production", event.SeverityError, "nil map", "PanicError", true, "booking.Create")
	e.report(t, now.Add(-48*time.Hour), "production", event.SeverityInfo, "too old for the default range", "", false)

	var logs Page[LogEntry]
	e.c.must("GET", e.base+"/logs", nil, &logs, 200)
	if logs.Total != 3 || len(logs.Items) != 3 || logs.NextCursor != nil {
		t.Fatalf("logs = %+v", logs)
	}
	if got := logs.Items[0]; got.ID != crash.EventID || got.Severity != "error" || got.Message != "PanicError: nil map" ||
		got.Service != "booking-api" || got.ServiceID != e.service.ID || got.TraceID != nil || got.Attributes["user_id"] != "u-42" {
		t.Errorf("newest log = %+v", got)
	}
	if logs.Items[1].Severity != "warn" {
		t.Errorf("warning shows as %q, want warn", logs.Items[1].Severity)
	}

	// Paging.
	var p1, p2 Page[LogEntry]
	e.c.must("GET", e.base+"/logs?limit=2", nil, &p1, 200)
	if len(p1.Items) != 2 || p1.NextCursor == nil {
		t.Fatalf("first page = %+v", p1)
	}
	e.c.must("GET", e.base+"/logs?limit=2&cursor="+url.QueryEscape(*p1.NextCursor), nil, &p2, 200)
	if len(p2.Items) != 1 || p2.NextCursor != nil || p2.Items[0].Message != "booking created" {
		t.Errorf("second page = %+v", p2)
	}

	// Filters.
	for q, want := range map[string]int{
		"severity=error":                    1,
		"severity=warn,error":               2,
		"severity=debug":                    0,
		"environment=staging":               1,
		"service_id=" + "nope":              0,
		"service_id=" + e.service.ID:        3,
		"q=BOOKING":                         1,
		"trace_id=abc":                      0,
		window(now.Add(-72*time.Hour), now): 4,
	} {
		var got Page[LogEntry]
		e.c.must("GET", e.base+"/logs?"+q, nil, &got, 200)
		if len(got.Items) != want {
			t.Errorf("logs?%s: %d items, want %d", q, len(got.Items), want)
		}
	}
	var searched Page[LogEntry]
	e.c.must("GET", e.base+"/logs?q=slow", nil, &searched, 200)
	if searched.Total != -1 {
		t.Errorf("text search total = %d, want -1 (not counted)", searched.Total)
	}

	if code, _, eb := e.c.do("GET", e.base+"/logs?from=200&to=100", nil, nil); code != 400 || eb.Error.Fields["from"] == "" {
		t.Errorf("reversed range = %d %+v", code, eb)
	}
	if code, _, _ := e.c.do("GET", e.base+"/logs?cursor=garbage", nil, nil); code != 400 {
		t.Errorf("bad cursor = %d", code)
	}

	var h LogHistogram
	e.c.must("GET", e.base+"/logs/histogram", nil, &h, 200)
	names := make([]string, len(h.Series))
	var total float64
	for i, s := range h.Series {
		names[i] = s.Name
		for _, p := range s.Points {
			total += p[1]
		}
	}
	if h.BucketMs != (30*time.Minute).Milliseconds() || !slices.Equal(names, manage.LogSeverities) || total != 3 {
		t.Errorf("histogram: bucket %d, series %v, total %v", h.BucketMs, names, total)
	}
	e.c.must("GET", e.base+"/logs/histogram?severity=error", nil, &h, 200)
	if len(h.Series) != 1 || h.Series[0].Name != "error" {
		t.Errorf("filtered histogram series = %+v", h.Series)
	}
}

func TestErrorsOverHTTP(t *testing.T) {
	e := newTelemetryEnv(t, nil)
	now := time.Now()
	first := e.report(t, now.Add(-3*time.Hour), "production", event.SeverityError, "nil map", "PanicError", true, "booking.Create", "http.Serve")
	latest := e.report(t, now.Add(-time.Hour), "staging", event.SeverityError, "nil map again", "PanicError", false, "booking.Create", "http.Serve")
	other := e.report(t, now.Add(-2*time.Hour), "production", event.SeverityError, "card declined", "PaymentError", false, "payments.Charge")
	e.report(t, now.Add(-30*time.Minute), "production", event.SeverityInfo, "not an error", "", false)

	var issues Page[Issue]
	e.c.must("GET", e.base+"/errors", nil, &issues, 200)
	if issues.Total != 2 || len(issues.Items) != 2 {
		t.Fatalf("issues = %+v", issues)
	}
	crash := issues.Items[0]
	if crash.ID != first.Fingerprint || crash.Count != 2 || crash.TotalCount != 2 || !crash.Unhandled || crash.Status != "unresolved" ||
		crash.Message != latest.Message || crash.Culprit != "booking.Create (booking/handler.go:88)" ||
		!slices.Equal(crash.Environments, []string{"production", "staging"}) || len(crash.Trend) != 24 ||
		len(crash.Services) != 1 || crash.Services[0].Name != "booking-api" || !crash.FirstSeen.Equal(first.Timestamp) {
		t.Errorf("crash issue = %+v", crash)
	}

	// Sorting, search and paging.
	e.c.must("GET", e.base+"/errors?sort=first_seen", nil, &issues, 200)
	if issues.Items[0].ID != other.Fingerprint {
		t.Errorf("sort=first_seen starts with %s", issues.Items[0].ErrorType)
	}
	e.c.must("GET", e.base+"/errors?q=payment", nil, &issues, 200)
	if len(issues.Items) != 1 || issues.Items[0].ID != other.Fingerprint {
		t.Errorf("search = %+v", issues.Items)
	}
	e.c.must("GET", e.base+"/errors?limit=1", nil, &issues, 200)
	if len(issues.Items) != 1 || issues.NextCursor == nil || *issues.NextCursor != "1" {
		t.Errorf("limit=1 = %+v", issues)
	}
	if code, _, _ := e.c.do("GET", e.base+"/errors?sort=random", nil, nil); code != 400 {
		t.Errorf("bad sort = %d", code)
	}

	// Triage state shows on the issue and filters the list.
	e.c.must("PUT", e.base+"/issues/"+crash.ID, issueRequest{Status: "resolved", AssigneeID: &e.user}, nil, 200)
	e.c.must("GET", e.base+"/errors?status=unresolved", nil, &issues, 200)
	if len(issues.Items) != 1 || issues.Items[0].ID != other.Fingerprint {
		t.Errorf("status=unresolved = %+v", issues.Items)
	}
	var one Issue
	e.c.must("GET", e.base+"/errors/"+crash.ID, nil, &one, 200)
	if one.Status != "resolved" || one.Assignee == nil || one.Assignee.ID != e.user || one.Count != 2 {
		t.Errorf("issue = %+v", one)
	}
	// Outside the range the issue still resolves, with no occurrences.
	e.c.must("GET", e.base+"/errors/"+crash.ID+"?"+window(now.Add(-10*time.Minute), now), nil, &one, 200)
	if one.Count != 0 || one.TotalCount != 2 || one.Status != "resolved" || len(one.Trend) != 24 {
		t.Errorf("issue outside range = %+v", one)
	}
	if code, _, _ := e.c.do("GET", e.base+"/errors/doesnotexist", nil, nil); code != 404 {
		t.Errorf("unknown issue = %d", code)
	}

	var events Page[ErrorEvent]
	e.c.must("GET", e.base+"/errors/"+crash.ID+"/events", nil, &events, 200)
	if events.Total != 2 || len(events.Items) != 2 || events.Items[0].ID != latest.EventID || events.Items[1].ID != first.EventID {
		t.Fatalf("issue events = %+v", events)
	}
	if got := events.Items[1]; got.IssueID != crash.ID || len(got.Stack) != 2 || got.Stack[0].Function != "booking.Create" ||
		got.AppVersion != "1.2.3" || got.Hostname != "web-1" || got.SDKName != "observeflow-go" || !got.Unhandled || got.Causes == nil {
		t.Errorf("event = %+v", got)
	}
	e.c.must("GET", e.base+"/errors/"+crash.ID+"/events?environment=staging", nil, &events, 200)
	if len(events.Items) != 1 {
		t.Errorf("events in staging = %d", len(events.Items))
	}

	var ev ErrorEvent
	e.c.must("GET", e.base+"/events/"+first.EventID, nil, &ev, 200)
	if ev.ID != first.EventID || ev.ErrorType != "PanicError" {
		t.Errorf("event by id = %+v", ev)
	}
	if code, _, _ := e.c.do("GET", e.base+"/events/"+uuid.NewV7().String(), nil, nil); code != 404 {
		t.Errorf("unknown event = %d", code)
	}
}

func TestOverviewUsageAndTestEvents(t *testing.T) {
	e := newTelemetryEnv(t, nil)

	// The onboarding test event makes the service report.
	var res TestEventResult
	e.c.must("POST", e.base+"/services/"+e.service.ID+"/test-event", testEventRequest{Environment: "staging"}, &res, 200)
	if res.Accepted != 2 {
		t.Fatalf("test event accepted %d", res.Accepted)
	}
	if code, _, eb := e.c.do("POST", e.base+"/services/"+e.service.ID+"/test-event", testEventRequest{Environment: "nope"}, nil); code != 400 || eb.Error.Fields["environment"] == "" {
		t.Errorf("unknown environment = %d %+v", code, eb)
	}
	var sv Service
	e.c.must("GET", e.base+"/services/"+e.service.ID, nil, &sv, 200)
	if sv.LastSeenAt == nil {
		t.Error("service last_seen_at is null after a test event")
	}
	var svcs List[Service]
	e.c.must("GET", e.base+"/services", nil, &svcs, 200)
	if len(svcs.Items) != 1 || svcs.Items[0].LastSeenAt == nil {
		t.Errorf("service list = %+v", svcs.Items)
	}

	now := time.Now()
	for range 3 {
		e.report(t, now.Add(-time.Hour), "production", event.SeverityError, "boom", "CrashError", true, "booking.Run")
	}
	e.report(t, now.Add(-36*time.Hour), "production", event.SeverityInfo, "yesterday-ish", "", false)

	var o OverviewResponse
	e.c.must("GET", e.base+"/overview", nil, &o, 200)
	if o.Totals.Logs != 5 || o.Totals.Errors != 4 || o.Previous.Logs != 1 || o.Previous.Errors != 0 {
		t.Errorf("totals = %+v, previous = %+v", o.Totals, o.Previous)
	}
	var errSum float64
	for _, p := range o.ErrorsSeries[0].Points {
		errSum += p[1]
	}
	if len(o.ErrorsSeries) != 1 || errSum != 4 || o.BucketMs != (30*time.Minute).Milliseconds() {
		t.Errorf("errors series = %+v (bucket %d)", o.ErrorsSeries, o.BucketMs)
	}
	if len(o.ServiceHealth) != 1 || o.ServiceHealth[0].Status != "degraded" || o.ServiceHealth[0].Language != "go" || o.ServiceHealth[0].LastSeenAt == nil {
		t.Errorf("service health = %+v", o.ServiceHealth)
	}
	if len(o.RecentCriticalErrors) != 1 || o.RecentCriticalErrors[0].ErrorType != "CrashError" {
		t.Errorf("critical errors = %+v", o.RecentCriticalErrors)
	}
	if o.RequestsSeries == nil || o.RecentAlerts == nil {
		t.Error("empty lists must be [] in JSON, not null")
	}
	e.c.must("GET", e.base+"/overview?environment=staging", nil, &o, 200)
	if o.Totals.Logs != 2 || o.Totals.Errors != 1 {
		t.Errorf("staging totals = %+v", o.Totals)
	}

	var u UsageResponse
	e.c.must("GET", "/orgs/"+e.org+"/usage?days=3", nil, &u, 200)
	today := time.Now().UTC().Format(time.DateOnly)
	if len(u.Days) != 3 || u.Days[2].Date != today || u.Totals.Logs != 6 || u.Totals.Errors != 4 {
		t.Errorf("usage = %+v", u)
	}
	if code, _, _ := e.c.do("GET", "/orgs/"+e.org+"/usage?days=99", nil, nil); code != 400 {
		t.Errorf("days=99 = %d", code)
	}
}

// span stores a span of the env's service as the OTLP receiver would.
func (e *telemetryEnv) spans(t *testing.T, spans ...telemetry.Span) {
	t.Helper()
	for i := range spans {
		sp := &spans[i]
		sp.OrgID, sp.ProjectID, sp.ServiceID, sp.Service = e.org, e.project.ID, e.service.ID, e.service.Name
		if sp.Environment == "" {
			sp.Environment = "production"
		}
		sp.Entry = telemetry.IsEntry(sp.Kind, sp.ParentSpanID)
	}
	if err := e.events.WriteSpans(t.Context(), spans); err != nil {
		t.Fatal(err)
	}
}

func TestTracesOverHTTP(t *testing.T) {
	e := newTelemetryEnv(t, nil)
	now := time.Now().UTC().Truncate(time.Millisecond)
	traceA, traceB := strings.Repeat("a", 32), strings.Repeat("b", 32)
	e.spans(t,
		telemetry.Span{TraceID: traceA, SpanID: strings.Repeat("1", 16), Name: "POST /bookings", Kind: "server", Start: now.Add(-time.Hour), Duration: 300 * time.Millisecond, Error: true,
			Attributes: []event.Attribute{{Key: "http.route", Value: "/bookings"}}},
		telemetry.Span{TraceID: traceA, SpanID: strings.Repeat("2", 16), ParentSpanID: strings.Repeat("1", 16), Name: "INSERT", Kind: "client", Start: now.Add(-time.Hour + 10*time.Millisecond), Duration: 50 * time.Millisecond},
		telemetry.Span{TraceID: traceB, SpanID: strings.Repeat("3", 16), Name: "GET /health", Kind: "server", Start: now.Add(-time.Minute), Duration: 2 * time.Millisecond, Environment: "staging"},
	)
	// An error reported inside trace a links to it.
	crash := e.report(t, now.Add(-time.Hour+20*time.Millisecond), "production", event.SeverityError, "boom", "CrashError", true, "booking.Run")
	crash.TraceID, crash.SpanID, crash.EventID = traceA, strings.Repeat("2", 16), uuid.NewV7().String()
	if err := e.events.Process(t.Context(), []event.Event{crash}); err != nil {
		t.Fatal(err)
	}

	var traces Page[TraceSummary]
	e.c.must("GET", e.base+"/traces", nil, &traces, 200)
	if len(traces.Items) != 2 || traces.Items[0].TraceID != traceB || traces.NextCursor != nil {
		t.Fatalf("traces = %+v", traces)
	}
	a := traces.Items[1]
	if a.RootName != "POST /bookings" || a.RootService != "booking-api" || a.DurationMs != 300 || a.SpanCount != 2 || a.ErrorCount != 1 ||
		a.Environment != "production" || !a.Start.Equal(now.Add(-time.Hour)) || len(a.Services) != 1 {
		t.Errorf("trace a = %+v", a)
	}
	for q, want := range map[string]int{"status=error": 1, "status=ok": 1, "min_duration=100": 1, "environment=staging": 1, "q=bookings": 1, "q=" + traceB: 1, "limit=1": 1} {
		var got Page[TraceSummary]
		e.c.must("GET", e.base+"/traces?"+q, nil, &got, 200)
		if len(got.Items) != want {
			t.Errorf("traces?%s: %d items, want %d", q, len(got.Items), want)
		}
	}
	var p1, p2 Page[TraceSummary]
	e.c.must("GET", e.base+"/traces?limit=1", nil, &p1, 200)
	e.c.must("GET", e.base+"/traces?limit=1&cursor="+url.QueryEscape(*p1.NextCursor), nil, &p2, 200)
	if len(p2.Items) != 1 || p2.Items[0].TraceID != traceA || p2.NextCursor != nil {
		t.Errorf("second page = %+v", p2)
	}
	if code, _, _ := e.c.do("GET", e.base+"/traces?status=maybe", nil, nil); code != 400 {
		t.Errorf("bad status = %d", code)
	}

	var tr Trace
	e.c.must("GET", e.base+"/traces/"+traceA, nil, &tr, 200)
	if len(tr.Spans) != 2 || tr.Spans[0].ParentSpanID != nil || *tr.Spans[1].ParentSpanID != strings.Repeat("1", 16) ||
		tr.Spans[0].Status != "error" || tr.Spans[0].Start != now.Add(-time.Hour).UnixMilli() || tr.Spans[1].DurationMs != 50 ||
		tr.Spans[0].Attributes["http.route"] != "/bookings" {
		t.Errorf("trace spans = %+v", tr.Spans)
	}
	if len(tr.Errors) != 1 || tr.Errors[0].IssueID != crash.Fingerprint || *tr.Errors[0].SpanID != strings.Repeat("2", 16) {
		t.Errorf("trace errors = %+v", tr.Errors)
	}
	if code, _, _ := e.c.do("GET", e.base+"/traces/"+strings.Repeat("c", 32), nil, nil); code != 404 {
		t.Errorf("unknown trace = %d", code)
	}

	// Logs of a trace.
	var logs Page[LogEntry]
	e.c.must("GET", e.base+"/logs?"+window(now.Add(-2*time.Hour), now)+"&trace_id="+traceA, nil, &logs, 200)
	if len(logs.Items) != 1 || *logs.Items[0].TraceID != traceA {
		t.Errorf("logs of trace a = %+v", logs.Items)
	}
}

func TestMetricsOverviewAndAlertsFromSpans(t *testing.T) {
	e := newTelemetryEnv(t, nil)
	now := time.Now().UTC()
	// 20 requests in the last 10 minutes; 4 fail; 2 are slow.
	var spans []telemetry.Span
	for i := range 20 {
		d := 40 * time.Millisecond
		if i < 2 {
			d = 2 * time.Second
		}
		spans = append(spans, telemetry.Span{TraceID: fmt.Sprintf("%032x", i+1), SpanID: fmt.Sprintf("%016x", i+1), Name: "GET /", Kind: "server",
			Start: now.Add(-time.Duration(i+1) * 30 * time.Second), Duration: d, Error: i%5 == 0})
	}
	e.spans(t, spans...)
	points := []telemetry.MetricPoint{
		{Name: "process.memory.usage", Unit: "By", Kind: telemetry.MetricGauge, Value: 256 << 20, Time: now.Add(-time.Minute)},
		{Name: "process.cpu.utilization", Unit: "1", Kind: telemetry.MetricGauge, Value: 0.25, Time: now.Add(-time.Minute)},
		{Name: "orders.created", Unit: "{order}", Kind: telemetry.MetricSum, Value: 12, Time: now.Add(-time.Minute)},
		{Name: "go.goroutine.count", Kind: telemetry.MetricGauge, Value: 30, Time: now.Add(-time.Minute)},
	}
	for i := range points {
		p := &points[i]
		p.OrgID, p.ProjectID, p.ServiceID, p.Service, p.Environment = e.org, e.project.ID, e.service.ID, e.service.Name, "production"
	}
	if err := e.events.WriteMetrics(t.Context(), points); err != nil {
		t.Fatal(err)
	}

	sum := func(s []Series) (total float64) {
		for _, x := range s {
			for _, p := range x.Points {
				total += p[1]
			}
		}
		return total
	}
	var m MetricsResponse
	e.c.must("GET", e.base+"/metrics", nil, &m, 200)
	if len(m.RequestRate) != 1 || m.RequestRate[0].Name != "booking-api" || math.Abs(sum(m.RequestRate)*float64(m.BucketMs)/60000-20) > 0.5 {
		t.Errorf("request rate = %+v (bucket %d)", m.RequestRate, m.BucketMs)
	}
	if len(m.ErrorRate) != 1 || len(m.Latency) != 1 || m.Latency[0].Name != "booking-api" {
		t.Errorf("error rate / latency = %+v / %+v", m.ErrorRate, m.Latency)
	}
	if len(m.CPU) != 1 || sum(m.CPU) != 25 || len(m.Memory) != 1 || sum(m.Memory) != 256 {
		t.Errorf("cpu = %+v, memory = %+v", m.CPU, m.Memory)
	}
	if len(m.Custom) != 1 || m.Custom[0].Name != "orders.created" || m.Custom[0].Unit != "{order}" || sum(m.Custom[0].Series) != 12 {
		t.Errorf("custom = %+v (runtime metrics such as go.goroutine.count belong elsewhere)", m.Custom)
	}
	e.c.must("GET", e.base+"/metrics?service_id="+e.service.ID, nil, &m, 200)
	if len(m.Latency) != 3 || m.Latency[0].Name != "p50" || m.Latency[2].Name != "p99" {
		t.Errorf("single-service latency = %+v", m.Latency)
	}

	var o OverviewResponse
	e.c.must("GET", e.base+"/overview", nil, &o, 200)
	if o.Totals.Requests != 20 || o.Totals.ErrorRate != 20 || o.Totals.Traces != 20 || o.Totals.AvgResponseMs != 236 {
		t.Errorf("totals = %+v", o.Totals)
	}
	if len(o.RequestsSeries) != 1 || sum(o.RequestsSeries) != 20 {
		t.Errorf("requests series = %+v", o.RequestsSeries)
	}
	h := o.ServiceHealth[0]
	if h.RequestCount != 20 || h.ErrorRate != 20 || h.Status != "critical" || h.P95Ms < 1000 {
		t.Errorf("health = %+v", h)
	}

	var u UsageResponse
	e.c.must("GET", "/orgs/"+e.org+"/usage?days=1", nil, &u, 200)
	if u.Totals.Spans != 20 || u.Totals.Metrics != 4 {
		t.Errorf("usage = %+v", u.Totals)
	}

	// Error-rate and latency rules now fire.
	for _, r := range []struct {
		typ string
		thr float64
	}{{"error_rate", 10}, {"latency", 1000}} {
		name, typ, sev, thr, win := r.typ+" rule", r.typ, "warning", r.thr, 15
		e.c.must("POST", e.base+"/alert-rules", ruleRequest{Name: &name, Type: &typ, Severity: &sev, Threshold: &thr, WindowMinutes: &win}, nil, 201)
	}
	var history []AlertEvent
	e.c.must("GET", e.base+"/alerts/history", nil, &history, 200)
	values := map[string]string{}
	for _, a := range history {
		values[a.RuleName] = a.Value
	}
	if len(history) < 2 || !strings.HasSuffix(values["error_rate rule"], "% errors") || !strings.HasPrefix(values["latency rule"], "p95 ") {
		t.Errorf("alert history = %+v", history)
	}
}

func TestOutsidersCannotReadTelemetry(t *testing.T) {
	e := newTelemetryEnv(t, nil)
	// Vic joins through an invitation, then creates an organization of
	// their own, which Riley, the first admin, does not belong to.
	var inv CreatedInvitation
	e.c.must("POST", "/orgs/"+e.org+"/invitations", invitationRequest{Email: "vic@example.com", Role: "viewer"}, &inv, 201)
	token := (*inv.Link)[strings.Index(*inv.Link, "token=")+6:]
	vic := &client{t: t, base: e.c.base, http: &http.Client{Jar: newJar()}}
	vic.must("POST", "/auth/signup", signupRequest{Name: "Vic", Email: "vic@example.com", Password: "viewer-pass-1", InvitationToken: token}, nil, 201)
	var org Organization
	vic.must("POST", "/orgs", nameRequest{Name: "Vic Co"}, &org, 201)
	var p Project
	vic.must("POST", "/orgs/"+org.ID+"/projects", projectRequest{Name: "Secret"}, &p, 201)

	base := "/orgs/" + org.ID + "/projects/" + p.ID
	for _, path := range []string{"/logs", "/logs/histogram", "/errors", "/errors/x", "/errors/x/events", "/events/x", "/overview", "/traces", "/metrics", "/alerts/history"} {
		if code, _, _ := e.c.do("GET", base+path, nil, nil); code != 404 {
			t.Errorf("outsider GET %s = %d, want 404", path, code)
		}
	}
	if code, _, _ := e.c.do("GET", "/orgs/"+org.ID+"/usage", nil, nil); code != 404 {
		t.Errorf("outsider usage = %d", code)
	}
	// Vic is only a viewer in Riley's organization: reading works, test events do not.
	vic.must("GET", e.base+"/logs", nil, nil, 200)
	if code, _, _ := vic.do("POST", e.base+"/services/"+e.service.ID+"/test-event", nil, nil); code != 403 {
		t.Errorf("viewer sending a test event = %d, want 403", code)
	}
}

func TestDestinationTestDelivers(t *testing.T) {
	var got map[string]any
	hook := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &got)
		if strings.Contains(r.URL.Path, "fail") {
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(hook.Close)
	e := newTelemetryEnv(t, hook.Client())

	var d Destination
	e.c.must("POST", "/orgs/"+e.org+"/destinations", destinationRequest{Type: "webhook", Name: "Ops hook", Target: hook.URL + "/ok"}, &d, 201)
	e.c.must("POST", "/orgs/"+e.org+"/destinations/"+d.ID+"/test", nil, nil, 204)
	if got["source"] != "observeflow" || got["destination"] != "Ops hook" || !strings.Contains(got["text"].(string), "Riley") {
		t.Errorf("webhook received %v", got)
	}

	e.c.must("POST", "/orgs/"+e.org+"/destinations", destinationRequest{Type: "webhook", Name: "Broken", Target: hook.URL + "/fail"}, &d, 201)
	if code, _, eb := e.c.do("POST", "/orgs/"+e.org+"/destinations/"+d.ID+"/test", nil, nil); code != 503 || eb.Error.Code != "delivery_failed" {
		t.Errorf("failing webhook = %d %+v", code, eb)
	}

	// Mail is not delivered in tests, so an email destination cannot be tested.
	e.c.must("POST", "/orgs/"+e.org+"/destinations", destinationRequest{Type: "email", Name: "On call", Target: "oncall@example.com"}, &d, 201)
	if code, _, eb := e.c.do("POST", "/orgs/"+e.org+"/destinations/"+d.ID+"/test", nil, nil); code != 503 || !strings.Contains(eb.Error.Message, "not configured") {
		t.Errorf("email without mail delivery = %d %+v", code, eb)
	}
}

func newJar() http.CookieJar {
	jar, _ := cookiejar.New(nil)
	return jar
}

func TestRecordedAlertsOverHTTP(t *testing.T) {
	e := newTelemetryEnvWith(t, nil, true)
	name, typ, sev, thr, win := "Crashes", "critical_error", "critical", 1.0, 10
	var rule AlertRule
	e.c.must("POST", e.base+"/alert-rules", ruleRequest{Name: &name, Type: &typ, Severity: &sev, Threshold: &thr, WindowMinutes: &win}, &rule, 201)
	e.report(t, time.Now().Add(-time.Minute), "production", event.SeverityError, "boom", "CrashError", true, "booking.Run")

	// Nothing is recorded until the evaluator runs.
	var history []AlertEvent
	e.c.must("GET", e.base+"/alerts/history", nil, &history, 200)
	if len(history) != 0 {
		t.Fatalf("history before evaluation = %+v", history)
	}
	if err := e.svc.EvaluateAlerts(t.Context()); err != nil {
		t.Fatal(err)
	}
	e.c.must("GET", e.base+"/alerts/history", nil, &history, 200)
	if len(history) != 1 || history[0].RuleID != rule.ID || history[0].State != "firing" || history[0].Value != "unhandled crash reported" {
		t.Errorf("history = %+v", history)
	}
	var rules List[AlertRule]
	e.c.must("GET", e.base+"/alert-rules", nil, &rules, 200)
	if len(rules.Items) != 1 || rules.Items[0].State != "firing" {
		t.Errorf("rules = %+v", rules.Items)
	}
	var updated AlertRule
	newName := "Crashes (renamed)"
	e.c.must("PATCH", e.base+"/alert-rules/"+rule.ID, ruleRequest{Name: &newName}, &updated, 200)
	if updated.State != "firing" {
		t.Errorf("updated rule state = %q", updated.State)
	}
	var o OverviewResponse
	e.c.must("GET", e.base+"/overview", nil, &o, 200)
	if len(o.RecentAlerts) != 1 || o.RecentAlerts[0].State != "firing" {
		t.Errorf("overview alerts = %+v", o.RecentAlerts)
	}
}

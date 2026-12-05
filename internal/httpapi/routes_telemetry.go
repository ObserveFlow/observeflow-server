package httpapi

import (
	"strconv"
	"strings"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/manage"
)

// Query parameters of the telemetry endpoints.

func (c *call) query(name string) string {
	return strings.TrimSpace(c.gin.Query(name))
}

// queryList reads a parameter given comma-separated, repeated, or both.
func (c *call) queryList(name string) []string {
	var out []string
	for _, v := range c.gin.QueryArray(name) {
		for part := range strings.SplitSeq(v, ",") {
			if part = strings.TrimSpace(part); part != "" {
				out = append(out, part)
			}
		}
	}
	return out
}

func invalidParam(name, msg string) error {
	return &manage.Error{Kind: manage.KindInvalid, Code: "validation_failed", Message: msg, Fields: map[string]string{name: msg}}
}

func (c *call) queryMillis(name string) (time.Time, error) {
	v := c.query(name)
	if v == "" {
		return time.Time{}, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return time.Time{}, invalidParam(name, name+" must be epoch milliseconds")
	}
	return time.UnixMilli(n).UTC(), nil
}

// timeRange reads from and to; to defaults to now and from to span before to.
func (c *call) timeRange(span time.Duration) (manage.TimeRange, error) {
	to, err := c.queryMillis("to")
	if err != nil {
		return manage.TimeRange{}, err
	}
	from, err := c.queryMillis("from")
	if err != nil {
		return manage.TimeRange{}, err
	}
	if to.IsZero() {
		to = c.s.now().UTC()
	}
	if from.IsZero() {
		from = to.Add(-span)
	}
	if !from.Before(to) {
		return manage.TimeRange{}, invalidParam("from", "from must be before to")
	}
	return manage.TimeRange{From: from, To: to}, nil
}

func (c *call) scope() manage.Scope {
	return manage.Scope{ServiceIDs: c.queryList("service_id"), Environments: c.queryList("environment")}
}

func (c *call) limit() (int, error) {
	v := c.query("limit")
	if v == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return 0, invalidParam("limit", "limit must be a positive number")
	}
	return n, nil
}

const defaultSpan = 24 * time.Hour

func (s *Server) logFilter(c *call) (manage.LogFilter, error) {
	r, err := c.timeRange(defaultSpan)
	if err != nil {
		return manage.LogFilter{}, err
	}
	n, err := c.limit()
	if err != nil {
		return manage.LogFilter{}, err
	}
	return manage.LogFilter{
		TimeRange: r, Scope: c.scope(), Severities: c.queryList("severity"), Text: c.query("q"),
		TraceID: c.query("trace_id"), SpanID: c.query("span_id"), Cursor: c.query("cursor"), Limit: n,
	}, nil
}

func (s *Server) handleLogs(c *call) (any, error) {
	f, err := s.logFilter(c)
	if err != nil {
		return nil, err
	}
	p, err := s.svc.Logs(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), f)
	if err != nil {
		return nil, err
	}
	return page(p.Items, p.Total, p.NextCursor, logView), nil
}

func (s *Server) handleLogHistogram(c *call) (any, error) {
	f, err := s.logFilter(c)
	if err != nil {
		return nil, err
	}
	h, err := s.svc.LogHistogram(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), f)
	if err != nil {
		return nil, err
	}
	return LogHistogram{BucketMs: h.BucketMs, Series: seriesView(h)}, nil
}

func (s *Server) handleIssues(c *call) (any, error) {
	r, err := c.timeRange(defaultSpan)
	if err != nil {
		return nil, err
	}
	n, err := c.limit()
	if err != nil {
		return nil, err
	}
	sort := c.query("sort")
	switch sort {
	case "", "last_seen", "first_seen", "count":
	default:
		return nil, invalidParam("sort", "sort must be last_seen, first_seen or count")
	}
	p, err := s.svc.Issues(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), manage.IssueFilter{
		TimeRange: r, Scope: c.scope(), Statuses: c.queryList("status"), Text: c.query("q"), Sort: sort, Cursor: c.query("cursor"), Limit: n,
	})
	if err != nil {
		return nil, err
	}
	return page(p.Items, int64(p.Total), p.NextCursor, issueSummaryView), nil
}

func (s *Server) handleIssue(c *call) (any, error) {
	r, err := c.timeRange(defaultSpan)
	if err != nil {
		return nil, err
	}
	it, err := s.svc.Issue(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("issue"), r)
	if err != nil {
		return nil, err
	}
	return issueSummaryView(it), nil
}

func (s *Server) handleIssueEvents(c *call) (any, error) {
	r, err := c.timeRange(7 * 24 * time.Hour)
	if err != nil {
		return nil, err
	}
	n, err := c.limit()
	if err != nil {
		return nil, err
	}
	p, err := s.svc.IssueEvents(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("issue"), manage.IssueEventFilter{
		TimeRange: r, Environments: c.queryList("environment"), Cursor: c.query("cursor"), Limit: n,
	})
	if err != nil {
		return nil, err
	}
	return page(p.Items, p.Total, p.NextCursor, errorEventView), nil
}

func (s *Server) handleEvent(c *call) (any, error) {
	e, err := s.svc.Event(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("event"))
	if err != nil {
		return nil, err
	}
	return errorEventView(e), nil
}

func (s *Server) handleOverview(c *call) (any, error) {
	r, err := c.timeRange(defaultSpan)
	if err != nil {
		return nil, err
	}
	o, err := s.svc.Overview(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), r, c.scope())
	if err != nil {
		return nil, err
	}
	return overviewView(o), nil
}

func (s *Server) handleAlertHistory(c *call) (any, error) {
	r, err := c.timeRange(7 * 24 * time.Hour)
	if err != nil {
		return nil, err
	}
	l, err := s.svc.AlertHistory(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), r)
	if err != nil {
		return nil, err
	}
	return alertEvents(l), nil
}

func (s *Server) handleTraces(c *call) (any, error) {
	r, err := c.timeRange(defaultSpan)
	if err != nil {
		return nil, err
	}
	n, err := c.limit()
	if err != nil {
		return nil, err
	}
	var minDur time.Duration
	if v := c.query("min_duration"); v != "" {
		ms, err := strconv.ParseFloat(v, 64)
		if err != nil || ms < 0 {
			return nil, invalidParam("min_duration", "min_duration must be a number of milliseconds")
		}
		minDur = time.Duration(ms * float64(time.Millisecond))
	}
	p, err := s.svc.Traces(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), manage.TraceFilter{
		TimeRange: r, Scope: c.scope(), Status: c.query("status"), MinDuration: minDur, Text: c.query("q"), Cursor: c.query("cursor"), Limit: n,
	})
	if err != nil {
		return nil, err
	}
	return page(p.Items, -1, p.NextCursor, traceSummaryView), nil
}

func (s *Server) handleTrace(c *call) (any, error) {
	t, err := s.svc.Trace(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("trace"))
	if err != nil {
		return nil, err
	}
	return traceView(t), nil
}

func (s *Server) handleMetrics(c *call) (any, error) {
	r, err := c.timeRange(defaultSpan)
	if err != nil {
		return nil, err
	}
	m, err := s.svc.Metrics(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), r, c.scope())
	if err != nil {
		return nil, err
	}
	return metricsView(m), nil
}

func (s *Server) handleOrgUsage(c *call) (any, error) {
	days := 14
	if v := c.query("days"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 31 {
			return nil, invalidParam("days", "days must be between 1 and 31")
		}
		days = n
	}
	l, err := s.svc.Usage(c.gin.Request.Context(), c.actor, c.param("org"), days)
	if err != nil {
		return nil, err
	}
	return usageView(l), nil
}

func (s *Server) handleTestEvent(c *call) (any, error) {
	var in testEventRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	n, err := s.svc.TestEvent(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"), strings.TrimSpace(in.Environment))
	if err != nil {
		return nil, err
	}
	return TestEventResult{Accepted: n}, nil
}

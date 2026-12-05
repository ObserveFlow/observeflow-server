package telemetry

import (
	"context"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/event"
)

// Span is one operation of a trace, received over OTLP.
type Span struct {
	OrgID, ProjectID, ServiceID, EnvironmentID string
	// Service and Environment are names, kept next to the IDs.
	Service, Environment string

	TraceID, SpanID string
	// ParentSpanID is empty for a trace's root span.
	ParentSpanID string
	Name         string
	// Kind is "internal", "server", "client", "producer" or "consumer".
	Kind     string
	Start    time.Time
	Duration time.Duration
	// Error is true when the span's status is ERROR.
	Error         bool
	StatusMessage string
	// Entry marks spans that count as requests to their service: server and
	// consumer spans, and root spans of any kind.
	Entry      bool
	Attributes []event.Attribute

	AppVersion string
	Hostname   string
	ReceivedAt time.Time
}

// End is when the span finished.
func (s *Span) End() time.Time { return s.Start.Add(s.Duration) }

// IsEntry reports whether a span of this kind and parent counts as a request.
func IsEntry(kind, parentSpanID string) bool {
	return kind == "server" || kind == "consumer" || parentSpanID == ""
}

// SpanQuery selects spans by when they started.
type SpanQuery struct {
	OrgID, ProjectID string
	From, To         time.Time
	ServiceIDs       []string
	Environments     []string
	// EntryOnly keeps request spans; RootOnly keeps spans without a parent.
	EntryOnly bool
	RootOnly  bool
}

// MatchesSpan reports whether s satisfies q; databases must agree with it.
func MatchesSpan(q SpanQuery, s *Span) bool {
	switch {
	case s.OrgID != q.OrgID:
		return false
	case q.ProjectID != "" && s.ProjectID != q.ProjectID:
		return false
	case !q.From.IsZero() && s.Start.Before(q.From):
		return false
	case !q.To.IsZero() && !s.Start.Before(q.To):
		return false
	case len(q.ServiceIDs) > 0 && !slices.Contains(q.ServiceIDs, s.ServiceID):
		return false
	case len(q.Environments) > 0 && !slices.Contains(q.Environments, s.Environment):
		return false
	case q.EntryOnly && !s.Entry:
		return false
	case q.RootOnly && s.ParentSpanID != "":
		return false
	}
	return true
}

// TraceQuery selects traces: those with a span starting in the range.
type TraceQuery struct {
	OrgID, ProjectID string
	From, To         time.Time
	// ServiceIDs keeps traces with a span from one of the services.
	ServiceIDs []string
	// Environments keeps traces whose root is in one of the environments.
	Environments []string
	// Status is "", "ok" (no error span) or "error" (at least one).
	Status      string
	MinDuration time.Duration
	// Text matches the trace ID exactly, or a substring of the root span's
	// name or service, case-insensitively.
	Text string
}

// TraceSummary describes one trace, from the spans in the queried range.
type TraceSummary struct {
	TraceID     string
	RootService string
	RootName    string
	Environment string
	Start       time.Time
	Duration    time.Duration
	SpanCount   int
	ErrorCount  int
	ServiceIDs  []string
	Services    []string
}

// MatchesTrace reports whether a summary passes q's trace-level filters.
func MatchesTrace(q TraceQuery, t *TraceSummary) bool {
	switch {
	case len(q.ServiceIDs) > 0 && !slices.ContainsFunc(t.ServiceIDs, func(id string) bool { return slices.Contains(q.ServiceIDs, id) }):
		return false
	case len(q.Environments) > 0 && !slices.Contains(q.Environments, t.Environment):
		return false
	case q.Status == "error" && t.ErrorCount == 0:
		return false
	case q.Status == "ok" && t.ErrorCount > 0:
		return false
	case t.Duration < q.MinDuration:
		return false
	}
	if q.Text == "" {
		return true
	}
	text := strings.ToLower(q.Text)
	return t.TraceID == text || strings.Contains(strings.ToLower(t.RootName), text) || strings.Contains(strings.ToLower(t.RootService), text)
}

// TraceCursor marks the last trace of a page; traces are ordered by start,
// newest first, ties broken by trace ID descending.
type TraceCursor struct {
	Start   time.Time
	TraceID string
}

// After reports whether t comes after the cursor.
func (c *TraceCursor) After(t *TraceSummary) bool {
	if c == nil {
		return true
	}
	if !t.Start.Equal(c.Start) {
		return t.Start.Before(c.Start)
	}
	return t.TraceID < c.TraceID
}

// SpanBucket is the request figures of one time bucket.
type SpanBucket struct {
	Count  int64
	Errors int64
	// DurationSum, in milliseconds, gives the mean with Count.
	DurationSum   float64
	P50, P95, P99 float64
}

// SpanWriter stores spans. A span already stored (same trace and span ID in
// the project) is not stored twice.
type SpanWriter interface {
	WriteSpans(ctx context.Context, spans []Span) error
}

// SpanReader answers queries over stored spans.
type SpanReader interface {
	// Traces returns up to limit traces matching q, newest first, after the
	// cursor when it is set.
	Traces(ctx context.Context, q TraceQuery, after *TraceCursor, limit int) ([]TraceSummary, error)
	// TraceSpans returns every stored span of a trace in the project,
	// ordered by start; none means the trace is unknown.
	TraceSpans(ctx context.Context, orgID, projectID, traceID string) ([]Span, error)
	// SpanStats aggregates matching spans per bucket, split into series as
	// by says (GroupSeverity is not meaningful for spans).
	SpanStats(ctx context.Context, q SpanQuery, b Bucketing, by GroupBy) (map[string][]SpanBucket, error)
	// CountSpans returns how many spans match.
	CountSpans(ctx context.Context, q SpanQuery) (int64, error)
}

// Summarize builds a trace's summary from its spans, for stores that work
// in Go. The root is the earliest span without a parent, or the earliest.
func Summarize(traceID string, spans []Span) TraceSummary {
	t := TraceSummary{TraceID: traceID, SpanCount: len(spans)}
	var root *Span
	var end time.Time
	for i := range spans {
		s := &spans[i]
		if t.Start.IsZero() || s.Start.Before(t.Start) {
			t.Start = s.Start
		}
		if s.End().After(end) {
			end = s.End()
		}
		if s.Error {
			t.ErrorCount++
		}
		if !slices.Contains(t.ServiceIDs, s.ServiceID) {
			t.ServiceIDs = append(t.ServiceIDs, s.ServiceID)
		}
		if !slices.Contains(t.Services, s.Service) {
			t.Services = append(t.Services, s.Service)
		}
		isRoot := s.ParentSpanID == ""
		rootIsRoot := root != nil && root.ParentSpanID == ""
		if root == nil || (isRoot && !rootIsRoot) || (isRoot == rootIsRoot && s.Start.Before(root.Start)) {
			root = s
		}
	}
	if root != nil {
		t.RootService, t.RootName, t.Environment = root.Service, root.Name, root.Environment
	}
	t.Duration = end.Sub(t.Start)
	slices.Sort(t.ServiceIDs)
	slices.Sort(t.Services)
	return t
}

// Percentile returns the p-th percentile (0-100) of sorted values, by the
// nearest-rank method; 0 for none.
func Percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	return sorted[min(max(rank, 0), len(sorted)-1)]
}

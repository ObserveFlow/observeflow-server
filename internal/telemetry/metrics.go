package telemetry

import (
	"context"
	"slices"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/event"
)

// MetricKind is how a metric's points combine.
type MetricKind string

const (
	// MetricGauge points are values at an instant (OTLP gauges and
	// non-monotonic sums such as memory in use).
	MetricGauge MetricKind = "gauge"
	// MetricSum points are increases since the previous point (monotonic
	// OTLP sums, converted to deltas at ingest).
	MetricSum MetricKind = "sum"
	// MetricHistogram points carry the count and sum of the observations
	// since the previous point (OTLP histograms and summaries).
	MetricHistogram MetricKind = "histogram"
)

// MetricPoint is one data point of a metric, received over OTLP.
type MetricPoint struct {
	OrgID, ProjectID, ServiceID, EnvironmentID string
	Service, Environment                       string

	Name string
	Unit string
	Kind MetricKind
	Time time.Time
	// Value is the gauge value, the sum's increase, or the histogram's sum
	// of observations.
	Value float64
	// Count is the histogram's number of observations; 0 otherwise.
	Count      uint64
	Attributes []event.Attribute
	ReceivedAt time.Time
}

// MetricQuery selects metric points.
type MetricQuery struct {
	OrgID, ProjectID string
	From, To         time.Time
	ServiceIDs       []string
	Environments     []string
	// Names keeps the given metrics; empty means all.
	Names []string
}

// MatchesMetric reports whether p satisfies q; databases must agree with it.
func MatchesMetric(q MetricQuery, p *MetricPoint) bool {
	switch {
	case p.OrgID != q.OrgID:
		return false
	case q.ProjectID != "" && p.ProjectID != q.ProjectID:
		return false
	case !q.From.IsZero() && p.Time.Before(q.From):
		return false
	case !q.To.IsZero() && !p.Time.Before(q.To):
		return false
	case len(q.ServiceIDs) > 0 && !slices.Contains(q.ServiceIDs, p.ServiceID):
		return false
	case len(q.Environments) > 0 && !slices.Contains(q.Environments, p.Environment):
		return false
	case len(q.Names) > 0 && !slices.Contains(q.Names, p.Name):
		return false
	}
	return true
}

// MetricInfo describes a metric seen in a query's range.
type MetricInfo struct {
	Name string
	Unit string
	Kind MetricKind
}

// MetricBucket aggregates one series' points in one bucket.
//
// Points reported at the same instant (one per attribute set, such as heap
// and stack memory) are first added together; Instants counts those
// instants. A gauge's typical value is then Total/Instants; a sum's increase
// is Total; a histogram's mean observation is Total/Count.
type MetricBucket struct {
	Total    float64
	Count    uint64
	Instants int64
}

// MetricWriter stores metric points.
type MetricWriter interface {
	WriteMetrics(ctx context.Context, points []MetricPoint) error
}

// MetricReader answers queries over stored metric points.
type MetricReader interface {
	// MetricNames lists the metrics with points matching q, by name.
	MetricNames(ctx context.Context, q MetricQuery) ([]MetricInfo, error)
	// MetricSeries aggregates matching points per bucket, split into series
	// as by says (GroupNone or GroupService).
	MetricSeries(ctx context.Context, q MetricQuery, b Bucketing, by GroupBy) (map[string][]MetricBucket, error)
	// CountMetrics returns how many points match.
	CountMetrics(ctx context.Context, q MetricQuery) (int64, error)
}

// EmptySignals reads no spans or metrics and drops any written; for storage
// that keeps nothing.
type EmptySignals struct{}

func (EmptySignals) WriteSpans(context.Context, []Span) error          { return nil }
func (EmptySignals) WriteMetrics(context.Context, []MetricPoint) error { return nil }
func (EmptySignals) Traces(context.Context, TraceQuery, *TraceCursor, int) ([]TraceSummary, error) {
	return nil, nil
}
func (EmptySignals) TraceSpans(context.Context, string, string, string) ([]Span, error) {
	return nil, nil
}
func (EmptySignals) SpanStats(context.Context, SpanQuery, Bucketing, GroupBy) (map[string][]SpanBucket, error) {
	return map[string][]SpanBucket{}, nil
}
func (EmptySignals) CountSpans(context.Context, SpanQuery) (int64, error) { return 0, nil }
func (EmptySignals) MetricNames(context.Context, MetricQuery) ([]MetricInfo, error) {
	return nil, nil
}
func (EmptySignals) MetricSeries(context.Context, MetricQuery, Bucketing, GroupBy) (map[string][]MetricBucket, error) {
	return map[string][]MetricBucket{}, nil
}
func (EmptySignals) CountMetrics(context.Context, MetricQuery) (int64, error) { return 0, nil }

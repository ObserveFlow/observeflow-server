package manage

import (
	"context"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// Traces and metrics, received over OTLP. Request figures (rate, errors,
// latency) come from entry spans: server and consumer spans, and roots.

const (
	defaultTraceLimit = 50
	maxTraceLimit     = 200
	// maxCustomMetrics bounds the custom metrics one response charts.
	maxCustomMetrics = 20
)

// TraceFilter selects traces.
type TraceFilter struct {
	TimeRange
	Scope
	// Status is "", "ok" or "error".
	Status      string
	MinDuration time.Duration
	Text        string
	Cursor      string
	Limit       int
}

type TracePage struct {
	Items      []telemetry.TraceSummary
	NextCursor string
}

func encodeTraceCursor(t telemetry.TraceSummary) string {
	return strconv.FormatInt(t.Start.UnixNano(), 10) + ":" + t.TraceID
}

func decodeTraceCursor(c string) (*telemetry.TraceCursor, error) {
	if c == "" {
		return nil, nil
	}
	ts, id, ok := strings.Cut(c, ":")
	n, err := strconv.ParseInt(ts, 10, 64)
	if !ok || err != nil {
		return nil, field("cursor", "invalid cursor; use the next_cursor of the previous page")
	}
	return &telemetry.TraceCursor{Start: time.Unix(0, n).UTC(), TraceID: id}, nil
}

// Traces lists traces with a span starting in the range, newest first.
func (s *Service) Traces(ctx context.Context, a Actor, orgID, projectID control.ID, f TraceFilter) (TracePage, error) {
	if _, _, err := s.telemetryQuery(ctx, a, orgID, projectID); err != nil {
		return TracePage{}, err
	}
	after, err := decodeTraceCursor(f.Cursor)
	if err != nil {
		return TracePage{}, err
	}
	if f.Status != "" && f.Status != "ok" && f.Status != "error" {
		return TracePage{}, field("status", "status must be ok or error")
	}
	n := limit(f.Limit, defaultTraceLimit, maxTraceLimit)
	q := telemetry.TraceQuery{
		OrgID: orgID, ProjectID: projectID, From: f.From, To: f.To, ServiceIDs: f.ServiceIDs, Environments: f.Environments,
		Status: f.Status, MinDuration: f.MinDuration, Text: strings.TrimSpace(strings.ToLower(f.Text)),
	}
	items, err := s.sig(a).Traces(ctx, q, after, n+1)
	if err != nil {
		return TracePage{}, err
	}
	page := TracePage{Items: items}
	if len(items) > n {
		page.Items = items[:n]
		page.NextCursor = encodeTraceCursor(page.Items[n-1])
	}
	return page, nil
}

// TraceDetail is one trace's spans and the errors reported inside it.
type TraceDetail struct {
	TraceID string
	Spans   []telemetry.Span
	Errors  []event.Event
}

// maxTraceErrors bounds the errors listed with a trace.
const maxTraceErrors = 100

// Trace returns every stored span of a trace and its error events.
func (s *Service) Trace(ctx context.Context, a Actor, orgID, projectID control.ID, traceID string) (TraceDetail, error) {
	if _, _, err := s.telemetryQuery(ctx, a, orgID, projectID); err != nil {
		return TraceDetail{}, err
	}
	traceID = event.ValidTraceID(traceID)
	if traceID == "" {
		return TraceDetail{}, notFound("trace")
	}
	spans, err := s.sig(a).TraceSpans(ctx, orgID, projectID, traceID)
	if err != nil {
		return TraceDetail{}, err
	}
	errs, err := s.tel(a).Events(ctx, telemetry.Query{OrgID: orgID, ProjectID: projectID, TraceID: traceID, ErrorsOnly: true}, nil, maxTraceErrors)
	if err != nil {
		return TraceDetail{}, err
	}
	if len(spans) == 0 && len(errs) == 0 {
		return TraceDetail{}, &Error{Kind: KindNotFound, Code: "not_found", Message: "trace not found; it may be outside the retention period or belong to another project"}
	}
	return TraceDetail{TraceID: traceID, Spans: spans, Errors: errs}, nil
}

// Metrics is what the metrics page charts. Every series has one value per
// bucket.
type Metrics struct {
	Start    time.Time
	BucketMs int64
	Buckets  int
	// RequestRate is requests per minute, ErrorRate the percentage of
	// failed requests, per service.
	RequestRate []FloatSeries
	ErrorRate   []FloatSeries
	// Latency is the p95 in milliseconds per service, or p50, p95 and p99
	// when the scope names exactly one service.
	Latency []FloatSeries
	// CPU is percent of one core; Memory is megabytes.
	CPU    []FloatSeries
	Memory []FloatSeries
	Custom []CustomMetric
}

type FloatSeries struct {
	Name   string
	Values []float64
}

type CustomMetric struct {
	Name, Unit string
	Series     []FloatSeries
}

// Metrics derived from conventions: OpenTelemetry semantic conventions and
// the Go runtime instrumentation. The first one with data wins.
var (
	cpuUtilization = []string{"process.cpu.utilization"}                                                                        // ratio, 0..1 per core
	cpuTime        = []string{"process.cpu.time"}                                                                               // seconds, cumulative
	memoryMetrics  = []string{"process.memory.usage", "go.memory.used", "process.runtime.go.mem.heap_alloc", "jvm.memory.used"} // bytes
)

// isRuntimeMetric reports whether a metric belongs to the CPU and memory
// charts or is runtime noise, rather than a custom metric.
func isRuntimeMetric(name string) bool {
	return slices.Contains(cpuUtilization, name) || slices.Contains(cpuTime, name) || slices.Contains(memoryMetrics, name) ||
		strings.HasPrefix(name, "go.") || strings.HasPrefix(name, "process.runtime.") || strings.HasPrefix(name, "runtime.") ||
		strings.HasPrefix(name, "jvm.") || strings.HasPrefix(name, "process.") || strings.HasPrefix(name, "system.")
}

func round(v float64, digits int) float64 {
	p := math.Pow(10, float64(digits))
	return math.Round(v*p) / p
}

// serviceNames maps service IDs of the project to names, keeping the order
// of the control plane.
func (s *Service) serviceNames(ctx context.Context, a Actor, orgID, projectID control.ID, only []string) ([]control.Service, error) {
	svcs, err := s.ctl(a).Services().ListByProject(ctx, orgID, projectID)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(svcs, func(svc control.Service) bool { return len(only) > 0 && !slices.Contains(only, svc.ID) }), nil
}

// Metrics builds the metrics page for the range and scope.
func (s *Service) Metrics(ctx context.Context, a Actor, orgID, projectID control.ID, r TimeRange, sc Scope) (Metrics, error) {
	if _, _, err := s.telemetryQuery(ctx, a, orgID, projectID); err != nil {
		return Metrics{}, err
	}
	b := bucketing(r, 60)
	m := Metrics{Start: b.Start, BucketMs: b.Width.Milliseconds(), Buckets: b.Count}
	svcs, err := s.serviceNames(ctx, a, orgID, projectID, sc.ServiceIDs)
	if err != nil {
		return m, err
	}

	stats, err := s.sig(a).SpanStats(ctx, telemetry.SpanQuery{
		OrgID: orgID, ProjectID: projectID, From: r.From, To: r.To, ServiceIDs: sc.ServiceIDs, Environments: sc.Environments, EntryOnly: true,
	}, b, telemetry.GroupService)
	if err != nil {
		return m, err
	}
	minutes := b.Width.Minutes()
	for _, svc := range svcs {
		st := stats[svc.ID]
		if st == nil {
			continue
		}
		rate, errRate, p95 := make([]float64, b.Count), make([]float64, b.Count), make([]float64, b.Count)
		for i, bk := range st {
			rate[i] = round(float64(bk.Count)/minutes, 2)
			if bk.Count > 0 {
				errRate[i] = round(float64(bk.Errors)/float64(bk.Count)*100, 2)
			}
			p95[i] = round(bk.P95, 1)
		}
		m.RequestRate = append(m.RequestRate, FloatSeries{Name: svc.Name, Values: rate})
		m.ErrorRate = append(m.ErrorRate, FloatSeries{Name: svc.Name, Values: errRate})
		m.Latency = append(m.Latency, FloatSeries{Name: svc.Name, Values: p95})
	}
	if len(sc.ServiceIDs) == 1 && len(svcs) == 1 && stats[svcs[0].ID] != nil {
		st := stats[svcs[0].ID]
		m.Latency = nil
		for _, p := range []struct {
			name string
			get  func(telemetry.SpanBucket) float64
		}{{"p50", func(b telemetry.SpanBucket) float64 { return b.P50 }}, {"p95", func(b telemetry.SpanBucket) float64 { return b.P95 }}, {"p99", func(b telemetry.SpanBucket) float64 { return b.P99 }}} {
			v := make([]float64, b.Count)
			for i, bk := range st {
				v[i] = round(p.get(bk), 1)
			}
			m.Latency = append(m.Latency, FloatSeries{Name: p.name, Values: v})
		}
	}

	mq := telemetry.MetricQuery{OrgID: orgID, ProjectID: projectID, From: r.From, To: r.To, ServiceIDs: sc.ServiceIDs, Environments: sc.Environments}
	names, err := s.sig(a).MetricNames(ctx, mq)
	if err != nil {
		return m, err
	}
	have := func(candidates []string) (telemetry.MetricInfo, bool) {
		for _, c := range candidates {
			if i := slices.IndexFunc(names, func(n telemetry.MetricInfo) bool { return n.Name == c }); i >= 0 {
				return names[i], true
			}
		}
		return telemetry.MetricInfo{}, false
	}
	series := func(name string, value func(telemetry.MetricBucket) float64) (map[string][]float64, error) {
		q := mq
		q.Names = []string{name}
		raw, err := s.sig(a).MetricSeries(ctx, q, b, telemetry.GroupService)
		if err != nil {
			return nil, err
		}
		out := map[string][]float64{}
		for svcID, buckets := range raw {
			v := make([]float64, b.Count)
			for i, bk := range buckets {
				v[i] = value(bk)
			}
			out[svcID] = v
		}
		return out, nil
	}
	perService := func(vals map[string][]float64) []FloatSeries {
		var out []FloatSeries
		for _, svc := range svcs {
			if v, ok := vals[svc.ID]; ok {
				out = append(out, FloatSeries{Name: svc.Name, Values: v})
			}
		}
		return out
	}
	gaugeAvg := func(bk telemetry.MetricBucket) float64 {
		if bk.Instants == 0 {
			return 0
		}
		return bk.Total / float64(bk.Instants)
	}

	if info, ok := have(cpuUtilization); ok {
		v, err := series(info.Name, func(bk telemetry.MetricBucket) float64 { return round(gaugeAvg(bk)*100, 1) })
		if err != nil {
			return m, err
		}
		m.CPU = perService(v)
	} else if info, ok := have(cpuTime); ok {
		secs := b.Width.Seconds()
		v, err := series(info.Name, func(bk telemetry.MetricBucket) float64 { return round(bk.Total/secs*100, 1) })
		if err != nil {
			return m, err
		}
		m.CPU = perService(v)
	}
	if info, ok := have(memoryMetrics); ok {
		v, err := series(info.Name, func(bk telemetry.MetricBucket) float64 { return round(gaugeAvg(bk)/(1<<20), 1) })
		if err != nil {
			return m, err
		}
		m.Memory = perService(v)
	}

	for _, info := range names {
		if isRuntimeMetric(info.Name) || len(m.Custom) == maxCustomMetrics {
			continue
		}
		var value func(telemetry.MetricBucket) float64
		switch info.Kind {
		case telemetry.MetricSum:
			value = func(bk telemetry.MetricBucket) float64 { return round(bk.Total, 3) }
		case telemetry.MetricHistogram:
			value = func(bk telemetry.MetricBucket) float64 {
				if bk.Count == 0 {
					return 0
				}
				return round(bk.Total/float64(bk.Count), 3)
			}
		default:
			value = func(bk telemetry.MetricBucket) float64 { return round(gaugeAvg(bk), 3) }
		}
		v, err := series(info.Name, value)
		if err != nil {
			return m, err
		}
		unit := info.Unit
		if unit == "" || unit == "1" {
			unit = "count"
		}
		if info.Kind == telemetry.MetricHistogram {
			unit += " (mean)"
		}
		m.Custom = append(m.Custom, CustomMetric{Name: info.Name, Unit: unit, Series: perService(v)})
	}
	return m, nil
}

// requestTotals fills the request figures of t from entry spans.
func (s *Service) requestTotals(ctx context.Context, a Actor, q telemetry.Query, t *OverviewTotals) error {
	sq := telemetry.SpanQuery{OrgID: q.OrgID, ProjectID: q.ProjectID, From: q.From, To: q.To, ServiceIDs: q.ServiceIDs, Environments: q.Environments, EntryOnly: true}
	whole := telemetry.Bucketing{Start: q.From, Width: max(q.To.Sub(q.From), time.Nanosecond), Count: 1}
	stats, err := s.sig(a).SpanStats(ctx, sq, whole, telemetry.GroupNone)
	if err != nil {
		return err
	}
	if st := stats[""]; st != nil && st[0].Count > 0 {
		bk := st[0]
		t.Requests = bk.Count
		t.ErrorRate = round(float64(bk.Errors)/float64(bk.Count)*100, 2)
		t.AvgResponseMs = round(bk.DurationSum/float64(bk.Count), 1)
	}
	// A trace is counted by its root span.
	sq.EntryOnly, sq.RootOnly = false, true
	t.Traces, err = s.sig(a).CountSpans(ctx, sq)
	return err
}

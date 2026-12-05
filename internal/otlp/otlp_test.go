package otlp

import (
	"testing"
	"time"

	collmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"

	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/processor/memory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

var key = control.KeyScope{OrgID: "o", ProjectID: "p", ServiceID: "s", EnvironmentID: "e", Project: "booking", Service: "api", Environment: "production"}

func receiver(now *time.Time) (*Receiver, *memory.Store) {
	store := memory.New()
	return NewReceiver(store, Options{
		MaxItemsPerRequest: 100, MaxAttributes: 3, MaxAttributeKeyLength: 20, MaxClockSkew: time.Hour,
		ProcessingTimeout: time.Second, Now: func() time.Time { return *now },
	}), store
}

func ns(t time.Time) uint64 { return uint64(t.UnixNano()) }

func sumMetric(name string, monotonic bool, temporality metricspb.AggregationTemporality, start, at time.Time, v int64) *metricspb.Metric {
	return &metricspb.Metric{Name: name, Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
		IsMonotonic: monotonic, AggregationTemporality: temporality,
		DataPoints: []*metricspb.NumberDataPoint{{StartTimeUnixNano: ns(start), TimeUnixNano: ns(at), Value: &metricspb.NumberDataPoint_AsInt{AsInt: v}}},
	}}}
}

func export(t *testing.T, r *Receiver, metrics ...*metricspb.Metric) *collmetrics.ExportMetricsServiceResponse {
	t.Helper()
	res, err := r.ExportMetrics(auth.NewContext(t.Context(), key), &collmetrics.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: metrics}}}},
	})
	if err != nil {
		t.Fatalf("ExportMetrics: %v", err)
	}
	return res
}

func TestCumulativeSumsBecomeDeltas(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	r, store := receiver(&now)
	cum := metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE
	procStart := now.Add(-time.Minute) // a process that just started

	export(t, r, sumMetric("requests", true, cum, procStart, now, 10))
	now = now.Add(time.Minute)
	export(t, r, sumMetric("requests", true, cum, procStart, now, 25))
	now = now.Add(time.Minute)
	// The process restarted: a new start time and a smaller value.
	export(t, r, sumMetric("requests", true, cum, now.Add(-10*time.Second), now, 4))

	var got []float64
	for _, p := range store.Metrics() {
		if p.Kind != telemetry.MetricSum {
			t.Errorf("kind = %s", p.Kind)
		}
		got = append(got, p.Value)
	}
	if len(got) != 3 || got[0] != 10 || got[1] != 15 || got[2] != 4 {
		t.Errorf("deltas = %v, want [10 15 4]", got)
	}

	// A series that started long ago only sets the baseline at first: its
	// value covers history the server never saw.
	old := now.Add(-48 * time.Hour)
	export(t, r, sumMetric("bytes", true, cum, old, now, 1_000_000))
	now = now.Add(time.Minute)
	export(t, r, sumMetric("bytes", true, cum, old, now, 1_000_500))
	var bytes []float64
	for _, p := range store.Metrics() {
		if p.Name == "bytes" {
			bytes = append(bytes, p.Value)
		}
	}
	if len(bytes) != 1 || bytes[0] != 500 {
		t.Errorf("long-running series = %v, want [500]", bytes)
	}
}

func TestMetricKinds(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	r, store := receiver(&now)
	cum := metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE
	attrs := []*commonpb.KeyValue{
		{Key: "b", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 2}}},
		{Key: "a", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: []*commonpb.AnyValue{
			{Value: &commonpb.AnyValue_StringValue{StringValue: "x"}}, {Value: &commonpb.AnyValue_BoolValue{BoolValue: true}},
		}}}}},
		{Key: "a-key-that-is-far-too-long", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "dropped"}}},
	}
	upDown := sumMetric("memory.in_use", false, cum, now.Add(-48*time.Hour), now, 512)
	upDown.GetSum().DataPoints[0].Attributes = attrs
	hist := &metricspb.Metric{Name: "db.duration", Unit: "ms", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
		AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
		DataPoints:             []*metricspb.HistogramDataPoint{{TimeUnixNano: ns(now), Count: 4, Sum: ptr(100.0)}},
	}}}
	noValue := &metricspb.Metric{Name: "skipped", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{
		{TimeUnixNano: ns(now), Flags: uint32(metricspb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK)},
	}}}}
	future := &metricspb.Metric{Name: "future", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{
		{TimeUnixNano: ns(now.Add(2 * time.Hour)), Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: 1}},
	}}}}

	res := export(t, r, upDown, hist, noValue, future)
	if res.GetPartialSuccess().GetRejectedDataPoints() != 1 {
		t.Errorf("partial success = %+v, want the future point rejected", res.GetPartialSuccess())
	}
	points := store.Metrics()
	if len(points) != 2 {
		t.Fatalf("points = %+v", points)
	}
	mem, h := points[0], points[1]
	// An up-down counter is a current value, kept as is even from an old process.
	if mem.Kind != telemetry.MetricGauge || mem.Value != 512 {
		t.Errorf("up-down counter = %+v", mem)
	}
	if len(mem.Attributes) != 2 || mem.Attributes[0].Key != "a" || mem.Attributes[0].Value != `["x",true]` || mem.Attributes[1].Value != int64(2) {
		t.Errorf("attributes = %+v (want sorted, arrays as JSON, long keys dropped)", mem.Attributes)
	}
	if h.Kind != telemetry.MetricHistogram || h.Value != 100 || h.Count != 4 || h.Unit != "ms" {
		t.Errorf("histogram = %+v", h)
	}
	if mem.ServiceID != "s" || mem.Service != "api" || mem.Environment != "production" {
		t.Errorf("tenant = %+v", mem)
	}
}

func TestTooManyItems(t *testing.T) {
	now := time.Now()
	r, _ := receiver(&now)
	var ms []*metricspb.Metric
	for range 101 {
		ms = append(ms, sumMetric("x", true, metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA, now, now, 1))
	}
	_, err := r.ExportMetrics(auth.NewContext(t.Context(), key), &collmetrics.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: ms}}}},
	})
	if err == nil {
		t.Error("an export over the item limit was accepted")
	}
}

func TestDeltasForgetStaleSeries(t *testing.T) {
	d := NewDeltas(4)
	now := time.Now()
	for i := range 10 {
		d.Next(string(rune('a'+i)), now, now, 1, 0, now)
	}
	if len(d.last) > 4 {
		t.Errorf("tracking %d series, limit 4", len(d.last))
	}
}

func ptr[T any](v T) *T { return &v }

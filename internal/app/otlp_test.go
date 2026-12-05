package app

import (
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	collmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	controlmemory "github.com/ObserveFlow/observeflow-server/internal/storage/control/memory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/factory"
)

var (
	otlpTraceID = bytes.Repeat([]byte{0xab}, 16)
	otlpRootID  = bytes.Repeat([]byte{0x01}, 8)
	otlpChildID = bytes.Repeat([]byte{0x02}, 8)
)

func str(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

func traceRequest() *colltrace.ExportTraceServiceRequest {
	start := uint64(time.Now().Add(-time.Second).UnixNano())
	return &colltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{str("service.name", "pretender"), str("service.version", "2.1.0"), str("host.name", "web-3")}},
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{
			{TraceId: otlpTraceID, SpanId: otlpRootID, Name: "POST /bookings", Kind: tracepb.Span_SPAN_KIND_SERVER,
				StartTimeUnixNano: start, EndTimeUnixNano: start + uint64(120*time.Millisecond),
				Attributes: []*commonpb.KeyValue{str("http.route", "/bookings"), str("http.request.header.authorization", "Bearer secret")}},
			{TraceId: otlpTraceID, SpanId: otlpChildID, ParentSpanId: otlpRootID, Name: "INSERT bookings", Kind: tracepb.Span_SPAN_KIND_CLIENT,
				StartTimeUnixNano: start + uint64(10*time.Millisecond), EndTimeUnixNano: start + uint64(90*time.Millisecond),
				Status: &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "deadlock"}},
			{TraceId: make([]byte, 16), SpanId: otlpChildID, Name: "invalid trace id", StartTimeUnixNano: start, EndTimeUnixNano: start + 1},
		}}},
	}}}
}

func metricsRequest() *collmetrics.ExportMetricsServiceRequest {
	now := uint64(time.Now().UnixNano())
	return &collmetrics.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{
			{Name: "process.memory.usage", Unit: "By", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{
				{TimeUnixNano: now, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 64 << 20}},
			}}}},
			{Name: "orders.created", Unit: "1", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
				IsMonotonic: true, AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
				DataPoints: []*metricspb.NumberDataPoint{{TimeUnixNano: now, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 7}}},
			}}},
		}}},
	}}}
}

func otlpConn(t *testing.T, r *running) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(strings.TrimPrefix(r.baseURL, "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func otlpApp(t *testing.T) (*running, *testBackend, string, control.APIKey, string) {
	t.Helper()
	cfg, configKey := testConfig(t)
	store := controlmemory.New()
	apiKey, key := controlKey(t, store)
	b := newTestBackend()
	a, err := build(cfg, testLogger(t), &factory.Stores{Telemetry: b, Control: store}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	return serve(t, a), b, apiKey, key, configKey
}

func TestOTLPOverGRPC(t *testing.T) {
	r, b, apiKey, key, configKey := otlpApp(t)
	conn := otlpConn(t, r)
	traces := colltrace.NewTraceServiceClient(conn)

	res, err := traces.Export(withKey(t.Context(), apiKey), traceRequest())
	if err != nil {
		t.Fatalf("Export traces: %v", err)
	}
	if res.GetPartialSuccess().GetRejectedSpans() != 1 || !strings.Contains(res.GetPartialSuccess().GetErrorMessage(), "trace_id") {
		t.Errorf("partial success = %+v, want the invalid span rejected", res.GetPartialSuccess())
	}
	spans := b.Spans()
	if len(spans) != 2 {
		t.Fatalf("stored %d spans, want 2", len(spans))
	}
	root, child := spans[0], spans[1]
	if root.TraceID != hex.EncodeToString(otlpTraceID) || root.ParentSpanID != "" || !root.Entry || root.Kind != "server" ||
		root.Duration != 120*time.Millisecond || root.AppVersion != "2.1.0" || root.Hostname != "web-3" {
		t.Errorf("root span = %+v", root)
	}
	// The key decides the tenant and service, not service.name.
	if root.OrgID != key.OrgID || root.ProjectID != key.ProjectID || root.ServiceID != key.ServiceID || root.Service != "booking-api" || root.Environment != "production" {
		t.Errorf("tenant = %+v", root)
	}
	for _, a := range root.Attributes {
		if a.Key == "http.request.header.authorization" && a.Value != "[FILTERED]" {
			t.Errorf("authorization header not redacted: %v", a.Value)
		}
	}
	if child.ParentSpanID != hex.EncodeToString(otlpRootID) || child.Entry || !child.Error || child.StatusMessage != "deadlock" {
		t.Errorf("child span = %+v", child)
	}

	if _, err := collmetrics.NewMetricsServiceClient(conn).Export(withKey(t.Context(), apiKey), metricsRequest()); err != nil {
		t.Fatalf("Export metrics: %v", err)
	}
	if m := b.Metrics(); len(m) != 2 || m[0].Name != "process.memory.usage" || m[0].Value != 64<<20 || m[1].Value != 7 {
		t.Errorf("metric points = %+v", m)
	}

	// Without a key, and with a key from the configuration file.
	if _, err := traces.Export(t.Context(), traceRequest()); status.Code(err) != codes.Unauthenticated {
		t.Errorf("no key: %v", err)
	}
	if _, err := traces.Export(withKey(t.Context(), configKey), traceRequest()); status.Code(err) != codes.PermissionDenied {
		t.Errorf("config-file key: %v", err)
	}
}

func TestEventsCarryTraceContext(t *testing.T) {
	r, b, apiKey, _, _ := otlpApp(t)
	req := eventRequest("", "")
	req.Events[0].TraceId = strings.ToUpper(hex.EncodeToString(otlpTraceID))
	req.Events[0].SpanId = "not-a-span-id"
	if _, err := grpcClient(t, r.baseURL, nil).Notify(withKey(t.Context(), apiKey), req); err != nil {
		t.Fatal(err)
	}
	ev := b.All()[0]
	if ev.TraceID != hex.EncodeToString(otlpTraceID) || ev.SpanID != "" {
		t.Errorf("trace context = %q %q; want the lowercased trace ID and the malformed span ID dropped", ev.TraceID, ev.SpanID)
	}
}

func postOTLP(t *testing.T, url, contentType, encoding, apiKey string, body []byte) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	return res, data
}

func TestOTLPOverHTTP(t *testing.T) {
	r, b, apiKey, _, _ := otlpApp(t)
	pb, _ := proto.Marshal(traceRequest())

	res, data := postOTLP(t, r.baseURL+"/v1/traces", "application/x-protobuf", "", apiKey, pb)
	if res.StatusCode != 200 || res.Header.Get("Content-Type") != "application/x-protobuf" {
		t.Fatalf("protobuf export = %d %s", res.StatusCode, data)
	}
	var out colltrace.ExportTraceServiceResponse
	if err := proto.Unmarshal(data, &out); err != nil || out.GetPartialSuccess().GetRejectedSpans() != 1 {
		t.Errorf("response = %+v, %v", &out, err)
	}

	// gzip-compressed, a different trace.
	req := traceRequest()
	for _, s := range req.ResourceSpans[0].ScopeSpans[0].Spans {
		s.TraceId = bytes.Repeat([]byte{0xcd}, 16)
	}
	pb, _ = proto.Marshal(req)
	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	_, _ = zw.Write(pb)
	_ = zw.Close()
	if res, data := postOTLP(t, r.baseURL+"/v1/traces", "application/x-protobuf", "gzip", apiKey, zipped.Bytes()); res.StatusCode != 200 {
		t.Fatalf("gzip export = %d %s", res.StatusCode, data)
	}

	// OTLP JSON writes IDs as hex.
	jsonBody := `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174",
		"name":"GET /json","kind":2,"startTimeUnixNano":"` + itoa(time.Now().Add(-time.Second).UnixNano()) + `","endTimeUnixNano":"` + itoa(time.Now().UnixNano()) + `"}]}]}]}`
	if res, data := postOTLP(t, r.baseURL+"/v1/traces", "application/json", "", apiKey, []byte(jsonBody)); res.StatusCode != 200 || res.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("JSON export = %d %s", res.StatusCode, data)
	}
	found := false
	for _, s := range b.Spans() {
		if s.Name == "GET /json" {
			found = s.TraceID == "5b8efff798038103d269b633813fc60c" && s.SpanID == "eee19b7ec3c1b174" && s.Kind == "server"
		}
	}
	if !found || len(b.Spans()) != 5 {
		t.Errorf("spans after HTTP exports: %d, JSON span found with hex IDs: %v", len(b.Spans()), found)
	}

	mb, _ := proto.Marshal(metricsRequest())
	if res, data := postOTLP(t, r.baseURL+"/v1/metrics", "application/x-protobuf", "", apiKey, mb); res.StatusCode != 200 {
		t.Fatalf("metrics export = %d %s", res.StatusCode, data)
	}
	if len(b.Metrics()) != 2 {
		t.Errorf("metric points = %d", len(b.Metrics()))
	}

	for _, c := range []struct {
		name, contentType, key string
		body                   []byte
		want                   int
	}{
		{"no key", "application/x-protobuf", "", pb, 401},
		{"bad key", "application/x-protobuf", "nope", pb, 401},
		{"plain text", "text/plain", apiKey, pb, 415},
		{"garbage", "application/x-protobuf", apiKey, []byte("not protobuf at all"), 400},
	} {
		if res, data := postOTLP(t, r.baseURL+"/v1/traces", c.contentType, "", c.key, c.body); res.StatusCode != c.want {
			t.Errorf("%s: %d %s, want %d", c.name, res.StatusCode, data, c.want)
		}
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

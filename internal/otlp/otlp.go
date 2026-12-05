// Package otlp receives traces and metrics in OpenTelemetry's protocol, over
// gRPC and over HTTP (POST /v1/traces and /v1/metrics, protobuf or JSON), so
// any OpenTelemetry SDK can report to ObserveFlow. Requests carry an
// ObserveFlow API key ("Authorization: Bearer <key>"), which decides the
// project, service and environment, exactly as for events.
package otlp

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	collmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// maxAttributeValueBytes bounds a string attribute value; longer ones are cut.
const maxAttributeValueBytes = 4096

// Store keeps what the receiver accepts.
type Store interface {
	telemetry.SpanWriter
	telemetry.MetricWriter
}

type Options struct {
	// MaxItemsPerRequest bounds the spans or metric points in one export.
	MaxItemsPerRequest    int
	MaxAttributes         int
	MaxAttributeKeyLength int
	MaxClockSkew          time.Duration
	ProcessingTimeout     time.Duration
	Redactor              *event.Redactor
	// RateLimiter limits items per project; nil means no limit.
	RateLimiter *auth.RateLimiter
	Logger      *slog.Logger
	// Now returns the current time; it defaults to time.Now.
	Now func() time.Time
}

// Receiver implements the OTLP trace and metrics services.
type Receiver struct {
	colltrace.UnimplementedTraceServiceServer

	store  Store
	opts   Options
	deltas *Deltas
}

func NewReceiver(store Store, opts Options) *Receiver {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Redactor == nil {
		opts.Redactor = event.NewRedactor(nil)
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	return &Receiver{store: store, opts: opts, deltas: NewDeltas(200_000)}
}

// scope returns the authenticated key, refusing keys that cannot report
// traces or metrics.
func scope(ctx context.Context) (control.KeyScope, error) {
	key, ok := auth.FromContext(ctx)
	if !ok {
		return key, status.Error(codes.Unauthenticated, "missing credentials")
	}
	if key.Legacy || key.ProjectID == "" {
		return key, status.Error(codes.PermissionDenied,
			"API keys from the configuration file cannot send traces or metrics; rotate the key into a service in the dashboard")
	}
	return key, nil
}

func (r *Receiver) admit(key control.KeyScope, n int, what string) error {
	switch {
	case n > r.opts.MaxItemsPerRequest:
		return status.Errorf(codes.InvalidArgument, "the export has %d %s, the limit is %d", n, what, r.opts.MaxItemsPerRequest)
	case n > 0 && r.opts.RateLimiter != nil && !r.opts.RateLimiter.Allow("otlp:"+key.ProjectID, n):
		r.opts.Logger.Warn("OTLP rate limit exceeded", "project", key.Project, "service", key.Service, what, n)
		return status.Errorf(codes.ResourceExhausted, "rate limit exceeded for project %q", key.Project)
	}
	return nil
}

func (r *Receiver) write(ctx context.Context, what string, n int, fn func(context.Context) error) error {
	if n == 0 {
		return nil
	}
	wctx, cancel := context.WithTimeout(ctx, r.opts.ProcessingTimeout)
	defer cancel()
	if err := fn(wctx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.opts.Logger.Error("storing "+what+" failed", "count", n, "error", err)
		return status.Errorf(codes.Unavailable, "%s could not be stored", what)
	}
	return nil
}

// Export receives spans.
func (r *Receiver) Export(ctx context.Context, req *colltrace.ExportTraceServiceRequest) (*colltrace.ExportTraceServiceResponse, error) {
	key, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	n := 0
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			n += len(ss.GetSpans())
		}
	}
	if err := r.admit(key, n, "spans"); err != nil {
		return nil, err
	}
	spans, rejected, reason := r.convertSpans(key, req.GetResourceSpans())
	if err := r.write(ctx, "spans", len(spans), func(ctx context.Context) error { return r.store.WriteSpans(ctx, spans) }); err != nil {
		return nil, err
	}
	resp := &colltrace.ExportTraceServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &colltrace.ExportTracePartialSuccess{RejectedSpans: int64(rejected), ErrorMessage: reason}
		r.opts.Logger.Warn("spans rejected", "project", key.Project, "service", key.Service, "rejected", rejected, "accepted", len(spans), "first_reason", reason)
	}
	r.opts.Logger.Debug("spans accepted", "project", key.Project, "service", key.Service, "accepted", len(spans))
	return resp, nil
}

// MetricsService has its own Export, which a Go type cannot declare twice;
// Metrics adapts the receiver to it.
func (r *Receiver) Metrics() collmetrics.MetricsServiceServer { return metricsServer{r: r} }

type metricsServer struct {
	collmetrics.UnimplementedMetricsServiceServer
	r *Receiver
}

func (m metricsServer) Export(ctx context.Context, req *collmetrics.ExportMetricsServiceRequest) (*collmetrics.ExportMetricsServiceResponse, error) {
	return m.r.ExportMetrics(ctx, req)
}

// ExportMetrics receives metric points.
func (r *Receiver) ExportMetrics(ctx context.Context, req *collmetrics.ExportMetricsServiceRequest) (*collmetrics.ExportMetricsServiceResponse, error) {
	key, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	n := countPoints(req.GetResourceMetrics())
	if err := r.admit(key, n, "metric points"); err != nil {
		return nil, err
	}
	points, rejected, reason := r.convertMetrics(key, req.GetResourceMetrics())
	if err := r.write(ctx, "metric points", len(points), func(ctx context.Context) error { return r.store.WriteMetrics(ctx, points) }); err != nil {
		return nil, err
	}
	resp := &collmetrics.ExportMetricsServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &collmetrics.ExportMetricsPartialSuccess{RejectedDataPoints: int64(rejected), ErrorMessage: reason}
		r.opts.Logger.Warn("metric points rejected", "project", key.Project, "service", key.Service, "rejected", rejected, "accepted", len(points), "first_reason", reason)
	}
	return resp, nil
}

func countPoints(rms []*metricspb.ResourceMetrics) int {
	n := 0
	for _, rm := range rms {
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				switch {
				case m.GetGauge() != nil:
					n += len(m.GetGauge().GetDataPoints())
				case m.GetSum() != nil:
					n += len(m.GetSum().GetDataPoints())
				case m.GetHistogram() != nil:
					n += len(m.GetHistogram().GetDataPoints())
				case m.GetExponentialHistogram() != nil:
					n += len(m.GetExponentialHistogram().GetDataPoints())
				case m.GetSummary() != nil:
					n += len(m.GetSummary().GetDataPoints())
				}
			}
		}
	}
	return n
}

// resourceInfo is what the receiver reads from an OTLP resource.
type resourceInfo struct {
	version, host string
	// instance identifies the reporting process, for cumulative series.
	instance string
}

func readResource(res *resourcepb.Resource) resourceInfo {
	var ri resourceInfo
	var pid string
	for _, kv := range res.GetAttributes() {
		v := kv.GetValue().GetStringValue()
		switch kv.GetKey() {
		case "service.version":
			ri.version = v
		case "host.name":
			ri.host = v
		case "service.instance.id":
			ri.instance = v
		case "process.pid":
			pid = strconv.FormatInt(kv.GetValue().GetIntValue(), 10)
		}
	}
	if ri.instance == "" {
		ri.instance = ri.host + "/" + pid
	}
	return ri
}

var spanKinds = map[tracepb.Span_SpanKind]string{
	tracepb.Span_SPAN_KIND_SERVER: "server", tracepb.Span_SPAN_KIND_CLIENT: "client",
	tracepb.Span_SPAN_KIND_PRODUCER: "producer", tracepb.Span_SPAN_KIND_CONSUMER: "consumer",
}

func (r *Receiver) convertSpans(key control.KeyScope, rss []*tracepb.ResourceSpans) (out []telemetry.Span, rejected int, reason string) {
	now := r.opts.Now().UTC()
	reject := func(why string) {
		rejected++
		if reason == "" {
			reason = why
		}
	}
	for _, rs := range rss {
		ri := readResource(rs.GetResource())
		for _, ss := range rs.GetScopeSpans() {
			for _, ps := range ss.GetSpans() {
				traceID := event.ValidTraceID(hex.EncodeToString(ps.GetTraceId()))
				spanID := event.ValidSpanID(hex.EncodeToString(ps.GetSpanId()))
				if traceID == "" || spanID == "" {
					reject("trace_id must be 16 bytes and span_id 8 bytes, not all zero")
					continue
				}
				start := time.Unix(0, int64(ps.GetStartTimeUnixNano())).UTC()
				end := time.Unix(0, int64(ps.GetEndTimeUnixNano())).UTC()
				if ps.GetStartTimeUnixNano() == 0 || start.After(now.Add(r.opts.MaxClockSkew)) {
					reject(fmt.Sprintf("start_time_unix_nano is missing or more than %s in the future", r.opts.MaxClockSkew))
					continue
				}
				dur := max(end.Sub(start), 0)
				kind, ok := spanKinds[ps.GetKind()]
				if !ok {
					kind = "internal"
				}
				parent := event.ValidSpanID(hex.EncodeToString(ps.GetParentSpanId()))
				name := strings.TrimSpace(ps.GetName())
				if name == "" {
					name = "(unnamed)"
				}
				st := ps.GetStatus()
				out = append(out, telemetry.Span{
					OrgID: key.OrgID, ProjectID: key.ProjectID, ServiceID: key.ServiceID, EnvironmentID: key.EnvironmentID,
					Service: key.Service, Environment: key.Environment,
					TraceID: traceID, SpanID: spanID, ParentSpanID: parent, Name: truncate(name, 512), Kind: kind,
					Start: start, Duration: dur,
					Error: st.GetCode() == tracepb.Status_STATUS_CODE_ERROR, StatusMessage: truncate(st.GetMessage(), maxAttributeValueBytes),
					Entry: telemetry.IsEntry(kind, parent), Attributes: r.attributes(ps.GetAttributes()),
					AppVersion: ri.version, Hostname: ri.host, ReceivedAt: now,
				})
			}
		}
	}
	return out, rejected, reason
}

// attributes converts OTLP attributes: scalars keep their type, arrays and
// maps become JSON strings. Extra attributes, over-long keys and empty values
// are dropped; sensitive keys are redacted.
func (r *Receiver) attributes(kvs []*commonpb.KeyValue) []event.Attribute {
	var out []event.Attribute
	for _, kv := range kvs {
		if len(out) == r.opts.MaxAttributes {
			break
		}
		k := kv.GetKey()
		if k == "" || len(k) > r.opts.MaxAttributeKeyLength {
			continue
		}
		v, ok := anyValue(kv.GetValue())
		if !ok {
			continue
		}
		out = append(out, event.Attribute{Key: k, Value: v})
	}
	slices.SortFunc(out, func(a, b event.Attribute) int { return strings.Compare(a.Key, b.Key) })
	out = slices.CompactFunc(out, func(a, b event.Attribute) bool { return a.Key == b.Key })
	r.opts.Redactor.Apply(out)
	return out
}

func anyValue(v *commonpb.AnyValue) (any, bool) {
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return truncate(x.StringValue, maxAttributeValueBytes), true
	case *commonpb.AnyValue_BoolValue:
		return x.BoolValue, true
	case *commonpb.AnyValue_IntValue:
		return x.IntValue, true
	case *commonpb.AnyValue_DoubleValue:
		if math.IsNaN(x.DoubleValue) || math.IsInf(x.DoubleValue, 0) {
			return nil, false
		}
		return x.DoubleValue, true
	case *commonpb.AnyValue_BytesValue:
		return truncate(hex.EncodeToString(x.BytesValue), maxAttributeValueBytes), true
	case *commonpb.AnyValue_ArrayValue, *commonpb.AnyValue_KvlistValue:
		b, err := json.Marshal(plain(v))
		if err != nil {
			return nil, false
		}
		return truncate(string(b), maxAttributeValueBytes), true
	}
	return nil, false
}

// plain turns a nested AnyValue into ordinary Go values for JSON.
func plain(v *commonpb.AnyValue) any {
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_ArrayValue:
		out := []any{}
		for _, e := range x.ArrayValue.GetValues() {
			out = append(out, plain(e))
		}
		return out
	case *commonpb.AnyValue_KvlistValue:
		out := map[string]any{}
		for _, kv := range x.KvlistValue.GetValues() {
			out[kv.GetKey()] = plain(kv.GetValue())
		}
		return out
	default:
		s, _ := anyValue(v)
		return s
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && cut < len(s) && s[cut]&0xC0 == 0x80 { // do not split a UTF-8 sequence
		cut--
	}
	return s[:cut]
}

func (r *Receiver) convertMetrics(key control.KeyScope, rms []*metricspb.ResourceMetrics) (out []telemetry.MetricPoint, rejected int, reason string) {
	now := r.opts.Now().UTC()
	reject := func(why string) {
		rejected++
		if reason == "" {
			reason = why
		}
	}
	for _, rm := range rms {
		ri := readResource(rm.GetResource())
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				name := strings.TrimSpace(m.GetName())
				if name == "" || len(name) > 255 {
					reject("metric names must be 1 to 255 bytes")
					continue
				}
				base := telemetry.MetricPoint{
					OrgID: key.OrgID, ProjectID: key.ProjectID, ServiceID: key.ServiceID, EnvironmentID: key.EnvironmentID,
					Service: key.Service, Environment: key.Environment, Name: name, Unit: truncate(m.GetUnit(), 64), ReceivedAt: now,
				}
				add := func(kind telemetry.MetricKind, flags uint32, startNs, timeNs uint64, attrs []*commonpb.KeyValue, value float64, count uint64, cumulative bool) {
					if flags&uint32(metricspb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) != 0 {
						return
					}
					at := time.Unix(0, int64(timeNs)).UTC()
					if timeNs == 0 || at.After(now.Add(r.opts.MaxClockSkew)) {
						reject(fmt.Sprintf("time_unix_nano is missing or more than %s in the future", r.opts.MaxClockSkew))
						return
					}
					if math.IsNaN(value) || math.IsInf(value, 0) {
						reject("metric values must be finite numbers")
						return
					}
					p := base
					p.Kind, p.Time, p.Value, p.Count = kind, at, value, count
					p.Attributes = r.attributes(attrs)
					if cumulative {
						start := time.Time{}
						if startNs > 0 {
							start = time.Unix(0, int64(startNs)).UTC()
						}
						var ok bool
						if p.Value, p.Count, ok = r.deltas.Next(seriesKey(key, ri, name, p.Attributes), start, at, value, count, now); !ok {
							return
						}
					}
					out = append(out, p)
				}
				switch {
				case m.GetGauge() != nil:
					for _, dp := range m.GetGauge().GetDataPoints() {
						add(telemetry.MetricGauge, dp.GetFlags(), dp.GetStartTimeUnixNano(), dp.GetTimeUnixNano(), dp.GetAttributes(), number(dp), 0, false)
					}
				case m.GetSum() != nil:
					sum := m.GetSum()
					// A sum that can go down (an up-down counter, such as
					// memory in use) reports a current value: a gauge.
					kind, cumulative := telemetry.MetricSum, sum.GetAggregationTemporality() == metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE
					if !sum.GetIsMonotonic() {
						kind, cumulative = telemetry.MetricGauge, false
					}
					for _, dp := range sum.GetDataPoints() {
						add(kind, dp.GetFlags(), dp.GetStartTimeUnixNano(), dp.GetTimeUnixNano(), dp.GetAttributes(), number(dp), 0, cumulative)
					}
				case m.GetHistogram() != nil:
					h := m.GetHistogram()
					cumulative := h.GetAggregationTemporality() == metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE
					for _, dp := range h.GetDataPoints() {
						add(telemetry.MetricHistogram, dp.GetFlags(), dp.GetStartTimeUnixNano(), dp.GetTimeUnixNano(), dp.GetAttributes(), dp.GetSum(), dp.GetCount(), cumulative)
					}
				case m.GetExponentialHistogram() != nil:
					h := m.GetExponentialHistogram()
					cumulative := h.GetAggregationTemporality() == metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE
					for _, dp := range h.GetDataPoints() {
						add(telemetry.MetricHistogram, dp.GetFlags(), dp.GetStartTimeUnixNano(), dp.GetTimeUnixNano(), dp.GetAttributes(), dp.GetSum(), dp.GetCount(), cumulative)
					}
				case m.GetSummary() != nil:
					// Summaries are always cumulative.
					for _, dp := range m.GetSummary().GetDataPoints() {
						add(telemetry.MetricHistogram, dp.GetFlags(), dp.GetStartTimeUnixNano(), dp.GetTimeUnixNano(), dp.GetAttributes(), dp.GetSum(), dp.GetCount(), true)
					}
				default:
					reject("metric " + name + " has no data")
				}
			}
		}
	}
	return out, rejected, reason
}

func number(dp *metricspb.NumberDataPoint) float64 {
	if x, ok := dp.GetValue().(*metricspb.NumberDataPoint_AsInt); ok {
		return float64(x.AsInt)
	}
	return dp.GetAsDouble()
}

// seriesKey identifies one cumulative series of one process.
func seriesKey(key control.KeyScope, ri resourceInfo, name string, attrs []event.Attribute) string {
	var b strings.Builder
	b.WriteString(key.ProjectID + "|" + key.ServiceID + "|" + key.EnvironmentID + "|" + ri.instance + "|" + name)
	for _, a := range attrs { // already sorted by key
		fmt.Fprintf(&b, "|%s=%v", a.Key, a.Value)
	}
	return b.String()
}

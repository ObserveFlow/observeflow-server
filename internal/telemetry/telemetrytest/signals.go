package telemetrytest

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

func (f fixture) span(trace, id, parent, svc, env, name, kind string, offset, dur time.Duration, failed bool) telemetry.Span {
	return telemetry.Span{
		OrgID: f.org, ProjectID: f.project, ServiceID: "svc-" + svc, EnvironmentID: "env-" + env, Service: svc, Environment: env,
		TraceID: trace, SpanID: id, ParentSpanID: parent, Name: name, Kind: kind,
		Start: base.Add(offset), Duration: dur, Error: failed, Entry: telemetry.IsEntry(kind, parent),
		Attributes: []event.Attribute{{Key: "http.route", Value: "/bookings"}, {Key: "http.status_code", Value: int64(200)}},
		ReceivedAt: base.Add(offset),
	}
}

func hexID(n int, c byte) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = c
	}
	return string(b)
}

func runSpans(t *testing.T, s Store) {
	t.Run("traces", func(t *testing.T) {
		f := newFixture()
		ta, tb, tc := hexID(32, 'a'), hexID(32, 'b'), hexID(32, 'c')
		spans := []telemetry.Span{
			// Trace a: api -> payments, the payment call fails. 300 ms.
			f.span(ta, hexID(16, '1'), "", "api", "production", "POST /bookings", "server", 0, 300*time.Millisecond, true),
			f.span(ta, hexID(16, '2'), hexID(16, '1'), "api", "production", "POST payments", "client", 50*time.Millisecond, 200*time.Millisecond, false),
			f.span(ta, hexID(16, '3'), hexID(16, '2'), "payments", "production", "charge", "server", 60*time.Millisecond, 180*time.Millisecond, true),
			// Trace b: one fast span in staging, a minute later.
			f.span(tb, hexID(16, '4'), "", "api", "staging", "GET /health", "server", time.Minute+1234*time.Nanosecond, 5*time.Millisecond+567*time.Nanosecond, false),
			// Trace c: outside the range.
			f.span(tc, hexID(16, '5'), "", "api", "production", "GET /old", "server", -time.Hour, 5*time.Millisecond, false),
		}
		if err := s.WriteSpans(t.Context(), spans); err != nil {
			t.Fatalf("WriteSpans: %v", err)
		}
		// Writing again stores nothing twice.
		if err := s.WriteSpans(t.Context(), spans[:1]); err != nil {
			t.Fatalf("WriteSpans again: %v", err)
		}
		q := telemetry.TraceQuery{OrgID: f.org, ProjectID: f.project, From: base, To: base.Add(time.Hour)}
		got, err := s.Traces(t.Context(), q, nil, 10)
		if err != nil {
			t.Fatalf("Traces: %v", err)
		}
		if len(got) != 2 || got[0].TraceID != tb || got[1].TraceID != ta {
			t.Fatalf("Traces = %+v, want b then a", got)
		}
		if b := got[0]; b.Duration != 5*time.Millisecond+567*time.Nanosecond || !b.Start.Equal(base.Add(time.Minute+1234*time.Nanosecond)) {
			t.Errorf("trace b lost precision: start %v, duration %v", b.Start, b.Duration)
		}
		a := got[1]
		if a.RootName != "POST /bookings" || a.RootService != "api" || a.Environment != "production" || !a.Start.Equal(base) ||
			a.Duration != 300*time.Millisecond || a.SpanCount != 3 || a.ErrorCount != 2 ||
			!slices.Equal(a.Services, []string{"api", "payments"}) || !slices.Equal(a.ServiceIDs, []string{"svc-api", "svc-payments"}) {
			t.Errorf("trace a = %+v", a)
		}

		for name, c := range map[string]struct {
			q    telemetry.TraceQuery
			want []string
		}{
			"service":      {telemetry.TraceQuery{ServiceIDs: []string{"svc-payments"}}, []string{ta}},
			"environment":  {telemetry.TraceQuery{Environments: []string{"staging"}}, []string{tb}},
			"errors":       {telemetry.TraceQuery{Status: "error"}, []string{ta}},
			"ok":           {telemetry.TraceQuery{Status: "ok"}, []string{tb}},
			"min duration": {telemetry.TraceQuery{MinDuration: 100 * time.Millisecond}, []string{ta}},
			"text in name": {telemetry.TraceQuery{Text: "health"}, []string{tb}},
			"trace id":     {telemetry.TraceQuery{Text: ta}, []string{ta}},
		} {
			cq := c.q
			cq.OrgID, cq.ProjectID, cq.From, cq.To = f.org, f.project, base, base.Add(time.Hour)
			got, err := s.Traces(t.Context(), cq, nil, 10)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			var ids []string
			for _, tr := range got {
				ids = append(ids, tr.TraceID)
			}
			if !slices.Equal(ids, c.want) {
				t.Errorf("%s: traces %v, want %v", name, ids, c.want)
			}
		}

		page, err := s.Traces(t.Context(), q, &telemetry.TraceCursor{Start: got[0].Start, TraceID: got[0].TraceID}, 10)
		if err != nil {
			t.Fatalf("Traces after cursor: %v", err)
		}
		if len(page) != 1 || page[0].TraceID != ta {
			t.Errorf("after cursor = %+v", page)
		}

		all, err := s.TraceSpans(t.Context(), f.org, f.project, ta)
		if err != nil {
			t.Fatalf("TraceSpans: %v", err)
		}
		if len(all) != 3 || all[0].SpanID != hexID(16, '1') || all[2].ParentSpanID != hexID(16, '2') ||
			all[1].Duration != 200*time.Millisecond || all[0].Attributes[1].Value != int64(200) || !all[0].Entry || all[1].Entry {
			t.Errorf("TraceSpans = %+v", all)
		}
		if none, _ := s.TraceSpans(t.Context(), f.org, "another", ta); len(none) != 0 {
			t.Errorf("trace visible from another project: %+v", none)
		}
	})

	t.Run("span stats", func(t *testing.T) {
		f := newFixture()
		var spans []telemetry.Span
		for i := range 10 { // ten requests of 10..100 ms, the last two fail
			spans = append(spans, f.span(hexID(31, 'd')+string(rune('0'+i)), hexID(16, 'e'), "", "api", "production", "GET /", "server",
				time.Duration(i)*time.Second, time.Duration(i+1)*10*time.Millisecond, i >= 8))
		}
		spans = append(spans,
			f.span(hexID(32, 'f'), hexID(16, 'f'), hexID(16, 'e'), "api", "production", "SELECT", "client", time.Second, time.Second, false),
			f.span(hexID(32, 'f'), hexID(16, '9'), "", "web", "production", "GET /page", "server", 2*time.Minute, 50*time.Millisecond, false),
		)
		if err := s.WriteSpans(t.Context(), spans); err != nil {
			t.Fatalf("WriteSpans: %v", err)
		}
		q := telemetry.SpanQuery{OrgID: f.org, ProjectID: f.project, EntryOnly: true}
		b := telemetry.Bucketing{Start: base, Width: time.Minute, Count: 3}
		got, err := s.SpanStats(t.Context(), q, b, telemetry.GroupService)
		if err != nil {
			t.Fatalf("SpanStats: %v", err)
		}
		api := got["svc-api"]
		if len(api) != 3 || api[0].Count != 10 || api[0].Errors != 2 || math.Abs(api[0].DurationSum-550) > 1e-6 || api[1].Count != 0 {
			t.Fatalf("api buckets = %+v", api)
		}
		// Approximate percentiles may land between neighbouring values.
		if p := api[0]; p.P50 < 40 || p.P50 > 60 || p.P95 < 90 || p.P95 > 100 || p.P99 < 90 || p.P99 > 100 {
			t.Errorf("api percentiles = %v %v %v", p.P50, p.P95, p.P99)
		}
		if web := got["svc-web"]; web == nil || web[2].Count != 1 {
			t.Errorf("web buckets = %+v", web)
		}
		n, err := s.CountSpans(t.Context(), telemetry.SpanQuery{OrgID: f.org, ProjectID: f.project})
		if err != nil || n != 12 {
			t.Errorf("CountSpans = %d, %v; want 12", n, err)
		}
		n, _ = s.CountSpans(t.Context(), q)
		if n != 11 {
			t.Errorf("CountSpans of entries = %d, want 11", n)
		}
		n, _ = s.CountSpans(t.Context(), telemetry.SpanQuery{OrgID: f.org, ProjectID: f.project, RootOnly: true})
		if n != 11 {
			t.Errorf("CountSpans of roots = %d, want 11", n)
		}
	})
}

func runMetrics(t *testing.T, s Store) {
	t.Run("metrics", func(t *testing.T) {
		f := newFixture()
		pt := func(svc, name string, kind telemetry.MetricKind, offset time.Duration, v float64, count uint64, attr string) telemetry.MetricPoint {
			return telemetry.MetricPoint{
				OrgID: f.org, ProjectID: f.project, ServiceID: "svc-" + svc, Service: svc, Environment: "production",
				Name: name, Unit: "By", Kind: kind, Time: base.Add(offset), Value: v, Count: count,
				Attributes: []event.Attribute{{Key: "type", Value: attr}}, ReceivedAt: base,
			}
		}
		points := []telemetry.MetricPoint{
			// Memory in two parts at each instant: 100+50 then 200+50.
			pt("api", "go.memory.used", telemetry.MetricGauge, 0, 100, 0, "heap"),
			pt("api", "go.memory.used", telemetry.MetricGauge, 0, 50, 0, "stack"),
			pt("api", "go.memory.used", telemetry.MetricGauge, 30*time.Second, 200, 0, "heap"),
			pt("api", "go.memory.used", telemetry.MetricGauge, 30*time.Second, 50, 0, "stack"),
			pt("api", "orders.created", telemetry.MetricSum, 10*time.Second, 3, 0, "x"),
			pt("api", "orders.created", telemetry.MetricSum, 70*time.Second, 4, 0, "x"),
			pt("web", "orders.created", telemetry.MetricSum, 20*time.Second, 5, 0, "x"),
			pt("api", "db.duration", telemetry.MetricHistogram, 5*time.Second, 90, 3, "x"),
		}
		if err := s.WriteMetrics(t.Context(), points); err != nil {
			t.Fatalf("WriteMetrics: %v", err)
		}
		q := telemetry.MetricQuery{OrgID: f.org, ProjectID: f.project}
		names, err := s.MetricNames(t.Context(), q)
		if err != nil {
			t.Fatalf("MetricNames: %v", err)
		}
		if len(names) != 3 || names[0].Name != "db.duration" || names[0].Kind != telemetry.MetricHistogram || names[1].Name != "go.memory.used" || names[1].Unit != "By" {
			t.Errorf("MetricNames = %+v", names)
		}
		b := telemetry.Bucketing{Start: base, Width: time.Minute, Count: 2}
		q.Names = []string{"go.memory.used"}
		mem, err := s.MetricSeries(t.Context(), q, b, telemetry.GroupService)
		if err != nil {
			t.Fatalf("MetricSeries: %v", err)
		}
		if m := mem["svc-api"]; len(m) != 2 || m[0].Total != 400 || m[0].Instants != 2 || m[1].Instants != 0 {
			t.Errorf("memory = %+v (want total 400 over 2 instants: an average of 200)", mem)
		}
		q.Names = []string{"orders.created"}
		orders, err := s.MetricSeries(t.Context(), q, b, telemetry.GroupNone)
		if err != nil {
			t.Fatalf("MetricSeries: %v", err)
		}
		if o := orders[""]; o[0].Total != 8 || o[1].Total != 4 {
			t.Errorf("orders = %+v", o)
		}
		q.Names = []string{"db.duration"}
		h, _ := s.MetricSeries(t.Context(), q, b, telemetry.GroupNone)
		if hb := h[""]; hb[0].Total != 90 || hb[0].Count != 3 {
			t.Errorf("histogram = %+v", hb)
		}
		n, err := s.CountMetrics(t.Context(), telemetry.MetricQuery{OrgID: f.org, ProjectID: f.project, ServiceIDs: []string{"svc-web"}})
		if err != nil || n != 1 {
			t.Errorf("CountMetrics = %d, %v", n, err)
		}
	})
}

package manage

import (
	"context"
	"fmt"
	"testing"
	"time"
	"uuid"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	telemetrymemory "github.com/ObserveFlow/observeflow-server/internal/processor/memory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

func TestSilenceAlerts(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	events := telemetrymemory.New()
	s := New(Options{Telemetry: events, Now: func() time.Time { return now }})
	rule := control.AlertRule{ID: "r1", OrgID: "o1", ProjectID: "p1", Name: "Quiet", Type: control.AlertAvailability, Threshold: 10, Severity: control.AlertWarning, Enabled: true}
	report := func(minutesAgo int) {
		e := event.Event{EventID: uuid.NewV7().String(), Project: "p", OrgID: "o1", ProjectID: "p1", ServiceID: "s1",
			Source: event.Source{Service: "api", Environment: "production"}, Severity: event.SeverityInfo, Message: "tick",
			Timestamp: now.Add(-time.Duration(minutesAgo) * time.Minute)}
		if err := events.Process(context.Background(), []event.Event{e}); err != nil {
			t.Fatal(err)
		}
	}
	// Reports every minute from 120 to 90 minutes ago, a 30-minute gap,
	// a burst 59 to 40 minutes ago, and then silence until now.
	for m := 120; m >= 90; m-- {
		report(m)
	}
	for m := 59; m >= 40; m-- {
		report(m)
	}
	got, err := s.silenceAlerts(context.Background(), Actor{}, rule, TimeRange{From: now.Add(-3 * time.Hour), To: now}, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d alerts, want 2: %+v", len(got), got)
	}
	gap, open := got[0], got[1]
	if gap.Firing || !gap.TriggeredAt.Equal(now.Add(-79*time.Minute)) || !gap.ResolvedAt.Equal(now.Add(-59*time.Minute)) || gap.Value != "no data for 30 min" {
		t.Errorf("closed gap = %+v", gap)
	}
	if !open.Firing || !open.TriggeredAt.Equal(now.Add(-29*time.Minute)) || !open.ResolvedAt.IsZero() {
		t.Errorf("open gap = %+v", open)
	}

	// A range after the closed gap only sees the open one.
	got, err = s.silenceAlerts(context.Background(), Actor{}, rule, TimeRange{From: now.Add(-50 * time.Minute), To: now}, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !got[0].Firing {
		t.Errorf("recent range = %+v", got)
	}

	// A scope that never reported has nothing to compare with.
	rule.ServiceID = "other"
	if got, _ := s.silenceAlerts(context.Background(), Actor{}, rule, TimeRange{From: now.Add(-3 * time.Hour), To: now}, now); len(got) != 0 {
		t.Errorf("silent scope = %+v", got)
	}
}

func TestBucketing(t *testing.T) {
	to := time.Date(2026, 5, 1, 12, 7, 0, 0, time.UTC)
	b := bucketing(TimeRange{From: to.Add(-24 * time.Hour), To: to}, 60)
	if b.Width != 30*time.Minute || b.Start.Minute() != 0 || b.Start.After(to.Add(-24*time.Hour)) || b.Start.Add(time.Duration(b.Count)*b.Width).Before(to) {
		t.Errorf("24h bucketing = %+v", b)
	}
	if w := BucketWidth(TimeRange{From: to.Add(-15 * time.Minute), To: to}, 60); w != 30*time.Second {
		t.Errorf("15m width = %s", w)
	}
}

func TestRequestAlerts(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	store := telemetrymemory.New()
	s := New(Options{Signals: store, Now: func() time.Time { return now }})
	var spans []telemetry.Span
	add := func(minutesAgo int, failed bool) {
		i := len(spans) + 1
		spans = append(spans, telemetry.Span{OrgID: "o1", ProjectID: "p1", ServiceID: "s1", Service: "api", Environment: "production",
			TraceID: fmt.Sprintf("%032x", i), SpanID: fmt.Sprintf("%016x", i), Name: "GET /", Kind: "server", Entry: true,
			Start: now.Add(-time.Duration(minutesAgo) * time.Minute), Duration: 10 * time.Millisecond, Error: failed})
	}
	// 10-minute windows: [-30,-20) healthy, [-20,-10) half failing, [-10,0) healthy.
	for m := 29; m > 20; m-- {
		add(m, false)
	}
	for m := 19; m > 10; m-- {
		add(m, m%2 == 0)
	}
	for m := 9; m > 0; m-- {
		add(m, false)
	}
	if err := store.WriteSpans(context.Background(), spans); err != nil {
		t.Fatal(err)
	}
	rule := control.AlertRule{ID: "r", OrgID: "o1", ProjectID: "p1", Name: "Errors", Type: control.AlertErrorRate, Threshold: 10, WindowMinutes: 10, Severity: control.AlertCritical, Enabled: true}
	got, err := s.requestAlerts(context.Background(), Actor{}, rule, TimeRange{From: now.Add(-time.Hour), To: now}, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("alerts = %+v", got)
	}
	a := got[0]
	if a.Firing || !a.TriggeredAt.Equal(now.Add(-10*time.Minute)) || !a.ResolvedAt.Equal(now) || a.Value != "44.4% errors" {
		t.Errorf("alert = %+v", a)
	}
	rule.Threshold = 50
	if got, _ := s.requestAlerts(context.Background(), Actor{}, rule, TimeRange{From: now.Add(-time.Hour), To: now}, now); len(got) != 0 {
		t.Errorf("alerts above a higher threshold = %+v", got)
	}
}

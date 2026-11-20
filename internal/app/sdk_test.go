package app

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	observeflow "github.com/ObserveFlow/observeflow-go"

	"github.com/ObserveFlow/observeflow-server/internal/event"
)

// TestSDKEndToEnd sends events through the observeflow-go SDK's package-level
// API to the real service. It is the only test that calls observeflow.Configure,
// which sets up process-wide state.
func TestSDKEndToEnd(t *testing.T) {
	cfg, apiKey := testConfig(t)
	b := newTestBackend()
	r := start(t, cfg, b)

	observeflow.Configure(observeflow.Configuration{
		APIKey:       apiKey,
		Endpoint:     r.baseURL,
		Service:      "booking-api",
		Environment:  "staging",
		AppVersion:   "1.4.2",
		Synchronous:  true,
		PanicHandler: func() {},
	})

	inner := errors.New("connection refused")
	if err := observeflow.Notify(fmt.Errorf("create booking: %w", inner), observeflow.Fields{"booking_id": 42, "db_password": "hunter2"}); err != nil {
		t.Fatalf("Notify: %v", err)
	}
	if err := observeflow.Info("booking request received"); err != nil {
		t.Fatalf("Info: %v", err)
	}
	func() {
		defer func() { _ = recover() }()
		defer observeflow.AutoNotify()
		panic("worker crashed")
	}()
	// Fields over the service's limits are trimmed by the SDK instead of
	// getting the whole event rejected.
	tooMany := observeflow.Fields{"": "empty key", strings.Repeat("k", 200): "long key"}
	for i := range 150 {
		tooMany[fmt.Sprintf("field_%03d", i)] = i
	}
	if err := observeflow.Error(errors.New("too many fields"), tooMany); err != nil {
		t.Fatalf("Error with too many fields: %v", err)
	}

	events := b.Events()
	if len(events) != 4 {
		t.Fatalf("stored %d events, want 4", len(events))
	}
	notified, info, crashed, trimmed := events[0], events[1], events[2], events[3]
	if trimmed.Message != "too many fields" || len(trimmed.Attributes) != 100 {
		t.Errorf("trimmed event has message %q and %d attributes, want 100", trimmed.Message, len(trimmed.Attributes))
	}

	if notified.Project != "booking" || notified.Source.Service != "booking-api" || notified.Source.Environment != "staging" ||
		notified.Source.SDKName != "observeflow-go" || notified.Source.AppVersion != "1.4.2" {
		t.Errorf("source = %+v, project %q", notified.Source, notified.Project)
	}
	if notified.Severity != event.SeverityWarning || notified.ErrorType != "*fmt.wrapError" ||
		notified.Message != "create booking: connection refused" || len(notified.Causes) != 1 || len(notified.Stack) == 0 {
		t.Errorf("notified event = %+v", notified)
	}
	for _, a := range notified.Attributes {
		if a.Key == "db_password" && a.Value != event.Filtered {
			t.Errorf("db_password reached the service: %v", a.Value)
		}
		if a.Key == "booking_id" && a.Value != int64(42) {
			t.Errorf("booking_id = %#v", a.Value)
		}
	}
	if info.Severity != event.SeverityInfo || info.Message != "booking request received" || len(info.Stack) != 0 {
		t.Errorf("info event = %+v", info)
	}
	if crashed.Severity != event.SeverityError || !crashed.Unhandled || crashed.ErrorType != "panic" || crashed.Message != "worker crashed" {
		t.Errorf("AutoNotify event = %+v", crashed)
	}
	if got := observeflow.Stats(); got.Sent != 4 || got.Failed != 0 || got.Dropped != 0 || got.Rejected != 0 {
		t.Errorf("SDK stats = %+v", got)
	}
}

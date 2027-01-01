package manage

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	telemetrymemory "github.com/ObserveFlow/observeflow-server/internal/processor/memory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control/memory"
)

// alertEnv is a project with a crash rule notifying a webhook and an email
// address, telemetry, and a clock the test moves.
type alertEnv struct {
	svc     *Service
	store   control.Store
	events  *telemetrymemory.Store
	clk     *clock
	mail    *outbox
	rule    control.AlertRule
	project control.Project
	hookURL string

	mu    sync.Mutex
	hooks []map[string]any
	fail  atomic.Bool
}

func newAlertEnv(t *testing.T) *alertEnv {
	t.Helper()
	ctx := t.Context()
	e := &alertEnv{store: memory.New(), events: telemetrymemory.New(), clk: &clock{t: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)}, mail: &outbox{delivers: true}}
	hook := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if e.fail.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		var body map[string]any
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &body)
		e.mu.Lock()
		e.hooks = append(e.hooks, body)
		e.mu.Unlock()
	}))
	t.Cleanup(hook.Close)
	e.hookURL = hook.URL

	org := control.Organization{ID: control.NewID(), Name: "Acme", Slug: "acme"}
	e.project = control.Project{ID: control.NewID(), OrgID: org.ID, Name: "Booking", Slug: "booking"}
	svc := control.Service{ID: control.NewID(), OrgID: org.ID, ProjectID: e.project.ID, Name: "booking-api"}
	env := control.Environment{ID: control.NewID(), OrgID: org.ID, ProjectID: e.project.ID, ServiceID: svc.ID, Name: "production"}
	webhook := control.Destination{ID: control.NewID(), OrgID: org.ID, Type: control.DestinationWebhook, Name: "Ops hook", Target: hook.URL}
	email := control.Destination{ID: control.NewID(), OrgID: org.ID, Type: control.DestinationEmail, Name: "On call", Target: "oncall@example.com"}
	e.rule = control.AlertRule{ID: control.NewID(), OrgID: org.ID, ProjectID: e.project.ID, Name: "Crashes", Type: control.AlertCriticalError,
		Threshold: 1, WindowMinutes: 10, Severity: control.AlertCritical, DestinationIDs: []control.ID{webhook.ID, email.ID}, Enabled: true}
	for _, err := range []error{
		e.store.Organizations().Create(ctx, org), e.store.Projects().Create(ctx, e.project),
		e.store.Services().Create(ctx, svc, []control.Environment{env}),
		e.store.Destinations().Create(ctx, webhook), e.store.Destinations().Create(ctx, email),
		e.store.AlertRules().Create(ctx, e.rule),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	e.svc = New(Options{Store: e.store, Telemetry: e.events, Signals: e.events, Mailer: e.mail, Now: e.clk.now,
		HTTPClient: hook.Client(), PublicURL: "https://observeflow.example.com", RecordedAlerts: true})
	return e
}

func (e *alertEnv) crash(t *testing.T, ago time.Duration) {
	t.Helper()
	ev := event.Event{EventID: uuid.NewV7().String(), Project: "booking", OrgID: e.rule.OrgID, ProjectID: e.rule.ProjectID,
		Source: event.Source{Service: "booking-api", Environment: "production"}, Timestamp: e.clk.now().Add(-ago),
		Severity: event.SeverityError, Unhandled: true, ErrorType: "runtime.Error", Message: "nil map",
		Stack: []event.Frame{{Function: "booking.Create", File: "booking.go", Line: 3, InProject: true}}}
	event.Group(&ev)
	if err := e.events.Process(context.Background(), []event.Event{ev}); err != nil {
		t.Fatal(err)
	}
}

func (e *alertEnv) evaluate(t *testing.T) {
	t.Helper()
	if err := e.svc.EvaluateAlerts(t.Context()); err != nil {
		t.Fatalf("EvaluateAlerts: %v", err)
	}
}

func (e *alertEnv) incidents(t *testing.T) []control.AlertIncident {
	t.Helper()
	now := e.clk.now()
	l, err := e.store.AlertIncidents().ListByProject(t.Context(), e.rule.OrgID, e.rule.ProjectID, now.Add(-48*time.Hour), now.Add(time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func (e *alertEnv) hookTitles() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []string
	for _, h := range e.hooks {
		out = append(out, h["title"].(string))
	}
	return out
}

func TestEvaluatorOpensNotifiesAndResolves(t *testing.T) {
	e := newAlertEnv(t)
	e.evaluate(t)
	if len(e.incidents(t)) != 0 || len(e.hookTitles()) != 0 {
		t.Fatal("an alert fired without telemetry")
	}

	e.crash(t, 2*time.Minute)
	e.evaluate(t)
	incs := e.incidents(t)
	if len(incs) != 1 || !incs[0].Open() || incs[0].Value != "unhandled crash reported" || len(incs[0].Pending) != 0 || incs[0].Attempts != 1 {
		t.Fatalf("after a crash: %+v", incs)
	}
	if titles := e.hookTitles(); len(titles) != 1 || titles[0] != "[FIRING] Crashes" {
		t.Errorf("webhook titles = %v", titles)
	}
	e.mu.Lock()
	text, sev := e.hooks[0]["text"].(string), e.hooks[0]["severity"]
	e.mu.Unlock()
	if !strings.Contains(text, "Booking") || !strings.Contains(text, "https://observeflow.example.com/o/"+e.rule.OrgID+"/p/"+e.rule.ProjectID+"/alerts") || sev != "critical" {
		t.Errorf("notification = %q (severity %v)", text, sev)
	}
	if len(e.mail.msgs) != 1 || e.mail.msgs[0].To != "oncall@example.com" || e.mail.msgs[0].Subject != "[FIRING] Crashes" {
		t.Errorf("emails = %+v", e.mail.msgs)
	}

	// Still firing: no second notification.
	e.clk.add(time.Minute)
	e.evaluate(t)
	if len(e.hookTitles()) != 1 || len(e.incidents(t)) != 1 {
		t.Errorf("a second round re-notified: %v", e.hookTitles())
	}

	// History and rule state come from the incident.
	hist, err := e.svc.alertHistory(t.Context(), Actor{}, e.rule.OrgID, e.rule.ProjectID, TimeRange{From: e.clk.now().Add(-time.Hour), To: e.clk.now()})
	if err != nil || len(hist) != 1 || !hist[0].Firing || hist[0].ID != incs[0].ID {
		t.Errorf("history = %+v, %v", hist, err)
	}

	// Quiet for longer than the rule's window: resolved, and everyone hears.
	e.clk.add(15 * time.Minute)
	e.evaluate(t)
	incs = e.incidents(t)
	if len(incs) != 1 || incs[0].Open() || !incs[0].ResolvedAt.Equal(e.clk.now()) {
		t.Fatalf("after the window: %+v", incs)
	}
	if titles := e.hookTitles(); len(titles) != 2 || titles[1] != "[RESOLVED] Crashes" {
		t.Errorf("webhook titles = %v", titles)
	}
	if len(e.mail.msgs) != 2 || !strings.HasPrefix(e.mail.msgs[1].Text, "Resolved in Booking after") {
		t.Errorf("resolution email = %+v", e.mail.msgs)
	}
	active, _ := e.store.AlertIncidents().Active(t.Context())
	if len(active) != 0 {
		t.Errorf("active after delivery = %+v", active)
	}
}

func TestEvaluatorRetriesFailedDeliveries(t *testing.T) {
	e := newAlertEnv(t)
	e.fail.Store(true)
	e.crash(t, time.Minute)
	e.evaluate(t)
	inc := e.incidents(t)[0]
	if len(inc.Pending) != 1 || inc.Attempts != 1 || !strings.Contains(inc.LastError, "Ops hook") || len(e.mail.msgs) != 1 {
		t.Fatalf("after a failed delivery: %+v (emails %d)", inc, len(e.mail.msgs))
	}

	// The next round delivers to the webhook only; the email is not resent.
	e.fail.Store(false)
	e.clk.add(time.Minute)
	e.evaluate(t)
	inc = e.incidents(t)[0]
	if len(inc.Pending) != 0 || inc.LastError != "" || len(e.hookTitles()) != 1 || len(e.mail.msgs) != 1 {
		t.Errorf("after retrying: %+v, hooks %v, emails %d", inc, e.hookTitles(), len(e.mail.msgs))
	}
}

func TestEvaluatorGivesUpAndClosesDisabledRules(t *testing.T) {
	e := newAlertEnv(t)
	e.fail.Store(true)
	e.crash(t, time.Minute)
	for range maxDeliveryAttempts {
		e.evaluate(t)
		e.crash(t, 0) // keep it firing
		e.clk.add(time.Minute)
	}
	inc := e.incidents(t)[0]
	if !inc.Open() || len(inc.Pending) != 0 || inc.Attempts != maxDeliveryAttempts {
		t.Fatalf("after %d failed rounds: %+v", maxDeliveryAttempts, inc)
	}

	// Disabling the rule closes its incident without notifying.
	e.fail.Store(false)
	e.rule.Enabled = false
	if _, err := e.store.AlertRules().Update(t.Context(), e.rule); err != nil {
		t.Fatal(err)
	}
	e.evaluate(t)
	inc = e.incidents(t)[0]
	if inc.Open() || len(inc.Pending) != 0 || len(e.hookTitles()) != 0 {
		t.Errorf("after disabling: %+v, hooks %v", inc, e.hookTitles())
	}
}

func TestRunAlertEvaluatorTakesTheLease(t *testing.T) {
	e := newAlertEnv(t)
	e.crash(t, time.Minute)
	// Another instance holds the lease: this one must not evaluate.
	if ok, _ := e.store.Leases().Acquire(t.Context(), alertLease, "other", time.Hour, e.clk.now()); !ok {
		t.Fatal("could not take the lease")
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); e.svc.RunAlertEvaluator(ctx, 10*time.Millisecond, "me") }()
	time.Sleep(50 * time.Millisecond)
	if len(e.incidents(t)) != 0 {
		t.Error("evaluated without the lease")
	}
	// The other instance's lease expires: this one takes over.
	e.clk.add(2 * time.Hour)
	e.crash(t, time.Minute)
	deadline := time.Now().Add(2 * time.Second)
	for len(e.incidents(t)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if len(e.incidents(t)) != 1 {
		t.Error("did not evaluate after taking over the lease")
	}
}

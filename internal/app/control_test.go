package app

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"
	"uuid"

	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	controlmemory "github.com/ObserveFlow/observeflow-server/internal/storage/control/memory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/factory"
)

// controlKey creates an organization, project, service, environment and key
// in store, and returns the key and its scope.
func controlKey(t *testing.T, store control.Store) (string, control.APIKey) {
	t.Helper()
	ctx := t.Context()
	org := control.Organization{ID: control.NewID(), Name: "Acme", Slug: "acme"}
	p := control.Project{ID: control.NewID(), OrgID: org.ID, Name: "Booking", Slug: "booking"}
	svc := control.Service{ID: control.NewID(), OrgID: org.ID, ProjectID: p.ID, Name: "booking-api"}
	env := control.Environment{ID: control.NewID(), OrgID: org.ID, ProjectID: p.ID, ServiceID: svc.ID, Name: "production"}
	apiKey, hash := auth.Generate()
	k := control.APIKey{ID: control.NewID(), OrgID: org.ID, ProjectID: p.ID, ServiceID: svc.ID, EnvironmentID: env.ID, Hash: hash, Kind: control.KeySecret}
	for _, err := range []error{
		store.Organizations().Create(ctx, org), store.Projects().Create(ctx, p),
		store.Services().Create(ctx, svc, []control.Environment{env}), store.APIKeys().Create(ctx, k),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return apiKey, k
}

func eventBody(service, environment string) string {
	return fmt.Sprintf(`{"source": {"service": %q, "environment": %q}, "events": [{"eventId": %q, "timestamp": %q, "severity": "SEVERITY_ERROR", "message": "boom"}]}`,
		service, environment, uuid.NewV7(), time.Now().UTC().Format(time.RFC3339))
}

func TestIngestWithControlPlaneKeys(t *testing.T) {
	cfg, configKey := testConfig(t)
	cfg.Auth.KeyCacheTTL = config.Duration(50 * time.Millisecond)
	store := controlmemory.New()
	apiKey, key := controlKey(t, store)
	b := newTestBackend()
	a, err := build(cfg, testLogger(t), &factory.Stores{Telemetry: b, Control: store}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := serve(t, a)

	// The key decides service and environment, whatever the payload says.
	status, res := postJSON(t, http.DefaultClient, r.baseURL, apiKey, eventBody("pretender", "staging"))
	if status != http.StatusOK || res["acceptedCount"] != float64(1) {
		t.Fatalf("POST with a control plane key: %d %v", status, res)
	}
	ev := b.Events()[0]
	if ev.OrgID != key.OrgID || ev.ProjectID != key.ProjectID || ev.ServiceID != key.ServiceID || ev.EnvironmentID != key.EnvironmentID {
		t.Errorf("tenant fields = %q %q %q %q", ev.OrgID, ev.ProjectID, ev.ServiceID, ev.EnvironmentID)
	}
	if ev.Project != "booking" || ev.Source.Service != "booking-api" || ev.Source.Environment != "production" {
		t.Errorf("names = %s %s/%s", ev.Project, ev.Source.Service, ev.Source.Environment)
	}

	// The config file's key still works, as a legacy key.
	if status, res := postJSON(t, http.DefaultClient, r.baseURL, configKey, eventBody("legacy-svc", "staging")); status != http.StatusOK {
		t.Fatalf("POST with a config key: %d %v", status, res)
	}
	if ev := b.Events()[1]; ev.Source.Service != "legacy-svc" || ev.OrgID != "" {
		t.Errorf("legacy event = %+v", ev)
	}

	// Revoking takes effect once the cache TTL passes.
	if err := store.APIKeys().Revoke(t.Context(), key.OrgID, key.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the revoked key to be refused", func() bool {
		status, _ := postJSON(t, http.DefaultClient, r.baseURL, apiKey, eventBody("x", "y"))
		return status == http.StatusUnauthorized
	})

	// Shutting down writes the keys' last use before storage closes.
	if err := r.shutdown(); err != nil {
		t.Fatal(err)
	}
	got, err := store.APIKeys().Get(context.Background(), key.OrgID, key.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastUsedAt.IsZero() {
		t.Error("last use was not recorded at shutdown")
	}
}

func TestSeparateManagementListener(t *testing.T) {
	cfg, _ := testConfig(t)
	cfg.Management.ListenAddress = "127.0.0.1:0"
	a, err := build(cfg, testLogger(t), &factory.Stores{Telemetry: newTestBackend(), Control: controlmemory.New()}, Options{Version: "test"})
	if err != nil {
		t.Fatal(err)
	}
	serve(t, a)
	get := func(addr string) int {
		res, err := http.Get("http://" + addr + "/api/v1/system/status")
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res.StatusCode
	}
	if a.ManagementAddr().String() == a.Addr().String() {
		t.Fatal("management API did not get its own listener")
	}
	if code := get(a.ManagementAddr().String()); code != http.StatusOK {
		t.Errorf("management listener /api/v1/system/status = %d", code)
	}
	if code := get(a.Addr().String()); code != http.StatusNotFound {
		t.Errorf("ingestion listener serves the management API: %d", code)
	}
}

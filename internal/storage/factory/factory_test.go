package factory

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"uuid"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/processor/devlog"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control/memory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/mongostore"
)

func devConfig() *config.Config {
	cfg := config.Default()
	cfg.Environment = "development"
	cfg.Storage.Telemetry.Type = config.StorageDevLog
	return &cfg
}

func logger(t *testing.T) *slog.Logger { return slog.New(slog.NewTextHandler(t.Output(), nil)) }

func TestOpenRequiresControlPlane(t *testing.T) {
	// Parse always fills storage.control in; a config built in code may not.
	if _, err := Open(t.Context(), devConfig(), logger(t), Options{}); !errors.Is(err, ErrNoControlPlane) {
		t.Fatalf("Open without a control plane = %v, want ErrNoControlPlane", err)
	}
}

func TestOpenMemoryControlPlane(t *testing.T) {
	cfg := devConfig()
	cfg.Storage.Control = &config.ControlStorage{Type: config.StorageMemory}
	s, err := Open(t.Context(), cfg, logger(t), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if _, ok := s.Control.(*memory.Store); !ok {
		t.Errorf("control = %T, want memory", s.Control)
	}
	if _, ok := s.Telemetry.(*devlog.Processor); !ok {
		t.Errorf("telemetry = %T, want devlog", s.Telemetry)
	}
	if err := s.Ready(t.Context()); err != nil {
		t.Errorf("Ready: %v", err)
	}
}

func TestOpenFailureClosesWhatWasOpened(t *testing.T) {
	cfg := devConfig()
	ctl := config.DefaultControlStorage()
	ctl.MongoDB.URI, ctl.MongoDB.Database = "mongodb://127.0.0.1:1/?connect=direct", "observeflow"
	ctl.MongoDB.ConnectTimeout = config.Duration(200_000_000) // 200ms
	cfg.Storage.Control = &ctl
	s, err := Open(t.Context(), cfg, logger(t), Options{})
	if err == nil || s != nil {
		t.Fatalf("Open = %v, %v; want an error", s, err)
	}
	if !strings.Contains(err.Error(), "control plane storage") {
		t.Errorf("error %q does not say which store failed", err)
	}
}

func TestDescribe(t *testing.T) {
	cfg := config.Default()
	cfg.Storage.Telemetry.MongoDB.URI = "mongodb://db"
	if got := Describe(&cfg); got != "telemetry mongodb (database observeflow, collection events), control plane not configured" {
		t.Errorf("Describe = %q", got)
	}
	ctl := config.DefaultControlStorage()
	ctl.MongoDB.URI, ctl.MongoDB.Database = "mongodb://db", "observeflow"
	cfg.Storage.Control = &ctl
	if got := Describe(&cfg); !strings.HasSuffix(got, "control plane mongodb (database observeflow, shared connection)") {
		t.Errorf("Describe = %q", got)
	}
}

// mongoConfig returns a config using OBSERVEFLOW_TEST_MONGO_URI for both
// stores, in a fresh database dropped at the end.
func mongoConfig(t *testing.T) *config.Config {
	t.Helper()
	uri := os.Getenv("OBSERVEFLOW_TEST_MONGO_URI")
	if uri == "" {
		t.Skip("OBSERVEFLOW_TEST_MONGO_URI is not set")
	}
	db := "observeflow_test_" + uuid.NewV4().String()[:8]
	cfg := config.Default()
	cfg.Environment = "test"
	cfg.Storage.Telemetry.MongoDB.URI = uri
	cfg.Storage.Telemetry.MongoDB.Database = db
	ctl := config.DefaultControlStorage()
	ctl.MongoDB.URI = uri
	ctl.MongoDB.Database = db
	cfg.Storage.Control = &ctl
	t.Cleanup(func() {
		c, err := mongo.Connect(options.Client().ApplyURI(uri))
		if err == nil {
			_ = c.Database(db).Drop(context.Background())
			_ = c.Disconnect(context.Background())
		}
	})
	return &cfg
}

func TestOpenSharesOneClient(t *testing.T) {
	cfg := mongoConfig(t)
	s, err := Open(t.Context(), cfg, logger(t), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if s.shared == nil {
		t.Fatal("stores with the same uri did not share a client")
	}
	if _, ok := s.Telemetry.(*mongostore.Store); !ok {
		t.Errorf("telemetry = %T", s.Telemetry)
	}
	if err := s.Ready(t.Context()); err != nil {
		t.Errorf("Ready: %v", err)
	}
	if err := s.Close(t.Context()); err != nil {
		t.Errorf("Close: %v", err)
	}
	// Closed means the shared client is disconnected too.
	if err := s.shared.Ping(t.Context(), nil); err == nil {
		t.Error("shared client still connected after Close")
	}
}

func TestOpenRejectsCollectionClash(t *testing.T) {
	cfg := mongoConfig(t)
	cfg.Storage.Telemetry.MongoDB.Collection = "users"
	if _, err := Open(t.Context(), cfg, logger(t), Options{}); err == nil || !strings.Contains(err.Error(), "control plane collection") {
		t.Fatalf("Open = %v, want a collection clash error", err)
	}
}

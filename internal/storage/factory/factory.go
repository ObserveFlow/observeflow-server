// Package factory opens the storage the configuration asks for: telemetry
// (events) and the control plane. The rest of
// the service depends only on the interfaces it returns.
package factory

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/ingest"
	"github.com/ObserveFlow/observeflow-server/internal/processor/devlog"
	telemetrymemory "github.com/ObserveFlow/observeflow-server/internal/processor/memory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control/memory"
	controlmongo "github.com/ObserveFlow/observeflow-server/internal/storage/control/mongodb"
	"github.com/ObserveFlow/observeflow-server/internal/storage/mongostore"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// memoryTelemetryLimit is how many events the memory telemetry type keeps.
const memoryTelemetryLimit = 100_000

// Telemetry stores events, spans and metric points and answers queries
// over them.
type Telemetry interface {
	ingest.Processor
	telemetry.Reader
	telemetry.SpanWriter
	telemetry.SpanReader
	telemetry.MetricWriter
	telemetry.MetricReader
	Ready(ctx context.Context) error
	Close(ctx context.Context) error
}

// Stores are the opened stores.
type Stores struct {
	Telemetry Telemetry
	Control   control.Store

	// shared is a client used by both stores, which Close disconnects last.
	shared *mongo.Client
}

// Options change how stores are opened.
type Options struct {
	// NoMigrate opens the control plane without changing its schema; it
	// fails if migrations are pending.
	NoMigrate bool
}

// ErrNoControlPlane is returned by OpenControl when storage.control is not set.
var ErrNoControlPlane = errors.New("storage.control is not set in the configuration")

// Open opens every configured store. On error, whatever was opened is closed.
func Open(ctx context.Context, cfg *config.Config, logger *slog.Logger, opts Options) (_ *Stores, err error) {
	t, ctl := cfg.Storage.Telemetry, cfg.Storage.Control
	s := &Stores{}
	defer func() {
		if err != nil {
			_ = s.Close(context.Background())
		}
	}()

	share := ctl != nil && ctl.Type == config.StorageMongoDB && t.Type == config.StorageMongoDB && ctl.MongoDB.URI == t.MongoDB.URI
	if share {
		if ctl.MongoDB.Database == t.MongoDB.Database {
			for _, c := range []string{t.MongoDB.Collection, t.MongoDB.SpansCollection, t.MongoDB.MetricsCollection} {
				if slices.Contains(controlmongo.Collections(), c) {
					return nil, fmt.Errorf("telemetry collection %q is a control plane collection in the same database; choose another name", c)
				}
			}
		}
		m := t.MongoDB
		s.shared, err = mongo.Connect(options.Client().
			ApplyURI(m.URI).
			SetAppName("observeflow").
			SetConnectTimeout(m.ConnectTimeout.Std()).
			SetServerSelectionTimeout(m.ConnectTimeout.Std()).
			SetMaxPoolSize(m.MaxPoolSize))
		if err != nil {
			return nil, fmt.Errorf("mongodb: %w", err)
		}
	}

	// The control plane opens first: on a server without transactions it
	// fails before telemetry has created anything. Results are assigned only
	// on success, because a failed Open returns a nil pointer, which in an
	// interface would not compare equal to nil.
	if ctl == nil {
		return nil, ErrNoControlPlane
	}
	cs, err := openControl(ctx, *ctl, cfg.Auth, s.shared, opts)
	if err != nil {
		return nil, fmt.Errorf("control plane storage: %w", err)
	}
	s.Control = cs
	tel, err := openTelemetry(ctx, t, s.shared, logger)
	if err != nil {
		return nil, fmt.Errorf("telemetry storage: %w", err)
	}
	s.Telemetry = tel
	return s, nil
}

func openTelemetry(ctx context.Context, t config.TelemetryStorage, shared *mongo.Client, logger *slog.Logger) (Telemetry, error) {
	if t.Type == config.StorageDevLog {
		logger.Warn("telemetry storage type is devlog: events are written to the log and not stored")
		return devlog.New(logger), nil
	}
	if t.Type == config.StorageMemory {
		logger.Warn("telemetry storage type is memory: events are lost when the service stops", "max_events", memoryTelemetryLimit)
		return telemetrymemory.NewBounded(memoryTelemetryLimit), nil
	}
	m := t.MongoDB
	days := t.RetentionDays
	opts := mongostore.Options{
		URI:              m.URI,
		Database:         m.Database,
		Collection:       m.Collection,
		WriteConcern:     m.WriteConcern,
		ConnectTimeout:   m.ConnectTimeout.Std(),
		MaxPoolSize:      m.MaxPoolSize,
		Logger:           logger,
		SpanCollection:   m.SpansCollection,
		MetricCollection: m.MetricsCollection,
		SpanRetention:    time.Duration(days.Spans) * 24 * time.Hour,
		MetricRetention:  time.Duration(days.Metrics) * 24 * time.Hour,
		Retention: map[event.Severity]time.Duration{
			event.SeverityError:   time.Duration(days.Error) * 24 * time.Hour,
			event.SeverityWarning: time.Duration(days.Warning) * 24 * time.Hour,
			event.SeverityInfo:    time.Duration(days.Info) * 24 * time.Hour,
		},
	}
	var st *mongostore.Store
	var err error
	if shared != nil {
		st, err = mongostore.OpenWithClient(ctx, shared, opts)
	} else {
		st, err = mongostore.Open(ctx, opts)
	}
	if err != nil {
		return nil, err
	}
	return st, nil
}

// OpenControl opens only the control plane, with its own connection, for
// commands that do not touch telemetry. Close the store when done.
func OpenControl(ctx context.Context, cfg *config.Config, opts Options) (control.Store, error) {
	if cfg.Storage.Control == nil {
		return nil, ErrNoControlPlane
	}
	return openControl(ctx, *cfg.Storage.Control, cfg.Auth, nil, opts)
}

func openControl(ctx context.Context, c config.ControlStorage, auth config.Auth, shared *mongo.Client, o Options) (control.Store, error) {
	if c.Type == config.StorageMemory {
		return memory.New(), nil
	}
	m := c.MongoDB
	opts := controlmongo.Options{
		URI:            m.URI,
		Database:       m.Database,
		WriteConcern:   m.WriteConcern,
		ConnectTimeout: m.ConnectTimeout.Std(),
		MaxPoolSize:    m.MaxPoolSize,
		AuditRetention: time.Duration(auth.AuditRetentionDays) * 24 * time.Hour,
		NoMigrate:      o.NoMigrate,
	}
	connectCtx, cancel := context.WithTimeout(ctx, max(m.ConnectTimeout.Std(), time.Second))
	defer cancel()
	var st *controlmongo.Store
	var err error
	if shared != nil {
		st, err = controlmongo.OpenWithClient(connectCtx, shared, opts)
	} else {
		st, err = controlmongo.Open(connectCtx, opts)
	}
	if err != nil {
		return nil, err
	}
	return st, nil
}

// Ready reports whether every store can serve requests.
func (s *Stores) Ready(ctx context.Context) error {
	if err := s.Telemetry.Ready(ctx); err != nil {
		return fmt.Errorf("telemetry storage: %w", err)
	}
	if s.Control != nil {
		if err := s.Control.Ready(ctx); err != nil {
			return fmt.Errorf("control plane storage: %w", err)
		}
	}
	return nil
}

// Close closes every opened store, then the shared client.
func (s *Stores) Close(ctx context.Context) error {
	var errs []error
	if s.Control != nil {
		errs = append(errs, s.Control.Close(ctx))
	}
	if s.Telemetry != nil {
		errs = append(errs, s.Telemetry.Close(ctx))
	}
	if s.shared != nil {
		errs = append(errs, s.shared.Disconnect(ctx))
	}
	return errors.Join(errs...)
}

// Describe summarizes the storage configuration in one line, for startup logs
// and check-config.
func Describe(cfg *config.Config) string {
	t, ctl := cfg.Storage.Telemetry, cfg.Storage.Control
	out := "telemetry " + t.Type
	if t.Type == config.StorageMongoDB {
		out += fmt.Sprintf(" (database %s, collection %s)", t.MongoDB.Database, t.MongoDB.Collection)
	}
	switch {
	case ctl == nil:
		out += ", control plane not configured"
	case ctl.Type == config.StorageMongoDB:
		shared := ""
		if t.Type == config.StorageMongoDB && ctl.MongoDB.URI == t.MongoDB.URI {
			shared = ", shared connection"
		}
		out += fmt.Sprintf(", control plane mongodb (database %s%s)", ctl.MongoDB.Database, shared)
	default:
		out += ", control plane " + ctl.Type
	}
	return out
}

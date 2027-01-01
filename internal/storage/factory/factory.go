// Package factory opens the storage the configuration asks for: telemetry
// (events), the control plane, and optionally the multi-owner platform registry.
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
	"github.com/ObserveFlow/observeflow-server/internal/storage/ownerdb"
	"github.com/ObserveFlow/observeflow-server/internal/storage/platform"
	platformmemory "github.com/ObserveFlow/observeflow-server/internal/storage/platform/memory"
	platformmongo "github.com/ObserveFlow/observeflow-server/internal/storage/platform/mongodb"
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
	// Telemetry and Control are set in compat (single-database) mode.
	Telemetry Telemetry
	Control   control.Store

	// Platform and Owners are set in multi-owner mode.
	Platform platform.Store
	Owners   *ownerdb.Resolver

	// MultiOwner is true when per-owner databases are in use.
	MultiOwner bool

	// shared is a client used by stores, which Close disconnects last.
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
	if cfg.MultiOwnerEnabled() {
		return openMultiOwner(ctx, cfg, logger, opts)
	}
	return openCompat(ctx, cfg, logger, opts)
}

func openCompat(ctx context.Context, cfg *config.Config, logger *slog.Logger, opts Options) (_ *Stores, err error) {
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

func openMultiOwner(ctx context.Context, cfg *config.Config, logger *slog.Logger, opts Options) (_ *Stores, err error) {
	s := &Stores{MultiOwner: true}
	defer func() {
		if err != nil {
			_ = s.Close(context.Background())
		}
	}()

	uri := cfg.Storage.Control.MongoDB.URI
	connectTimeout := cfg.Storage.Control.MongoDB.ConnectTimeout.Std()
	maxPool := cfg.Storage.Control.MongoDB.MaxPoolSize
	if cfg.Storage.Telemetry.Type == config.StorageMongoDB {
		uri = cfg.Storage.Telemetry.MongoDB.URI
		connectTimeout = cfg.Storage.Telemetry.MongoDB.ConnectTimeout.Std()
		maxPool = cfg.Storage.Telemetry.MongoDB.MaxPoolSize
	}
	s.shared, err = mongo.Connect(options.Client().
		ApplyURI(uri).
		SetAppName("observeflow").
		SetConnectTimeout(connectTimeout).
		SetServerSelectionTimeout(connectTimeout).
		SetMaxPoolSize(maxPool))
	if err != nil {
		return nil, fmt.Errorf("mongodb: %w", err)
	}

	plat, err := openPlatform(ctx, cfg, s.shared, opts)
	if err != nil {
		return nil, fmt.Errorf("platform storage: %w", err)
	}
	s.Platform = plat

	owners, err := ownerdb.New(ctx, ownerdb.Options{
		Config: cfg, Logger: logger, Client: s.shared, Platform: plat, NoMigrate: opts.NoMigrate,
	})
	if err != nil {
		return nil, fmt.Errorf("owner databases: %w", err)
	}
	s.Owners = owners

	// Placeholder telemetry for process-level Ready checks when no owner is provisioned yet.
	s.Telemetry = readyTelemetry{client: s.shared}
	return s, nil
}

// readyTelemetry embeds empty readers/writers and only implements Ready/Close/Process.
type readyTelemetry struct {
	telemetry.Empty
	telemetry.EmptySignals
	client *mongo.Client
}

func (r readyTelemetry) Process(context.Context, []event.Event) error { return nil }
func (r readyTelemetry) Ready(ctx context.Context) error {
	if r.client == nil {
		return nil
	}
	return r.client.Ping(ctx, nil)
}
func (r readyTelemetry) Close(context.Context) error { return nil }

func openPlatform(ctx context.Context, cfg *config.Config, shared *mongo.Client, opts Options) (platform.Store, error) {
	p := cfg.Storage.Platform
	if p == nil {
		return nil, errors.New("storage.platform is required for multi-owner mode")
	}
	if p.Type == config.StorageMemory {
		return platformmemory.New(), nil
	}
	m := p.MongoDB
	o := platformmongo.Options{
		URI:            m.URI,
		Database:       m.Database,
		WriteConcern:   m.WriteConcern,
		ConnectTimeout: m.ConnectTimeout.Std(),
		MaxPoolSize:    m.MaxPoolSize,
	}
	connectCtx, cancel := context.WithTimeout(ctx, max(m.ConnectTimeout.Std(), time.Second))
	defer cancel()
	if shared != nil {
		return platformmongo.OpenWithClient(connectCtx, shared, o)
	}
	return platformmongo.Open(connectCtx, o)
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
	if t.Type == config.StorageClickHouse {
		return nil, errors.New("storage.telemetry.type \"clickhouse\" is not implemented yet")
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
	if cfg.MultiOwnerEnabled() {
		return nil, errors.New("OpenControl is not supported in multi-owner mode; use the owner database resolver")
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
	if s.Platform != nil {
		if err := s.Platform.Ready(ctx); err != nil {
			return fmt.Errorf("platform storage: %w", err)
		}
	}
	if s.Telemetry != nil {
		if err := s.Telemetry.Ready(ctx); err != nil {
			return fmt.Errorf("telemetry storage: %w", err)
		}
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
	if s.Owners != nil {
		errs = append(errs, s.Owners.Close(ctx))
	}
	if s.Platform != nil {
		errs = append(errs, s.Platform.Close(ctx))
	}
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
	if cfg.MultiOwnerEnabled() {
		out := fmt.Sprintf("multi-owner (template %s)", ctl.MongoDB.DatabaseTemplate)
		if p := cfg.Storage.Platform; p != nil && p.Type == config.StorageMongoDB {
			out += fmt.Sprintf(", platform mongodb (database %s)", p.MongoDB.Database)
		}
		out += ", telemetry " + t.Type
		return out
	}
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

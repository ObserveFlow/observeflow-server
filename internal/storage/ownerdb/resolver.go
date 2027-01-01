// Package ownerdb resolves and caches per-owner control and telemetry stores.
package ownerdb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	controlmongo "github.com/ObserveFlow/observeflow-server/internal/storage/control/mongodb"
	"github.com/ObserveFlow/observeflow-server/internal/storage/mongostore"
	"github.com/ObserveFlow/observeflow-server/internal/storage/platform"
)

// Resolver opens per-owner databases using a shared Mongo client.
type Resolver struct {
	cfg       *config.Config
	logger    *slog.Logger
	client    *mongo.Client
	ownsClient bool
	platform  platform.Store
	auth      config.Auth
	noMigrate bool

	mu        sync.Mutex
	control   map[string]control.Store
	telemetry map[string]*mongostore.Store
}

// Options configure a Resolver.
type Options struct {
	Config    *config.Config
	Logger    *slog.Logger
	Client    *mongo.Client // optional shared client; opened from telemetry URI when nil
	Platform  platform.Store
	NoMigrate bool
}

// New builds a resolver. Call Close when done.
func New(ctx context.Context, opts Options) (*Resolver, error) {
	if opts.Config == nil || !opts.Config.MultiOwnerEnabled() {
		return nil, fmt.Errorf("ownerdb: multi-owner mode is not enabled")
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	r := &Resolver{
		cfg:       opts.Config,
		logger:    opts.Logger,
		client:    opts.Client,
		platform:  opts.Platform,
		auth:      opts.Config.Auth,
		noMigrate: opts.NoMigrate,
		control:   map[string]control.Store{},
		telemetry: map[string]*mongostore.Store{},
	}
	if r.client == nil {
		clientOpts := options.Client().
			ApplyURI(opts.Config.Storage.Control.MongoDB.URI).
			SetAppName("observeflow-owner").
			SetConnectTimeout(opts.Config.Storage.Control.MongoDB.ConnectTimeout.Std()).
			SetServerSelectionTimeout(opts.Config.Storage.Control.MongoDB.ConnectTimeout.Std()).
			SetMaxPoolSize(opts.Config.Storage.Control.MongoDB.MaxPoolSize)
		client, err := mongo.Connect(clientOpts)
		if err != nil {
			return nil, fmt.Errorf("ownerdb: %w", err)
		}
		r.client = client
		r.ownsClient = true
	}
	return r, nil
}

// ConfigOwnerDatabaseName builds a database name from the config template
// without consulting owner_installations (used at first-time provision).
func (r *Resolver) ConfigOwnerDatabaseName(ownerID control.ID) string {
	return r.cfg.OwnerDatabaseName(ownerID)
}

// DatabaseName returns the permanent database name for an owner.
// Prefer the name stored on the owner installation when available.
func (r *Resolver) DatabaseName(ctx context.Context, ownerID control.ID) (string, error) {
	if r.platform != nil {
		o, err := r.platform.Owners().Get(ctx, ownerID)
		if err == nil && o.DatabaseName != "" {
			return o.DatabaseName, nil
		}
		if err != nil && !errors.Is(err, control.ErrNotFound) {
			return "", err
		}
	}
	return r.ConfigOwnerDatabaseName(ownerID), nil
}

// Control returns (and caches) the control store for an owner.
func (r *Resolver) Control(ctx context.Context, ownerID control.ID) (control.Store, error) {
	dbName, err := r.DatabaseName(ctx, ownerID)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	if st, ok := r.control[dbName]; ok {
		r.mu.Unlock()
		return st, nil
	}
	r.mu.Unlock()

	st, err := r.openControl(ctx, dbName)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.control[dbName]; ok {
		_ = st.Close(context.Background())
		return existing, nil
	}
	r.control[dbName] = st
	return st, nil
}

// Telemetry returns (and caches) the telemetry store for an owner.
func (r *Resolver) Telemetry(ctx context.Context, ownerID control.ID) (*mongostore.Store, error) {
	dbName, err := r.DatabaseName(ctx, ownerID)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	if st, ok := r.telemetry[dbName]; ok {
		r.mu.Unlock()
		return st, nil
	}
	r.mu.Unlock()

	st, err := r.openTelemetry(ctx, dbName)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.telemetry[dbName]; ok {
		_ = st.Close(context.Background())
		return existing, nil
	}
	r.telemetry[dbName] = st
	return st, nil
}

// Provision creates indexes/migrations for a new owner database.
func (r *Resolver) Provision(ctx context.Context, ownerID control.ID, databaseName string) (control.Store, *mongostore.Store, error) {
	if databaseName == "" {
		databaseName = r.cfg.OwnerDatabaseName(ownerID)
	}
	ctl, err := r.openControl(ctx, databaseName)
	if err != nil {
		return nil, nil, fmt.Errorf("provision control: %w", err)
	}
	tel, err := r.openTelemetry(ctx, databaseName)
	if err != nil {
		_ = ctl.Close(context.Background())
		return nil, nil, fmt.Errorf("provision telemetry: %w", err)
	}
	r.mu.Lock()
	r.control[databaseName] = ctl
	r.telemetry[databaseName] = tel
	r.mu.Unlock()
	r.logger.Info("provisioned owner database", "owner_id", ownerID, "database", databaseName)
	return ctl, tel, nil
}

func (r *Resolver) openControl(ctx context.Context, database string) (control.Store, error) {
	m := r.cfg.Storage.Control.MongoDB
	opts := controlmongo.Options{
		URI:            m.URI,
		Database:       database,
		WriteConcern:   m.WriteConcern,
		ConnectTimeout: m.ConnectTimeout.Std(),
		MaxPoolSize:    m.MaxPoolSize,
		AuditRetention: time.Duration(r.auth.AuditRetentionDays) * 24 * time.Hour,
		NoMigrate:      r.noMigrate,
	}
	connectCtx, cancel := context.WithTimeout(ctx, max(m.ConnectTimeout.Std(), time.Second))
	defer cancel()
	return controlmongo.OpenWithClient(connectCtx, r.client, opts)
}

func (r *Resolver) openTelemetry(ctx context.Context, database string) (*mongostore.Store, error) {
	t := r.cfg.Storage.Telemetry
	m := t.MongoDB
	days := t.RetentionDays
	opts := mongostore.Options{
		URI:              m.URI,
		Database:         database,
		Collection:       m.Collection,
		WriteConcern:     m.WriteConcern,
		ConnectTimeout:   m.ConnectTimeout.Std(),
		MaxPoolSize:      m.MaxPoolSize,
		Logger:           r.logger,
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
	return mongostore.OpenWithClient(ctx, r.client, opts)
}

// Close closes cached stores and, when this resolver owns the Mongo client, disconnects it.
func (r *Resolver) Close(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var errs []error
	for name, st := range r.control {
		errs = append(errs, st.Close(ctx))
		delete(r.control, name)
	}
	for name, st := range r.telemetry {
		errs = append(errs, st.Close(ctx))
		delete(r.telemetry, name)
	}
	if r.ownsClient && r.client != nil {
		errs = append(errs, r.client.Disconnect(ctx))
	}
	return joinErrors(errs)
}

func joinErrors(errs []error) error {
	var first error
	for _, err := range errs {
		if err == nil {
			continue
		}
		if first == nil {
			first = err
		}
	}
	return first
}

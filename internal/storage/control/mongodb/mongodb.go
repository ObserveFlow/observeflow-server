// Package mongodb is the MongoDB adapter for the control plane store.
//
// Each record type has its own collection, and every organization-owned
// document carries org_id, so tenant filters and cascading deletes use
// indexed fields. Writes that touch several documents, or check a parent
// before writing a child, run in a transaction, which is why the server must
// be a replica set (a single-node one is enough).
//
// To make "check the parent, then write the child" safe against a concurrent
// delete of the parent, the check is a write: it increments the parent's rev
// field. Two transactions that write the same document conflict, and MongoDB
// retries or aborts one of them, so a child is never left without a parent.
package mongodb

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// Collection names are part of the deployed schema.
const (
	collInstallation = "installation"
	collUsers        = "users"
	collSessions     = "sessions"
	collTokens       = "tokens"
	collOrgs         = "organizations"
	collMembers      = "members"
	collInvitations  = "invitations"
	collProjects     = "projects"
	collServices     = "services"
	collEnvironments = "environments"
	collAPIKeys      = "api_keys"
	collAlertRules   = "alert_rules"
	collDestinations = "destinations"
	collIssueStates  = "issue_states"
	collAudit        = "audit_log"
	collIncidents    = "alert_incidents"
	collLeases       = "leases"
)

const installationID = "installation"

// Collections returns the names of every collection the control plane uses,
// so other stores sharing the database can avoid them.
func Collections() []string {
	return []string{collInstallation, collUsers, collSessions, collTokens, collOrgs, collMembers, collInvitations, collProjects,
		collServices, collEnvironments, collAPIKeys, collAlertRules, collDestinations, collIssueStates, collAudit, collIncidents, collLeases}
}

// DefaultAuditRetention is how long audit entries are kept when Options leaves it unset.
const DefaultAuditRetention = 365 * 24 * time.Hour

// invitationPurgeDelay is how long an invitation is kept after it expires.
const invitationPurgeDelay = 30 * 24 * time.Hour

type Options struct {
	URI      string
	Database string
	// WriteConcern is "majority" or a number of nodes such as "1". Writes
	// always wait for the journal.
	WriteConcern   string
	ConnectTimeout time.Duration
	MaxPoolSize    uint64
	// AuditRetention is how long audit entries are kept. Zero means DefaultAuditRetention.
	AuditRetention time.Duration
	// NoMigrate leaves the schema alone: no index creation, no migrations.
	// Open then fails with ErrMigrationsPending unless the database is
	// already at SchemaVersion, so an operator can run `observeflow migrate`
	// once instead of every server doing it at startup.
	NoMigrate bool
}

// Store implements control.Store.
type Store struct {
	client         *mongo.Client
	ownsClient     bool
	db             *mongo.Database
	wc             *writeconcern.WriteConcern
	auditRetention time.Duration
	// migratedFrom and migratedTo record what Open did to the schema.
	migratedFrom, migratedTo int
}

var _ control.Store = (*Store)(nil)

// Open connects to MongoDB, checks that it supports transactions, creates the
// indexes and applies pending migrations. Close disconnects the client.
func Open(ctx context.Context, opts Options) (*Store, error) {
	if opts.ConnectTimeout <= 0 {
		opts.ConnectTimeout = 10 * time.Second
	}
	clientOpts := options.Client().
		ApplyURI(opts.URI).
		SetAppName("observeflow").
		SetConnectTimeout(opts.ConnectTimeout).
		SetServerSelectionTimeout(opts.ConnectTimeout)
	if opts.MaxPoolSize > 0 {
		clientOpts.SetMaxPoolSize(opts.MaxPoolSize)
	}
	client, err := mongo.Connect(clientOpts)
	if err != nil {
		return nil, fmt.Errorf("mongodb: %w", err)
	}
	s, err := OpenWithClient(ctx, client, opts)
	if err != nil {
		_ = client.Disconnect(context.Background())
		return nil, err
	}
	s.ownsClient = true
	return s, nil
}

// OpenWithClient is Open with a client shared with other stores (telemetry
// storage, for example). opts.URI, ConnectTimeout and MaxPoolSize are
// ignored, and Close leaves the client connected.
func OpenWithClient(ctx context.Context, client *mongo.Client, opts Options) (*Store, error) {
	if opts.Database == "" {
		return nil, errors.New("mongodb: database name is required")
	}
	wc, err := parseWriteConcern(opts.WriteConcern)
	if err != nil {
		return nil, err
	}
	if opts.AuditRetention <= 0 {
		opts.AuditRetention = DefaultAuditRetention
	}
	s := &Store{
		client:         client,
		db:             client.Database(opts.Database, options.Database().SetWriteConcern(wc).SetReadPreference(readpref.Primary())),
		wc:             wc,
		auditRetention: opts.AuditRetention,
	}
	if err := s.Ready(ctx); err != nil {
		return nil, fmt.Errorf("mongodb is not reachable: %w", err)
	}
	if err := s.checkTransactions(ctx); err != nil {
		return nil, err
	}
	if opts.NoMigrate {
		v, err := s.DatabaseSchemaVersion(ctx)
		if err != nil {
			return nil, err
		}
		switch {
		case v > SchemaVersion():
			return nil, fmt.Errorf("%w (database is at version %d, this build knows %d)", ErrSchemaTooNew, v, SchemaVersion())
		case v < SchemaVersion():
			return nil, fmt.Errorf("%w (database is at version %d, this build needs %d)", ErrMigrationsPending, v, SchemaVersion())
		}
		s.migratedFrom, s.migratedTo = v, v
		return s, nil
	}
	if err := s.ensureIndexes(ctx); err != nil {
		return nil, err
	}
	if err := s.migrate(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// ErrMigrationsPending is returned by Open with NoMigrate when the database
// schema is older than this build's.
var ErrMigrationsPending = errors.New("mongodb: the control plane database needs migrating; run `observeflow migrate`")

// Migrated reports the schema version the database had when Open ran, and
// the version it has now.
func (s *Store) Migrated() (from, to int) { return s.migratedFrom, s.migratedTo }

// DatabaseSchemaVersion returns the schema version recorded in the database,
// 0 for a database the control plane has never used.
func (s *Store) DatabaseSchemaVersion(ctx context.Context) (int, error) {
	var doc installationDoc
	err := s.c(collInstallation).FindOne(ctx, bson.D{{Key: "_id", Value: installationID}}).Decode(&doc)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return 0, fmt.Errorf("mongodb: read schema version: %w", err)
	}
	return doc.SchemaVersion, nil
}

func parseWriteConcern(s string) (*writeconcern.WriteConcern, error) {
	journal := true
	if s == "" || s == "majority" {
		return &writeconcern.WriteConcern{W: "majority", Journal: &journal}, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		return nil, fmt.Errorf(`write concern must be "majority" or a positive number, got %q`, s)
	}
	return &writeconcern.WriteConcern{W: n, Journal: &journal}, nil
}

// ErrNoTransactions is returned by Open when the server is a standalone
// mongod, which cannot run transactions.
var ErrNoTransactions = errors.New("mongodb: the control plane needs transactions, which a standalone server does not support; " +
	"run MongoDB as a replica set (a single-node replica set is enough, see docs/service.md#mongodb)")

// checkTransactions fails on a standalone server. Replica sets report a set
// name; a mongos router reports msg "isdbgrid".
func (s *Store) checkTransactions(ctx context.Context) error {
	var hello struct {
		SetName string `bson:"setName"`
		Msg     string `bson:"msg"`
	}
	if err := s.db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return fmt.Errorf("mongodb: hello: %w", err)
	}
	if hello.SetName == "" && hello.Msg != "isdbgrid" {
		return ErrNoTransactions
	}
	return nil
}

func (s *Store) Ready(ctx context.Context) error {
	return s.client.Ping(ctx, readpref.Primary())
}

func (s *Store) Close(ctx context.Context) error {
	if s.ownsClient {
		return s.client.Disconnect(ctx)
	}
	return nil
}

func (s *Store) c(name string) *mongo.Collection { return s.db.Collection(name) }

// ---------------------------------------------------------------- transactions

func (s *Store) WithTx(ctx context.Context, fn func(ctx context.Context, tx control.Store) error) error {
	return s.atomic(ctx, func(ctx context.Context) error { return fn(ctx, s) })
}

// atomic runs fn in a transaction, or in the caller's transaction when ctx
// already carries one. Repositories use the ctx they are given, which is how
// their operations join the transaction.
func (s *Store) atomic(ctx context.Context, fn func(ctx context.Context) error) error {
	if mongo.SessionFromContext(ctx) != nil {
		return fn(ctx)
	}
	sess, err := s.client.StartSession()
	if err != nil {
		return fmt.Errorf("mongodb: start session: %w", err)
	}
	defer sess.EndSession(context.Background())
	txOpts := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetWriteConcern(s.wc)
	_, err = sess.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		// A duplicate key aborts the transaction, and every later call (and
		// the commit) then fails with an error MongoDB labels transient, which
		// would make the driver retry fn for up to two minutes. When fn
		// swallowed the conflict, or failed only with such an error after it,
		// report the conflict itself, which is not retried. fn's own errors,
		// such as a conflict it translated, are returned as they are.
		t := &txConflict{}
		err := fn(context.WithValue(ctx, txConflictKey{}, t))
		if t.err != nil && (err == nil || isTransient(err)) {
			return nil, t.err
		}
		return nil, err
	}, txOpts)
	return err
}

func isTransient(err error) bool {
	var se mongo.ServerError
	return errors.As(err, &se) && se.HasErrorLabel("TransientTransactionError")
}

type txConflictKey struct{}

// txConflict holds the first conflict raised in a transaction attempt.
type txConflict struct{ err error }

// conflict maps a duplicate key error (see mapConflict) and remembers it in
// the transaction, if ctx is in one.
func (s *Store) conflict(ctx context.Context, err error, idField string) error {
	err = mapConflict(err, idField)
	if errors.Is(err, control.ErrConflict) {
		if t, ok := ctx.Value(txConflictKey{}).(*txConflict); ok && t.err == nil {
			t.err = err
		}
	}
	return err
}

// lock checks that the document matching filter exists and makes this
// transaction conflict with any other that writes it (see the package
// comment). It returns ErrNotFound when nothing matches. When out is not nil,
// the document is decoded into it.
func (s *Store) lock(ctx context.Context, coll string, filter bson.D, out any) error {
	res := s.c(coll).FindOneAndUpdate(ctx, filter, bson.D{{Key: "$inc", Value: bson.D{{Key: "rev", Value: 1}}}},
		options.FindOneAndUpdate().SetReturnDocument(options.After))
	if out == nil {
		var discard bson.Raw
		out = &discard
	}
	return notFound(res.Decode(out))
}

// ---------------------------------------------------------------- errors

func notFound(err error) error {
	if errors.Is(err, mongo.ErrNoDocuments) {
		return control.ErrNotFound
	}
	return err
}

var dupIndex = regexp.MustCompile(`index: (\S+) dup key`)

// mapConflict turns a duplicate key error into a control.ConflictError naming
// the input that collided. idField names the input behind the collection's _id.
func mapConflict(err error, idField string) error {
	if err == nil || !mongo.IsDuplicateKeyError(err) {
		return err
	}
	m := dupIndex.FindStringSubmatch(err.Error())
	if m == nil || m[1] == "_id_" {
		return control.Conflict(idField)
	}
	if field, ok := indexField[m[1]]; ok {
		return control.Conflict(field)
	}
	return control.Conflict(m[1])
}

// ---------------------------------------------------------------- indexes

// indexField maps each unique index to the input it protects.
var indexField = map[string]string{
	"users_email":               "email",
	"organizations_slug":        "slug",
	"members_org_user":          "member",
	"invitations_token":         "token",
	"invitations_pending_email": "email",
	"projects_org_slug":         "slug",
	"services_project_name":     "name",
	"environments_service_name": "name",
	"api_keys_hash":             "hash",
	"issue_states_project_fp":   "fingerprint",
}

type index struct {
	name   string
	keys   bson.D
	unique bool
	ttl    bool
	// partial restricts a unique index to matching documents.
	partial bson.D
}

func asc(fields ...string) bson.D {
	d := bson.D{}
	for _, f := range fields {
		d = append(d, bson.E{Key: f, Value: 1})
	}
	return d
}

// Index names are part of the deployed schema; changing one creates a second
// index instead of replacing the first.
var indexes = map[string][]index{
	collUsers:    {{name: "users_email", keys: asc("email"), unique: true}},
	collSessions: {{name: "sessions_user", keys: asc("user_id")}, {name: "sessions_expires_ttl", keys: asc("expires_at"), ttl: true}},
	collTokens:   {{name: "tokens_user", keys: asc("user_id")}, {name: "tokens_expires_ttl", keys: asc("expires_at"), ttl: true}},
	collOrgs:     {{name: "organizations_slug", keys: asc("slug"), unique: true}},
	collMembers:  {{name: "members_org_user", keys: asc("org_id", "user_id"), unique: true}, {name: "members_user", keys: asc("user_id")}},
	collInvitations: {
		{name: "invitations_token", keys: asc("token_hash"), unique: true},
		{name: "invitations_pending_email", keys: asc("org_id", "email"), unique: true, partial: bson.D{{Key: "status", Value: string(control.InvitationPending)}}},
		{name: "invitations_purge_ttl", keys: asc("purge_at"), ttl: true},
	},
	collProjects:     {{name: "projects_org_slug", keys: asc("org_id", "slug"), unique: true}},
	collServices:     {{name: "services_project_name", keys: asc("project_id", "name"), unique: true}, {name: "services_org", keys: asc("org_id")}},
	collEnvironments: {{name: "environments_service_name", keys: asc("service_id", "name"), unique: true}, {name: "environments_org", keys: asc("org_id")}, {name: "environments_project", keys: asc("project_id")}},
	collAPIKeys: {
		{name: "api_keys_hash", keys: asc("hash"), unique: true},
		{name: "api_keys_org_project", keys: asc("org_id", "project_id")},
		{name: "api_keys_org_service", keys: asc("org_id", "service_id")},
		{name: "api_keys_environment", keys: asc("environment_id")},
	},
	collAlertRules: {{name: "alert_rules_org_project", keys: asc("org_id", "project_id")}, {name: "alert_rules_service", keys: asc("service_id")}, {name: "alert_rules_enabled", keys: asc("enabled")}},
	collIncidents: {
		{name: "alert_incidents_org_project_triggered", keys: bson.D{{Key: "org_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "triggered_at", Value: -1}}},
		// One open incident per rule.
		{name: "alert_incidents_open_rule", keys: asc("rule_id"), unique: true, partial: bson.D{{Key: "open", Value: true}}},
		{name: "alert_incidents_active", keys: asc("active"), partial: bson.D{{Key: "active", Value: true}}},
	},
	collDestinations: {{name: "destinations_org", keys: asc("org_id")}},
	collIssueStates:  {{name: "issue_states_project_fp", keys: asc("project_id", "fingerprint"), unique: true}, {name: "issue_states_org", keys: asc("org_id")}},
	collAudit: {
		{name: "audit_log_org_id", keys: bson.D{{Key: "org_id", Value: 1}, {Key: "_id", Value: -1}}},
		{name: "audit_log_expire_ttl", keys: asc("expire_at"), ttl: true},
	},
}

// ensureIndexes creates every index. Creating an existing index is a no-op,
// and it also creates the collections, which transactions need.
func (s *Store) ensureIndexes(ctx context.Context) error {
	for coll, list := range indexes {
		models := make([]mongo.IndexModel, 0, len(list))
		for _, ix := range list {
			o := options.Index().SetName(ix.name)
			if ix.unique {
				o.SetUnique(true)
			}
			if ix.ttl {
				o.SetExpireAfterSeconds(0)
			}
			if ix.partial != nil {
				o.SetPartialFilterExpression(ix.partial)
			}
			models = append(models, mongo.IndexModel{Keys: ix.keys, Options: o})
		}
		if _, err := s.c(coll).Indexes().CreateMany(ctx, models); err != nil {
			return fmt.Errorf("mongodb: create %s indexes: %w", coll, err)
		}
	}
	// Collections without indexes of their own.
	for _, coll := range []string{collInstallation, collLeases} {
		if err := s.db.CreateCollection(ctx, coll); err != nil && !isNamespaceExists(err) {
			return fmt.Errorf("mongodb: create %s: %w", coll, err)
		}
	}
	return nil
}

func isNamespaceExists(err error) bool {
	var ce mongo.CommandError
	return errors.As(err, &ce) && ce.Code == 48 // NamespaceExists
}

// ---------------------------------------------------------------- migrations

type migration struct {
	version int
	name    string
	up      func(ctx context.Context, db *mongo.Database) error
}

// migrations run in order, once each. Version 1 is the initial schema, which
// ensureIndexes creates; later changes to existing documents go here.
var migrations = []migration{
	{version: 1, name: "initial schema", up: func(context.Context, *mongo.Database) error { return nil }},
	{version: 2, name: "copy project slugs onto api keys", up: backfillKeyProjectSlugs},
	// The collections and indexes come from ensureIndexes; the version marks
	// that a -no-migrate server is older than them.
	{version: 3, name: "alert incidents and leases", up: func(context.Context, *mongo.Database) error { return nil }},
}

// backfillKeyProjectSlugs sets project_slug on keys created before it existed.
func backfillKeyProjectSlugs(ctx context.Context, db *mongo.Database) error {
	cur, err := db.Collection(collAPIKeys).Find(ctx, bson.D{{Key: "project_slug", Value: bson.D{{Key: "$exists", Value: false}}}},
		options.Find().SetProjection(bson.D{{Key: "project_id", Value: 1}}))
	if err != nil {
		return err
	}
	var keys []struct {
		ID        string `bson:"_id"`
		ProjectID string `bson:"project_id"`
	}
	if err := cur.All(ctx, &keys); err != nil {
		return err
	}
	slugs := map[string]string{}
	for _, k := range keys {
		slug, ok := slugs[k.ProjectID]
		if !ok {
			var p projectDoc
			if err := db.Collection(collProjects).FindOne(ctx, bson.D{{Key: "_id", Value: k.ProjectID}}).Decode(&p); err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
				return err
			}
			slug, slugs[k.ProjectID] = p.Slug, p.Slug
		}
		if _, err := db.Collection(collAPIKeys).UpdateOne(ctx, bson.D{{Key: "_id", Value: k.ID}},
			bson.D{{Key: "$set", Value: bson.D{{Key: "project_slug", Value: slug}}}}); err != nil {
			return err
		}
	}
	return nil
}

// SchemaVersion is the schema version this build writes.
func SchemaVersion() int { return migrations[len(migrations)-1].version }

// ErrSchemaTooNew is returned by Open when the database was written by a
// newer version of observeflow, which this build must not modify.
var ErrSchemaTooNew = errors.New("mongodb: the control plane database was migrated by a newer observeflow; upgrade this binary")

func (s *Store) migrate(ctx context.Context) error {
	current, err := s.DatabaseSchemaVersion(ctx)
	if err != nil {
		return err
	}
	if current > SchemaVersion() {
		return fmt.Errorf("%w (database is at version %d, this build knows %d)", ErrSchemaTooNew, current, SchemaVersion())
	}
	s.migratedFrom, s.migratedTo = current, current
	for _, m := range migrations {
		if m.version <= current {
			continue
		}
		if err := m.up(ctx, s.db); err != nil {
			return fmt.Errorf("mongodb: migration %d (%s): %w", m.version, m.name, err)
		}
		// Only move forward, so two servers starting at once cannot step back.
		_, err := s.c(collInstallation).UpdateOne(ctx,
			bson.D{{Key: "_id", Value: installationID}},
			bson.D{{Key: "$max", Value: bson.D{{Key: "schema_version", Value: m.version}}}},
			options.UpdateOne().SetUpsert(true))
		if err != nil && !mongo.IsDuplicateKeyError(err) {
			return fmt.Errorf("mongodb: record migration %d: %w", m.version, err)
		}
		s.migratedTo = m.version
	}
	return nil
}

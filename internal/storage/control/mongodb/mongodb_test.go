package mongodb

import (
	"context"
	"errors"
	"os"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control/controltest"
)

// Tests run against OBSERVEFLOW_TEST_MONGO_URI, which must be a replica set,
// and skip when it is unset. Each test uses a fresh database dropped at the end.

var (
	clientOnce sync.Once
	client     *mongo.Client
	clientErr  error
)

func testClient(t *testing.T) *mongo.Client {
	t.Helper()
	uri := os.Getenv("OBSERVEFLOW_TEST_MONGO_URI")
	if uri == "" {
		t.Skip("OBSERVEFLOW_TEST_MONGO_URI is not set")
	}
	clientOnce.Do(func() {
		client, clientErr = mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(5 * time.Second))
	})
	if clientErr != nil {
		t.Fatalf("connect: %v", clientErr)
	}
	return client
}

func openTestStore(t *testing.T, opts Options) *Store {
	t.Helper()
	c := testClient(t)
	if opts.Database == "" {
		opts.Database = "observeflow_test_" + uuid.NewV4().String()[:8]
	}
	s, err := OpenWithClient(t.Context(), c, opts)
	if err != nil {
		t.Fatalf("OpenWithClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Database(opts.Database).Drop(context.Background()) })
	return s
}

func TestContract(t *testing.T) {
	controltest.Run(t, func(t *testing.T) control.Store { return openTestStore(t, Options{}) })
}

func TestOpenCreatesIndexes(t *testing.T) {
	s := openTestStore(t, Options{})
	for coll, want := range indexes {
		specs, err := s.c(coll).Indexes().ListSpecifications(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, sp := range specs {
			names = append(names, sp.Name)
		}
		for _, ix := range want {
			if !slices.Contains(names, ix.name) {
				t.Errorf("%s: index %s missing (have %v)", coll, ix.name, names)
			}
		}
	}
	// Opening again is a no-op.
	if _, err := OpenWithClient(t.Context(), s.client, Options{Database: s.db.Name()}); err != nil {
		t.Fatalf("second open: %v", err)
	}
}

func TestOpenRecordsSchemaVersion(t *testing.T) {
	s := openTestStore(t, Options{})
	var doc installationDoc
	if err := s.c(collInstallation).FindOne(t.Context(), byID(installationID)).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if doc.SchemaVersion != SchemaVersion() {
		t.Errorf("schema_version = %d, want %d", doc.SchemaVersion, SchemaVersion())
	}
}

func TestOpenRefusesNewerSchema(t *testing.T) {
	s := openTestStore(t, Options{})
	if _, err := s.c(collInstallation).UpdateOne(t.Context(), byID(installationID), set(d("schema_version", SchemaVersion()+1))); err != nil {
		t.Fatal(err)
	}
	_, err := OpenWithClient(t.Context(), s.client, Options{Database: s.db.Name()})
	if !errors.Is(err, ErrSchemaTooNew) {
		t.Fatalf("OpenWithClient = %v, want ErrSchemaTooNew", err)
	}
}

// TestOpenRefusesStandalone needs a standalone server; it only runs `hello` there.
func TestOpenRefusesStandalone(t *testing.T) {
	uri := os.Getenv("OBSERVEFLOW_TEST_MONGO_STANDALONE_URI")
	if uri == "" {
		t.Skip("OBSERVEFLOW_TEST_MONGO_STANDALONE_URI is not set")
	}
	_, err := Open(t.Context(), Options{URI: uri, Database: "observeflow_test_standalone", ConnectTimeout: 5 * time.Second})
	if !errors.Is(err, ErrNoTransactions) {
		t.Fatalf("Open on a standalone server = %v, want ErrNoTransactions", err)
	}
}

func TestStoredDocuments(t *testing.T) {
	s := openTestStore(t, Options{AuditRetention: 48 * time.Hour})
	ctx := t.Context()
	t0 := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	org := control.Organization{ID: control.NewID(), Name: "Acme", Slug: "acme", CreatedAt: t0}
	project := control.Project{ID: control.NewID(), OrgID: org.ID, Name: "P", Slug: "p"}
	svc := control.Service{ID: control.NewID(), OrgID: org.ID, ProjectID: project.ID, Name: "api"}
	env := control.Environment{ID: control.NewID(), OrgID: org.ID, ProjectID: project.ID, ServiceID: svc.ID, Name: "production"}
	key := control.APIKey{ID: control.NewID(), OrgID: org.ID, ProjectID: project.ID, ServiceID: svc.ID, EnvironmentID: env.ID, Hash: "h", Kind: control.KeySecret, CreatedAt: t0}
	inv := control.Invitation{ID: control.NewID(), OrgID: org.ID, Email: "a@example.com", Role: control.RoleMember, TokenHash: "t", CreatedAt: t0, ExpiresAt: t0.Add(time.Hour)}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.Organizations().Create(ctx, org))
	must(s.Projects().Create(ctx, project))
	must(s.Services().Create(ctx, svc, []control.Environment{env}))
	must(s.APIKeys().Create(ctx, key))
	must(s.Invitations().Create(ctx, inv))
	must(s.Audit().Append(ctx, control.AuditEntry{ID: control.NewID(), OrgID: org.ID, Action: "x", CreatedAt: t0}))

	var k bson.M
	must(s.c(collAPIKeys).FindOne(ctx, byID(key.ID)).Decode(&k))
	if k["service_name"] != "api" || k["environment_name"] != "production" {
		t.Errorf("key document lacks the copied names: %v", k)
	}
	for _, absent := range []string{"revoked_at", "last_used_at"} {
		if _, ok := k[absent]; ok {
			t.Errorf("key document stores %s for a zero time", absent)
		}
	}
	var i invitationDoc
	must(s.c(collInvitations).FindOne(ctx, byID(inv.ID)).Decode(&i))
	if !i.PurgeAt.Equal(inv.ExpiresAt.Add(invitationPurgeDelay)) {
		t.Errorf("purge_at = %v", i.PurgeAt)
	}
	var a auditDoc
	must(s.c(collAudit).FindOne(ctx, d("org_id", org.ID)).Decode(&a))
	if !a.ExpireAt.Equal(t0.Add(48 * time.Hour)) {
		t.Errorf("audit expire_at = %v, want created_at + retention", a.ExpireAt)
	}
}

// TestNoOrphansWhenParentDeletedConcurrently races project creation against
// deleting the organization. Without the parent lock, a project could commit
// after the cascade ran and be left without an organization.
func TestNoOrphansWhenParentDeletedConcurrently(t *testing.T) {
	s := openTestStore(t, Options{})
	ctx := t.Context()
	for round := range 10 {
		org := control.Organization{ID: control.NewID(), Name: "Race", Slug: "race-" + uuid.NewV4().String()[:8]}
		if err := s.Organizations().Create(ctx, org); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				p := control.Project{ID: control.NewID(), OrgID: org.ID, Name: "P", Slug: "p-" + string(rune('a'+i))}
				if err := s.Projects().Create(ctx, p); err != nil && !errors.Is(err, control.ErrNotFound) {
					t.Errorf("round %d: create project: %v", round, err)
				}
			})
		}
		wg.Go(func() {
			if err := s.Organizations().Delete(ctx, org.ID); err != nil {
				t.Errorf("round %d: delete org: %v", round, err)
			}
		})
		wg.Wait()
		n, err := s.c(collProjects).CountDocuments(ctx, d("org_id", org.ID))
		if err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("round %d: %d projects left without their organization", round, n)
		}
	}
}

func TestNoMigrate(t *testing.T) {
	c := testClient(t)
	db := "observeflow_test_" + uuid.NewV4().String()[:8]
	t.Cleanup(func() { _ = c.Database(db).Drop(context.Background()) })

	// A database that was never migrated.
	if _, err := OpenWithClient(t.Context(), c, Options{Database: db, NoMigrate: true}); !errors.Is(err, ErrMigrationsPending) {
		t.Fatalf("NoMigrate on a new database = %v, want ErrMigrationsPending", err)
	}
	names, err := c.Database(db).ListCollectionNames(t.Context(), bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 0 {
		t.Errorf("NoMigrate created collections: %v", names)
	}

	s, err := OpenWithClient(t.Context(), c, Options{Database: db})
	if err != nil {
		t.Fatal(err)
	}
	if from, to := s.Migrated(); from != 0 || to != SchemaVersion() {
		t.Errorf("Migrated() = %d, %d; want 0, %d", from, to, SchemaVersion())
	}
	s, err = OpenWithClient(t.Context(), c, Options{Database: db, NoMigrate: true})
	if err != nil {
		t.Fatalf("NoMigrate on a migrated database: %v", err)
	}
	if from, to := s.Migrated(); from != SchemaVersion() || to != SchemaVersion() {
		t.Errorf("Migrated() = %d, %d", from, to)
	}
}

func TestMigrationBackfillsKeyProjectSlugs(t *testing.T) {
	s := openTestStore(t, Options{})
	ctx := t.Context()
	org := control.Organization{ID: control.NewID(), Name: "A", Slug: "a"}
	p := control.Project{ID: control.NewID(), OrgID: org.ID, Name: "Booking", Slug: "booking"}
	svc := control.Service{ID: control.NewID(), OrgID: org.ID, ProjectID: p.ID, Name: "api"}
	env := control.Environment{ID: control.NewID(), OrgID: org.ID, ProjectID: p.ID, ServiceID: svc.ID, Name: "production"}
	k := control.APIKey{ID: control.NewID(), OrgID: org.ID, ProjectID: p.ID, ServiceID: svc.ID, EnvironmentID: env.ID, Hash: "h", Kind: control.KeySecret}
	for _, err := range []error{s.Organizations().Create(ctx, org), s.Projects().Create(ctx, p), s.Services().Create(ctx, svc, []control.Environment{env}), s.APIKeys().Create(ctx, k)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	// Make the database look like schema version 1: no project_slug on keys.
	if _, err := s.c(collAPIKeys).UpdateOne(ctx, byID(k.ID), d("$unset", d("project_slug", ""))); err != nil {
		t.Fatal(err)
	}
	if _, err := s.c(collInstallation).UpdateOne(ctx, byID(installationID), set(d("schema_version", 1))); err != nil {
		t.Fatal(err)
	}
	s2, err := OpenWithClient(ctx, s.client, Options{Database: s.db.Name()})
	if err != nil {
		t.Fatal(err)
	}
	if from, to := s2.Migrated(); from != 1 || to != SchemaVersion() {
		t.Errorf("Migrated() = %d, %d; want 1, %d", from, to, SchemaVersion())
	}
	scope, err := s2.APIKeys().LookupByHash(ctx, "h")
	if err != nil || scope.Project != "booking" {
		t.Errorf("scope after migration = %+v, %v; want project booking", scope, err)
	}
}

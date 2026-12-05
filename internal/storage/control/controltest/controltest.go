// Package controltest checks that a control.Store meets the contract described
// in package control. Every adapter runs it.
package controltest

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// NewStore returns an empty store for one subtest. The adapter decides how
// isolated that is (a new in-memory store, a fresh database...).
type NewStore func(t *testing.T) control.Store

var t0 = time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)

// Run checks the store returned by newStore.
func Run(t *testing.T, newStore NewStore) {
	tests := []struct {
		name string
		fn   func(t *testing.T, s control.Store)
	}{
		{"installation is initialized once", testInstallation},
		{"users", testUsers},
		{"sessions", testSessions},
		{"tokens", testTokens},
		{"organizations", testOrganizations},
		{"members", testMembers},
		{"invitations", testInvitations},
		{"tenant isolation", testTenantIsolation},
		{"references", testReferences},
		{"unique names", testUniqueNames},
		{"delete service cascades", testDeleteService},
		{"delete project cascades", testDeleteProject},
		{"delete organization cascades", testDeleteOrganization},
		{"api keys", testAPIKeys},
		{"alert rules and destinations", testAlertRules},
		{"issue states", testIssueStates},
		{"alert incidents", testAlertIncidents},
		{"leases", testLeases},
		{"audit log", testAuditLog},
		{"transactions", testTransactions},
		{"returned records are copies", testCopies},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newStore(t)
			tc.fn(t, s)
		})
	}
}

// ---------------------------------------------------------------- helpers

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got error %v, want %v", err, target)
	}
}

func wantConflict(t *testing.T, err error, field string) {
	t.Helper()
	var ce *control.ConflictError
	if !errors.As(err, &ce) {
		t.Fatalf("got error %v, want a conflict on %q", err, field)
	}
	if ce.Field != field {
		t.Fatalf("conflict on %q, want %q", ce.Field, field)
	}
}

func ptr[T any](v T) *T { return &v }

// world is one organization with a user, a project, a service, an
// environment and a key, created through the store under test.
type world struct {
	org     control.Organization
	user    control.User
	project control.Project
	service control.Service
	env     control.Environment
	key     control.APIKey
}

var seq struct {
	sync.Mutex
	n int
}

func unique(prefix string) string {
	seq.Lock()
	defer seq.Unlock()
	seq.n++
	return prefix + "-" + strings.ToLower(control.NewID()[24:]) + "-" + string(rune('a'+seq.n%26))
}

func newWorld(t *testing.T, s control.Store) world {
	t.Helper()
	ctx := t.Context()
	w := world{}
	w.org = control.Organization{ID: control.NewID(), Name: "Acme", Slug: unique("acme"), CreatedAt: t0,
		Settings: control.OrgSettings{RequireEmailVerification: true, AllowedEmailDomains: []string{"example.com"}, DefaultMemberRole: control.RoleMember}}
	must(t, s.Organizations().Create(ctx, w.org))
	w.user = control.User{ID: control.NewID(), Email: unique("user") + "@example.com", Name: "Alex", PasswordHash: "$argon2id$x", CreatedAt: t0}
	must(t, s.Users().Create(ctx, w.user))
	must(t, s.Members().Add(ctx, control.Membership{ID: control.NewID(), OrgID: w.org.ID, UserID: w.user.ID, Role: control.RoleOwner, JoinedAt: t0}))
	w.project = control.Project{ID: control.NewID(), OrgID: w.org.ID, Name: "Platform", Slug: "platform", CreatedAt: t0}
	must(t, s.Projects().Create(ctx, w.project))
	w.service = control.Service{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, Name: "booking-api", CreatedAt: t0,
		Integration: control.Integration{Language: "go", Framework: "gin", SDKName: "observeflow-go", SDKVersion: "0.1.0"}}
	w.env = control.Environment{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, ServiceID: w.service.ID, Name: "production", CreatedAt: t0}
	must(t, s.Services().Create(ctx, w.service, []control.Environment{w.env}))
	w.key = newKey(w, unique("hash"))
	must(t, s.APIKeys().Create(ctx, w.key))
	return w
}

func newKey(w world, hash string) control.APIKey {
	return control.APIKey{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, ServiceID: w.service.ID, EnvironmentID: w.env.ID,
		Hash: hash, Prefix: "of_live_ab12", Name: "booking-api production", Kind: control.KeySecret, CreatedBy: w.user.ID, CreatedByName: w.user.Name, CreatedAt: t0}
}

// ---------------------------------------------------------------- installation

func testInstallation(t *testing.T, s control.Store) {
	ctx := t.Context()
	inst, err := s.Installation().Get(ctx)
	must(t, err)
	if inst.Initialized() || inst.PublicSignup {
		t.Fatalf("new installation = %+v, want zero", inst)
	}
	must(t, s.Installation().SetPublicSignup(ctx, true))

	// Racing setups: exactly one wins.
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Go(func() { errs[i] = s.Installation().MarkInitialized(ctx, t0) })
	}
	wg.Wait()
	ok := 0
	for _, err := range errs {
		if err == nil {
			ok++
		} else {
			wantConflict(t, err, "initialized")
		}
	}
	if ok != 1 {
		t.Fatalf("%d setups succeeded, want 1", ok)
	}
	inst, err = s.Installation().Get(ctx)
	must(t, err)
	if !inst.InitializedAt.Equal(t0) || !inst.PublicSignup {
		t.Errorf("installation = %+v", inst)
	}
}

// ---------------------------------------------------------------- users

func testUsers(t *testing.T, s control.Store) {
	ctx := t.Context()
	u := control.User{ID: control.NewID(), Email: "  Alex@Example.COM ", Name: "Alex", PasswordHash: "h1", CreatedAt: t0}
	must(t, s.Users().Create(ctx, u))
	got, err := s.Users().GetByEmail(ctx, "ALEX@example.com")
	must(t, err)
	if got.ID != u.ID || got.Email != "alex@example.com" {
		t.Errorf("GetByEmail = %+v, want the user with a lower-cased email", got)
	}
	wantConflict(t, s.Users().Create(ctx, control.User{ID: control.NewID(), Email: "alex@EXAMPLE.com"}), "email")
	wantErr(t, s.Users().Create(ctx, control.User{Email: "nobody@example.com"}), control.ErrInvalid)

	_, err = s.Users().Get(ctx, control.NewID())
	wantErr(t, err, control.ErrNotFound)
	_, err = s.Users().GetByEmail(ctx, "missing@example.com")
	wantErr(t, err, control.ErrNotFound)

	updated, err := s.Users().Update(ctx, u.ID, control.UserUpdate{Name: ptr("Alex M"), EmailVerifiedAt: ptr(t0)})
	must(t, err)
	if updated.Name != "Alex M" || !updated.EmailVerifiedAt.Equal(t0) || updated.PasswordHash != "h1" || updated.UpdatedAt.IsZero() {
		t.Errorf("Update = %+v", updated)
	}
	_, err = s.Users().Update(ctx, control.NewID(), control.UserUpdate{Name: ptr("x")})
	wantErr(t, err, control.ErrNotFound)
}

// ---------------------------------------------------------------- sessions and tokens

func testSessions(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	other := control.User{ID: control.NewID(), Email: unique("other") + "@example.com", CreatedAt: t0}
	must(t, s.Users().Create(ctx, other))
	mk := func(hash string, user control.ID) control.Session {
		return control.Session{TokenHash: hash, UserID: user, CreatedAt: t0, LastSeenAt: t0, ExpiresAt: t0.Add(time.Hour)}
	}
	must(t, s.Sessions().Create(ctx, mk("s1", w.user.ID)))
	must(t, s.Sessions().Create(ctx, mk("s2", w.user.ID)))
	must(t, s.Sessions().Create(ctx, mk("s3", other.ID)))
	wantConflict(t, s.Sessions().Create(ctx, mk("s1", w.user.ID)), "token")
	wantErr(t, s.Sessions().Create(ctx, mk("s4", control.NewID())), control.ErrNotFound)

	if _, err := s.Sessions().Get(ctx, "s1", t0.Add(time.Minute)); err != nil {
		t.Fatalf("Get live session: %v", err)
	}
	_, err := s.Sessions().Get(ctx, "s1", t0.Add(time.Hour))
	wantErr(t, err, control.ErrNotFound)

	must(t, s.Sessions().Touch(ctx, "s1", t0.Add(30*time.Minute), t0.Add(2*time.Hour)))
	got, err := s.Sessions().Get(ctx, "s1", t0.Add(90*time.Minute))
	must(t, err)
	if !got.LastSeenAt.Equal(t0.Add(30 * time.Minute)) {
		t.Errorf("LastSeenAt = %v", got.LastSeenAt)
	}

	list, err := s.Sessions().ListByUser(ctx, w.user.ID, t0.Add(time.Minute))
	must(t, err)
	if len(list) != 2 || list[0].TokenHash != "s1" {
		t.Errorf("ListByUser = %+v, want s1 and s2", list)
	}
	if list, _ := s.Sessions().ListByUser(ctx, w.user.ID, t0.Add(3*time.Hour)); len(list) != 0 {
		t.Errorf("ListByUser after expiry = %d sessions", len(list))
	}

	must(t, s.Sessions().DeleteByUser(ctx, w.user.ID, "s1"))
	if _, err := s.Sessions().Get(ctx, "s1", t0); err != nil {
		t.Errorf("the kept session was deleted: %v", err)
	}
	_, err = s.Sessions().Get(ctx, "s2", t0)
	wantErr(t, err, control.ErrNotFound)
	if _, err := s.Sessions().Get(ctx, "s3", t0); err != nil {
		t.Errorf("another user's session was deleted: %v", err)
	}
	must(t, s.Sessions().Delete(ctx, "s1"))
	_, err = s.Sessions().Get(ctx, "s1", t0)
	wantErr(t, err, control.ErrNotFound)
}

func testTokens(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	tok := control.Token{Hash: "t1", Kind: control.TokenResetPassword, UserID: w.user.ID, CreatedAt: t0, ExpiresAt: t0.Add(time.Hour)}
	must(t, s.Tokens().Create(ctx, tok))
	wantConflict(t, s.Tokens().Create(ctx, tok), "token")

	_, err := s.Tokens().Consume(ctx, "t1", control.TokenVerifyEmail, t0)
	wantErr(t, err, control.ErrNotFound)
	_, err = s.Tokens().Consume(ctx, "t1", control.TokenResetPassword, t0.Add(time.Hour))
	wantErr(t, err, control.ErrNotFound)
	got, err := s.Tokens().Consume(ctx, "t1", control.TokenResetPassword, t0)
	must(t, err)
	if got.UserID != w.user.ID {
		t.Errorf("Consume = %+v", got)
	}
	_, err = s.Tokens().Consume(ctx, "t1", control.TokenResetPassword, t0)
	wantErr(t, err, control.ErrNotFound)

	must(t, s.Tokens().Create(ctx, control.Token{Hash: "t2", Kind: control.TokenVerifyEmail, UserID: w.user.ID, ExpiresAt: t0.Add(time.Hour)}))
	must(t, s.Tokens().Create(ctx, control.Token{Hash: "t3", Kind: control.TokenResetPassword, UserID: w.user.ID, ExpiresAt: t0.Add(time.Hour)}))
	must(t, s.Tokens().DeleteByUser(ctx, w.user.ID, control.TokenVerifyEmail))
	_, err = s.Tokens().Consume(ctx, "t2", control.TokenVerifyEmail, t0)
	wantErr(t, err, control.ErrNotFound)
	if _, err := s.Tokens().Consume(ctx, "t3", control.TokenResetPassword, t0); err != nil {
		t.Errorf("a token of another kind was deleted: %v", err)
	}
}

// ---------------------------------------------------------------- organizations and members

func testOrganizations(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	wantConflict(t, s.Organizations().Create(ctx, control.Organization{ID: control.NewID(), Name: "Copy", Slug: strings.ToUpper(w.org.Slug)}), "slug")

	got, err := s.Organizations().GetBySlug(ctx, strings.ToUpper(w.org.Slug))
	must(t, err)
	if got.ID != w.org.ID || !slices.Equal(got.Settings.AllowedEmailDomains, []string{"example.com"}) {
		t.Errorf("GetBySlug = %+v", got)
	}
	settings := got.Settings
	settings.AllowedEmailDomains = []string{"example.org"}
	settings.DefaultMemberRole = control.RoleViewer
	updated, err := s.Organizations().Update(ctx, w.org.ID, control.OrganizationUpdate{Name: ptr("Acme Corp"), Settings: &settings})
	must(t, err)
	if updated.Name != "Acme Corp" || updated.Settings.DefaultMemberRole != control.RoleViewer || updated.Slug != w.org.Slug {
		t.Errorf("Update = %+v", updated)
	}
	_, err = s.Organizations().Get(ctx, control.NewID())
	wantErr(t, err, control.ErrNotFound)
}

func testMembers(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	bob := control.User{ID: control.NewID(), Email: unique("bob") + "@example.com", Name: "Bob", CreatedAt: t0}
	must(t, s.Users().Create(ctx, bob))
	m := control.Membership{ID: control.NewID(), OrgID: w.org.ID, UserID: bob.ID, Role: control.RoleViewer, JoinedAt: t0}
	must(t, s.Members().Add(ctx, m))
	wantConflict(t, s.Members().Add(ctx, control.Membership{ID: control.NewID(), OrgID: w.org.ID, UserID: bob.ID, Role: control.RoleAdmin}), "member")
	wantErr(t, s.Members().Add(ctx, control.Membership{ID: control.NewID(), OrgID: control.NewID(), UserID: bob.ID, Role: control.RoleAdmin}), control.ErrNotFound)
	wantErr(t, s.Members().Add(ctx, control.Membership{ID: control.NewID(), OrgID: w.org.ID, UserID: control.NewID(), Role: control.RoleAdmin}), control.ErrNotFound)
	wantErr(t, s.Members().Add(ctx, control.Membership{ID: control.NewID(), OrgID: w.org.ID, UserID: bob.ID, Role: "boss"}), control.ErrInvalid)

	list, err := s.Members().ListByOrg(ctx, w.org.ID)
	must(t, err)
	if len(list) != 2 || list[1].User.Name != "Bob" || list[1].Role != control.RoleViewer {
		t.Fatalf("ListByOrg = %+v", list)
	}
	byUser, err := s.Members().ListByUser(ctx, bob.ID)
	must(t, err)
	if len(byUser) != 1 || byUser[0].Organization.ID != w.org.ID {
		t.Fatalf("ListByUser = %+v", byUser)
	}

	n, err := s.Members().CountOwners(ctx, w.org.ID)
	must(t, err)
	if n != 1 {
		t.Errorf("CountOwners = %d, want 1", n)
	}
	must(t, s.Members().SetRole(ctx, w.org.ID, bob.ID, control.RoleOwner))
	n, err = s.Members().CountOwners(ctx, w.org.ID)
	must(t, err)
	if n != 2 {
		t.Errorf("CountOwners after promotion = %d, want 2", n)
	}
	must(t, s.Members().Remove(ctx, w.org.ID, bob.ID))
	_, err = s.Members().Get(ctx, w.org.ID, bob.ID)
	wantErr(t, err, control.ErrNotFound)
	wantErr(t, s.Members().Remove(ctx, w.org.ID, bob.ID), control.ErrNotFound)
}

func testInvitations(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	inv := control.Invitation{ID: control.NewID(), OrgID: w.org.ID, Email: "Dana@Example.com", Role: control.RoleMember, TokenHash: "inv1",
		InvitedBy: w.user.ID, InvitedByName: w.user.Name, Status: control.InvitationPending, CreatedAt: t0, ExpiresAt: t0.Add(7 * 24 * time.Hour)}
	must(t, s.Invitations().Create(ctx, inv))
	dup := inv
	dup.ID, dup.TokenHash, dup.Email = control.NewID(), "inv2", "dana@example.COM"
	wantConflict(t, s.Invitations().Create(ctx, dup), "email")
	dupToken := inv
	dupToken.ID, dupToken.Email = control.NewID(), "erin@example.com"
	wantConflict(t, s.Invitations().Create(ctx, dupToken), "token")

	got, err := s.Invitations().GetByToken(ctx, "inv1")
	must(t, err)
	if got.Email != "dana@example.com" || got.OrgID != w.org.ID {
		t.Errorf("GetByToken = %+v", got)
	}

	must(t, s.Invitations().Transition(ctx, w.org.ID, inv.ID, control.InvitationPending, control.InvitationAccepted))
	wantConflict(t, s.Invitations().Transition(ctx, w.org.ID, inv.ID, control.InvitationPending, control.InvitationAccepted), "status")

	// Once the first is no longer pending, the same email can be invited again.
	must(t, s.Invitations().Create(ctx, dup))
	pending, err := s.Invitations().ListPending(ctx, w.org.ID)
	must(t, err)
	if len(pending) != 1 || pending[0].ID != dup.ID {
		t.Errorf("ListPending = %+v", pending)
	}
}

// ---------------------------------------------------------------- tenancy

// testTenantIsolation uses one organization's IDs with another organization's
// ID: every call must behave as if the record did not exist, and change nothing.
func testTenantIsolation(t *testing.T, s control.Store) {
	ctx := t.Context()
	a := newWorld(t, s)
	b := newWorld(t, s)
	notFound := func(name string, err error) {
		t.Helper()
		if !errors.Is(err, control.ErrNotFound) {
			t.Errorf("%s across organizations: got %v, want ErrNotFound", name, err)
		}
	}
	_, err := s.Projects().Get(ctx, b.org.ID, a.project.ID)
	notFound("Projects.Get", err)
	_, err = s.Projects().Update(ctx, b.org.ID, a.project.ID, control.ProjectUpdate{Name: ptr("stolen")})
	notFound("Projects.Update", err)
	notFound("Projects.Delete", s.Projects().Delete(ctx, b.org.ID, a.project.ID))
	_, err = s.Services().Get(ctx, b.org.ID, a.service.ID)
	notFound("Services.Get", err)
	_, err = s.Services().Update(ctx, b.org.ID, a.service.ID, control.ServiceUpdate{Description: ptr("x")})
	notFound("Services.Update", err)
	notFound("Services.Delete", s.Services().Delete(ctx, b.org.ID, a.service.ID))
	_, err = s.Environments().Get(ctx, b.org.ID, a.env.ID)
	notFound("Environments.Get", err)
	notFound("Environments.Delete", s.Environments().Delete(ctx, b.org.ID, a.env.ID))
	_, err = s.APIKeys().Get(ctx, b.org.ID, a.key.ID)
	notFound("APIKeys.Get", err)
	notFound("APIKeys.Revoke", s.APIKeys().Revoke(ctx, b.org.ID, a.key.ID, t0))
	_, err = s.Members().Get(ctx, b.org.ID, a.user.ID)
	notFound("Members.Get", err)

	// Creating children under another organization's parent fails too.
	notFound("Services.Create", s.Services().Create(ctx, control.Service{ID: control.NewID(), OrgID: b.org.ID, ProjectID: a.project.ID, Name: "sneaky"}, nil))
	notFound("Environments.Create", s.Environments().Create(ctx, control.Environment{ID: control.NewID(), OrgID: b.org.ID, ProjectID: a.project.ID, ServiceID: a.service.ID, Name: "qa"}))
	k := newKey(a, unique("hash"))
	k.OrgID = b.org.ID
	notFound("APIKeys.Create", s.APIKeys().Create(ctx, k))

	if l, err := s.Services().ListByProject(ctx, b.org.ID, a.project.ID); err != nil || len(l) != 0 {
		t.Errorf("Services.ListByProject across organizations = %d records, %v", len(l), err)
	}
	if l, err := s.APIKeys().ListByProject(ctx, b.org.ID, a.project.ID); err != nil || len(l) != 0 {
		t.Errorf("APIKeys.ListByProject across organizations = %d records, %v", len(l), err)
	}
	if l, err := s.Environments().ListByService(ctx, b.org.ID, a.service.ID); err != nil || len(l) != 0 {
		t.Errorf("Environments.ListByService across organizations = %d records, %v", len(l), err)
	}

	// Nothing of a's changed.
	p, err := s.Projects().Get(ctx, a.org.ID, a.project.ID)
	must(t, err)
	if p.Name != "Platform" {
		t.Errorf("project renamed across organizations: %q", p.Name)
	}
	if _, err := s.APIKeys().LookupByHash(ctx, a.key.Hash); err != nil {
		t.Errorf("key revoked across organizations: %v", err)
	}
}

func testReferences(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	wantErr(t, s.Projects().Create(ctx, control.Project{ID: control.NewID(), OrgID: control.NewID(), Name: "x", Slug: "x"}), control.ErrNotFound)
	wantErr(t, s.Services().Create(ctx, control.Service{ID: control.NewID(), OrgID: w.org.ID, ProjectID: control.NewID(), Name: "x"}, nil), control.ErrNotFound)

	// A child naming a different parent than the one it is created under.
	svcID := control.NewID()
	wantErr(t, s.Services().Create(ctx, control.Service{ID: svcID, OrgID: w.org.ID, ProjectID: w.project.ID, Name: "worker"},
		[]control.Environment{{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, ServiceID: control.NewID(), Name: "production"}}), control.ErrInvalid)
	wantErr(t, s.Services().Create(ctx, control.Service{ID: svcID, OrgID: w.org.ID, ProjectID: w.project.ID, Name: "worker"},
		[]control.Environment{
			{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, ServiceID: svcID, Name: "prod"},
			{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, ServiceID: svcID, Name: "PROD"},
		}), control.ErrInvalid)
	_, err := s.Services().Get(ctx, w.org.ID, svcID)
	wantErr(t, err, control.ErrNotFound) // nothing half-created

	k := newKey(w, unique("hash"))
	k.ServiceID = control.NewID()
	wantErr(t, s.APIKeys().Create(ctx, k), control.ErrInvalid)
}

func testUniqueNames(t *testing.T, s control.Store) {
	ctx := t.Context()
	a := newWorld(t, s)
	b := newWorld(t, s) // b has a project with the same slug: allowed, different org
	wantConflict(t, s.Projects().Create(ctx, control.Project{ID: control.NewID(), OrgID: a.org.ID, Name: "Again", Slug: "PLATFORM"}), "slug")
	wantConflict(t, s.Services().Create(ctx, control.Service{ID: control.NewID(), OrgID: a.org.ID, ProjectID: a.project.ID, Name: "Booking-API"}, nil), "name")
	wantConflict(t, s.Environments().Create(ctx, control.Environment{ID: control.NewID(), OrgID: a.org.ID, ProjectID: a.project.ID, ServiceID: a.service.ID, Name: "Production"}), "name")
	dupHash := newKey(b, a.key.Hash)
	wantConflict(t, s.APIKeys().Create(ctx, dupHash), "hash")

	// Same service name in another project of the same org is fine.
	p2 := control.Project{ID: control.NewID(), OrgID: a.org.ID, Name: "Other", Slug: "other"}
	must(t, s.Projects().Create(ctx, p2))
	must(t, s.Services().Create(ctx, control.Service{ID: control.NewID(), OrgID: a.org.ID, ProjectID: p2.ID, Name: "booking-api"}, nil))
}

// ---------------------------------------------------------------- cascades

func addRule(t *testing.T, s control.Store, w world, serviceID control.ID, dests ...control.ID) control.AlertRule {
	t.Helper()
	r := control.AlertRule{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, Name: "errors", Type: control.AlertErrorRate,
		ServiceID: serviceID, Threshold: 2, WindowMinutes: 5, Severity: control.AlertCritical, DestinationIDs: dests, Enabled: true, CreatedAt: t0}
	must(t, s.AlertRules().Create(t.Context(), r))
	return r
}

func testDeleteService(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	sibling := control.Service{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, Name: "web-app"}
	siblingEnv := control.Environment{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, ServiceID: sibling.ID, Name: "production"}
	must(t, s.Services().Create(ctx, sibling, []control.Environment{siblingEnv}))
	scoped := addRule(t, s, w, w.service.ID)
	projectWide := addRule(t, s, w, "")

	must(t, s.Services().Delete(ctx, w.org.ID, w.service.ID))
	_, err := s.Environments().Get(ctx, w.org.ID, w.env.ID)
	wantErr(t, err, control.ErrNotFound)
	_, err = s.APIKeys().Get(ctx, w.org.ID, w.key.ID)
	wantErr(t, err, control.ErrNotFound)
	_, err = s.APIKeys().LookupByHash(ctx, w.key.Hash)
	wantErr(t, err, control.ErrNotFound)
	_, err = s.AlertRules().Get(ctx, w.org.ID, scoped.ID)
	wantErr(t, err, control.ErrNotFound)
	if _, err := s.AlertRules().Get(ctx, w.org.ID, projectWide.ID); err != nil {
		t.Errorf("project-wide rule deleted with a service: %v", err)
	}
	if _, err := s.Environments().Get(ctx, w.org.ID, siblingEnv.ID); err != nil {
		t.Errorf("sibling service's environment deleted: %v", err)
	}
}

func testDeleteProject(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	other := control.Project{ID: control.NewID(), OrgID: w.org.ID, Name: "Other", Slug: "other"}
	must(t, s.Projects().Create(ctx, other))
	rule := addRule(t, s, w, "")
	must(t, s.IssueStates().Put(ctx, control.IssueState{OrgID: w.org.ID, ProjectID: w.project.ID, Fingerprint: "f1", Status: control.IssueResolved}))
	must(t, s.AlertIncidents().Create(ctx, control.AlertIncident{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, RuleID: rule.ID, TriggeredAt: t0}))

	must(t, s.Projects().Delete(ctx, w.org.ID, w.project.ID))
	_, err := s.Services().Get(ctx, w.org.ID, w.service.ID)
	wantErr(t, err, control.ErrNotFound)
	_, err = s.APIKeys().LookupByHash(ctx, w.key.Hash)
	wantErr(t, err, control.ErrNotFound)
	_, err = s.AlertRules().Get(ctx, w.org.ID, rule.ID)
	wantErr(t, err, control.ErrNotFound)
	_, err = s.IssueStates().Get(ctx, w.org.ID, w.project.ID, "f1")
	wantErr(t, err, control.ErrNotFound)
	if got, _ := s.AlertIncidents().ListByProject(ctx, w.org.ID, w.project.ID, t0.Add(-time.Hour), t0.Add(time.Hour), 10); len(got) != 0 {
		t.Errorf("incidents of a deleted project remain: %+v", got)
	}
	if _, err := s.Projects().Get(ctx, w.org.ID, other.ID); err != nil {
		t.Errorf("sibling project deleted: %v", err)
	}
}

func testDeleteOrganization(t *testing.T, s control.Store) {
	ctx := t.Context()
	a := newWorld(t, s)
	b := newWorld(t, s)
	must(t, s.Audit().Append(ctx, control.AuditEntry{ID: control.NewID(), OrgID: a.org.ID, Action: "project.created", CreatedAt: t0}))
	must(t, s.Destinations().Create(ctx, control.Destination{ID: control.NewID(), OrgID: a.org.ID, Type: control.DestinationEmail, Name: "oncall", Target: "oncall@example.com"}))

	must(t, s.Organizations().Delete(ctx, a.org.ID))
	_, err := s.Organizations().Get(ctx, a.org.ID)
	wantErr(t, err, control.ErrNotFound)
	_, err = s.Members().Get(ctx, a.org.ID, a.user.ID)
	wantErr(t, err, control.ErrNotFound)
	_, err = s.APIKeys().LookupByHash(ctx, a.key.Hash)
	wantErr(t, err, control.ErrNotFound)
	if l, err := s.Projects().List(ctx, a.org.ID); err != nil || len(l) != 0 {
		t.Errorf("projects after org delete: %v %v", l, err)
	}
	if l, err := s.Destinations().List(ctx, a.org.ID); err != nil || len(l) != 0 {
		t.Errorf("destinations after org delete: %v %v", l, err)
	}
	if l, err := s.Audit().List(ctx, a.org.ID, "", 10); err != nil || len(l) != 0 {
		t.Errorf("audit entries after org delete: %v %v", l, err)
	}
	if _, err := s.Users().Get(ctx, a.user.ID); err != nil {
		t.Errorf("user deleted with an organization: %v", err)
	}
	if _, err := s.APIKeys().LookupByHash(ctx, b.key.Hash); err != nil {
		t.Errorf("other organization's key affected: %v", err)
	}
}

// ---------------------------------------------------------------- keys

func testAPIKeys(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	scope, err := s.APIKeys().LookupByHash(ctx, w.key.Hash)
	must(t, err)
	want := control.KeyScope{KeyID: w.key.ID, OrgID: w.org.ID, ProjectID: w.project.ID, ServiceID: w.service.ID, EnvironmentID: w.env.ID,
		Project: "platform", Service: "booking-api", Environment: "production", Kind: control.KeySecret}
	if !reflect.DeepEqual(scope, want) {
		t.Errorf("LookupByHash = %+v, want %+v", scope, want)
	}
	_, err = s.APIKeys().LookupByHash(ctx, "unknown")
	wantErr(t, err, control.ErrNotFound)
	_, err = s.APIKeys().GetByHash(ctx, "unknown")
	wantErr(t, err, control.ErrNotFound)

	pub := newKey(w, unique("hash"))
	pub.Kind, pub.AllowedOrigins = control.KeyPublic, []string{"https://app.example.com"}
	must(t, s.APIKeys().Create(ctx, pub))
	scope, err = s.APIKeys().LookupByHash(ctx, pub.Hash)
	must(t, err)
	if scope.Kind != control.KeyPublic || !slices.Equal(scope.AllowedOrigins, pub.AllowedOrigins) {
		t.Errorf("public key scope = %+v", scope)
	}

	n, err := s.APIKeys().CountActiveByEnvironment(ctx, w.org.ID, w.env.ID)
	must(t, err)
	if n != 2 {
		t.Errorf("CountActiveByEnvironment = %d, want 2", n)
	}
	must(t, s.APIKeys().Revoke(ctx, w.org.ID, w.key.ID, t0))
	must(t, s.APIKeys().Revoke(ctx, w.org.ID, w.key.ID, t0.Add(time.Hour)))
	k, err := s.APIKeys().Get(ctx, w.org.ID, w.key.ID)
	must(t, err)
	if !k.RevokedAt.Equal(t0) {
		t.Errorf("RevokedAt = %v, want the first revocation time", k.RevokedAt)
	}
	_, err = s.APIKeys().LookupByHash(ctx, w.key.Hash)
	wantErr(t, err, control.ErrNotFound)
	if byHash, err := s.APIKeys().GetByHash(ctx, w.key.Hash); err != nil || byHash.ID != w.key.ID || !byHash.Revoked() {
		t.Errorf("GetByHash of a revoked key = %+v, %v; want it, revoked", byHash, err)
	}
	n, err = s.APIKeys().CountActiveByEnvironment(ctx, w.org.ID, w.env.ID)
	must(t, err)
	if n != 1 {
		t.Errorf("CountActiveByEnvironment after revoke = %d, want 1", n)
	}

	must(t, s.APIKeys().TouchLastUsed(ctx, map[control.ID]time.Time{pub.ID: t0.Add(2 * time.Minute), control.NewID(): t0}))
	must(t, s.APIKeys().TouchLastUsed(ctx, map[control.ID]time.Time{pub.ID: t0.Add(time.Minute)}))
	k, err = s.APIKeys().Get(ctx, w.org.ID, pub.ID)
	must(t, err)
	if !k.LastUsedAt.Equal(t0.Add(2 * time.Minute)) {
		t.Errorf("LastUsedAt = %v, want it never to move backwards", k.LastUsedAt)
	}

	byService, err := s.APIKeys().ListByService(ctx, w.org.ID, w.service.ID)
	must(t, err)
	byProject, err := s.APIKeys().ListByProject(ctx, w.org.ID, w.project.ID)
	must(t, err)
	if len(byService) != 2 || len(byProject) != 2 || byService[0].ID != w.key.ID {
		t.Errorf("lists = %d by service, %d by project (oldest first)", len(byService), len(byProject))
	}
}

// ---------------------------------------------------------------- alerts, issues, audit

func testAlertRules(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	other := newWorld(t, s)
	d1 := control.Destination{ID: control.NewID(), OrgID: w.org.ID, Type: control.DestinationSlack, Name: "#alerts", Target: "https://hooks.slack.com/x"}
	d2 := control.Destination{ID: control.NewID(), OrgID: w.org.ID, Type: control.DestinationEmail, Name: "oncall", Target: "oncall@example.com"}
	foreign := control.Destination{ID: control.NewID(), OrgID: other.org.ID, Type: control.DestinationEmail, Name: "theirs", Target: "x@example.com"}
	for _, d := range []control.Destination{d1, d2, foreign} {
		must(t, s.Destinations().Create(ctx, d))
	}
	rule := addRule(t, s, w, w.service.ID, d1.ID, d2.ID)

	bad := rule
	bad.ID = control.NewID()
	bad.DestinationIDs = []control.ID{foreign.ID}
	wantErr(t, s.AlertRules().Create(ctx, bad), control.ErrNotFound)
	bad.DestinationIDs, bad.ServiceID = nil, other.service.ID
	wantErr(t, s.AlertRules().Create(ctx, bad), control.ErrNotFound)

	edit := rule
	edit.Name, edit.Threshold, edit.Enabled = "renamed", 5, false
	edit.ProjectID = control.NewID() // ignored: rules don't move between projects
	updated, err := s.AlertRules().Update(ctx, edit)
	must(t, err)
	if updated.Name != "renamed" || updated.Threshold != 5 || updated.Enabled || updated.ProjectID != w.project.ID || updated.UpdatedAt.IsZero() {
		t.Errorf("Update = %+v", updated)
	}

	must(t, s.Destinations().Delete(ctx, w.org.ID, d1.ID))
	got, err := s.AlertRules().Get(ctx, w.org.ID, rule.ID)
	must(t, err)
	if !slices.Equal(got.DestinationIDs, []control.ID{d2.ID}) {
		t.Errorf("DestinationIDs after deleting a destination = %v", got.DestinationIDs)
	}
	list, err := s.AlertRules().ListByProject(ctx, w.org.ID, w.project.ID)
	must(t, err)
	if len(list) != 1 {
		t.Errorf("ListByProject = %d rules", len(list))
	}
	must(t, s.AlertRules().Delete(ctx, w.org.ID, rule.ID))
	_, err = s.AlertRules().Get(ctx, w.org.ID, rule.ID)
	wantErr(t, err, control.ErrNotFound)
}

func testIssueStates(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	other := newWorld(t, s)
	_, err := s.IssueStates().Get(ctx, w.org.ID, w.project.ID, "f1")
	wantErr(t, err, control.ErrNotFound)
	must(t, s.IssueStates().Put(ctx, control.IssueState{OrgID: w.org.ID, ProjectID: w.project.ID, Fingerprint: "f1", Status: control.IssueResolved, UpdatedBy: w.user.ID, UpdatedAt: t0}))
	must(t, s.IssueStates().Put(ctx, control.IssueState{OrgID: w.org.ID, ProjectID: w.project.ID, Fingerprint: "f1", Status: control.IssueIgnored, AssigneeID: w.user.ID, UpdatedAt: t0}))
	must(t, s.IssueStates().Put(ctx, control.IssueState{OrgID: w.org.ID, ProjectID: w.project.ID, Fingerprint: "f2", Status: control.IssueUnresolved}))
	wantErr(t, s.IssueStates().Put(ctx, control.IssueState{OrgID: other.org.ID, ProjectID: w.project.ID, Fingerprint: "f3"}), control.ErrNotFound)

	got, err := s.IssueStates().Get(ctx, w.org.ID, w.project.ID, "f1")
	must(t, err)
	if got.Status != control.IssueIgnored || got.AssigneeID != w.user.ID {
		t.Errorf("Get after replace = %+v", got)
	}
	list, err := s.IssueStates().List(ctx, w.org.ID, w.project.ID, []string{"f1", "f2", "missing"})
	must(t, err)
	if len(list) != 2 {
		t.Errorf("List = %d states, want 2", len(list))
	}
	_, err = s.IssueStates().Get(ctx, other.org.ID, w.project.ID, "f1")
	wantErr(t, err, control.ErrNotFound)
}

func testAuditLog(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	var ids []control.ID
	for i := range 5 {
		id := control.NewID()
		ids = append(ids, id)
		must(t, s.Audit().Append(ctx, control.AuditEntry{ID: id, OrgID: w.org.ID, ActorID: w.user.ID, ActorName: "Alex", Action: "a", TargetLabel: string(rune('A' + i)), CreatedAt: t0}))
	}
	wantErr(t, s.Audit().Append(ctx, control.AuditEntry{ID: control.NewID(), OrgID: control.NewID()}), control.ErrNotFound)
	page, err := s.Audit().List(ctx, w.org.ID, "", 2)
	must(t, err)
	if len(page) != 2 || page[0].ID != ids[4] || page[1].ID != ids[3] {
		t.Fatalf("first page = %+v, want the two newest", page)
	}
	page, err = s.Audit().List(ctx, w.org.ID, page[1].ID, 10)
	must(t, err)
	if len(page) != 3 || page[0].ID != ids[2] || page[2].ID != ids[0] {
		t.Fatalf("second page = %+v", page)
	}
}

// ---------------------------------------------------------------- transactions

var errRollback = errors.New("roll back")

func testTransactions(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	p := control.Project{ID: control.NewID(), OrgID: w.org.ID, Name: "Tx", Slug: "tx"}

	err := s.WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		must(t, tx.Projects().Create(ctx, p))
		if _, err := tx.Projects().Get(ctx, w.org.ID, p.ID); err != nil {
			t.Errorf("a transaction does not see its own write: %v", err)
		}
		must(t, tx.APIKeys().Revoke(ctx, w.org.ID, w.key.ID, t0))
		return errRollback
	})
	wantErr(t, err, errRollback)
	_, err = s.Projects().Get(ctx, w.org.ID, p.ID)
	wantErr(t, err, control.ErrNotFound)
	if _, err := s.APIKeys().LookupByHash(ctx, w.key.Hash); err != nil {
		t.Errorf("a rolled-back revoke was kept: %v", err)
	}

	must(t, s.WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		return tx.Projects().Create(ctx, p)
	}))
	if _, err := s.Projects().Get(ctx, w.org.ID, p.ID); err != nil {
		t.Errorf("a committed write is missing: %v", err)
	}

	// A conflict ends the transaction: later calls fail, and WithTx fails
	// even when fn swallows the conflict (MongoDB fails the commit).
	err = s.WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.Projects().Create(ctx, control.Project{ID: control.NewID(), OrgID: w.org.ID, Name: "Dup", Slug: "tx"}); !errors.Is(err, control.ErrConflict) {
			t.Errorf("duplicate slug in a transaction: %v", err)
		}
		if _, err := tx.Projects().List(ctx, w.org.ID); err == nil {
			t.Error("a call after a conflict succeeded; the transaction should be aborted")
		}
		return nil
	})
	if err == nil {
		t.Error("WithTx succeeded after fn swallowed a conflict")
	}

	// A unique conflict inside a transaction rolls back its other writes.
	other := control.Project{ID: control.NewID(), OrgID: w.org.ID, Name: "Other", Slug: "other-tx"}
	err = s.WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.Projects().Create(ctx, other); err != nil {
			return err
		}
		return tx.Projects().Create(ctx, control.Project{ID: control.NewID(), OrgID: w.org.ID, Name: "Dup", Slug: "tx"})
	})
	wantConflict(t, err, "slug")
	_, err = s.Projects().Get(ctx, w.org.ID, other.ID)
	wantErr(t, err, control.ErrNotFound)
}

// ---------------------------------------------------------------- copies

func testCopies(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	k := newKey(w, unique("hash"))
	origins := []string{"https://a.example.com"}
	k.Kind, k.AllowedOrigins = control.KeyPublic, origins
	must(t, s.APIKeys().Create(ctx, k))
	origins[0] = "https://changed-by-caller.example.com"

	got, err := s.APIKeys().Get(ctx, w.org.ID, k.ID)
	must(t, err)
	if got.AllowedOrigins[0] != "https://a.example.com" {
		t.Fatalf("the store kept the caller's slice")
	}
	got.AllowedOrigins[0] = "https://changed-after-read.example.com"
	again, err := s.APIKeys().Get(ctx, w.org.ID, k.ID)
	must(t, err)
	if again.AllowedOrigins[0] != "https://a.example.com" {
		t.Fatalf("a returned record shares memory with the store")
	}

	org, err := s.Organizations().Get(ctx, w.org.ID)
	must(t, err)
	org.Settings.AllowedEmailDomains[0] = "evil.example"
	org2, err := s.Organizations().Get(ctx, w.org.ID)
	must(t, err)
	if org2.Settings.AllowedEmailDomains[0] != "example.com" {
		t.Fatalf("organization settings share memory with the store")
	}
}

func testAlertIncidents(t *testing.T, s control.Store) {
	ctx := t.Context()
	w := newWorld(t, s)
	other := newWorld(t, s)
	rule := addRule(t, s, w, "")
	disabled := addRule(t, s, other, "")
	disabled.Enabled = false
	_, err := s.AlertRules().Update(ctx, disabled)
	must(t, err)
	enabled, err := s.AlertRules().ListEnabled(ctx)
	must(t, err)
	if len(enabled) != 1 || enabled[0].ID != rule.ID {
		t.Errorf("ListEnabled = %+v", enabled)
	}

	inc := control.AlertIncident{ID: control.NewID(), OrgID: w.org.ID, ProjectID: w.project.ID, RuleID: rule.ID, RuleName: "Errors",
		RuleType: control.AlertErrorRate, Severity: control.AlertCritical, Value: "12.0% errors", TriggeredAt: t0,
		Pending: []control.ID{"d1", "d2"}, UpdatedAt: t0}
	must(t, s.AlertIncidents().Create(ctx, inc))
	second := inc
	second.ID = control.NewID()
	wantConflict(t, s.AlertIncidents().Create(ctx, second), "rule_id")
	missing := inc
	missing.ID, missing.ProjectID = control.NewID(), other.project.ID
	wantErr(t, s.AlertIncidents().Create(ctx, missing), control.ErrNotFound)

	active, err := s.AlertIncidents().Active(ctx)
	must(t, err)
	if len(active) != 1 || !reflect.DeepEqual(active[0], inc) {
		t.Fatalf("Active = %+v, want %+v", active, inc)
	}

	// Resolved with notifications pending: still active.
	inc.ResolvedAt, inc.Value, inc.Pending, inc.Attempts, inc.LastError, inc.UpdatedAt = t0.Add(30*time.Minute), "1.0% errors", []control.ID{"d2"}, 2, "timeout", t0.Add(30*time.Minute)
	inc.RuleName = "renamed" // not updated
	must(t, s.AlertIncidents().Update(ctx, inc))
	active, _ = s.AlertIncidents().Active(ctx)
	if len(active) != 1 || active[0].RuleName != "Errors" || active[0].Open() || active[0].Attempts != 2 || active[0].LastError != "timeout" || !reflect.DeepEqual(active[0].Pending, []control.ID{"d2"}) {
		t.Errorf("after resolving = %+v", active)
	}
	// The rule can open a new incident once the first is resolved.
	second.TriggeredAt = t0.Add(2 * time.Hour)
	must(t, s.AlertIncidents().Create(ctx, second))

	inc.Pending = nil
	must(t, s.AlertIncidents().Update(ctx, inc))
	active, _ = s.AlertIncidents().Active(ctx)
	if len(active) != 1 || active[0].ID != second.ID {
		t.Errorf("Active after delivery = %+v", active)
	}

	list := func(from, to time.Time) []control.ID {
		got, err := s.AlertIncidents().ListByProject(ctx, w.org.ID, w.project.ID, from, to, 10)
		must(t, err)
		var ids []control.ID
		for _, i := range got {
			ids = append(ids, i.ID)
		}
		return ids
	}
	if got := list(t0.Add(-time.Hour), t0.Add(3*time.Hour)); !slices.Equal(got, []control.ID{second.ID, inc.ID}) {
		t.Errorf("all = %v", got)
	}
	if got := list(t0.Add(time.Hour), t0.Add(3*time.Hour)); !slices.Equal(got, []control.ID{second.ID}) {
		t.Errorf("after the first resolved = %v", got)
	}
	if got := list(t0.Add(-time.Hour), t0.Add(time.Hour)); !slices.Equal(got, []control.ID{inc.ID}) {
		t.Errorf("before the second triggered = %v", got)
	}
	if got, _ := s.AlertIncidents().ListByProject(ctx, other.org.ID, w.project.ID, t0, t0.Add(3*time.Hour), 10); len(got) != 0 {
		t.Errorf("visible from another organization: %+v", got)
	}
	wantErr(t, s.AlertIncidents().Update(ctx, control.AlertIncident{ID: control.NewID(), OrgID: w.org.ID}), control.ErrNotFound)
}

func testLeases(t *testing.T, s control.Store) {
	ctx := t.Context()
	got := func(holder string, at time.Time) bool {
		t.Helper()
		ok, err := s.Leases().Acquire(ctx, "alerts", holder, time.Minute, at)
		must(t, err)
		return ok
	}
	if !got("a", t0) {
		t.Fatal("a could not take a free lease")
	}
	if got("b", t0.Add(30*time.Second)) {
		t.Error("b took a's valid lease")
	}
	if !got("a", t0.Add(45*time.Second)) {
		t.Error("a could not renew its lease")
	}
	if got("b", t0.Add(90*time.Second)) {
		t.Error("b took the renewed lease before it expired")
	}
	if !got("b", t0.Add(2*time.Minute)) {
		t.Error("b could not take the expired lease")
	}
	if ok, _ := s.Leases().Acquire(ctx, "other", "a", time.Minute, t0); !ok {
		t.Error("leases with different names interfere")
	}
}

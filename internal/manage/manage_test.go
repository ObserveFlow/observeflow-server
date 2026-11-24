package manage

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/mail"
	"github.com/ObserveFlow/observeflow-server/internal/setup"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control/memory"
)

// outbox records messages instead of sending them.
type outbox struct {
	mu       sync.Mutex
	msgs     []mail.Message
	delivers bool
}

func (o *outbox) Send(_ context.Context, m mail.Message) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.msgs = append(o.msgs, m)
	return nil
}
func (o *outbox) Delivers() bool { return o.delivers }

// lastToken returns the token in the last message to `to` containing path.
func (o *outbox) lastToken(t *testing.T, to, path string) string {
	t.Helper()
	o.mu.Lock()
	defer o.mu.Unlock()
	for i := len(o.msgs) - 1; i >= 0; i-- {
		m := o.msgs[i]
		if m.To != to {
			continue
		}
		at := strings.Index(m.Text, path+"?token=")
		if at < 0 {
			continue
		}
		rest := m.Text[at+len(path)+len("?token="):]
		tok, _, _ := strings.Cut(rest, "\n")
		v, _ := url.QueryUnescape(strings.TrimSpace(tok))
		return v
	}
	t.Fatalf("no %s link sent to %s", path, to)
	return ""
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

type env struct {
	t     *testing.T
	svc   *Service
	store control.Store
	mail  *outbox
	clk   *clock
	req   Request
}

func newEnv(t *testing.T) *env {
	store := memory.New()
	ob := &outbox{delivers: true}
	clk := &clock{t: time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)}
	svc := New(Options{Store: store, Mailer: ob, Now: clk.now, Version: "test",
		Auth: config.Auth{SessionIdleTimeout: config.Duration(12 * time.Hour), SessionAbsoluteTimeout: config.Duration(30 * 24 * time.Hour)}})
	return &env{t: t, svc: svc, store: store, mail: ob, clk: clk, req: Request{IP: "10.0.0.1", BaseURL: "https://of.example.com"}}
}

// admin runs setup and returns the owner and their organization.
func (e *env) admin() (Actor, control.Organization) {
	e.t.Helper()
	v, token, err := e.svc.Setup(e.t.Context(), e.req, setup.Admin{Name: "Riley", Email: "riley@example.com", Password: "correct-horse-9", OrgName: "Initech"})
	if err != nil {
		e.t.Fatalf("Setup: %v", err)
	}
	return e.actor(token), v.Memberships[0].Organization
}

func (e *env) actor(token string) Actor {
	e.t.Helper()
	a, err := e.svc.ResolveSession(e.t.Context(), token, e.req)
	if err != nil {
		e.t.Fatalf("ResolveSession: %v", err)
	}
	return a
}

// join invites email with role and signs up through the invitation.
func (e *env) join(owner Actor, org control.Organization, email string, role control.Role) Actor {
	e.t.Helper()
	if _, err := e.svc.CreateInvitation(e.t.Context(), owner, org.ID, email, role); err != nil {
		e.t.Fatalf("CreateInvitation: %v", err)
	}
	tok := e.mail.lastToken(e.t, email, "/accept-invite")
	_, session, err := e.svc.Signup(e.t.Context(), e.req, strings.Split(email, "@")[0], email, "another-pass-1", tok)
	if err != nil {
		e.t.Fatalf("Signup with invitation: %v", err)
	}
	return e.actor(session)
}

func wantKind(t *testing.T, err error, kind Kind, code string) {
	t.Helper()
	var me *Error
	if !errors.As(err, &me) {
		t.Fatalf("error = %v, want a manage.Error of kind %d", err, kind)
	}
	if me.Kind != kind || (code != "" && me.Code != code) {
		t.Fatalf("error = %+v, want kind %d code %q", me, kind, code)
	}
}

func TestSignupVerifyLoginReset(t *testing.T) {
	e := newEnv(t)
	owner, _ := e.admin()
	ctx := t.Context()

	_, _, err := e.svc.Signup(ctx, e.req, "Pat", "pat@example.com", "long-enough-1", "")
	wantKind(t, err, KindForbidden, "signup_disabled")

	if _, err := e.svc.UpdateSystemSettings(ctx, owner, true); err != nil {
		t.Fatal(err)
	}
	v, token, err := e.svc.Signup(ctx, e.req, "Pat", "Pat@Example.com", "long-enough-1", "")
	if err != nil {
		t.Fatalf("Signup: %v", err)
	}
	if v.User.Email != "pat@example.com" || !v.User.EmailVerifiedAt.IsZero() {
		t.Errorf("new user = %+v", v.User)
	}
	pat := e.actor(token)
	_, err = e.svc.CreateOrg(ctx, pat, "Pat's Org")
	wantKind(t, err, KindForbidden, "email_unverified")

	_, _, err = e.svc.Signup(ctx, e.req, "Pat2", "pat@example.com", "long-enough-1", "")
	wantKind(t, err, KindConflict, "conflict")

	if err := e.svc.VerifyEmail(ctx, e.mail.lastToken(t, "pat@example.com", "/verify-email")); err != nil {
		t.Fatalf("VerifyEmail: %v", err)
	}
	wantKind(t, e.svc.VerifyEmail(ctx, "used-or-bogus"), KindInvalid, "invalid_token")

	_, _, err = e.svc.Login(ctx, e.req, "pat@example.com", "wrong-password")
	wantKind(t, err, KindUnauthenticated, "invalid_credentials")
	_, _, err = e.svc.Login(ctx, e.req, "nobody@example.com", "whatever-pass")
	wantKind(t, err, KindUnauthenticated, "invalid_credentials")
	_, second, err := e.svc.Login(ctx, e.req, "pat@example.com", "long-enough-1")
	if err != nil {
		t.Fatal(err)
	}
	pat = e.actor(second)
	if _, err := e.svc.CreateOrg(ctx, pat, "Pat's Org"); err != nil {
		t.Fatalf("CreateOrg after verifying: %v", err)
	}

	// Reset signs out every session.
	if err := e.svc.RequestPasswordReset(ctx, e.req, "pat@example.com"); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.RequestPasswordReset(ctx, e.req, "nobody@example.com"); err != nil {
		t.Error("reset for an unknown email must look the same as for a known one")
	}
	wantKind(t, e.svc.CompletePasswordReset(ctx, e.mail.lastToken(t, "pat@example.com", "/reset-password"), "short"), KindInvalid, "validation_failed")
	if err := e.svc.CompletePasswordReset(ctx, e.mail.lastToken(t, "pat@example.com", "/reset-password"), "brand-new-pass-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.ResolveSession(ctx, second, e.req); err == nil {
		t.Error("a session survived a password reset")
	}
	if _, _, err := e.svc.Login(ctx, e.req, "pat@example.com", "brand-new-pass-1"); err != nil {
		t.Errorf("login with the new password: %v", err)
	}
}

func TestSessionsSlideAndExpire(t *testing.T) {
	e := newEnv(t)
	_, _ = e.admin()
	ctx := t.Context()
	_, token, err := e.svc.Login(ctx, e.req, "riley@example.com", "correct-horse-9")
	if err != nil {
		t.Fatal(err)
	}
	// Activity every 11 hours keeps the 12 h idle timeout from firing...
	for range 5 {
		e.clk.add(11 * time.Hour)
		if _, err := e.svc.ResolveSession(ctx, token, e.req); err != nil {
			t.Fatalf("active session expired: %v", err)
		}
	}
	// ...but 13 idle hours end it.
	e.clk.add(13 * time.Hour)
	_, err = e.svc.ResolveSession(ctx, token, e.req)
	wantKind(t, err, KindUnauthenticated, "unauthenticated")

	// The absolute timeout ends even an active session.
	_, token, _ = e.svc.Login(ctx, e.req, "riley@example.com", "correct-horse-9")
	for i := 0; ; i++ {
		e.clk.add(11 * time.Hour)
		if _, err := e.svc.ResolveSession(ctx, token, e.req); err != nil {
			if i < 60 {
				t.Fatalf("expired after %d active periods, before 30 days", i)
			}
			break
		}
		if i > 70 {
			t.Fatal("an active session outlived the absolute timeout")
		}
	}
}

func TestSessionList(t *testing.T) {
	e := newEnv(t)
	owner, _ := e.admin()
	ctx := t.Context()
	_, other, _ := e.svc.Login(ctx, e.req, "riley@example.com", "correct-horse-9")
	list, err := e.svc.ListSessions(ctx, owner)
	if err != nil || len(list) != 2 {
		t.Fatalf("ListSessions = %v, %v", list, err)
	}
	var current, otherHandle string
	for _, s := range list {
		if s.Current {
			current = s.Handle
		} else {
			otherHandle = s.Handle
		}
		if len(s.Handle) != 16 || strings.Contains(owner.SessionHash, s.Handle) && !s.Current {
			t.Errorf("handle %q", s.Handle)
		}
	}
	if current == "" || otherHandle == "" {
		t.Fatalf("list = %+v", list)
	}
	if err := e.svc.RevokeSession(ctx, owner, otherHandle); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.ResolveSession(ctx, other, e.req); err == nil {
		t.Error("revoked session still works")
	}
	wantKind(t, e.svc.RevokeSession(ctx, owner, "0000000000000000"), KindNotFound, "not_found")
}

func TestRolesAndOutsiders(t *testing.T) {
	e := newEnv(t)
	owner, org := e.admin()
	viewer := e.join(owner, org, "vic@example.com", control.RoleViewer)
	member := e.join(owner, org, "mel@example.com", control.RoleMember)
	ctx := t.Context()

	// An outsider: own organization, can't see Initech at all (404, not 403).
	if _, err := e.svc.UpdateSystemSettings(ctx, owner, true); err != nil {
		t.Fatal(err)
	}
	_, tok, _ := e.svc.Signup(ctx, e.req, "Out", "out@example.com", "outsider-pass-1", "")
	_ = e.svc.VerifyEmail(ctx, e.mail.lastToken(t, "out@example.com", "/verify-email"))
	outsider := e.actor(tok)
	_, _, err := e.svc.GetOrg(ctx, outsider, org.ID)
	wantKind(t, err, KindNotFound, "not_found")
	_, err = e.svc.ListProjects(ctx, outsider, org.ID)
	wantKind(t, err, KindNotFound, "not_found")

	// Viewers read, members triage and edit alert rules, admins manage.
	if _, err := e.svc.ListProjects(ctx, viewer, org.ID); err != nil {
		t.Errorf("viewer listing projects: %v", err)
	}
	_, err = e.svc.CreateProject(ctx, viewer, org.ID, "Nope", "")
	wantKind(t, err, KindForbidden, "forbidden")
	_, err = e.svc.CreateProject(ctx, member, org.ID, "Nope", "")
	wantKind(t, err, KindForbidden, "forbidden")
	p, err := e.svc.CreateProject(ctx, owner, org.ID, "Platform", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.SetIssueState(ctx, member, org.ID, p.ID, "fp-1", control.IssueResolved, member.User.ID); err != nil {
		t.Errorf("member triaging: %v", err)
	}
	_, err = e.svc.SetIssueState(ctx, viewer, org.ID, p.ID, "fp-1", control.IssueResolved, "")
	wantKind(t, err, KindForbidden, "forbidden")
	_, err = e.svc.SetIssueState(ctx, member, org.ID, p.ID, "fp-1", control.IssueResolved, outsider.User.ID)
	wantKind(t, err, KindInvalid, "validation_failed")
	_, err = e.svc.CreateInvitation(ctx, member, org.ID, "x@example.com", control.RoleViewer)
	wantKind(t, err, KindForbidden, "forbidden")
	_, err = e.svc.ListAudit(ctx, member, org.ID, "", 10)
	wantKind(t, err, KindForbidden, "forbidden")
}

func TestOwnershipInvariants(t *testing.T) {
	e := newEnv(t)
	owner, org := e.admin()
	admin := e.join(owner, org, "ada@example.com", control.RoleAdmin)
	ctx := t.Context()

	_, err := e.svc.SetRole(ctx, admin, org.ID, admin.User.ID, control.RoleOwner)
	wantKind(t, err, KindForbidden, "forbidden")
	wantKind(t, e.svc.RemoveMember(ctx, admin, org.ID, owner.User.ID), KindForbidden, "forbidden")
	_, err = e.svc.SetRole(ctx, owner, org.ID, owner.User.ID, control.RoleAdmin)
	wantKind(t, err, KindConflict, "last_owner")
	wantKind(t, e.svc.RemoveMember(ctx, owner, org.ID, owner.User.ID), KindConflict, "last_owner")
	if m, _ := e.store.Members().Get(ctx, org.ID, owner.User.ID); m.Role != control.RoleOwner {
		t.Error("a refused demotion was kept")
	}

	if _, err := e.svc.SetRole(ctx, owner, org.ID, admin.User.ID, control.RoleOwner); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.SetRole(ctx, owner, org.ID, owner.User.ID, control.RoleMember); err != nil {
		t.Errorf("stepping down with another owner present: %v", err)
	}
	// Anyone may leave.
	member := e.join(admin, org, "mo@example.com", control.RoleViewer)
	if err := e.svc.RemoveMember(ctx, member, org.ID, member.User.ID); err != nil {
		t.Errorf("leaving: %v", err)
	}
	wantKind(t, e.svc.DeleteOrg(ctx, admin, org.ID, "wrong"), KindInvalid, "validation_failed")
	if err := e.svc.DeleteOrg(ctx, admin, org.ID, org.Slug); err != nil {
		t.Errorf("DeleteOrg with the slug: %v", err)
	}
}

func TestInvitations(t *testing.T) {
	e := newEnv(t)
	owner, org := e.admin()
	ctx := t.Context()

	res, err := e.svc.CreateInvitation(ctx, owner, org.ID, "Dana@Example.com", "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Invitation.Role != control.RoleMember || res.Link != "" {
		t.Errorf("invitation = %+v (default role member, no link when mail delivers)", res)
	}
	first := e.mail.lastToken(t, "dana@example.com", "/accept-invite")
	if _, err := e.svc.CreateInvitation(ctx, owner, org.ID, "dana@example.com", control.RoleAdmin); err != nil {
		t.Fatal(err)
	}
	_, err = e.svc.LookupInvitation(ctx, first)
	wantKind(t, err, KindNotFound, "not_found") // replaced
	second := e.mail.lastToken(t, "dana@example.com", "/accept-invite")
	info, err := e.svc.LookupInvitation(ctx, second)
	if err != nil || info.OrgName != "Initech" || info.Role != control.RoleAdmin {
		t.Fatalf("LookupInvitation = %+v, %v", info, err)
	}

	// Without delivery, the admin gets the link.
	e.mail.delivers = false
	res, err = e.svc.CreateInvitation(ctx, owner, org.ID, "eve@example.com", control.RoleViewer)
	if err != nil || !strings.Contains(res.Link, "https://of.example.com/accept-invite?token=") {
		t.Errorf("invitation without delivery = %+v, %v; want a link", res, err)
	}
	e.mail.delivers = true

	// Wrong account, then the right one.
	if _, err := e.svc.UpdateSystemSettings(ctx, owner, true); err != nil {
		t.Fatal(err)
	}
	_, tok, _ := e.svc.Signup(ctx, e.req, "Mallory", "mallory@example.com", "mallory-pass-1", "")
	_, err = e.svc.AcceptInvitation(ctx, e.actor(tok), second)
	wantKind(t, err, KindForbidden, "wrong_account")
	_, tok, err = e.svc.Signup(ctx, e.req, "Dana", "dana@example.com", "dana-pass-12", "")
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.svc.AcceptInvitation(ctx, e.actor(tok), second)
	if err != nil {
		t.Fatal(err)
	}
	if v.User.EmailVerifiedAt.IsZero() || len(v.Memberships) != 1 || v.Memberships[0].Role != control.RoleAdmin {
		t.Errorf("after accepting = %+v", v)
	}
	_, err = e.svc.AcceptInvitation(ctx, e.actor(tok), second)
	wantKind(t, err, KindNotFound, "not_found")

	_, err = e.svc.CreateInvitation(ctx, owner, org.ID, "dana@example.com", control.RoleViewer)
	wantKind(t, err, KindConflict, "conflict")

	// Expiry.
	if _, err := e.svc.CreateInvitation(ctx, owner, org.ID, "late@example.com", control.RoleViewer); err != nil {
		t.Fatal(err)
	}
	late := e.mail.lastToken(t, "late@example.com", "/accept-invite")
	e.clk.add(8 * 24 * time.Hour)
	_, err = e.svc.LookupInvitation(ctx, late)
	wantKind(t, err, KindNotFound, "not_found")
}

func TestKeysCreateRevokeRotate(t *testing.T) {
	e := newEnv(t)
	owner, org := e.admin()
	ctx := t.Context()
	p, err := e.svc.CreateProject(ctx, owner, org.ID, "Platform", "")
	if err != nil {
		t.Fatal(err)
	}
	svc, err := e.svc.CreateService(ctx, owner, org.ID, p.ID, NewService{Name: "Booking API", Language: "go", Environments: []string{"production", "Staging"}})
	if err != nil {
		t.Fatal(err)
	}
	if svc.Name != "booking-api" || len(svc.Environments) != 2 || svc.Integration.SDKName != "observeflow-go" {
		t.Errorf("service = %+v", svc)
	}
	prod := svc.Environments[0]

	_, err = e.svc.CreateKey(ctx, owner, org.ID, p.ID, svc.ID, NewKey{EnvironmentID: prod.ID, Kind: control.KeyPublic})
	wantKind(t, err, KindInvalid, "validation_failed")
	created, err := e.svc.CreateKey(ctx, owner, org.ID, p.ID, svc.ID, NewKey{EnvironmentID: prod.ID})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(created.Secret, "of_live_") || len(created.Secret) != 56 || !strings.HasPrefix(created.Secret, created.Key.Prefix) {
		t.Errorf("secret %q, prefix %q", created.Secret, created.Key.Prefix)
	}
	scope, err := e.store.APIKeys().LookupByHash(ctx, auth.Hash(created.Secret))
	if err != nil || scope.Service != "booking-api" || scope.Environment != "production" {
		t.Fatalf("new key does not authenticate: %+v, %v", scope, err)
	}

	wantKind(t, e.svc.DeleteEnvironment(ctx, owner, org.ID, p.ID, svc.ID, prod.ID), KindConflict, "in_use")

	rotated, err := e.svc.RotateKey(ctx, owner, org.ID, p.ID, created.Key.ID, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.APIKeys().LookupByHash(ctx, auth.Hash(created.Secret)); err == nil {
		t.Error("the rotated-out key still works")
	}
	if rotated.Key.EnvironmentID != prod.ID {
		t.Errorf("rotation moved the key to %s", rotated.Key.EnvironmentID)
	}
	_, err = e.svc.RotateKey(ctx, owner, org.ID, p.ID, created.Key.ID, "", "")
	wantKind(t, err, KindConflict, "revoked")

	keys, err := e.svc.ListKeys(ctx, owner, org.ID, p.ID, "")
	if err != nil || len(keys) != 2 {
		t.Fatalf("ListKeys = %d keys, %v", len(keys), err)
	}
	if _, err := e.svc.RevokeKey(ctx, owner, org.ID, p.ID, rotated.Key.ID); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.DeleteEnvironment(ctx, owner, org.ID, p.ID, svc.ID, prod.ID); err != nil {
		t.Errorf("deleting an environment without active keys: %v", err)
	}
}

func TestRotateLegacyKey(t *testing.T) {
	e := newEnv(t)
	owner, org := e.admin()
	ctx := t.Context()
	if _, err := setup.ImportConfigKeys(ctx, e.store, org.Name, []config.APIKey{{ID: "legacy", Project: "platform", SHA256: auth.Hash("old-secret")}}, e.clk.now()); err != nil {
		t.Fatal(err)
	}
	projects, _ := e.svc.ListProjects(ctx, owner, org.ID)
	p := projects[0]
	keys, _ := e.svc.ListKeys(ctx, owner, org.ID, p.ID, "")
	svc, err := e.svc.CreateService(ctx, owner, org.ID, p.ID, NewService{Name: "api", Language: "go"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.svc.RotateKey(ctx, owner, org.ID, p.ID, keys[0].ID, "", "")
	wantKind(t, err, KindInvalid, "validation_failed")
	created, err := e.svc.RotateKey(ctx, owner, org.ID, p.ID, keys[0].ID, svc.ID, svc.Environments[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := e.store.APIKeys().LookupByHash(ctx, auth.Hash(created.Secret))
	if err != nil || scope.Legacy || scope.Service != "api" {
		t.Errorf("rotated legacy key = %+v, %v; want a regular key of service api", scope, err)
	}
}

func TestAuditTrail(t *testing.T) {
	e := newEnv(t)
	owner, org := e.admin()
	ctx := t.Context()
	p, _ := e.svc.CreateProject(ctx, owner, org.ID, "Platform", "")
	desc := "Renamed"
	if _, err := e.svc.UpdateProject(ctx, owner, org.ID, p.ID, nil, &desc); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.DeleteProject(ctx, owner, org.ID, p.ID, p.Slug); err != nil {
		t.Fatal(err)
	}
	entries, err := e.svc.ListAudit(ctx, owner, org.ID, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	var actions []string
	for _, a := range entries {
		actions = append(actions, a.Action)
		if a.ActorName != "Riley" || a.IP != "10.0.0.1" {
			t.Errorf("entry %+v lacks actor or IP", a)
		}
	}
	want := "project.deleted,project.updated,project.created,instance.initialized"
	if got := strings.Join(actions, ","); got != want {
		t.Errorf("actions = %s, want %s", got, want)
	}
}

func TestRuleValidation(t *testing.T) {
	e := newEnv(t)
	owner, org := e.admin()
	ctx := t.Context()
	p, _ := e.svc.CreateProject(ctx, owner, org.ID, "Platform", "")
	_, err := e.svc.CreateRule(ctx, owner, org.ID, p.ID, RuleInput{Name: "x", Type: "nope", WindowMinutes: 0})
	var me *Error
	if !errors.As(err, &me) || me.Fields["name"] == "" || me.Fields["type"] == "" || me.Fields["window_minutes"] == "" {
		t.Errorf("CreateRule with bad input = %v, want field errors", err)
	}
	r, err := e.svc.CreateRule(ctx, owner, org.ID, p.ID, RuleInput{Name: "Errors", Type: control.AlertErrorRate, Threshold: 2, WindowMinutes: 5, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	r, err = e.svc.UpdateRule(ctx, owner, org.ID, p.ID, r.ID, func(in *RuleInput) { in.Enabled = false })
	if err != nil || r.Enabled || r.Threshold != 2 {
		t.Errorf("UpdateRule = %+v, %v", r, err)
	}
}

func TestPublicSignupNeedsDelivery(t *testing.T) {
	e := newEnv(t)
	owner, _ := e.admin()
	e.mail.delivers = false
	_, err := e.svc.UpdateSystemSettings(t.Context(), owner, true)
	wantKind(t, err, KindConflict, "email_required")
}

func TestMaskTarget(t *testing.T) {
	for d, want := range map[control.Destination]string{
		{Type: control.DestinationSlack, Target: "https://hooks.slack.com/services/T0/B0/secret"}: "https://hooks.slack.com/…",
		{Type: control.DestinationPagerDuty, Target: "0123456789abcdef0123"}:                      "••••0123",
		{Type: control.DestinationEmail, Target: "oncall@example.com"}:                            "oncall@example.com",
	} {
		if got := MaskTarget(d); got != want {
			t.Errorf("MaskTarget(%s) = %q, want %q", d.Type, got, want)
		}
	}
}

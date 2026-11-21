package setup

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/password"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control/memory"
)

var now = time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)

func admin() Admin {
	return Admin{Name: "Riley Admin", Email: "Riley@Example.com", Password: "correct-horse-9", OrgName: "Initech"}
}

func TestBootstrapAdmin(t *testing.T) {
	s := memory.New()
	ctx := t.Context()
	res, err := BootstrapAdmin(ctx, s, admin(), now)
	if err != nil {
		t.Fatalf("BootstrapAdmin: %v", err)
	}
	if res.User.Email != "riley@example.com" || res.User.EmailVerifiedAt.IsZero() || res.JoinedExisting {
		t.Errorf("result = %+v", res)
	}
	if ok, err := password.Verify(res.User.PasswordHash, "correct-horse-9"); !ok || err != nil {
		t.Errorf("stored password does not verify: %v", err)
	}
	inst, _ := s.Installation().Get(ctx)
	if !inst.InitializedAt.Equal(now) {
		t.Errorf("installation = %+v", inst)
	}
	org, err := s.Organizations().GetBySlug(ctx, "initech")
	if err != nil || org.Name != "Initech" || org.Settings.DefaultMemberRole != control.RoleMember {
		t.Fatalf("org = %+v, %v", org, err)
	}
	m, err := s.Members().Get(ctx, org.ID, res.User.ID)
	if err != nil || m.Role != control.RoleOwner {
		t.Errorf("membership = %+v, %v; want owner", m, err)
	}
	audit, _ := s.Audit().List(ctx, org.ID, "", 10)
	if len(audit) != 1 || audit[0].Action != "instance.initialized" {
		t.Errorf("audit = %+v", audit)
	}

	_, err = BootstrapAdmin(ctx, s, Admin{Name: "Other", Email: "other@example.com", Password: "another-pass-1", OrgName: "Other"}, now)
	if !errors.Is(err, ErrAlreadyInitialized) {
		t.Errorf("second bootstrap = %v, want ErrAlreadyInitialized", err)
	}
	if _, err := s.Users().GetByEmail(ctx, "other@example.com"); !errors.Is(err, control.ErrNotFound) {
		t.Error("the refused bootstrap still created a user")
	}
}

func TestBootstrapAdminRace(t *testing.T) {
	s := memory.New()
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range errs {
		wg.Go(func() {
			a := admin()
			a.Email = strings.Replace(a.Email, "Riley", "riley"+string(rune('a'+i)), 1)
			_, errs[i] = BootstrapAdmin(t.Context(), s, a, now)
		})
	}
	wg.Wait()
	ok := 0
	for _, err := range errs {
		if err == nil {
			ok++
		} else if !errors.Is(err, ErrAlreadyInitialized) {
			t.Errorf("unexpected error: %v", err)
		}
	}
	if ok != 1 {
		t.Errorf("%d bootstraps succeeded, want 1", ok)
	}
}

func TestBootstrapAdminJoinsImportedOrganization(t *testing.T) {
	s := memory.New()
	if _, err := ImportConfigKeys(t.Context(), s, "Initech", []config.APIKey{{ID: "k", Project: "booking", SHA256: strings.Repeat("ab", 32)}}, now); err != nil {
		t.Fatal(err)
	}
	res, err := BootstrapAdmin(t.Context(), s, admin(), now)
	if err != nil {
		t.Fatal(err)
	}
	if !res.JoinedExisting {
		t.Error("bootstrap created a second organization instead of owning the imported one")
	}
	if projects, _ := s.Projects().List(t.Context(), res.Org.ID); len(projects) != 1 {
		t.Errorf("the administrator's organization has %d projects, want the imported one", len(projects))
	}
}

func TestValidateAdmin(t *testing.T) {
	err := ValidateAdmin(Admin{Name: " ", Email: "Riley <riley@example.com>", Password: "short", OrgName: "!"})
	if err == nil {
		t.Fatal("ValidateAdmin accepted bad input")
	}
	for _, field := range []string{"name", "email", "password", "org"} {
		if !strings.Contains(err.Error(), field+":") {
			t.Errorf("error %q does not mention %s", err, field)
		}
	}
	if err := ValidateAdmin(admin()); err != nil {
		t.Errorf("ValidateAdmin(valid) = %v", err)
	}
}

func TestImportConfigKeys(t *testing.T) {
	s := memory.New()
	ctx := t.Context()
	keys := []config.APIKey{
		{ID: "booking-20261112", Project: "booking", SHA256: strings.Repeat("AB", 32)},
		{ID: "booking-rotated", Project: "booking", SHA256: strings.Repeat("cd", 32)},
		{ID: "billing-1", Project: "Billing.Worker", SHA256: strings.Repeat("ef", 32)},
	}
	report, err := ImportConfigKeys(ctx, s, "Acme Corp", keys, now)
	if err != nil {
		t.Fatalf("ImportConfigKeys: %v", err)
	}
	if len(report) != 3 {
		t.Fatalf("report = %+v", report)
	}
	for _, r := range report {
		if r.Outcome != Imported || r.KeyID == "" {
			t.Errorf("report item = %+v", r)
		}
	}

	// The hash is kept (lower-cased), and the key resolves as a legacy key.
	scope, err := s.APIKeys().LookupByHash(ctx, strings.Repeat("ab", 32))
	if err != nil {
		t.Fatalf("imported key does not resolve: %v", err)
	}
	if !scope.Legacy || scope.Service != LegacyService || scope.Environment != LegacyEnvironment {
		t.Errorf("scope = %+v", scope)
	}
	org, _ := s.Organizations().GetBySlug(ctx, "acme-corp")
	projects, _ := s.Projects().List(ctx, org.ID)
	if len(projects) != 2 {
		t.Fatalf("projects = %+v, want booking and billing.worker", projects)
	}
	booking := projects[0]
	if booking.Slug != "booking" {
		booking = projects[1]
	}
	if keys, _ := s.APIKeys().ListByProject(ctx, org.ID, booking.ID); len(keys) != 2 {
		t.Errorf("booking has %d keys, want 2 in one service", len(keys))
	}
	if svcs, _ := s.Services().ListByProject(ctx, org.ID, booking.ID); len(svcs) != 1 {
		t.Errorf("booking has %d services, want one %q", len(svcs), LegacyService)
	}

	// Running again changes nothing.
	again, err := ImportConfigKeys(ctx, s, "Acme Corp", keys, now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range again {
		if r.Outcome != AlreadyPresent {
			t.Errorf("second run: %+v", r)
		}
	}
	if projects, _ := s.Projects().List(ctx, org.ID); len(projects) != 2 {
		t.Errorf("second run created projects: %d", len(projects))
	}
	audit, _ := s.Audit().List(ctx, org.ID, "", 10)
	if len(audit) != 3 {
		t.Errorf("audit entries = %d, want one per imported key", len(audit))
	}

	// A revoked imported key is still "already present", not imported twice.
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.APIKeys().Revoke(ctx, org.ID, report[0].KeyID, now))
	again, err = ImportConfigKeys(ctx, s, "Acme Corp", keys[:1], now)
	must(err)
	if again[0].Outcome != AlreadyPresent {
		t.Errorf("revoked key re-imported: %+v", again[0])
	}
}

// failingStore makes the nth API key insert fail, to test rollback.
type failingStore struct {
	control.Store
	n *int
}

type failingKeys struct {
	control.APIKeys
	n *int
}

var errBoom = errors.New("boom")

func (f failingKeys) Create(ctx context.Context, k control.APIKey) error {
	*f.n--
	if *f.n == 0 {
		return errBoom
	}
	return f.APIKeys.Create(ctx, k)
}

func (f failingStore) APIKeys() control.APIKeys { return failingKeys{f.Store.APIKeys(), f.n} }

func (f failingStore) WithTx(ctx context.Context, fn func(context.Context, control.Store) error) error {
	return f.Store.WithTx(ctx, func(ctx context.Context, tx control.Store) error { return fn(ctx, failingStore{tx, f.n}) })
}

func TestImportConfigKeysIsAtomic(t *testing.T) {
	s := memory.New()
	n := 2 // the second key fails
	keys := []config.APIKey{
		{ID: "a", Project: "booking", SHA256: strings.Repeat("ab", 32)},
		{ID: "b", Project: "billing", SHA256: strings.Repeat("cd", 32)},
	}
	if _, err := ImportConfigKeys(t.Context(), failingStore{s, &n}, "Acme", keys, now); !errors.Is(err, errBoom) {
		t.Fatalf("ImportConfigKeys = %v, want the injected failure", err)
	}
	if _, err := s.Organizations().GetBySlug(t.Context(), "acme"); !errors.Is(err, control.ErrNotFound) {
		t.Error("a failed import left its organization behind")
	}
	if _, err := s.APIKeys().LookupByHash(t.Context(), strings.Repeat("ab", 32)); !errors.Is(err, control.ErrNotFound) {
		t.Error("a failed import kept the first key")
	}
	if _, err := ImportConfigKeys(t.Context(), s, "!", nil, now); err == nil {
		t.Error("invalid organization name accepted")
	}
}

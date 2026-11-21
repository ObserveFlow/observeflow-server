// Package setup holds one-off operations on the control plane: creating the
// first administrator and importing the API keys of a v1 config file. The
// CLI uses it today; the dashboard's setup endpoint will too.
package setup

import (
	"context"
	"errors"
	"fmt"
	"net/mail"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/password"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// ErrAlreadyInitialized means first-admin setup has already run.
var ErrAlreadyInitialized = errors.New("this installation already has an administrator; sign in with that account and invite people instead")

// Admin describes the first administrator.
type Admin struct {
	Name     string
	Email    string
	Password string
	// OrgName is the organization the administrator owns. If one with the
	// same slug exists (import-config-keys may have created it), the
	// administrator becomes its owner instead of creating another.
	OrgName string
	// IP is recorded in the audit log when known (the HTTP setup endpoint).
	IP string
}

// AdminResult says what BootstrapAdmin created.
type AdminResult struct {
	User control.User
	Org  control.Organization
	// JoinedExisting is true when the organization already existed.
	JoinedExisting bool
}

// FieldError reports invalid input for one field.
type FieldError struct {
	Field, Message string
}

func (e *FieldError) Error() string { return e.Field + ": " + e.Message }

// ValidateAdmin checks the input and reports every problem.
func ValidateAdmin(a Admin) error {
	var errs []error
	if n := strings.TrimSpace(a.Name); n == "" || utf8.RuneCountInString(n) > 100 {
		errs = append(errs, &FieldError{"name", "is required, at most 100 characters"})
	}
	if !validEmail(a.Email) {
		errs = append(errs, &FieldError{"email", "must be an email address such as alex@example.com"})
	}
	if err := password.Check(a.Password); err != nil {
		errs = append(errs, &FieldError{"password", err.Error()})
	}
	if err := checkOrgName(a.OrgName); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func checkOrgName(name string) error {
	n := strings.TrimSpace(name)
	if utf8.RuneCountInString(n) < 2 || utf8.RuneCountInString(n) > 100 || control.Slugify(n) == "" {
		return &FieldError{"org", "must be 2 to 100 characters and contain a letter or digit"}
	}
	return nil
}

func validEmail(s string) bool {
	s = strings.TrimSpace(s)
	addr, err := mail.ParseAddress(s)
	return err == nil && addr.Address == s && addr.Name == ""
}

// BootstrapAdmin creates the first administrator, with a verified email, as
// the owner of an organization, and marks the installation initialized. It
// returns ErrAlreadyInitialized when that already happened, even if two
// calls race.
func BootstrapAdmin(ctx context.Context, store control.Store, a Admin, now time.Time) (AdminResult, error) {
	if err := ValidateAdmin(a); err != nil {
		return AdminResult{}, err
	}
	// Hash outside the transaction: it is slow, and a transaction may retry.
	hash, err := password.Hash(a.Password)
	if err != nil {
		return AdminResult{}, err
	}
	now = now.UTC()
	orgName := strings.TrimSpace(a.OrgName)
	var res AdminResult
	err = store.WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		res = AdminResult{}
		if err := tx.Installation().MarkInitialized(ctx, now); err != nil {
			if errors.Is(err, control.ErrConflict) {
				return ErrAlreadyInitialized
			}
			return err
		}
		res.User = control.User{
			ID:              control.NewID(),
			Email:           control.NormalizeEmail(a.Email),
			Name:            strings.TrimSpace(a.Name),
			PasswordHash:    hash,
			EmailVerifiedAt: now,
			CreatedAt:       now,
		}
		if err := tx.Users().Create(ctx, res.User); err != nil {
			if errors.Is(err, control.ErrConflict) {
				return &FieldError{"email", "an account with this email already exists"}
			}
			return err
		}
		org, err := tx.Organizations().GetBySlug(ctx, control.Slugify(orgName))
		switch {
		case err == nil:
			res.JoinedExisting = true
		case errors.Is(err, control.ErrNotFound):
			org = newOrg(orgName, now)
			if err := tx.Organizations().Create(ctx, org); err != nil {
				return err
			}
		default:
			return err
		}
		res.Org = org
		if err := tx.Members().Add(ctx, control.Membership{ID: control.NewID(), OrgID: org.ID, UserID: res.User.ID, Role: control.RoleOwner, JoinedAt: now}); err != nil {
			return err
		}
		return tx.Audit().Append(ctx, control.AuditEntry{
			ID: control.NewID(), OrgID: org.ID, ActorID: res.User.ID, ActorName: res.User.Name,
			Action: "instance.initialized", TargetType: "user", TargetID: res.User.ID, TargetLabel: res.User.Email, IP: a.IP, CreatedAt: now,
		})
	})
	return res, err
}

func newOrg(name string, now time.Time) control.Organization {
	return control.Organization{
		ID:        control.NewID(),
		Name:      name,
		Slug:      control.Slugify(name),
		CreatedAt: now,
		Settings:  control.OrgSettings{RequireEmailVerification: true, DefaultMemberRole: control.RoleMember},
	}
}

// Outcomes of importing one key.
const (
	Imported       = "imported"
	AlreadyPresent = "already present"
)

// ImportedKey reports what happened to one config key.
type ImportedKey struct {
	ConfigID string
	Project  string
	Outcome  string
	// KeyID is the control plane ID of a newly imported key.
	KeyID control.ID
}

// Names of what ImportConfigKeys creates to hold legacy keys.
const (
	LegacyService     = "unassigned"
	LegacyEnvironment = "default"
)

// ImportConfigKeys copies v1 config-file keys into the control plane, keeping
// their hashes so services keep working. Each config project becomes a
// project in the organization (created if missing) with a service named
// "unassigned" and an environment "default"; the keys are marked legacy, so
// their events still name their own service and environment. Keys already in
// the store are skipped, so running it again changes nothing. Everything
// happens in one transaction.
func ImportConfigKeys(ctx context.Context, store control.Store, orgName string, keys []config.APIKey, now time.Time) ([]ImportedKey, error) {
	if err := checkOrgName(orgName); err != nil {
		return nil, err
	}
	now = now.UTC()
	orgName = strings.TrimSpace(orgName)
	var report []ImportedKey
	err := store.WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		report = nil
		org, err := tx.Organizations().GetBySlug(ctx, control.Slugify(orgName))
		if errors.Is(err, control.ErrNotFound) {
			org = newOrg(orgName, now)
			err = tx.Organizations().Create(ctx, org)
		}
		if err != nil {
			return err
		}
		envs := map[string]control.Environment{} // by project slug
		for _, k := range keys {
			env, ok := envs[control.NormalizeSlug(k.Project)]
			if !ok {
				if env, err = legacyEnvironment(ctx, tx, org, k.Project, now); err != nil {
					return fmt.Errorf("project %q: %w", k.Project, err)
				}
				envs[control.NormalizeSlug(k.Project)] = env
			}
			key := control.APIKey{
				ID: control.NewID(), OrgID: org.ID, ProjectID: env.ProjectID, ServiceID: env.ServiceID, EnvironmentID: env.ID,
				Hash: strings.ToLower(k.SHA256), Name: k.ID, Kind: control.KeySecret, Legacy: true,
				CreatedByName: "observeflow import-config-keys", CreatedAt: now,
			}
			item := ImportedKey{ConfigID: k.ID, Project: k.Project, Outcome: Imported, KeyID: key.ID}
			// Check first: a conflicting insert would abort the transaction.
			_, err := tx.APIKeys().GetByHash(ctx, key.Hash)
			switch {
			case err == nil:
				item.Outcome, item.KeyID = AlreadyPresent, ""
			case !errors.Is(err, control.ErrNotFound):
				return fmt.Errorf("key %q: %w", k.ID, err)
			default:
				if err := tx.APIKeys().Create(ctx, key); err != nil {
					return fmt.Errorf("key %q: %w", k.ID, err)
				}
				if err := tx.Audit().Append(ctx, control.AuditEntry{
					ID: control.NewID(), OrgID: org.ID, ActorName: "observeflow import-config-keys", Action: "api_key.imported",
					TargetType: "api_key", TargetID: key.ID, TargetLabel: k.ID, CreatedAt: now,
				}); err != nil {
					return err
				}
			}
			report = append(report, item)
		}
		return nil
	})
	return report, err
}

// legacyEnvironment finds or creates the project, its "unassigned" service
// and that service's "default" environment.
func legacyEnvironment(ctx context.Context, tx control.Store, org control.Organization, projectName string, now time.Time) (control.Environment, error) {
	slug := control.NormalizeSlug(projectName)
	projects, err := tx.Projects().List(ctx, org.ID)
	if err != nil {
		return control.Environment{}, err
	}
	var project control.Project
	for _, p := range projects {
		if p.Slug == slug {
			project = p
		}
	}
	if project.ID == "" {
		project = control.Project{ID: control.NewID(), OrgID: org.ID, Name: projectName, Slug: slug, CreatedAt: now,
			Description: "Created from the v1 config file's API keys."}
		if err := tx.Projects().Create(ctx, project); err != nil {
			return control.Environment{}, err
		}
	}
	services, err := tx.Services().ListByProject(ctx, org.ID, project.ID)
	if err != nil {
		return control.Environment{}, err
	}
	for _, svc := range services {
		if svc.Name != LegacyService {
			continue
		}
		envs, err := tx.Environments().ListByService(ctx, org.ID, svc.ID)
		if err != nil {
			return control.Environment{}, err
		}
		for _, e := range envs {
			if e.Name == LegacyEnvironment {
				return e, nil
			}
		}
		env := control.Environment{ID: control.NewID(), OrgID: org.ID, ProjectID: project.ID, ServiceID: svc.ID, Name: LegacyEnvironment, CreatedAt: now}
		return env, tx.Environments().Create(ctx, env)
	}
	svc := control.Service{
		ID: control.NewID(), OrgID: org.ID, ProjectID: project.ID, Name: LegacyService, CreatedAt: now,
		Description: "Holds API keys imported from the v1 config file. Rotate them to per-service keys.",
		Integration: control.Integration{Language: "other"},
	}
	env := control.Environment{ID: control.NewID(), OrgID: org.ID, ProjectID: project.ID, ServiceID: svc.ID, Name: LegacyEnvironment, CreatedAt: now}
	return env, tx.Services().Create(ctx, svc, []control.Environment{env})
}

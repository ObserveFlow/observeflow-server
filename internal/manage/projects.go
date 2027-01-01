package manage

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/platform"
)

// ---------------------------------------------------------------- projects

// ProjectInfo is a project with its number of services.
type ProjectInfo struct {
	control.Project
	ServiceCount int
}

func (s *Service) projectInfo(ctx context.Context, a Actor, p control.Project) (ProjectInfo, error) {
	svcs, err := s.ctl(a).Services().ListByProject(ctx, p.OrgID, p.ID)
	return ProjectInfo{Project: p, ServiceCount: len(svcs)}, err
}

func (s *Service) ListProjects(ctx context.Context, a Actor, orgID control.ID) ([]ProjectInfo, error) {
	if _, err := s.member(ctx, a, orgID, control.RoleViewer); err != nil {
		return nil, err
	}
	ps, err := s.ctl(a).Projects().List(ctx, orgID)
	if err != nil {
		return nil, err
	}
	out := make([]ProjectInfo, len(ps))
	for i, p := range ps {
		if out[i], err = s.projectInfo(ctx, a, p); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func checkProject(name, description string) (string, string, error) {
	name, description = strings.TrimSpace(name), strings.TrimSpace(description)
	fields := map[string]string{}
	if runes(name) < 2 || runes(name) > 100 || control.Slugify(name) == "" {
		fields["name"] = "use 2 to 100 characters, including a letter or digit"
	}
	if runes(description) > 500 {
		fields["description"] = "at most 500 characters"
	}
	if len(fields) > 0 {
		return "", "", invalid("check the highlighted fields", fields)
	}
	return name, description, nil
}

func (s *Service) CreateProject(ctx context.Context, a Actor, orgID control.ID, name, description string) (ProjectInfo, error) {
	if _, err := s.member(ctx, a, orgID, control.RoleAdmin); err != nil {
		return ProjectInfo{}, err
	}
	name, description, err := checkProject(name, description)
	if err != nil {
		return ProjectInfo{}, err
	}
	p := control.Project{ID: control.NewID(), OrgID: orgID, Name: name, Slug: control.Slugify(name), Description: description, CreatedAt: s.now()}
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		existing, err := tx.Projects().List(ctx, orgID)
		if err != nil {
			return err
		}
		for _, x := range existing {
			if x.Slug == p.Slug {
				return conflict("conflict", "a project with a similar name exists: "+x.Name, map[string]string{"name": "a project with a similar name exists"})
			}
		}
		if err := tx.Projects().Create(ctx, p); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "project.created", "project", p.ID, name)
	})
	return ProjectInfo{Project: p}, err
}

func (s *Service) GetProject(ctx context.Context, a Actor, orgID, projectID control.ID) (ProjectInfo, error) {
	_, p, err := s.project(ctx, a, orgID, projectID, control.RoleViewer)
	if err != nil {
		return ProjectInfo{}, err
	}
	return s.projectInfo(ctx, a, p)
}

func (s *Service) UpdateProject(ctx context.Context, a Actor, orgID, projectID control.ID, name, description *string) (ProjectInfo, error) {
	_, p, err := s.project(ctx, a, orgID, projectID, control.RoleAdmin)
	if err != nil {
		return ProjectInfo{}, err
	}
	n, d := p.Name, p.Description
	if name != nil {
		n = *name
	}
	if description != nil {
		d = *description
	}
	n, d, err = checkProject(n, d)
	if err != nil {
		return ProjectInfo{}, err
	}
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		var err error
		if p, err = tx.Projects().Update(ctx, orgID, projectID, control.ProjectUpdate{Name: &n, Description: &d}); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "project.updated", "project", projectID, n)
	})
	if err != nil {
		return ProjectInfo{}, err
	}
	return s.projectInfo(ctx, a, p)
}

func (s *Service) DeleteProject(ctx context.Context, a Actor, orgID, projectID control.ID, confirm string) error {
	_, p, err := s.project(ctx, a, orgID, projectID, control.RoleAdmin)
	if err != nil {
		return err
	}
	if confirm != p.Slug {
		return field("confirm", "type the project's slug, "+p.Slug+", to confirm")
	}
	return s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.Projects().Delete(ctx, orgID, projectID); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "project.deleted", "project", projectID, p.Name)
	})
}

// ---------------------------------------------------------------- services

// ServiceInfo is a service with its environments.
type ServiceInfo struct {
	control.Service
	Environments []control.Environment
	// LastSeen is when the service last sent an event; zero if never.
	LastSeen time.Time
}

// Languages are the integrations the UI knows; each maps to its SDK.
var Languages = map[string]string{
	"go": "observeflow-go", "javascript": "observeflow-js", "react": "observeflow-react", "node": "observeflow-node",
	"python": "observeflow-python", "php": "observeflow-php", "java": "observeflow-java", "other": "custom",
}

func integration(language, framework string) (control.Integration, error) {
	sdk, ok := Languages[language]
	if !ok {
		return control.Integration{}, field("language", "choose go, javascript, react, node, python, php, java or other")
	}
	framework = strings.TrimSpace(framework)
	if runes(framework) > 60 {
		return control.Integration{}, field("framework", "at most 60 characters")
	}
	version := "0.1.0"
	if language == "other" {
		version = ""
	}
	return control.Integration{Language: language, Framework: framework, SDKName: sdk, SDKVersion: version}, nil
}

func (s *Service) serviceInfo(ctx context.Context, a Actor, svc control.Service) (ServiceInfo, error) {
	envs, err := s.ctl(a).Environments().ListByService(ctx, svc.OrgID, svc.ID)
	if err != nil {
		return ServiceInfo{}, err
	}
	info := []ServiceInfo{{Service: svc, Environments: envs}}
	err = s.lastSeen(ctx, a, svc.OrgID, info)
	return info[0], err
}

func (s *Service) ListServices(ctx context.Context, a Actor, orgID, projectID control.ID) ([]ServiceInfo, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleViewer); err != nil {
		return nil, err
	}
	svcs, err := s.ctl(a).Services().ListByProject(ctx, orgID, projectID)
	if err != nil {
		return nil, err
	}
	out := make([]ServiceInfo, len(svcs))
	for i, svc := range svcs {
		if out[i], err = s.serviceInfo(ctx, a, svc); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// NewService is the input for CreateService.
type NewService struct {
	Name, Description, Language, Framework string
	Environments                           []string
}

func (s *Service) CreateService(ctx context.Context, a Actor, orgID, projectID control.ID, in NewService) (ServiceInfo, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleAdmin); err != nil {
		return ServiceInfo{}, err
	}
	name := control.Slugify(in.Name)
	if name == "" || len(name) > 60 {
		return ServiceInfo{}, field("name", "use letters, digits and dashes, such as booking-api")
	}
	in.Description = strings.TrimSpace(in.Description)
	if runes(in.Description) > 300 {
		return ServiceInfo{}, field("description", "at most 300 characters")
	}
	integ, err := integration(in.Language, in.Framework)
	if err != nil {
		return ServiceInfo{}, err
	}
	if len(in.Environments) == 0 {
		in.Environments = []string{"production"}
	}
	if len(in.Environments) > 20 {
		return ServiceInfo{}, field("environments", "at most 20 environments")
	}
	now := s.now()
	svc := control.Service{ID: control.NewID(), OrgID: orgID, ProjectID: projectID, Name: name, Description: in.Description, Integration: integ, CreatedAt: now}
	var envs []control.Environment
	seen := map[string]bool{}
	for _, e := range in.Environments {
		e = control.Slugify(e)
		if e == "" || len(e) > 40 {
			return ServiceInfo{}, field("environments", "environment names use letters, digits and dashes")
		}
		if !seen[e] {
			seen[e] = true
			envs = append(envs, control.Environment{ID: control.NewID(), OrgID: orgID, ProjectID: projectID, ServiceID: svc.ID, Name: e, CreatedAt: now})
		}
	}
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		existing, err := tx.Services().ListByProject(ctx, orgID, projectID)
		if err != nil {
			return err
		}
		for _, x := range existing {
			if x.Name == name {
				return conflict("conflict", "this project already has a service named "+name, map[string]string{"name": "already exists in this project"})
			}
		}
		if err := tx.Services().Create(ctx, svc, envs); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "service.created", "service", svc.ID, name)
	})
	return ServiceInfo{Service: svc, Environments: envs}, err
}

func (s *Service) GetService(ctx context.Context, a Actor, orgID, projectID, serviceID control.ID) (ServiceInfo, error) {
	_, svc, err := s.service(ctx, a, orgID, projectID, serviceID, control.RoleViewer)
	if err != nil {
		return ServiceInfo{}, err
	}
	return s.serviceInfo(ctx, a, svc)
}

func (s *Service) UpdateService(ctx context.Context, a Actor, orgID, projectID, serviceID control.ID, description, language, framework *string) (ServiceInfo, error) {
	_, svc, err := s.service(ctx, a, orgID, projectID, serviceID, control.RoleAdmin)
	if err != nil {
		return ServiceInfo{}, err
	}
	upd := control.ServiceUpdate{}
	if description != nil {
		d := strings.TrimSpace(*description)
		if runes(d) > 300 {
			return ServiceInfo{}, field("description", "at most 300 characters")
		}
		upd.Description = &d
	}
	if language != nil || framework != nil {
		lang, fw := svc.Integration.Language, svc.Integration.Framework
		if language != nil {
			lang = *language
		}
		if framework != nil {
			fw = *framework
		}
		integ, err := integration(lang, fw)
		if err != nil {
			return ServiceInfo{}, err
		}
		upd.Integration = &integ
	}
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		var err error
		if svc, err = tx.Services().Update(ctx, orgID, serviceID, upd); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "service.updated", "service", serviceID, svc.Name)
	})
	if err != nil {
		return ServiceInfo{}, err
	}
	return s.serviceInfo(ctx, a, svc)
}

func (s *Service) DeleteService(ctx context.Context, a Actor, orgID, projectID, serviceID control.ID) error {
	_, svc, err := s.service(ctx, a, orgID, projectID, serviceID, control.RoleAdmin)
	if err != nil {
		return err
	}
	return s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.Services().Delete(ctx, orgID, serviceID); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "service.deleted", "service", serviceID, svc.Name)
	})
}

// ---------------------------------------------------------------- environments

func (s *Service) ListEnvironments(ctx context.Context, a Actor, orgID, projectID, serviceID control.ID) ([]control.Environment, error) {
	if _, _, err := s.service(ctx, a, orgID, projectID, serviceID, control.RoleViewer); err != nil {
		return nil, err
	}
	return s.ctl(a).Environments().ListByService(ctx, orgID, serviceID)
}

func (s *Service) CreateEnvironment(ctx context.Context, a Actor, orgID, projectID, serviceID control.ID, name string) (control.Environment, error) {
	_, svc, err := s.service(ctx, a, orgID, projectID, serviceID, control.RoleAdmin)
	if err != nil {
		return control.Environment{}, err
	}
	name = control.Slugify(name)
	if name == "" || len(name) > 40 {
		return control.Environment{}, field("name", "use letters, digits and dashes, such as staging")
	}
	e := control.Environment{ID: control.NewID(), OrgID: orgID, ProjectID: projectID, ServiceID: serviceID, Name: name, CreatedAt: s.now()}
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		existing, err := tx.Environments().ListByService(ctx, orgID, serviceID)
		if err != nil {
			return err
		}
		for _, x := range existing {
			if x.Name == name {
				return conflict("conflict", svc.Name+" already has an environment named "+name, map[string]string{"name": "already exists"})
			}
		}
		if err := tx.Environments().Create(ctx, e); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "environment.created", "environment", e.ID, svc.Name+"/"+name)
	})
	return e, err
}

func (s *Service) DeleteEnvironment(ctx context.Context, a Actor, orgID, projectID, serviceID, envID control.ID) error {
	_, svc, err := s.service(ctx, a, orgID, projectID, serviceID, control.RoleAdmin)
	if err != nil {
		return err
	}
	return s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		e, err := tx.Environments().Get(ctx, orgID, envID)
		if err != nil || e.ServiceID != serviceID {
			return notFound("environment")
		}
		if n, err := tx.APIKeys().CountActiveByEnvironment(ctx, orgID, envID); err != nil {
			return err
		} else if n > 0 {
			return conflict("in_use", "revoke this environment's active API keys first", nil)
		}
		if err := tx.Environments().Delete(ctx, orgID, envID); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "environment.deleted", "environment", envID, svc.Name+"/"+e.Name)
	})
}

// ---------------------------------------------------------------- API keys

// KeyInfo is a key with the names of its service and environment.
type KeyInfo struct {
	control.APIKey
	Service     string
	Environment string
}

// CreatedKey carries the secret, which is returned this once.
type CreatedKey struct {
	Key    KeyInfo
	Secret string
}

func (s *Service) keyNames(ctx context.Context, a Actor, orgID, projectID control.ID) (map[control.ID]string, map[control.ID]string, error) {
	svcNames, envNames := map[control.ID]string{}, map[control.ID]string{}
	svcs, err := s.ctl(a).Services().ListByProject(ctx, orgID, projectID)
	if err != nil {
		return nil, nil, err
	}
	for _, svc := range svcs {
		svcNames[svc.ID] = svc.Name
		envs, err := s.ctl(a).Environments().ListByService(ctx, orgID, svc.ID)
		if err != nil {
			return nil, nil, err
		}
		for _, e := range envs {
			envNames[e.ID] = e.Name
		}
	}
	return svcNames, envNames, nil
}

// ListKeys lists a project's keys, optionally only one service's. Hashes and
// secrets are never returned.
func (s *Service) ListKeys(ctx context.Context, a Actor, orgID, projectID, serviceID control.ID) ([]KeyInfo, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleViewer); err != nil {
		return nil, err
	}
	keys, err := s.ctl(a).APIKeys().ListByProject(ctx, orgID, projectID)
	if err != nil {
		return nil, err
	}
	svcNames, envNames, err := s.keyNames(ctx, a, orgID, projectID)
	if err != nil {
		return nil, err
	}
	out := []KeyInfo{}
	for _, k := range keys {
		if serviceID == "" || k.ServiceID == serviceID {
			out = append(out, KeyInfo{APIKey: k, Service: svcNames[k.ServiceID], Environment: envNames[k.EnvironmentID]})
		}
	}
	return out, nil
}

// newSecret returns a key such as of_live_<48 hex>, its hash and its prefix.
func newSecret(kind control.KeyKind) (secret, hash, prefix string) {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	p := "of_live_"
	if kind == control.KeyPublic {
		p = "of_pub_"
	}
	secret = p + hex.EncodeToString(b)
	return secret, auth.Hash(secret), secret[:14]
}

func checkOrigins(origins []string) ([]string, error) {
	var out []string
	for _, o := range origins {
		o = strings.TrimRight(strings.TrimSpace(o), "/")
		if o == "" {
			continue
		}
		u, err := url.Parse(o)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.Path != "" {
			return nil, field("allowed_origins", o+" is not an origin such as https://app.example.com")
		}
		if !slices.Contains(out, o) {
			out = append(out, o)
		}
	}
	return out, nil
}

// NewKey is the input for CreateKey.
type NewKey struct {
	EnvironmentID  control.ID
	Name           string
	Kind           control.KeyKind
	AllowedOrigins []string
}

func (s *Service) CreateKey(ctx context.Context, a Actor, orgID, projectID, serviceID control.ID, in NewKey) (CreatedKey, error) {
	_, svc, err := s.service(ctx, a, orgID, projectID, serviceID, control.RoleAdmin)
	if err != nil {
		return CreatedKey{}, err
	}
	env, err := s.ctl(a).Environments().Get(ctx, orgID, in.EnvironmentID)
	if err != nil || env.ServiceID != serviceID {
		return CreatedKey{}, field("environment_id", "choose one of this service's environments")
	}
	if in.Kind == "" {
		in.Kind = control.KeySecret
	}
	if in.Kind != control.KeySecret && in.Kind != control.KeyPublic {
		return CreatedKey{}, field("kind", "choose secret or public")
	}
	origins, err := checkOrigins(in.AllowedOrigins)
	if err != nil {
		return CreatedKey{}, err
	}
	if in.Kind == control.KeyPublic && len(origins) == 0 {
		return CreatedKey{}, field("allowed_origins", "public keys need at least one allowed origin")
	}
	name := strings.TrimSpace(in.Name)
	if name == "" {
		name = svc.Name + " " + env.Name
	}
	if runes(name) > 80 {
		return CreatedKey{}, field("name", "at most 80 characters")
	}
	return s.mintKey(ctx, a, svc, env, name, in.Kind, origins, nil)
}

// mintKey stores a new key, revoking old in the same transaction when given.
func (s *Service) mintKey(ctx context.Context, a Actor, svc control.Service, env control.Environment, name string, kind control.KeyKind, origins []string, old *control.APIKey) (CreatedKey, error) {
	secret, hash, prefix := newSecret(kind)
	k := control.APIKey{ID: control.NewID(), OrgID: svc.OrgID, ProjectID: svc.ProjectID, ServiceID: svc.ID, EnvironmentID: env.ID,
		Hash: hash, Prefix: prefix, Name: name, Kind: kind, AllowedOrigins: origins, CreatedBy: a.User.ID, CreatedByName: a.User.Name, CreatedAt: s.now()}
	err := s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.APIKeys().Create(ctx, k); err != nil {
			return err
		}
		action := "api_key.created"
		if old != nil {
			if err := tx.APIKeys().Revoke(ctx, old.OrgID, old.ID, s.now()); err != nil {
				return err
			}
			action = "api_key.rotated"
		}
		return s.audit(ctx, tx, a, svc.OrgID, action, "api_key", k.ID, name+" ("+prefix+"…)")
	})
	if err != nil {
		return CreatedKey{}, err
	}
	if s.multiOwner && s.platform != nil && a.OwnerID != "" {
		_ = s.platform.APIKeyRoutes().Upsert(ctx, platform.APIKeyRoute{
			Hash: hash, OwnerID: a.OwnerID, KeyID: k.ID, CreatedAt: k.CreatedAt,
		})
	}
	return CreatedKey{Key: KeyInfo{APIKey: k, Service: svc.Name, Environment: env.Name}, Secret: secret}, nil
}

func (s *Service) projectKey(ctx context.Context, a Actor, orgID, projectID, keyID control.ID) (control.APIKey, error) {
	k, err := s.ctl(a).APIKeys().Get(ctx, orgID, keyID)
	if err == nil && k.ProjectID != projectID {
		err = control.ErrNotFound
	}
	return k, fromStore(err, "API key", nil)
}

func (s *Service) RevokeKey(ctx context.Context, a Actor, orgID, projectID, keyID control.ID) (KeyInfo, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleAdmin); err != nil {
		return KeyInfo{}, err
	}
	k, err := s.projectKey(ctx, a, orgID, projectID, keyID)
	if err != nil {
		return KeyInfo{}, err
	}
	if !k.Revoked() {
		err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
			if err := tx.APIKeys().Revoke(ctx, orgID, keyID, s.now()); err != nil {
				return err
			}
			return s.audit(ctx, tx, a, orgID, "api_key.revoked", "api_key", keyID, k.Name)
		})
		if err != nil {
			return KeyInfo{}, err
		}
		if s.multiOwner && s.platform != nil {
			_ = s.platform.APIKeyRoutes().DeleteByHash(ctx, k.Hash)
		}
	}
	k, err = s.ctl(a).APIKeys().Get(ctx, orgID, keyID)
	if err != nil {
		return KeyInfo{}, err
	}
	svcNames, envNames, err := s.keyNames(ctx, a, orgID, projectID)
	return KeyInfo{APIKey: k, Service: svcNames[k.ServiceID], Environment: envNames[k.EnvironmentID]}, err
}

// RotateKey replaces a key with a new one in the same environment and
// revokes the old one, atomically. A legacy key (imported from the config
// file) moves to the service and environment given, becoming a regular key.
func (s *Service) RotateKey(ctx context.Context, a Actor, orgID, projectID, keyID, serviceID, envID control.ID) (CreatedKey, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleAdmin); err != nil {
		return CreatedKey{}, err
	}
	old, err := s.projectKey(ctx, a, orgID, projectID, keyID)
	if err != nil {
		return CreatedKey{}, err
	}
	if old.Revoked() {
		return CreatedKey{}, conflict("revoked", "this key is already revoked; create a new one instead", nil)
	}
	if !old.Legacy || serviceID == "" {
		serviceID, envID = old.ServiceID, old.EnvironmentID
		if old.Legacy {
			return CreatedKey{}, field("service_id", "choose the service and environment this legacy key should belong to")
		}
	}
	svc, err := s.ctl(a).Services().Get(ctx, orgID, serviceID)
	if err != nil || svc.ProjectID != projectID {
		return CreatedKey{}, field("service_id", "choose a service in this project")
	}
	env, err := s.ctl(a).Environments().Get(ctx, orgID, envID)
	if err != nil || env.ServiceID != svc.ID {
		return CreatedKey{}, field("environment_id", "choose one of the service's environments")
	}
	name := strings.TrimSuffix(old.Name, " (rotated)")
	return s.mintKey(ctx, a, svc, env, name, old.Kind, old.AllowedOrigins, &old)
}

// ---------------------------------------------------------------- alert rules

// RuleInput is the editable part of an alert rule.
type RuleInput struct {
	Name           string
	Type           control.AlertRuleType
	ServiceID      control.ID
	Environment    string
	Threshold      float64
	WindowMinutes  int
	Severity       control.AlertSeverity
	DestinationIDs []control.ID
	Enabled        bool
}

func (s *Service) checkRule(ctx context.Context, a Actor, orgID, projectID control.ID, in RuleInput) (RuleInput, error) {
	fields := map[string]string{}
	in.Name = strings.TrimSpace(in.Name)
	if runes(in.Name) < 2 || runes(in.Name) > 120 {
		fields["name"] = "use 2 to 120 characters"
	}
	switch in.Type {
	case control.AlertErrorRate, control.AlertLatency, control.AlertAvailability:
		if in.Threshold <= 0 {
			fields["threshold"] = "must be a positive number"
		}
	case control.AlertCriticalError:
		in.Threshold = 1
	default:
		fields["type"] = "choose error_rate, latency, critical_error or availability"
	}
	if in.Type == control.AlertErrorRate && in.Threshold > 100 {
		fields["threshold"] = "an error rate is at most 100%"
	}
	if in.WindowMinutes < 1 || in.WindowMinutes > 1440 {
		fields["window_minutes"] = "1 to 1440 minutes"
	}
	if in.Severity == "" {
		in.Severity = control.AlertCritical
	}
	if in.Severity != control.AlertCritical && in.Severity != control.AlertWarning {
		fields["severity"] = "choose warning or critical"
	}
	if in.Environment != "" && control.Slugify(in.Environment) != in.Environment {
		fields["environment"] = "use an environment name such as production"
	}
	if in.ServiceID != "" {
		if svc, err := s.ctl(a).Services().Get(ctx, orgID, in.ServiceID); err != nil || svc.ProjectID != projectID {
			fields["service_id"] = "choose a service in this project"
		}
	}
	var dests []control.ID
	for _, id := range in.DestinationIDs {
		if _, err := s.ctl(a).Destinations().Get(ctx, orgID, id); err != nil {
			fields["destination_ids"] = "choose destinations of this organization"
		} else if !slices.Contains(dests, id) {
			dests = append(dests, id)
		}
	}
	in.DestinationIDs = dests
	if len(fields) > 0 {
		return in, invalid("check the highlighted fields", fields)
	}
	return in, nil
}

func (s *Service) ListRules(ctx context.Context, a Actor, orgID, projectID control.ID) ([]control.AlertRule, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleViewer); err != nil {
		return nil, err
	}
	return s.ctl(a).AlertRules().ListByProject(ctx, orgID, projectID)
}

func (s *Service) CreateRule(ctx context.Context, a Actor, orgID, projectID control.ID, in RuleInput) (control.AlertRule, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleMember); err != nil {
		return control.AlertRule{}, err
	}
	in, err := s.checkRule(ctx, a, orgID, projectID, in)
	if err != nil {
		return control.AlertRule{}, err
	}
	r := control.AlertRule{ID: control.NewID(), OrgID: orgID, ProjectID: projectID, Name: in.Name, Type: in.Type, ServiceID: in.ServiceID, Environment: in.Environment,
		Threshold: in.Threshold, WindowMinutes: in.WindowMinutes, Severity: in.Severity, DestinationIDs: in.DestinationIDs, Enabled: in.Enabled, CreatedAt: s.now()}
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.AlertRules().Create(ctx, r); err != nil {
			return fromStore(err, "alert rule", nil)
		}
		return s.audit(ctx, tx, a, orgID, "alert_rule.created", "alert_rule", r.ID, r.Name)
	})
	return r, err
}

func (s *Service) rule(ctx context.Context, a Actor, orgID, projectID, ruleID control.ID) (control.AlertRule, error) {
	r, err := s.ctl(a).AlertRules().Get(ctx, orgID, ruleID)
	if err == nil && r.ProjectID != projectID {
		err = control.ErrNotFound
	}
	return r, fromStore(err, "alert rule", nil)
}

// UpdateRule applies change to the stored rule's input, then validates.
func (s *Service) UpdateRule(ctx context.Context, a Actor, orgID, projectID, ruleID control.ID, change func(*RuleInput)) (control.AlertRule, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleMember); err != nil {
		return control.AlertRule{}, err
	}
	r, err := s.rule(ctx, a, orgID, projectID, ruleID)
	if err != nil {
		return control.AlertRule{}, err
	}
	in := RuleInput{Name: r.Name, Type: r.Type, ServiceID: r.ServiceID, Environment: r.Environment, Threshold: r.Threshold,
		WindowMinutes: r.WindowMinutes, Severity: r.Severity, DestinationIDs: r.DestinationIDs, Enabled: r.Enabled}
	change(&in)
	if in, err = s.checkRule(ctx, a, orgID, projectID, in); err != nil {
		return control.AlertRule{}, err
	}
	r.Name, r.Type, r.ServiceID, r.Environment, r.Threshold = in.Name, in.Type, in.ServiceID, in.Environment, in.Threshold
	r.WindowMinutes, r.Severity, r.DestinationIDs, r.Enabled = in.WindowMinutes, in.Severity, in.DestinationIDs, in.Enabled
	var out control.AlertRule
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		var err error
		if out, err = tx.AlertRules().Update(ctx, r); err != nil {
			return fromStore(err, "alert rule", nil)
		}
		return s.audit(ctx, tx, a, orgID, "alert_rule.updated", "alert_rule", ruleID, r.Name)
	})
	return out, err
}

func (s *Service) DeleteRule(ctx context.Context, a Actor, orgID, projectID, ruleID control.ID) error {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleMember); err != nil {
		return err
	}
	r, err := s.rule(ctx, a, orgID, projectID, ruleID)
	if err != nil {
		return err
	}
	return s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.AlertRules().Delete(ctx, orgID, ruleID); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "alert_rule.deleted", "alert_rule", ruleID, r.Name)
	})
}

// ---------------------------------------------------------------- issues

var fingerprintRE = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,200}$`)

// IssueStates returns the triage state of the given issues; those never
// triaged are left out (they are unresolved and unassigned).
func (s *Service) IssueStates(ctx context.Context, a Actor, orgID, projectID control.ID, fingerprints []string) ([]control.IssueState, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleViewer); err != nil {
		return nil, err
	}
	if len(fingerprints) > 500 {
		return nil, field("fingerprint", "at most 500 at a time")
	}
	return s.ctl(a).IssueStates().List(ctx, orgID, projectID, fingerprints)
}

func (s *Service) SetIssueState(ctx context.Context, a Actor, orgID, projectID control.ID, fingerprint string, status control.IssueStatus, assigneeID control.ID) (control.IssueState, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleMember); err != nil {
		return control.IssueState{}, err
	}
	if !fingerprintRE.MatchString(fingerprint) {
		return control.IssueState{}, notFound("issue")
	}
	if status != control.IssueUnresolved && status != control.IssueResolved && status != control.IssueIgnored {
		return control.IssueState{}, field("status", "choose unresolved, resolved or ignored")
	}
	if assigneeID != "" {
		if _, err := s.ctl(a).Members().Get(ctx, orgID, assigneeID); errors.Is(err, control.ErrNotFound) {
			return control.IssueState{}, field("assignee_id", "the assignee must be a member of the organization")
		} else if err != nil {
			return control.IssueState{}, err
		}
	}
	st := control.IssueState{OrgID: orgID, ProjectID: projectID, Fingerprint: fingerprint, Status: status, AssigneeID: assigneeID, UpdatedBy: a.User.ID, UpdatedAt: s.now()}
	err := s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.IssueStates().Put(ctx, st); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "issue.updated", "issue", fingerprint, string(status))
	})
	return st, err
}

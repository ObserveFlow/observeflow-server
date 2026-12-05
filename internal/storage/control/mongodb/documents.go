package mongodb

import (
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// BSON shapes of the records. Field names are part of the deployed schema.
// Times that mean "never" when zero are pointers, so they are stored as absent
// fields; MongoDB keeps times to the millisecond.

func tp(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	u := t.UTC()
	return &u
}

func tv(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.UTC()
}

func utc(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return t.UTC()
}

type installationDoc struct {
	ID            string     `bson:"_id"`
	InitializedAt *time.Time `bson:"initialized_at,omitempty"`
	PublicSignup  bool       `bson:"public_signup"`
	SchemaVersion int        `bson:"schema_version"`
}

type userDoc struct {
	ID              string     `bson:"_id"`
	Email           string     `bson:"email"`
	Name            string     `bson:"name"`
	PasswordHash    string     `bson:"password_hash"`
	EmailVerifiedAt *time.Time `bson:"email_verified_at,omitempty"`
	DisabledAt      *time.Time `bson:"disabled_at,omitempty"`
	CreatedAt       time.Time  `bson:"created_at"`
	UpdatedAt       *time.Time `bson:"updated_at,omitempty"`
}

func toUserDoc(u control.User) userDoc {
	return userDoc{ID: u.ID, Email: control.NormalizeEmail(u.Email), Name: u.Name, PasswordHash: u.PasswordHash,
		EmailVerifiedAt: tp(u.EmailVerifiedAt), DisabledAt: tp(u.DisabledAt), CreatedAt: utc(u.CreatedAt), UpdatedAt: tp(u.UpdatedAt)}
}

func (d userDoc) record() control.User {
	return control.User{ID: d.ID, Email: d.Email, Name: d.Name, PasswordHash: d.PasswordHash,
		EmailVerifiedAt: tv(d.EmailVerifiedAt), DisabledAt: tv(d.DisabledAt), CreatedAt: utc(d.CreatedAt), UpdatedAt: tv(d.UpdatedAt)}
}

type sessionDoc struct {
	TokenHash  string    `bson:"_id"`
	UserID     string    `bson:"user_id"`
	CreatedAt  time.Time `bson:"created_at"`
	LastSeenAt time.Time `bson:"last_seen_at"`
	ExpiresAt  time.Time `bson:"expires_at"`
	IP         string    `bson:"ip,omitempty"`
	UserAgent  string    `bson:"user_agent,omitempty"`
}

func (d sessionDoc) record() control.Session {
	return control.Session{TokenHash: d.TokenHash, UserID: d.UserID, CreatedAt: utc(d.CreatedAt), LastSeenAt: utc(d.LastSeenAt),
		ExpiresAt: utc(d.ExpiresAt), IP: d.IP, UserAgent: d.UserAgent}
}

type tokenDoc struct {
	Hash      string    `bson:"_id"`
	Kind      string    `bson:"kind"`
	UserID    string    `bson:"user_id"`
	CreatedAt time.Time `bson:"created_at"`
	ExpiresAt time.Time `bson:"expires_at"`
}

func (d tokenDoc) record() control.Token {
	return control.Token{Hash: d.Hash, Kind: control.TokenKind(d.Kind), UserID: d.UserID, CreatedAt: utc(d.CreatedAt), ExpiresAt: utc(d.ExpiresAt)}
}

type orgSettingsDoc struct {
	RequireEmailVerification bool     `bson:"require_email_verification"`
	AllowedEmailDomains      []string `bson:"allowed_email_domains,omitempty"`
	DefaultMemberRole        string   `bson:"default_member_role,omitempty"`
}

type orgDoc struct {
	ID        string         `bson:"_id"`
	Name      string         `bson:"name"`
	Slug      string         `bson:"slug"`
	Settings  orgSettingsDoc `bson:"settings"`
	CreatedAt time.Time      `bson:"created_at"`
	UpdatedAt *time.Time     `bson:"updated_at,omitempty"`
}

func toSettingsDoc(s control.OrgSettings) orgSettingsDoc {
	return orgSettingsDoc{RequireEmailVerification: s.RequireEmailVerification, AllowedEmailDomains: s.AllowedEmailDomains, DefaultMemberRole: string(s.DefaultMemberRole)}
}

func toOrgDoc(o control.Organization) orgDoc {
	return orgDoc{ID: o.ID, Name: o.Name, Slug: control.NormalizeSlug(o.Slug), Settings: toSettingsDoc(o.Settings), CreatedAt: utc(o.CreatedAt), UpdatedAt: tp(o.UpdatedAt)}
}

func (d orgDoc) record() control.Organization {
	return control.Organization{ID: d.ID, Name: d.Name, Slug: d.Slug, CreatedAt: utc(d.CreatedAt), UpdatedAt: tv(d.UpdatedAt),
		Settings: control.OrgSettings{RequireEmailVerification: d.Settings.RequireEmailVerification, AllowedEmailDomains: d.Settings.AllowedEmailDomains,
			DefaultMemberRole: control.Role(d.Settings.DefaultMemberRole)}}
}

type memberDoc struct {
	ID       string    `bson:"_id"`
	OrgID    string    `bson:"org_id"`
	UserID   string    `bson:"user_id"`
	Role     string    `bson:"role"`
	JoinedAt time.Time `bson:"joined_at"`
}

func (d memberDoc) record() control.Membership {
	return control.Membership{ID: d.ID, OrgID: d.OrgID, UserID: d.UserID, Role: control.Role(d.Role), JoinedAt: utc(d.JoinedAt)}
}

type invitationDoc struct {
	ID            string    `bson:"_id"`
	OrgID         string    `bson:"org_id"`
	Email         string    `bson:"email"`
	Role          string    `bson:"role"`
	TokenHash     string    `bson:"token_hash"`
	InvitedBy     string    `bson:"invited_by"`
	InvitedByName string    `bson:"invited_by_name"`
	Status        string    `bson:"status"`
	CreatedAt     time.Time `bson:"created_at"`
	ExpiresAt     time.Time `bson:"expires_at"`
	// PurgeAt drives the TTL index that removes old invitations.
	PurgeAt time.Time `bson:"purge_at"`
}

func (d invitationDoc) record() control.Invitation {
	return control.Invitation{ID: d.ID, OrgID: d.OrgID, Email: d.Email, Role: control.Role(d.Role), TokenHash: d.TokenHash, InvitedBy: d.InvitedBy,
		InvitedByName: d.InvitedByName, Status: control.InvitationStatus(d.Status), CreatedAt: utc(d.CreatedAt), ExpiresAt: utc(d.ExpiresAt)}
}

type projectDoc struct {
	ID          string     `bson:"_id"`
	OrgID       string     `bson:"org_id"`
	Name        string     `bson:"name"`
	Slug        string     `bson:"slug"`
	Description string     `bson:"description"`
	CreatedAt   time.Time  `bson:"created_at"`
	UpdatedAt   *time.Time `bson:"updated_at,omitempty"`
}

func (d projectDoc) record() control.Project {
	return control.Project{ID: d.ID, OrgID: d.OrgID, Name: d.Name, Slug: d.Slug, Description: d.Description, CreatedAt: utc(d.CreatedAt), UpdatedAt: tv(d.UpdatedAt)}
}

type integrationDoc struct {
	Language   string `bson:"language"`
	Framework  string `bson:"framework,omitempty"`
	SDKName    string `bson:"sdk_name,omitempty"`
	SDKVersion string `bson:"sdk_version,omitempty"`
}

type serviceDoc struct {
	ID          string         `bson:"_id"`
	OrgID       string         `bson:"org_id"`
	ProjectID   string         `bson:"project_id"`
	Name        string         `bson:"name"`
	Description string         `bson:"description"`
	Integration integrationDoc `bson:"integration"`
	CreatedAt   time.Time      `bson:"created_at"`
	UpdatedAt   *time.Time     `bson:"updated_at,omitempty"`
}

func toIntegrationDoc(i control.Integration) integrationDoc {
	return integrationDoc{Language: i.Language, Framework: i.Framework, SDKName: i.SDKName, SDKVersion: i.SDKVersion}
}

func (d serviceDoc) record() control.Service {
	return control.Service{ID: d.ID, OrgID: d.OrgID, ProjectID: d.ProjectID, Name: d.Name, Description: d.Description, CreatedAt: utc(d.CreatedAt), UpdatedAt: tv(d.UpdatedAt),
		Integration: control.Integration{Language: d.Integration.Language, Framework: d.Integration.Framework, SDKName: d.Integration.SDKName, SDKVersion: d.Integration.SDKVersion}}
}

type environmentDoc struct {
	ID        string    `bson:"_id"`
	OrgID     string    `bson:"org_id"`
	ProjectID string    `bson:"project_id"`
	ServiceID string    `bson:"service_id"`
	Name      string    `bson:"name"`
	CreatedAt time.Time `bson:"created_at"`
}

func toEnvDoc(e control.Environment) environmentDoc {
	return environmentDoc{ID: e.ID, OrgID: e.OrgID, ProjectID: e.ProjectID, ServiceID: e.ServiceID, Name: control.NormalizeSlug(e.Name), CreatedAt: utc(e.CreatedAt)}
}

func (d environmentDoc) record() control.Environment {
	return control.Environment{ID: d.ID, OrgID: d.OrgID, ProjectID: d.ProjectID, ServiceID: d.ServiceID, Name: d.Name, CreatedAt: utc(d.CreatedAt)}
}

type apiKeyDoc struct {
	ID             string     `bson:"_id"`
	OrgID          string     `bson:"org_id"`
	ProjectID      string     `bson:"project_id"`
	ServiceID      string     `bson:"service_id"`
	EnvironmentID  string     `bson:"environment_id"`
	Hash           string     `bson:"hash"`
	Prefix         string     `bson:"prefix"`
	Name           string     `bson:"name"`
	Kind           string     `bson:"kind"`
	AllowedOrigins []string   `bson:"allowed_origins,omitempty"`
	CreatedBy      string     `bson:"created_by"`
	CreatedByName  string     `bson:"created_by_name"`
	CreatedAt      time.Time  `bson:"created_at"`
	LastUsedAt     *time.Time `bson:"last_used_at,omitempty"`
	RevokedAt      *time.Time `bson:"revoked_at,omitempty"`
	Legacy         bool       `bson:"legacy,omitempty"`
	// Project, service and environment names are copied here so a key
	// lookup on the ingest path is one read. All three are immutable, and
	// deleting any of them deletes its keys.
	ProjectSlug     string `bson:"project_slug"`
	ServiceName     string `bson:"service_name"`
	EnvironmentName string `bson:"environment_name"`
}

func (d apiKeyDoc) record() control.APIKey {
	return control.APIKey{ID: d.ID, OrgID: d.OrgID, ProjectID: d.ProjectID, ServiceID: d.ServiceID, EnvironmentID: d.EnvironmentID, Hash: d.Hash,
		Prefix: d.Prefix, Name: d.Name, Kind: control.KeyKind(d.Kind), AllowedOrigins: d.AllowedOrigins, CreatedBy: d.CreatedBy, CreatedByName: d.CreatedByName,
		CreatedAt: utc(d.CreatedAt), LastUsedAt: tv(d.LastUsedAt), RevokedAt: tv(d.RevokedAt), Legacy: d.Legacy}
}

func (d apiKeyDoc) scope() control.KeyScope {
	return control.KeyScope{KeyID: d.ID, OrgID: d.OrgID, ProjectID: d.ProjectID, ServiceID: d.ServiceID, EnvironmentID: d.EnvironmentID,
		Project: d.ProjectSlug, Service: d.ServiceName, Environment: d.EnvironmentName, Kind: control.KeyKind(d.Kind), AllowedOrigins: d.AllowedOrigins, Legacy: d.Legacy}
}

type alertRuleDoc struct {
	ID             string     `bson:"_id"`
	OrgID          string     `bson:"org_id"`
	ProjectID      string     `bson:"project_id"`
	Name           string     `bson:"name"`
	Type           string     `bson:"type"`
	ServiceID      string     `bson:"service_id,omitempty"`
	Environment    string     `bson:"environment,omitempty"`
	Threshold      float64    `bson:"threshold"`
	WindowMinutes  int        `bson:"window_minutes"`
	Severity       string     `bson:"severity"`
	DestinationIDs []string   `bson:"destination_ids"`
	Enabled        bool       `bson:"enabled"`
	CreatedAt      time.Time  `bson:"created_at"`
	UpdatedAt      *time.Time `bson:"updated_at,omitempty"`
}

func toRuleDoc(r control.AlertRule) alertRuleDoc {
	dests := r.DestinationIDs
	if dests == nil {
		dests = []string{} // stored as an array so $pull always applies
	}
	return alertRuleDoc{ID: r.ID, OrgID: r.OrgID, ProjectID: r.ProjectID, Name: r.Name, Type: string(r.Type), ServiceID: r.ServiceID, Environment: r.Environment,
		Threshold: r.Threshold, WindowMinutes: r.WindowMinutes, Severity: string(r.Severity), DestinationIDs: dests, Enabled: r.Enabled, CreatedAt: utc(r.CreatedAt), UpdatedAt: tp(r.UpdatedAt)}
}

func (d alertRuleDoc) record() control.AlertRule {
	var dests []control.ID
	if len(d.DestinationIDs) > 0 {
		dests = d.DestinationIDs
	}
	return control.AlertRule{ID: d.ID, OrgID: d.OrgID, ProjectID: d.ProjectID, Name: d.Name, Type: control.AlertRuleType(d.Type), ServiceID: d.ServiceID,
		Environment: d.Environment, Threshold: d.Threshold, WindowMinutes: d.WindowMinutes, Severity: control.AlertSeverity(d.Severity), DestinationIDs: dests,
		Enabled: d.Enabled, CreatedAt: utc(d.CreatedAt), UpdatedAt: tv(d.UpdatedAt)}
}

type destinationDoc struct {
	ID        string    `bson:"_id"`
	OrgID     string    `bson:"org_id"`
	Type      string    `bson:"type"`
	Name      string    `bson:"name"`
	Target    string    `bson:"target"`
	CreatedAt time.Time `bson:"created_at"`
}

func (d destinationDoc) record() control.Destination {
	return control.Destination{ID: d.ID, OrgID: d.OrgID, Type: control.DestinationType(d.Type), Name: d.Name, Target: d.Target, CreatedAt: utc(d.CreatedAt)}
}

type issueStateDoc struct {
	OrgID       string     `bson:"org_id"`
	ProjectID   string     `bson:"project_id"`
	Fingerprint string     `bson:"fingerprint"`
	Status      string     `bson:"status"`
	AssigneeID  string     `bson:"assignee_id,omitempty"`
	UpdatedBy   string     `bson:"updated_by,omitempty"`
	UpdatedAt   *time.Time `bson:"updated_at,omitempty"`
}

func (d issueStateDoc) record() control.IssueState {
	return control.IssueState{OrgID: d.OrgID, ProjectID: d.ProjectID, Fingerprint: d.Fingerprint, Status: control.IssueStatus(d.Status),
		AssigneeID: d.AssigneeID, UpdatedBy: d.UpdatedBy, UpdatedAt: tv(d.UpdatedAt)}
}

type auditDoc struct {
	ID          string    `bson:"_id"`
	OrgID       string    `bson:"org_id"`
	ActorID     string    `bson:"actor_id,omitempty"`
	ActorName   string    `bson:"actor_name"`
	Action      string    `bson:"action"`
	TargetType  string    `bson:"target_type,omitempty"`
	TargetID    string    `bson:"target_id,omitempty"`
	TargetLabel string    `bson:"target_label,omitempty"`
	IP          string    `bson:"ip,omitempty"`
	CreatedAt   time.Time `bson:"created_at"`
	// ExpireAt drives the TTL index that enforces audit retention.
	ExpireAt time.Time `bson:"expire_at"`
}

func (d auditDoc) record() control.AuditEntry {
	return control.AuditEntry{ID: d.ID, OrgID: d.OrgID, ActorID: d.ActorID, ActorName: d.ActorName, Action: d.Action, TargetType: d.TargetType,
		TargetID: d.TargetID, TargetLabel: d.TargetLabel, IP: d.IP, CreatedAt: utc(d.CreatedAt)}
}

type incidentDoc struct {
	ID          string     `bson:"_id"`
	OrgID       string     `bson:"org_id"`
	ProjectID   string     `bson:"project_id"`
	RuleID      string     `bson:"rule_id"`
	RuleName    string     `bson:"rule_name"`
	RuleType    string     `bson:"rule_type"`
	Severity    string     `bson:"severity"`
	Value       string     `bson:"value"`
	TriggeredAt time.Time  `bson:"triggered_at"`
	ResolvedAt  *time.Time `bson:"resolved_at"`
	Pending     []string   `bson:"pending"`
	Attempts    int        `bson:"attempts"`
	LastError   string     `bson:"last_error,omitempty"`
	UpdatedAt   time.Time  `bson:"updated_at"`
	// Open and Active are derived, for indexes: Active means open or with
	// notifications to send.
	Open   bool `bson:"open"`
	Active bool `bson:"active"`
}

func toIncidentDoc(i control.AlertIncident) incidentDoc {
	pending := i.Pending
	if pending == nil {
		pending = []string{}
	}
	return incidentDoc{
		ID: i.ID, OrgID: i.OrgID, ProjectID: i.ProjectID, RuleID: i.RuleID, RuleName: i.RuleName, RuleType: string(i.RuleType),
		Severity: string(i.Severity), Value: i.Value, TriggeredAt: utc(i.TriggeredAt), ResolvedAt: tp(i.ResolvedAt),
		Pending: pending, Attempts: i.Attempts, LastError: i.LastError, UpdatedAt: utc(i.UpdatedAt),
		Open: i.Open(), Active: i.Open() || len(i.Pending) > 0,
	}
}

func (d incidentDoc) record() control.AlertIncident {
	var pending []control.ID
	if len(d.Pending) > 0 {
		pending = d.Pending
	}
	return control.AlertIncident{
		ID: d.ID, OrgID: d.OrgID, ProjectID: d.ProjectID, RuleID: d.RuleID, RuleName: d.RuleName, RuleType: control.AlertRuleType(d.RuleType),
		Severity: control.AlertSeverity(d.Severity), Value: d.Value, TriggeredAt: utc(d.TriggeredAt), ResolvedAt: tv(d.ResolvedAt),
		Pending: pending, Attempts: d.Attempts, LastError: d.LastError, UpdatedAt: utc(d.UpdatedAt),
	}
}

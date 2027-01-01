package httpapi

import (
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/manage"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// JSON shapes of the API. They are also the source of the OpenAPI schemas
// (openapi.go), so field tags are the contract: snake_case, pointers for
// values that may be null.

type List[T any] struct {
	Items []T `json:"items"`
}

func list[T any](items []T) List[T] {
	if items == nil {
		items = []T{}
	}
	return List[T]{Items: items}
}

func mapList[A, B any](in []A, f func(A) B) List[B] {
	out := make([]B, len(in))
	for i, a := range in {
		out[i] = f(a)
	}
	return list(out)
}

func tp(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func sp(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

type SystemStatus struct {
	Initialized        bool   `json:"initialized"`
	PublicSignup       bool   `json:"public_signup"`
	EmailDelivery      bool   `json:"email_delivery"`
	Version            string `json:"version"`
	Mode               string `json:"mode"`
	SignupMode         string `json:"signup_mode,omitempty"`
	OwnerSignupAllowed bool   `json:"owner_signup_allowed"`
	MultiOwner         bool   `json:"multi_owner"`
}

func statusView(s manage.SystemStatus) SystemStatus {
	return SystemStatus{
		Initialized: s.Initialized, PublicSignup: s.PublicSignup, EmailDelivery: s.EmailDelivery,
		Version: s.Version, Mode: "http", SignupMode: s.SignupMode,
		OwnerSignupAllowed: s.OwnerSignupAllowed, MultiOwner: s.MultiOwner,
	}
}

type User struct {
	ID            string    `json:"id"`
	Email         string    `json:"email"`
	Name          string    `json:"name"`
	EmailVerified bool      `json:"email_verified"`
	CreatedAt     time.Time `json:"created_at"`
}

func userView(u control.User) User {
	return User{ID: u.ID, Email: u.Email, Name: u.Name, EmailVerified: !u.EmailVerifiedAt.IsZero(), CreatedAt: u.CreatedAt}
}

type OrgSettings struct {
	RequireEmailVerification bool     `json:"require_email_verification"`
	AllowedEmailDomains      []string `json:"allowed_email_domains"`
	DefaultMemberRole        string   `json:"default_member_role"`
}

type Organization struct {
	ID        string      `json:"id"`
	Name      string      `json:"name"`
	Slug      string      `json:"slug"`
	CreatedAt time.Time   `json:"created_at"`
	Settings  OrgSettings `json:"settings"`
}

func orgView(o control.Organization) Organization {
	domains := o.Settings.AllowedEmailDomains
	if domains == nil {
		domains = []string{}
	}
	return Organization{ID: o.ID, Name: o.Name, Slug: o.Slug, CreatedAt: o.CreatedAt,
		Settings: OrgSettings{RequireEmailVerification: o.Settings.RequireEmailVerification, AllowedEmailDomains: domains, DefaultMemberRole: string(o.Settings.DefaultMemberRole)}}
}

// OrganizationWithRole is an organization as listed for its member.
type OrganizationWithRole struct {
	Organization
	Role string `json:"role"`
}

type Membership struct {
	Organization Organization `json:"organization"`
	Role         string       `json:"role"`
}

type Session struct {
	User        User         `json:"user"`
	Memberships []Membership `json:"memberships"`
}

func sessionView(v manage.SessionView) Session {
	ms := make([]Membership, len(v.Memberships))
	for i, m := range v.Memberships {
		ms[i] = Membership{Organization: orgView(m.Organization), Role: string(m.Role)}
	}
	return Session{User: userView(v.User), Memberships: ms}
}

type UserSummary struct {
	ID    string `json:"id"`
	Email string `json:"email"`
	Name  string `json:"name"`
}

type Member struct {
	ID             string      `json:"id"`
	OrganizationID string      `json:"organization_id"`
	Role           string      `json:"role"`
	JoinedAt       time.Time   `json:"joined_at"`
	User           UserSummary `json:"user"`
}

func memberView(m control.MemberWithUser) Member {
	return Member{ID: m.ID, OrganizationID: m.OrgID, Role: string(m.Role), JoinedAt: m.JoinedAt, User: UserSummary{ID: m.User.ID, Email: m.User.Email, Name: m.User.Name}}
}

type Invitation struct {
	ID             string    `json:"id"`
	OrganizationID string    `json:"organization_id"`
	Email          string    `json:"email"`
	Role           string    `json:"role"`
	Status         string    `json:"status"`
	InvitedBy      string    `json:"invited_by"`
	CreatedAt      time.Time `json:"created_at"`
	ExpiresAt      time.Time `json:"expires_at"`
}

func invitationView(i control.Invitation, now time.Time) Invitation {
	status := string(i.Status)
	if i.Status == control.InvitationPending && !i.ExpiresAt.After(now) {
		status = "expired"
	}
	return Invitation{ID: i.ID, OrganizationID: i.OrgID, Email: i.Email, Role: string(i.Role), Status: status, InvitedBy: i.InvitedByName, CreatedAt: i.CreatedAt, ExpiresAt: i.ExpiresAt}
}

// CreatedInvitation carries the link when the email was not delivered.
type CreatedInvitation struct {
	Invitation
	Link *string `json:"link"`
}

type OrgRef struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type InvitationInfo struct {
	Email        string    `json:"email"`
	Role         string    `json:"role"`
	Organization OrgRef    `json:"organization"`
	InvitedBy    string    `json:"invited_by"`
	ExpiresAt    time.Time `json:"expires_at"`
}

type AuditEntry struct {
	ID             string    `json:"id"`
	OrganizationID string    `json:"organization_id"`
	Actor          string    `json:"actor"`
	Action         string    `json:"action"`
	Target         string    `json:"target"`
	CreatedAt      time.Time `json:"created_at"`
	IP             string    `json:"ip"`
}

type AuditPage struct {
	Items      []AuditEntry `json:"items"`
	NextCursor *string      `json:"next_cursor"`
}

type Project struct {
	ID             string    `json:"id"`
	OrganizationID string    `json:"organization_id"`
	Name           string    `json:"name"`
	Slug           string    `json:"slug"`
	Description    string    `json:"description"`
	CreatedAt      time.Time `json:"created_at"`
	ServiceCount   int       `json:"service_count"`
}

func projectView(p manage.ProjectInfo) Project {
	return Project{ID: p.ID, OrganizationID: p.OrgID, Name: p.Name, Slug: p.Slug, Description: p.Description, CreatedAt: p.CreatedAt, ServiceCount: p.ServiceCount}
}

type Integration struct {
	Language   string `json:"language"`
	Framework  string `json:"framework"`
	SDKName    string `json:"sdk_name"`
	SDKVersion string `json:"sdk_version"`
}

type Environment struct {
	ID        string    `json:"id"`
	ServiceID string    `json:"service_id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

func envView(e control.Environment) Environment {
	return Environment{ID: e.ID, ServiceID: e.ServiceID, Name: e.Name, CreatedAt: e.CreatedAt}
}

type Service struct {
	ID             string        `json:"id"`
	OrganizationID string        `json:"organization_id"`
	ProjectID      string        `json:"project_id"`
	Name           string        `json:"name"`
	Slug           string        `json:"slug"`
	Description    string        `json:"description"`
	Integration    Integration   `json:"integration"`
	Environments   []Environment `json:"environments"`
	CreatedAt      time.Time     `json:"created_at"`
	// LastSeenAt is when the service last sent an event; null if never.
	LastSeenAt *time.Time `json:"last_seen_at"`
}

func serviceView(s manage.ServiceInfo) Service {
	return Service{ID: s.ID, OrganizationID: s.OrgID, ProjectID: s.ProjectID, Name: s.Name, Slug: s.Name, Description: s.Description,
		Integration:  Integration{Language: s.Integration.Language, Framework: s.Integration.Framework, SDKName: s.Integration.SDKName, SDKVersion: s.Integration.SDKVersion},
		Environments: mapList(s.Environments, envView).Items, CreatedAt: s.CreatedAt, LastSeenAt: tp(s.LastSeen)}
}

type APIKey struct {
	ID             string     `json:"id"`
	OrganizationID string     `json:"organization_id"`
	ProjectID      string     `json:"project_id"`
	ServiceID      string     `json:"service_id"`
	EnvironmentID  string     `json:"environment_id"`
	Service        string     `json:"service"`
	Environment    string     `json:"environment"`
	Name           string     `json:"name"`
	Kind           string     `json:"kind"`
	Prefix         string     `json:"prefix"`
	AllowedOrigins []string   `json:"allowed_origins"`
	CreatedBy      string     `json:"created_by"`
	CreatedAt      time.Time  `json:"created_at"`
	LastUsedAt     *time.Time `json:"last_used_at"`
	RevokedAt      *time.Time `json:"revoked_at"`
	Legacy         bool       `json:"legacy"`
}

func keyView(k manage.KeyInfo) APIKey {
	origins := k.AllowedOrigins
	if origins == nil {
		origins = []string{}
	}
	return APIKey{ID: k.ID, OrganizationID: k.OrgID, ProjectID: k.ProjectID, ServiceID: k.ServiceID, EnvironmentID: k.EnvironmentID, Service: k.Service,
		Environment: k.Environment, Name: k.Name, Kind: string(k.Kind), Prefix: k.Prefix, AllowedOrigins: origins, CreatedBy: k.CreatedByName,
		CreatedAt: k.CreatedAt, LastUsedAt: tp(k.LastUsedAt), RevokedAt: tp(k.RevokedAt), Legacy: k.Legacy}
}

// CreatedAPIKey is the only response that contains a key's secret.
type CreatedAPIKey struct {
	APIKey APIKey `json:"api_key"`
	Secret string `json:"secret"`
}

type AlertRule struct {
	ID             string   `json:"id"`
	ProjectID      string   `json:"project_id"`
	Name           string   `json:"name"`
	Type           string   `json:"type"`
	ServiceID      *string  `json:"service_id"`
	Environment    *string  `json:"environment"`
	Threshold      float64  `json:"threshold"`
	WindowMinutes  int      `json:"window_minutes"`
	Severity       string   `json:"severity"`
	DestinationIDs []string `json:"destination_ids"`
	Enabled        bool     `json:"enabled"`
	// State is "firing" while the rule has an open incident, else "ok".
	State     string    `json:"state"`
	CreatedAt time.Time `json:"created_at"`
}

func ruleView(r control.AlertRule, firing bool) AlertRule {
	state := "ok"
	if firing {
		state = "firing"
	}
	dests := r.DestinationIDs
	if dests == nil {
		dests = []string{}
	}
	return AlertRule{ID: r.ID, ProjectID: r.ProjectID, Name: r.Name, Type: string(r.Type), ServiceID: sp(r.ServiceID), Environment: sp(r.Environment),
		Threshold: r.Threshold, WindowMinutes: r.WindowMinutes, Severity: string(r.Severity), DestinationIDs: dests, Enabled: r.Enabled, State: state, CreatedAt: r.CreatedAt}
}

type Destination struct {
	ID             string `json:"id"`
	OrganizationID string `json:"organization_id"`
	Type           string `json:"type"`
	Name           string `json:"name"`
	// Target is masked: the secret part of webhook URLs and keys is hidden.
	Target    string    `json:"target"`
	CreatedAt time.Time `json:"created_at"`
}

func destinationView(d control.Destination) Destination {
	return Destination{ID: d.ID, OrganizationID: d.OrgID, Type: string(d.Type), Name: d.Name, Target: manage.MaskTarget(d), CreatedAt: d.CreatedAt}
}

type IssueState struct {
	Fingerprint string     `json:"fingerprint"`
	Status      string     `json:"status"`
	AssigneeID  *string    `json:"assignee_id"`
	UpdatedBy   string     `json:"updated_by"`
	UpdatedAt   *time.Time `json:"updated_at"`
}

func issueView(s control.IssueState) IssueState {
	return IssueState{Fingerprint: s.Fingerprint, Status: string(s.Status), AssigneeID: sp(s.AssigneeID), UpdatedBy: s.UpdatedBy, UpdatedAt: tp(s.UpdatedAt)}
}

type SessionInfo struct {
	ID         string    `json:"id"`
	CreatedAt  time.Time `json:"created_at"`
	LastSeenAt time.Time `json:"last_seen_at"`
	IP         string    `json:"ip"`
	UserAgent  string    `json:"user_agent"`
	Current    bool      `json:"current"`
}

func sessionInfoView(s manage.SessionInfo) SessionInfo {
	return SessionInfo{ID: s.Handle, CreatedAt: s.CreatedAt, LastSeenAt: s.LastSeenAt, IP: s.IP, UserAgent: s.UserAgent, Current: s.Current}
}

// ErrorBody is the envelope of every error response.
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

type ErrorDetail struct {
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Fields  map[string]string `json:"fields,omitempty"`
}

package control

import (
	"strings"
	"time"
	"uuid"
)

// ID identifies a record. IDs are UUIDv7 strings created by the caller with
// NewID, so they are unguessable from outside but sort by creation time.
type ID = string

// NewID returns a new record ID.
func NewID() ID {
	return uuid.NewV7().String()
}

// Times left at their zero value mean "never" (not verified, not revoked,
// never used); adapters store them as absent.

// Installation holds settings for the whole installation.
type Installation struct {
	// InitializedAt is when the first administrator was created; zero before that.
	InitializedAt time.Time
	// PublicSignup lets anyone create an account. Off on new installations.
	PublicSignup bool
}

// Initialized reports whether first-admin setup has run.
func (i Installation) Initialized() bool { return !i.InitializedAt.IsZero() }

// User is a person who can sign in. Email is stored lower-cased.
type User struct {
	ID              ID
	Email           string
	Name            string
	PasswordHash    string // Argon2id, PHC string format
	EmailVerifiedAt time.Time
	DisabledAt      time.Time
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// UserUpdate changes the non-nil fields.
type UserUpdate struct {
	Name            *string
	PasswordHash    *string
	EmailVerifiedAt *time.Time
	DisabledAt      *time.Time
}

// UserSummary is the part of a user other tenants' members may see.
type UserSummary struct {
	ID    ID
	Email string
	Name  string
}

// Session is a signed-in browser. TokenHash is the SHA-256 of the cookie value.
type Session struct {
	TokenHash  string
	UserID     ID
	CreatedAt  time.Time
	LastSeenAt time.Time
	ExpiresAt  time.Time
	IP         string
	UserAgent  string
}

// TokenKind says what a one-time token is for.
type TokenKind string

const (
	TokenVerifyEmail   TokenKind = "verify_email"
	TokenResetPassword TokenKind = "reset_password"
)

// Token is a one-time link sent by email. Hash is the SHA-256 of the token.
type Token struct {
	Hash      string
	Kind      TokenKind
	UserID    ID
	CreatedAt time.Time
	ExpiresAt time.Time
}

// Role is a member's level of access to an organization.
type Role string

const (
	RoleViewer Role = "viewer"
	RoleMember Role = "member"
	RoleAdmin  Role = "admin"
	RoleOwner  Role = "owner"
)

var roleRank = map[Role]int{RoleViewer: 0, RoleMember: 1, RoleAdmin: 2, RoleOwner: 3}

// Valid reports whether r is a known role.
func (r Role) Valid() bool {
	_, ok := roleRank[r]
	return ok
}

// AtLeast reports whether r grants everything min grants.
func (r Role) AtLeast(min Role) bool {
	a, okA := roleRank[r]
	b, okB := roleRank[min]
	return okA && okB && a >= b
}

// Organization is the tenant boundary. Slug is stored lower-cased.
type Organization struct {
	ID        ID
	Name      string
	Slug      string
	Settings  OrgSettings
	CreatedAt time.Time
	UpdatedAt time.Time
}

type OrgSettings struct {
	RequireEmailVerification bool
	AllowedEmailDomains      []string
	DefaultMemberRole        Role
}

// OrganizationUpdate changes the non-nil fields.
type OrganizationUpdate struct {
	Name     *string
	Settings *OrgSettings
}

// Membership gives a user a role in an organization.
type Membership struct {
	ID       ID
	OrgID    ID
	UserID   ID
	Role     Role
	JoinedAt time.Time
}

type MemberWithUser struct {
	Membership
	User UserSummary
}

type MembershipWithOrg struct {
	Membership
	Organization Organization
}

type InvitationStatus string

const (
	InvitationPending  InvitationStatus = "pending"
	InvitationAccepted InvitationStatus = "accepted"
	InvitationRevoked  InvitationStatus = "revoked"
)

// Invitation asks someone to join an organization. Email is stored
// lower-cased; TokenHash is the SHA-256 of the link's token. An invitation
// past ExpiresAt keeps status pending; callers treat it as expired.
type Invitation struct {
	ID            ID
	OrgID         ID
	Email         string
	Role          Role
	TokenHash     string
	InvitedBy     ID
	InvitedByName string
	Status        InvitationStatus
	CreatedAt     time.Time
	ExpiresAt     time.Time
}

// Project is one product or application. Slug is stored lower-cased.
type Project struct {
	ID          ID
	OrgID       ID
	Name        string
	Slug        string
	Description string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type ProjectUpdate struct {
	Name        *string
	Description *string
}

// Integration describes how a service reports. It guides setup instructions
// only; ingestion accepts telemetry from any language.
type Integration struct {
	Language   string
	Framework  string
	SDKName    string
	SDKVersion string
}

// Service is one independently deployed component of a project. Name is a
// lower-case slug that SDKs report, so it never changes.
type Service struct {
	ID          ID
	OrgID       ID
	ProjectID   ID
	Name        string
	Description string
	Integration Integration
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type ServiceUpdate struct {
	Description *string
	Integration *Integration
}

// Environment is somewhere a service runs, such as "production".
type Environment struct {
	ID        ID
	OrgID     ID
	ProjectID ID
	ServiceID ID
	Name      string
	CreatedAt time.Time
}

type KeyKind string

const (
	// KeySecret is for server-side code.
	KeySecret KeyKind = "secret"
	// KeyPublic ships to browsers; only its AllowedOrigins may use it.
	KeyPublic KeyKind = "public"
)

// APIKey lets one service send telemetry for one environment. Hash is the
// hex SHA-256 of the key; the key itself is never stored.
type APIKey struct {
	ID             ID
	OrgID          ID
	ProjectID      ID
	ServiceID      ID
	EnvironmentID  ID
	Hash           string
	Prefix         string // first characters of the key, for display
	Name           string
	Kind           KeyKind
	AllowedOrigins []string
	CreatedBy      ID
	CreatedByName  string
	CreatedAt      time.Time
	LastUsedAt     time.Time
	RevokedAt      time.Time
	// Legacy marks a key imported from the v1 config file: its events name
	// their service and environment themselves.
	Legacy bool
}

// Revoked reports whether the key has been revoked.
func (k APIKey) Revoked() bool { return !k.RevokedAt.IsZero() }

// KeyScope is everything ingestion trusts about a request made with a key.
type KeyScope struct {
	KeyID         ID
	OrgID         ID
	ProjectID     ID
	ServiceID     ID
	EnvironmentID ID
	// OwnerID is set in multi-owner mode to select the owner database.
	OwnerID ID
	// Project, Service and Environment are names (slugs), which events store
	// next to the IDs so they stay readable.
	Project     string
	Service     string
	Environment string
	Kind        KeyKind
	// AllowedOrigins is a copy; callers may keep it.
	AllowedOrigins []string
	Legacy         bool
}

type AlertRuleType string

const (
	AlertErrorRate     AlertRuleType = "error_rate"
	AlertLatency       AlertRuleType = "latency"
	AlertCriticalError AlertRuleType = "critical_error"
	AlertAvailability  AlertRuleType = "availability"
)

type AlertSeverity string

const (
	AlertWarning  AlertSeverity = "warning"
	AlertCritical AlertSeverity = "critical"
)

// AlertRule notifies destinations when a condition holds. An empty ServiceID
// or Environment means every service or environment in the project.
type AlertRule struct {
	ID             ID
	OrgID          ID
	ProjectID      ID
	Name           string
	Type           AlertRuleType
	ServiceID      ID
	Environment    string
	Threshold      float64
	WindowMinutes  int
	Severity       AlertSeverity
	DestinationIDs []ID
	Enabled        bool
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

type DestinationType string

const (
	DestinationEmail     DestinationType = "email"
	DestinationSlack     DestinationType = "slack"
	DestinationWebhook   DestinationType = "webhook"
	DestinationPagerDuty DestinationType = "pagerduty"
)

// Destination is where alert notifications go. Target may embed a secret
// (webhook URLs do), so APIs must not return it in full.
type Destination struct {
	ID        ID
	OrgID     ID
	Type      DestinationType
	Name      string
	Target    string
	CreatedAt time.Time
}

type IssueStatus string

const (
	IssueUnresolved IssueStatus = "unresolved"
	IssueResolved   IssueStatus = "resolved"
	IssueIgnored    IssueStatus = "ignored"
)

// IssueState is the triage state people set on an error group. Groups are
// identified by the fingerprint telemetry computes; a group without a state
// is unresolved and unassigned.
type IssueState struct {
	OrgID       ID
	ProjectID   ID
	Fingerprint string
	Status      IssueStatus
	AssigneeID  ID
	UpdatedBy   ID
	UpdatedAt   time.Time
}

// AuditEntry records one management action.
type AuditEntry struct {
	ID          ID
	OrgID       ID
	ActorID     ID
	ActorName   string
	Action      string
	TargetType  string
	TargetID    ID
	TargetLabel string
	IP          string
	CreatedAt   time.Time
}

// NormalizeEmail returns the form emails are stored and looked up in.
func NormalizeEmail(email string) string {
	return strings.ToLower(strings.TrimSpace(email))
}

// Slugify turns a display name into a slug: lower-case letters and digits
// separated by single dashes, at most 60 characters. It returns "" when the
// name has no letters or digits.
func Slugify(name string) string {
	var b strings.Builder
	dash := false
	for _, r := range strings.ToLower(name) {
		switch {
		case r >= 'a' && r <= 'z' || r >= '0' && r <= '9':
			if dash && b.Len() > 0 {
				b.WriteByte('-')
			}
			dash = false
			b.WriteRune(r)
		default:
			dash = true
		}
		if b.Len() >= 60 {
			break
		}
	}
	return strings.TrimRight(b.String()[:min(b.Len(), 60)], "-")
}

// NormalizeSlug returns the form slugs and service names are stored in.
func NormalizeSlug(slug string) string {
	return strings.ToLower(strings.TrimSpace(slug))
}

// AlertIncident is one period during which an alert rule's condition held.
// The evaluator opens it when the rule starts firing and resolves it when
// the condition clears; notifications go out at both moments.
type AlertIncident struct {
	ID        ID
	OrgID     ID
	ProjectID ID
	RuleID    ID
	// RuleName, RuleType and Severity are copied from the rule, so history
	// stays readable after the rule changes or is deleted.
	RuleName string
	RuleType AlertRuleType
	Severity AlertSeverity
	// Value is the latest measurement, such as "12.5% errors".
	Value       string
	TriggeredAt time.Time
	// ResolvedAt is zero while the incident is open.
	ResolvedAt time.Time
	// Pending lists the destinations not yet told about the incident's
	// current state (firing, or resolved once ResolvedAt is set).
	Pending []ID
	// Attempts counts delivery rounds for the current state; LastError is
	// the latest delivery failure.
	Attempts  int
	LastError string
	UpdatedAt time.Time
}

// Open reports whether the incident is still firing.
func (i AlertIncident) Open() bool { return i.ResolvedAt.IsZero() }

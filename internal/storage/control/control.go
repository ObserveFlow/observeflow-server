// Package control defines the control plane store: users, organizations,
// projects, services, API keys and the other records people manage, as
// opposed to telemetry. See docs/control_plane_storage.md.
//
// The rules every adapter follows, and controltest checks:
//
//   - Callers create IDs (NewID) and timestamps. Adapters set UpdatedAt on
//     updates.
//   - Every method on an organization-owned record takes the organization ID.
//     A record in another organization is reported as ErrNotFound.
//   - The store keeps references consistent: creating a record whose parent
//     is missing, or in another organization, returns ErrNotFound, and a
//     child that names a different parent than the one it is created under
//     returns ErrInvalid.
//   - Delete removes everything the record owns (an organization's projects,
//     a project's services, a service's environments and keys...).
//   - Emails and slugs are stored lower-cased and matched case-insensitively.
//   - Lists are returned oldest first, except the audit log (newest first).
//   - Returned records never share memory with the store.
//   - Authorization (who may do what) is not the store's job.
//   - Inside WithTx, a conflict ends the transaction, as it does in MongoDB:
//     later calls in it fail, and WithTx returns an error even if fn
//     returns nil. To decide what to do, check first (Get, GetBySlug,
//     GetByHash...) instead of attempting a write and catching the conflict.
package control

import (
	"context"
	"time"
)

// Store is the control plane. All repositories share the store's connection,
// and inside WithTx they share its transaction.
type Store interface {
	Installation() InstallationRepo
	Users() Users
	Sessions() Sessions
	Tokens() Tokens
	Organizations() Organizations
	Members() Members
	Invitations() Invitations
	Projects() Projects
	Services() Services
	Environments() Environments
	APIKeys() APIKeys
	AlertRules() AlertRules
	Destinations() Destinations
	IssueStates() IssueStates
	AlertIncidents() AlertIncidents
	Leases() Leases
	Audit() AuditLog

	// WithTx runs fn in one transaction: either every write fn makes through
	// tx is kept, or none is. fn must use tx rather than the outer store. It
	// may run more than once when the database asks for a retry, so it must
	// not have effects outside tx, such as sending email.
	WithTx(ctx context.Context, fn func(ctx context.Context, tx Store) error) error

	// Ready reports whether the store can serve requests.
	Ready(ctx context.Context) error
	Close(ctx context.Context) error
}

type InstallationRepo interface {
	// Get returns the installation settings; before setup, the zero value.
	Get(ctx context.Context) (Installation, error)
	// MarkInitialized records first-admin setup. It succeeds once; later
	// calls return a conflict on "initialized", even when they race.
	MarkInitialized(ctx context.Context, at time.Time) error
	SetPublicSignup(ctx context.Context, enabled bool) error
}

type Users interface {
	// Create returns a conflict on "email" when the email is taken, ignoring case.
	Create(ctx context.Context, u User) error
	Get(ctx context.Context, id ID) (User, error)
	GetByEmail(ctx context.Context, email string) (User, error)
	Update(ctx context.Context, id ID, u UserUpdate) (User, error)
}

type Sessions interface {
	Create(ctx context.Context, s Session) error
	// Get returns ErrNotFound for unknown sessions and for sessions that
	// expired at or before now.
	Get(ctx context.Context, tokenHash string, now time.Time) (Session, error)
	// ListByUser returns the user's sessions that expire after now, oldest first.
	ListByUser(ctx context.Context, userID ID, now time.Time) ([]Session, error)
	// Touch records activity and moves the expiry.
	Touch(ctx context.Context, tokenHash string, seen, expires time.Time) error
	Delete(ctx context.Context, tokenHash string) error
	// DeleteByUser signs the user out everywhere except the session whose
	// hash is except (empty for everywhere).
	DeleteByUser(ctx context.Context, userID ID, except string) error
}

type Tokens interface {
	Create(ctx context.Context, t Token) error
	// Consume returns the token and deletes it, so a link works once. Unknown,
	// expired and wrong-kind tokens return ErrNotFound and are left alone.
	Consume(ctx context.Context, hash string, kind TokenKind, now time.Time) (Token, error)
	// DeleteByUser removes the user's unused tokens of one kind.
	DeleteByUser(ctx context.Context, userID ID, kind TokenKind) error
}

type Organizations interface {
	// Create returns a conflict on "slug" when the slug is taken.
	Create(ctx context.Context, o Organization) error
	Get(ctx context.Context, id ID) (Organization, error)
	GetBySlug(ctx context.Context, slug string) (Organization, error)
	Update(ctx context.Context, id ID, u OrganizationUpdate) (Organization, error)
	// Delete removes the organization and everything it owns: memberships,
	// invitations, projects and their children, destinations and audit entries.
	Delete(ctx context.Context, id ID) error
}

type Members interface {
	// Add returns ErrNotFound when the organization or user does not exist,
	// and a conflict on "member" when the user is already a member.
	Add(ctx context.Context, m Membership) error
	Get(ctx context.Context, orgID, userID ID) (Membership, error)
	ListByOrg(ctx context.Context, orgID ID) ([]MemberWithUser, error)
	ListByUser(ctx context.Context, userID ID) ([]MembershipWithOrg, error)
	SetRole(ctx context.Context, orgID, userID ID, role Role) error
	Remove(ctx context.Context, orgID, userID ID) error
	CountOwners(ctx context.Context, orgID ID) (int, error)
}

type Invitations interface {
	// Create returns a conflict on "email" when a pending invitation for the
	// same email exists in the organization, and on "token" when the token
	// hash is already used.
	Create(ctx context.Context, inv Invitation) error
	Get(ctx context.Context, orgID, id ID) (Invitation, error)
	// GetByToken is not scoped by organization: the token identifies it.
	GetByToken(ctx context.Context, tokenHash string) (Invitation, error)
	// ListPending returns pending invitations, including expired ones.
	ListPending(ctx context.Context, orgID ID) ([]Invitation, error)
	// Transition changes the status from from to to, or returns a conflict on
	// "status" when the invitation is no longer in from. Accepting an
	// invitation twice therefore fails.
	Transition(ctx context.Context, orgID, id ID, from, to InvitationStatus) error
}

type Projects interface {
	// Create returns a conflict on "slug" when the slug is taken in the organization.
	Create(ctx context.Context, p Project) error
	Get(ctx context.Context, orgID, id ID) (Project, error)
	List(ctx context.Context, orgID ID) ([]Project, error)
	Update(ctx context.Context, orgID, id ID, u ProjectUpdate) (Project, error)
	// Delete removes the project, its services, environments, keys, alert
	// rules and issue states.
	Delete(ctx context.Context, orgID, id ID) error
}

type Services interface {
	// Create stores the service with its first environments. It returns a
	// conflict on "name" when the project has a service of that name.
	Create(ctx context.Context, s Service, envs []Environment) error
	Get(ctx context.Context, orgID, id ID) (Service, error)
	ListByProject(ctx context.Context, orgID, projectID ID) ([]Service, error)
	Update(ctx context.Context, orgID, id ID, u ServiceUpdate) (Service, error)
	// Delete removes the service, its environments and keys, and the alert
	// rules scoped to it.
	Delete(ctx context.Context, orgID, id ID) error
}

type Environments interface {
	// Create returns a conflict on "name" when the service has an environment of that name.
	Create(ctx context.Context, e Environment) error
	Get(ctx context.Context, orgID, id ID) (Environment, error)
	ListByService(ctx context.Context, orgID, serviceID ID) ([]Environment, error)
	// Delete removes the environment and its keys. Refusing to delete an
	// environment with active keys is the caller's rule (CountActiveByEnvironment).
	Delete(ctx context.Context, orgID, id ID) error
}

type APIKeys interface {
	// Create returns a conflict on "hash" when the hash is already stored.
	Create(ctx context.Context, k APIKey) error
	Get(ctx context.Context, orgID, id ID) (APIKey, error)
	// GetByHash returns the key with this hash, revoked or not. It is not
	// scoped by organization; it is for idempotent imports, not for requests.
	GetByHash(ctx context.Context, hash string) (APIKey, error)
	// LookupByHash resolves a key on the ingest path. Unknown and revoked keys
	// both return ErrNotFound. It is not scoped by organization: the key is
	// the scope.
	LookupByHash(ctx context.Context, hash string) (KeyScope, error)
	ListByService(ctx context.Context, orgID, serviceID ID) ([]APIKey, error)
	ListByProject(ctx context.Context, orgID, projectID ID) ([]APIKey, error)
	// Revoke is idempotent: revoking a revoked key keeps the first time.
	Revoke(ctx context.Context, orgID, id ID, at time.Time) error
	CountActiveByEnvironment(ctx context.Context, orgID, envID ID) (int, error)
	// TouchLastUsed records when keys were last used. A time earlier than the
	// stored one is ignored, and unknown keys are skipped.
	TouchLastUsed(ctx context.Context, seen map[ID]time.Time) error
}

type AlertRules interface {
	// Create returns ErrNotFound when the project, the service (if set) or
	// any destination does not exist in the organization.
	Create(ctx context.Context, r AlertRule) error
	Get(ctx context.Context, orgID, id ID) (AlertRule, error)
	ListByProject(ctx context.Context, orgID, projectID ID) ([]AlertRule, error)
	// ListEnabled returns every enabled rule of every organization, for the
	// alert evaluator.
	ListEnabled(ctx context.Context) ([]AlertRule, error)
	// Update replaces the rule's editable fields with r's; IDs, project and
	// CreatedAt are kept. It checks references as Create does.
	Update(ctx context.Context, r AlertRule) (AlertRule, error)
	Delete(ctx context.Context, orgID, id ID) error
}

type Destinations interface {
	Create(ctx context.Context, d Destination) error
	Get(ctx context.Context, orgID, id ID) (Destination, error)
	List(ctx context.Context, orgID ID) ([]Destination, error)
	// Delete also removes the destination from every alert rule.
	Delete(ctx context.Context, orgID, id ID) error
}

type IssueStates interface {
	// Get returns ErrNotFound when the issue has no stored state.
	Get(ctx context.Context, orgID, projectID ID, fingerprint string) (IssueState, error)
	// List returns the stored states among fingerprints; issues without one
	// are left out.
	List(ctx context.Context, orgID, projectID ID, fingerprints []string) ([]IssueState, error)
	// Put creates or replaces the state. The project must exist in the organization.
	Put(ctx context.Context, s IssueState) error
}

type AlertIncidents interface {
	// Create stores a new incident. The project must exist in the
	// organization (ErrNotFound otherwise); an open incident for the same
	// rule is a conflict on "rule_id".
	Create(ctx context.Context, i AlertIncident) error
	// Update replaces the incident's value, resolution, pending
	// notifications, attempts and last error. IDs, rule details and
	// TriggeredAt are kept.
	Update(ctx context.Context, i AlertIncident) error
	// Active returns, across organizations, the incidents that are open or
	// still have notifications to send.
	Active(ctx context.Context) ([]AlertIncident, error)
	// ListByProject returns up to limit incidents of the project that were
	// open at some point in [from, to), most recently triggered first.
	ListByProject(ctx context.Context, orgID, projectID ID, from, to time.Time, limit int) ([]AlertIncident, error)
}

// Leases elect one holder for work only one service instance should do,
// such as evaluating alert rules.
type Leases interface {
	// Acquire takes or renews the named lease for holder until now+ttl. It
	// reports false, without error, while another holder's lease is valid.
	Acquire(ctx context.Context, name, holder string, ttl time.Duration, now time.Time) (bool, error)
}

type AuditLog interface {
	Append(ctx context.Context, e AuditEntry) error
	// List returns up to limit entries older than before (all when empty),
	// newest first.
	List(ctx context.Context, orgID ID, before ID, limit int) ([]AuditEntry, error)
}

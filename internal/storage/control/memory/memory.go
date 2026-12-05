// Package memory is a control.Store that keeps everything in process memory.
// It is for tests and local development: data is lost when the process exits.
//
// Transactions are serialized: WithTx holds the store's lock, works on a copy
// of the state and swaps the copy in only if fn succeeds.
package memory

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

type state struct {
	installation control.Installation
	users        map[control.ID]control.User
	sessions     map[string]control.Session
	tokens       map[string]control.Token
	orgs         map[control.ID]control.Organization
	members      map[control.ID]control.Membership
	invitations  map[control.ID]control.Invitation
	projects     map[control.ID]control.Project
	services     map[control.ID]control.Service
	environments map[control.ID]control.Environment
	keys         map[control.ID]control.APIKey
	rules        map[control.ID]control.AlertRule
	destinations map[control.ID]control.Destination
	issueStates  map[string]control.IssueState
	incidents    map[control.ID]control.AlertIncident
	leases       map[string]lease
	audit        map[control.ID]control.AuditEntry
}

type lease struct {
	holder  string
	expires time.Time
}

func newState() *state {
	return &state{
		users:        map[control.ID]control.User{},
		sessions:     map[string]control.Session{},
		tokens:       map[string]control.Token{},
		orgs:         map[control.ID]control.Organization{},
		members:      map[control.ID]control.Membership{},
		invitations:  map[control.ID]control.Invitation{},
		projects:     map[control.ID]control.Project{},
		services:     map[control.ID]control.Service{},
		environments: map[control.ID]control.Environment{},
		keys:         map[control.ID]control.APIKey{},
		rules:        map[control.ID]control.AlertRule{},
		destinations: map[control.ID]control.Destination{},
		issueStates:  map[string]control.IssueState{},
		incidents:    map[control.ID]control.AlertIncident{},
		leases:       map[string]lease{},
		audit:        map[control.ID]control.AuditEntry{},
	}
}

// clone copies the maps. Records are values; the slices inside them are
// never modified in place (updates replace them), so sharing is safe.
func (s *state) clone() *state {
	return &state{
		installation: s.installation,
		users:        maps.Clone(s.users),
		sessions:     maps.Clone(s.sessions),
		tokens:       maps.Clone(s.tokens),
		orgs:         maps.Clone(s.orgs),
		members:      maps.Clone(s.members),
		invitations:  maps.Clone(s.invitations),
		projects:     maps.Clone(s.projects),
		services:     maps.Clone(s.services),
		environments: maps.Clone(s.environments),
		keys:         maps.Clone(s.keys),
		rules:        maps.Clone(s.rules),
		destinations: maps.Clone(s.destinations),
		issueStates:  maps.Clone(s.issueStates),
		incidents:    maps.Clone(s.incidents),
		leases:       maps.Clone(s.leases),
		audit:        maps.Clone(s.audit),
	}
}

type db struct {
	mu sync.Mutex
	st *state
}

// Store implements control.Store.
type Store struct {
	db *db
	// tx is the state a transaction works on; nil outside transactions.
	tx *state
	// txn tracks whether the transaction has been aborted by a conflict.
	txn *txn
}

// txn mirrors MongoDB: a conflict inside a transaction aborts it.
type txn struct{ aborted error }

// errAborted is returned by calls made after a conflict ended the transaction.
var errAborted = errors.New("memory: transaction aborted by an earlier conflict")

var _ control.Store = (*Store)(nil)

// New returns an empty store.
func New() *Store {
	return &Store{db: &db{st: newState()}}
}

// do runs fn on the current state: the transaction's, or the shared one under the lock.
func (s *Store) do(fn func(st *state) error) error {
	if s.tx != nil {
		if s.txn.aborted != nil {
			return errAborted
		}
		err := fn(s.tx)
		if errors.Is(err, control.ErrConflict) {
			s.txn.aborted = err
		}
		return err
	}
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	return fn(s.db.st)
}

func (s *Store) WithTx(ctx context.Context, fn func(ctx context.Context, tx control.Store) error) error {
	if s.tx != nil {
		return fn(ctx, s) // already inside a transaction
	}
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	work := s.db.st.clone()
	t := &txn{}
	if err := fn(ctx, &Store{db: s.db, tx: work, txn: t}); err != nil {
		return err
	}
	if t.aborted != nil {
		// fn carried on after a conflict; MongoDB would fail the commit.
		return fmt.Errorf("transaction aborted: %w", t.aborted)
	}
	s.db.st = work
	return nil
}

func (s *Store) Ready(context.Context) error { return nil }
func (s *Store) Close(context.Context) error { return nil }

func (s *Store) Installation() control.InstallationRepo { return installationRepo{s} }
func (s *Store) Users() control.Users                   { return users{s} }
func (s *Store) Sessions() control.Sessions             { return sessions{s} }
func (s *Store) Tokens() control.Tokens                 { return tokens{s} }
func (s *Store) Organizations() control.Organizations   { return organizations{s} }
func (s *Store) Members() control.Members               { return members{s} }
func (s *Store) Invitations() control.Invitations       { return invitations{s} }
func (s *Store) Projects() control.Projects             { return projects{s} }
func (s *Store) Services() control.Services             { return services{s} }
func (s *Store) Environments() control.Environments     { return environments{s} }
func (s *Store) APIKeys() control.APIKeys               { return apiKeys{s} }
func (s *Store) AlertRules() control.AlertRules         { return alertRules{s} }
func (s *Store) Destinations() control.Destinations     { return destinations{s} }
func (s *Store) IssueStates() control.IssueStates       { return issueStates{s} }
func (s *Store) AlertIncidents() control.AlertIncidents { return alertIncidents{s} }
func (s *Store) Leases() control.Leases                 { return leases{s} }
func (s *Store) Audit() control.AuditLog                { return auditLog{s} }

// ---------------------------------------------------------------- helpers

// sorted returns the map's values matching keep, oldest first (IDs are UUIDv7).
func sorted[V any](m map[control.ID]V, keep func(V) bool, id func(V) control.ID) []V {
	var out []V
	for _, v := range m {
		if keep(v) {
			out = append(out, v)
		}
	}
	slices.SortFunc(out, func(a, b V) int { return cmp.Compare(id(a), id(b)) })
	return out
}

func get[V any](m map[control.ID]V, id control.ID, orgID control.ID, org func(V) control.ID) (V, error) {
	v, ok := m[id]
	if !ok || org(v) != orgID {
		var zero V
		return zero, control.ErrNotFound
	}
	return v, nil
}

func now() time.Time { return time.Now().UTC() }

// ---------------------------------------------------------------- cascades

func (st *state) deleteService(id control.ID) {
	delete(st.services, id)
	for k, e := range st.environments {
		if e.ServiceID == id {
			delete(st.environments, k)
		}
	}
	for k, key := range st.keys {
		if key.ServiceID == id {
			delete(st.keys, k)
		}
	}
	for k, r := range st.rules {
		if r.ServiceID == id {
			delete(st.rules, k)
		}
	}
}

func (st *state) deleteProject(id control.ID) {
	delete(st.projects, id)
	for k, s := range st.services {
		if s.ProjectID == id {
			st.deleteService(k)
		}
	}
	for k, r := range st.rules {
		if r.ProjectID == id {
			delete(st.rules, k)
		}
	}
	for k, is := range st.issueStates {
		if is.ProjectID == id {
			delete(st.issueStates, k)
		}
	}
	for k, inc := range st.incidents {
		if inc.ProjectID == id {
			delete(st.incidents, k)
		}
	}
}

func (st *state) deleteOrg(id control.ID) {
	delete(st.orgs, id)
	for k, p := range st.projects {
		if p.OrgID == id {
			st.deleteProject(k)
		}
	}
	for k, m := range st.members {
		if m.OrgID == id {
			delete(st.members, k)
		}
	}
	for k, inv := range st.invitations {
		if inv.OrgID == id {
			delete(st.invitations, k)
		}
	}
	for k, d := range st.destinations {
		if d.OrgID == id {
			delete(st.destinations, k)
		}
	}
	for k, a := range st.audit {
		if a.OrgID == id {
			delete(st.audit, k)
		}
	}
}

// ---------------------------------------------------------------- installation

type installationRepo struct{ s *Store }

func (r installationRepo) Get(context.Context) (control.Installation, error) {
	var out control.Installation
	err := r.s.do(func(st *state) error { out = st.installation; return nil })
	return out, err
}

func (r installationRepo) MarkInitialized(_ context.Context, at time.Time) error {
	return r.s.do(func(st *state) error {
		if st.installation.Initialized() {
			return control.Conflict("initialized")
		}
		st.installation.InitializedAt = at
		return nil
	})
}

func (r installationRepo) SetPublicSignup(_ context.Context, enabled bool) error {
	return r.s.do(func(st *state) error { st.installation.PublicSignup = enabled; return nil })
}

// ---------------------------------------------------------------- users

type users struct{ s *Store }

func (r users) Create(_ context.Context, u control.User) error {
	if u.ID == "" {
		return control.ErrInvalid
	}
	u.Email = control.NormalizeEmail(u.Email)
	return r.s.do(func(st *state) error {
		if _, ok := st.users[u.ID]; ok {
			return control.Conflict("id")
		}
		for _, x := range st.users {
			if x.Email == u.Email {
				return control.Conflict("email")
			}
		}
		st.users[u.ID] = u
		return nil
	})
}

func (r users) Get(_ context.Context, id control.ID) (control.User, error) {
	var out control.User
	err := r.s.do(func(st *state) error {
		u, ok := st.users[id]
		if !ok {
			return control.ErrNotFound
		}
		out = u
		return nil
	})
	return out, err
}

func (r users) GetByEmail(_ context.Context, email string) (control.User, error) {
	email = control.NormalizeEmail(email)
	var out control.User
	err := r.s.do(func(st *state) error {
		for _, u := range st.users {
			if u.Email == email {
				out = u
				return nil
			}
		}
		return control.ErrNotFound
	})
	return out, err
}

func (r users) Update(_ context.Context, id control.ID, upd control.UserUpdate) (control.User, error) {
	var out control.User
	err := r.s.do(func(st *state) error {
		u, ok := st.users[id]
		if !ok {
			return control.ErrNotFound
		}
		if upd.Name != nil {
			u.Name = *upd.Name
		}
		if upd.PasswordHash != nil {
			u.PasswordHash = *upd.PasswordHash
		}
		if upd.EmailVerifiedAt != nil {
			u.EmailVerifiedAt = *upd.EmailVerifiedAt
		}
		if upd.DisabledAt != nil {
			u.DisabledAt = *upd.DisabledAt
		}
		u.UpdatedAt = now()
		st.users[id] = u
		out = u
		return nil
	})
	return out, err
}

// ---------------------------------------------------------------- sessions

type sessions struct{ s *Store }

func (r sessions) Create(_ context.Context, ss control.Session) error {
	if ss.TokenHash == "" || ss.UserID == "" {
		return control.ErrInvalid
	}
	return r.s.do(func(st *state) error {
		if _, ok := st.users[ss.UserID]; !ok {
			return control.ErrNotFound
		}
		if _, ok := st.sessions[ss.TokenHash]; ok {
			return control.Conflict("token")
		}
		st.sessions[ss.TokenHash] = ss
		return nil
	})
}

func (r sessions) Get(_ context.Context, hash string, at time.Time) (control.Session, error) {
	var out control.Session
	err := r.s.do(func(st *state) error {
		ss, ok := st.sessions[hash]
		if !ok || !ss.ExpiresAt.After(at) {
			return control.ErrNotFound
		}
		out = ss
		return nil
	})
	return out, err
}

func (r sessions) ListByUser(_ context.Context, userID control.ID, at time.Time) ([]control.Session, error) {
	var out []control.Session
	err := r.s.do(func(st *state) error {
		for _, ss := range st.sessions {
			if ss.UserID == userID && ss.ExpiresAt.After(at) {
				out = append(out, ss)
			}
		}
		slices.SortFunc(out, func(a, b control.Session) int {
			if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
				return c
			}
			return cmp.Compare(a.TokenHash, b.TokenHash)
		})
		return nil
	})
	return out, err
}

func (r sessions) Touch(_ context.Context, hash string, seen, expires time.Time) error {
	return r.s.do(func(st *state) error {
		ss, ok := st.sessions[hash]
		if !ok {
			return control.ErrNotFound
		}
		ss.LastSeenAt = seen
		ss.ExpiresAt = expires
		st.sessions[hash] = ss
		return nil
	})
}

func (r sessions) Delete(_ context.Context, hash string) error {
	return r.s.do(func(st *state) error { delete(st.sessions, hash); return nil })
}

func (r sessions) DeleteByUser(_ context.Context, userID control.ID, except string) error {
	return r.s.do(func(st *state) error {
		for k, ss := range st.sessions {
			if ss.UserID == userID && k != except {
				delete(st.sessions, k)
			}
		}
		return nil
	})
}

// ---------------------------------------------------------------- tokens

type tokens struct{ s *Store }

func (r tokens) Create(_ context.Context, t control.Token) error {
	if t.Hash == "" || t.UserID == "" {
		return control.ErrInvalid
	}
	return r.s.do(func(st *state) error {
		if _, ok := st.users[t.UserID]; !ok {
			return control.ErrNotFound
		}
		if _, ok := st.tokens[t.Hash]; ok {
			return control.Conflict("token")
		}
		st.tokens[t.Hash] = t
		return nil
	})
}

func (r tokens) Consume(_ context.Context, hash string, kind control.TokenKind, at time.Time) (control.Token, error) {
	var out control.Token
	err := r.s.do(func(st *state) error {
		t, ok := st.tokens[hash]
		if !ok || t.Kind != kind || !t.ExpiresAt.After(at) {
			return control.ErrNotFound
		}
		delete(st.tokens, hash)
		out = t
		return nil
	})
	return out, err
}

func (r tokens) DeleteByUser(_ context.Context, userID control.ID, kind control.TokenKind) error {
	return r.s.do(func(st *state) error {
		for k, t := range st.tokens {
			if t.UserID == userID && t.Kind == kind {
				delete(st.tokens, k)
			}
		}
		return nil
	})
}

// ---------------------------------------------------------------- organizations

type organizations struct{ s *Store }

func cloneOrg(o control.Organization) control.Organization {
	o.Settings.AllowedEmailDomains = slices.Clone(o.Settings.AllowedEmailDomains)
	return o
}

func (r organizations) Create(_ context.Context, o control.Organization) error {
	if o.ID == "" {
		return control.ErrInvalid
	}
	o = cloneOrg(o)
	o.Slug = control.NormalizeSlug(o.Slug)
	return r.s.do(func(st *state) error {
		if _, ok := st.orgs[o.ID]; ok {
			return control.Conflict("id")
		}
		for _, x := range st.orgs {
			if x.Slug == o.Slug {
				return control.Conflict("slug")
			}
		}
		st.orgs[o.ID] = o
		return nil
	})
}

func (r organizations) Get(_ context.Context, id control.ID) (control.Organization, error) {
	var out control.Organization
	err := r.s.do(func(st *state) error {
		o, ok := st.orgs[id]
		if !ok {
			return control.ErrNotFound
		}
		out = cloneOrg(o)
		return nil
	})
	return out, err
}

func (r organizations) GetBySlug(_ context.Context, slug string) (control.Organization, error) {
	slug = control.NormalizeSlug(slug)
	var out control.Organization
	err := r.s.do(func(st *state) error {
		for _, o := range st.orgs {
			if o.Slug == slug {
				out = cloneOrg(o)
				return nil
			}
		}
		return control.ErrNotFound
	})
	return out, err
}

func (r organizations) Update(_ context.Context, id control.ID, upd control.OrganizationUpdate) (control.Organization, error) {
	var out control.Organization
	err := r.s.do(func(st *state) error {
		o, ok := st.orgs[id]
		if !ok {
			return control.ErrNotFound
		}
		if upd.Name != nil {
			o.Name = *upd.Name
		}
		if upd.Settings != nil {
			o.Settings = *upd.Settings
			o.Settings.AllowedEmailDomains = slices.Clone(upd.Settings.AllowedEmailDomains)
		}
		o.UpdatedAt = now()
		st.orgs[id] = o
		out = cloneOrg(o)
		return nil
	})
	return out, err
}

func (r organizations) Delete(_ context.Context, id control.ID) error {
	return r.s.do(func(st *state) error {
		if _, ok := st.orgs[id]; !ok {
			return control.ErrNotFound
		}
		st.deleteOrg(id)
		return nil
	})
}

// ---------------------------------------------------------------- members

type members struct{ s *Store }

func findMember(st *state, orgID, userID control.ID) (control.Membership, bool) {
	for _, m := range st.members {
		if m.OrgID == orgID && m.UserID == userID {
			return m, true
		}
	}
	return control.Membership{}, false
}

func (r members) Add(_ context.Context, m control.Membership) error {
	if m.ID == "" || !m.Role.Valid() {
		return control.ErrInvalid
	}
	return r.s.do(func(st *state) error {
		if _, ok := st.orgs[m.OrgID]; !ok {
			return control.ErrNotFound
		}
		if _, ok := st.users[m.UserID]; !ok {
			return control.ErrNotFound
		}
		if _, ok := findMember(st, m.OrgID, m.UserID); ok {
			return control.Conflict("member")
		}
		if _, ok := st.members[m.ID]; ok {
			return control.Conflict("id")
		}
		st.members[m.ID] = m
		return nil
	})
}

func (r members) Get(_ context.Context, orgID, userID control.ID) (control.Membership, error) {
	var out control.Membership
	err := r.s.do(func(st *state) error {
		m, ok := findMember(st, orgID, userID)
		if !ok {
			return control.ErrNotFound
		}
		out = m
		return nil
	})
	return out, err
}

func (r members) ListByOrg(_ context.Context, orgID control.ID) ([]control.MemberWithUser, error) {
	var out []control.MemberWithUser
	err := r.s.do(func(st *state) error {
		for _, m := range sorted(st.members, func(m control.Membership) bool { return m.OrgID == orgID }, func(m control.Membership) control.ID { return m.ID }) {
			u := st.users[m.UserID]
			out = append(out, control.MemberWithUser{Membership: m, User: control.UserSummary{ID: u.ID, Email: u.Email, Name: u.Name}})
		}
		return nil
	})
	return out, err
}

func (r members) ListByUser(_ context.Context, userID control.ID) ([]control.MembershipWithOrg, error) {
	var out []control.MembershipWithOrg
	err := r.s.do(func(st *state) error {
		for _, m := range sorted(st.members, func(m control.Membership) bool { return m.UserID == userID }, func(m control.Membership) control.ID { return m.ID }) {
			out = append(out, control.MembershipWithOrg{Membership: m, Organization: cloneOrg(st.orgs[m.OrgID])})
		}
		return nil
	})
	return out, err
}

func (r members) SetRole(_ context.Context, orgID, userID control.ID, role control.Role) error {
	if !role.Valid() {
		return control.ErrInvalid
	}
	return r.s.do(func(st *state) error {
		m, ok := findMember(st, orgID, userID)
		if !ok {
			return control.ErrNotFound
		}
		m.Role = role
		st.members[m.ID] = m
		return nil
	})
}

func (r members) Remove(_ context.Context, orgID, userID control.ID) error {
	return r.s.do(func(st *state) error {
		m, ok := findMember(st, orgID, userID)
		if !ok {
			return control.ErrNotFound
		}
		delete(st.members, m.ID)
		return nil
	})
}

func (r members) CountOwners(_ context.Context, orgID control.ID) (int, error) {
	n := 0
	err := r.s.do(func(st *state) error {
		for _, m := range st.members {
			if m.OrgID == orgID && m.Role == control.RoleOwner {
				n++
			}
		}
		return nil
	})
	return n, err
}

// ---------------------------------------------------------------- invitations

type invitations struct{ s *Store }

func invOrg(i control.Invitation) control.ID { return i.OrgID }

func (r invitations) Create(_ context.Context, inv control.Invitation) error {
	if inv.ID == "" || inv.TokenHash == "" || !inv.Role.Valid() {
		return control.ErrInvalid
	}
	inv.Email = control.NormalizeEmail(inv.Email)
	if inv.Status == "" {
		inv.Status = control.InvitationPending
	}
	return r.s.do(func(st *state) error {
		if _, ok := st.orgs[inv.OrgID]; !ok {
			return control.ErrNotFound
		}
		for _, x := range st.invitations {
			if x.TokenHash == inv.TokenHash {
				return control.Conflict("token")
			}
			if inv.Status == control.InvitationPending && x.OrgID == inv.OrgID && x.Email == inv.Email && x.Status == control.InvitationPending {
				return control.Conflict("email")
			}
		}
		if _, ok := st.invitations[inv.ID]; ok {
			return control.Conflict("id")
		}
		st.invitations[inv.ID] = inv
		return nil
	})
}

func (r invitations) Get(_ context.Context, orgID, id control.ID) (control.Invitation, error) {
	var out control.Invitation
	err := r.s.do(func(st *state) (err error) { out, err = get(st.invitations, id, orgID, invOrg); return })
	return out, err
}

func (r invitations) GetByToken(_ context.Context, hash string) (control.Invitation, error) {
	var out control.Invitation
	err := r.s.do(func(st *state) error {
		for _, inv := range st.invitations {
			if inv.TokenHash == hash {
				out = inv
				return nil
			}
		}
		return control.ErrNotFound
	})
	return out, err
}

func (r invitations) ListPending(_ context.Context, orgID control.ID) ([]control.Invitation, error) {
	var out []control.Invitation
	err := r.s.do(func(st *state) error {
		out = sorted(st.invitations, func(i control.Invitation) bool { return i.OrgID == orgID && i.Status == control.InvitationPending }, func(i control.Invitation) control.ID { return i.ID })
		return nil
	})
	return out, err
}

func (r invitations) Transition(_ context.Context, orgID, id control.ID, from, to control.InvitationStatus) error {
	return r.s.do(func(st *state) error {
		inv, err := get(st.invitations, id, orgID, invOrg)
		if err != nil {
			return err
		}
		if inv.Status != from {
			return control.Conflict("status")
		}
		inv.Status = to
		st.invitations[id] = inv
		return nil
	})
}

// ---------------------------------------------------------------- projects

type projects struct{ s *Store }

func projectOrg(p control.Project) control.ID { return p.OrgID }

func (r projects) Create(_ context.Context, p control.Project) error {
	if p.ID == "" {
		return control.ErrInvalid
	}
	p.Slug = control.NormalizeSlug(p.Slug)
	return r.s.do(func(st *state) error {
		if _, ok := st.orgs[p.OrgID]; !ok {
			return control.ErrNotFound
		}
		if _, ok := st.projects[p.ID]; ok {
			return control.Conflict("id")
		}
		for _, x := range st.projects {
			if x.OrgID == p.OrgID && x.Slug == p.Slug {
				return control.Conflict("slug")
			}
		}
		st.projects[p.ID] = p
		return nil
	})
}

func (r projects) Get(_ context.Context, orgID, id control.ID) (control.Project, error) {
	var out control.Project
	err := r.s.do(func(st *state) (err error) { out, err = get(st.projects, id, orgID, projectOrg); return })
	return out, err
}

func (r projects) List(_ context.Context, orgID control.ID) ([]control.Project, error) {
	var out []control.Project
	err := r.s.do(func(st *state) error {
		out = sorted(st.projects, func(p control.Project) bool { return p.OrgID == orgID }, func(p control.Project) control.ID { return p.ID })
		return nil
	})
	return out, err
}

func (r projects) Update(_ context.Context, orgID, id control.ID, upd control.ProjectUpdate) (control.Project, error) {
	var out control.Project
	err := r.s.do(func(st *state) error {
		p, err := get(st.projects, id, orgID, projectOrg)
		if err != nil {
			return err
		}
		if upd.Name != nil {
			p.Name = *upd.Name
		}
		if upd.Description != nil {
			p.Description = *upd.Description
		}
		p.UpdatedAt = now()
		st.projects[id] = p
		out = p
		return nil
	})
	return out, err
}

func (r projects) Delete(_ context.Context, orgID, id control.ID) error {
	return r.s.do(func(st *state) error {
		if _, err := get(st.projects, id, orgID, projectOrg); err != nil {
			return err
		}
		st.deleteProject(id)
		return nil
	})
}

// ---------------------------------------------------------------- services

type services struct{ s *Store }

func serviceOrg(s control.Service) control.ID { return s.OrgID }

func (r services) Create(_ context.Context, svc control.Service, envs []control.Environment) error {
	if svc.ID == "" {
		return control.ErrInvalid
	}
	svc.Name = control.NormalizeSlug(svc.Name)
	seen := map[string]bool{}
	for i, e := range envs {
		e.Name = control.NormalizeSlug(e.Name)
		if e.ID == "" || e.ServiceID != svc.ID || e.ProjectID != svc.ProjectID || e.OrgID != svc.OrgID || seen[e.Name] {
			return control.ErrInvalid
		}
		seen[e.Name] = true
		envs[i] = e
	}
	return r.s.do(func(st *state) error {
		if _, err := get(st.projects, svc.ProjectID, svc.OrgID, projectOrg); err != nil {
			return err
		}
		if _, ok := st.services[svc.ID]; ok {
			return control.Conflict("id")
		}
		for _, x := range st.services {
			if x.ProjectID == svc.ProjectID && x.Name == svc.Name {
				return control.Conflict("name")
			}
		}
		for _, e := range envs {
			if _, ok := st.environments[e.ID]; ok {
				return control.Conflict("id")
			}
		}
		st.services[svc.ID] = svc
		for _, e := range envs {
			st.environments[e.ID] = e
		}
		return nil
	})
}

func (r services) Get(_ context.Context, orgID, id control.ID) (control.Service, error) {
	var out control.Service
	err := r.s.do(func(st *state) (err error) { out, err = get(st.services, id, orgID, serviceOrg); return })
	return out, err
}

func (r services) ListByProject(_ context.Context, orgID, projectID control.ID) ([]control.Service, error) {
	var out []control.Service
	err := r.s.do(func(st *state) error {
		out = sorted(st.services, func(s control.Service) bool { return s.OrgID == orgID && s.ProjectID == projectID }, func(s control.Service) control.ID { return s.ID })
		return nil
	})
	return out, err
}

func (r services) Update(_ context.Context, orgID, id control.ID, upd control.ServiceUpdate) (control.Service, error) {
	var out control.Service
	err := r.s.do(func(st *state) error {
		svc, err := get(st.services, id, orgID, serviceOrg)
		if err != nil {
			return err
		}
		if upd.Description != nil {
			svc.Description = *upd.Description
		}
		if upd.Integration != nil {
			svc.Integration = *upd.Integration
		}
		svc.UpdatedAt = now()
		st.services[id] = svc
		out = svc
		return nil
	})
	return out, err
}

func (r services) Delete(_ context.Context, orgID, id control.ID) error {
	return r.s.do(func(st *state) error {
		if _, err := get(st.services, id, orgID, serviceOrg); err != nil {
			return err
		}
		st.deleteService(id)
		return nil
	})
}

// ---------------------------------------------------------------- environments

type environments struct{ s *Store }

func envOrg(e control.Environment) control.ID { return e.OrgID }

func (r environments) Create(_ context.Context, e control.Environment) error {
	if e.ID == "" {
		return control.ErrInvalid
	}
	e.Name = control.NormalizeSlug(e.Name)
	return r.s.do(func(st *state) error {
		svc, err := get(st.services, e.ServiceID, e.OrgID, serviceOrg)
		if err != nil {
			return err
		}
		if svc.ProjectID != e.ProjectID {
			return control.ErrInvalid
		}
		if _, ok := st.environments[e.ID]; ok {
			return control.Conflict("id")
		}
		for _, x := range st.environments {
			if x.ServiceID == e.ServiceID && x.Name == e.Name {
				return control.Conflict("name")
			}
		}
		st.environments[e.ID] = e
		return nil
	})
}

func (r environments) Get(_ context.Context, orgID, id control.ID) (control.Environment, error) {
	var out control.Environment
	err := r.s.do(func(st *state) (err error) { out, err = get(st.environments, id, orgID, envOrg); return })
	return out, err
}

func (r environments) ListByService(_ context.Context, orgID, serviceID control.ID) ([]control.Environment, error) {
	var out []control.Environment
	err := r.s.do(func(st *state) error {
		out = sorted(st.environments, func(e control.Environment) bool { return e.OrgID == orgID && e.ServiceID == serviceID }, func(e control.Environment) control.ID { return e.ID })
		return nil
	})
	return out, err
}

func (r environments) Delete(_ context.Context, orgID, id control.ID) error {
	return r.s.do(func(st *state) error {
		if _, err := get(st.environments, id, orgID, envOrg); err != nil {
			return err
		}
		delete(st.environments, id)
		for k, key := range st.keys {
			if key.EnvironmentID == id {
				delete(st.keys, k)
			}
		}
		return nil
	})
}

// ---------------------------------------------------------------- API keys

type apiKeys struct{ s *Store }

func keyOrg(k control.APIKey) control.ID { return k.OrgID }

func cloneKey(k control.APIKey) control.APIKey {
	k.AllowedOrigins = slices.Clone(k.AllowedOrigins)
	return k
}

func cloneKeys(ks []control.APIKey) []control.APIKey {
	for i := range ks {
		ks[i] = cloneKey(ks[i])
	}
	return ks
}

func (r apiKeys) Create(_ context.Context, k control.APIKey) error {
	if k.ID == "" || k.Hash == "" {
		return control.ErrInvalid
	}
	k = cloneKey(k)
	return r.s.do(func(st *state) error {
		env, err := get(st.environments, k.EnvironmentID, k.OrgID, envOrg)
		if err != nil {
			return err
		}
		if env.ServiceID != k.ServiceID || env.ProjectID != k.ProjectID {
			return control.ErrInvalid
		}
		if _, ok := st.keys[k.ID]; ok {
			return control.Conflict("id")
		}
		for _, x := range st.keys {
			if x.Hash == k.Hash {
				return control.Conflict("hash")
			}
		}
		st.keys[k.ID] = k
		return nil
	})
}

func (r apiKeys) Get(_ context.Context, orgID, id control.ID) (control.APIKey, error) {
	var out control.APIKey
	err := r.s.do(func(st *state) error {
		k, err := get(st.keys, id, orgID, keyOrg)
		out = cloneKey(k)
		return err
	})
	return out, err
}

func (r apiKeys) GetByHash(_ context.Context, hash string) (control.APIKey, error) {
	var out control.APIKey
	err := r.s.do(func(st *state) error {
		for _, k := range st.keys {
			if k.Hash == hash {
				out = cloneKey(k)
				return nil
			}
		}
		return control.ErrNotFound
	})
	return out, err
}

func (r apiKeys) LookupByHash(_ context.Context, hash string) (control.KeyScope, error) {
	var out control.KeyScope
	err := r.s.do(func(st *state) error {
		for _, k := range st.keys {
			if k.Hash != hash {
				continue
			}
			svc, okS := st.services[k.ServiceID]
			env, okE := st.environments[k.EnvironmentID]
			proj, okP := st.projects[k.ProjectID]
			if k.Revoked() || !okS || !okE || !okP {
				return control.ErrNotFound
			}
			out = control.KeyScope{
				KeyID: k.ID, OrgID: k.OrgID, ProjectID: k.ProjectID, ServiceID: k.ServiceID, EnvironmentID: k.EnvironmentID,
				Project: proj.Slug, Service: svc.Name, Environment: env.Name, Kind: k.Kind, AllowedOrigins: slices.Clone(k.AllowedOrigins), Legacy: k.Legacy,
			}
			return nil
		}
		return control.ErrNotFound
	})
	return out, err
}

func (r apiKeys) ListByService(_ context.Context, orgID, serviceID control.ID) ([]control.APIKey, error) {
	var out []control.APIKey
	err := r.s.do(func(st *state) error {
		out = cloneKeys(sorted(st.keys, func(k control.APIKey) bool { return k.OrgID == orgID && k.ServiceID == serviceID }, func(k control.APIKey) control.ID { return k.ID }))
		return nil
	})
	return out, err
}

func (r apiKeys) ListByProject(_ context.Context, orgID, projectID control.ID) ([]control.APIKey, error) {
	var out []control.APIKey
	err := r.s.do(func(st *state) error {
		out = cloneKeys(sorted(st.keys, func(k control.APIKey) bool { return k.OrgID == orgID && k.ProjectID == projectID }, func(k control.APIKey) control.ID { return k.ID }))
		return nil
	})
	return out, err
}

func (r apiKeys) Revoke(_ context.Context, orgID, id control.ID, at time.Time) error {
	return r.s.do(func(st *state) error {
		k, err := get(st.keys, id, orgID, keyOrg)
		if err != nil {
			return err
		}
		if !k.Revoked() {
			k.RevokedAt = at
			st.keys[id] = k
		}
		return nil
	})
}

func (r apiKeys) CountActiveByEnvironment(_ context.Context, orgID, envID control.ID) (int, error) {
	n := 0
	err := r.s.do(func(st *state) error {
		for _, k := range st.keys {
			if k.OrgID == orgID && k.EnvironmentID == envID && !k.Revoked() {
				n++
			}
		}
		return nil
	})
	return n, err
}

func (r apiKeys) TouchLastUsed(_ context.Context, seen map[control.ID]time.Time) error {
	return r.s.do(func(st *state) error {
		for id, t := range seen {
			if k, ok := st.keys[id]; ok && t.After(k.LastUsedAt) {
				k.LastUsedAt = t
				st.keys[id] = k
			}
		}
		return nil
	})
}

// ---------------------------------------------------------------- alert rules

type alertRules struct{ s *Store }

func ruleOrg(r control.AlertRule) control.ID { return r.OrgID }

func cloneRule(r control.AlertRule) control.AlertRule {
	r.DestinationIDs = slices.Clone(r.DestinationIDs)
	return r
}

// checkRuleRefs verifies the rule's project, service and destinations.
func checkRuleRefs(st *state, rule control.AlertRule) error {
	if _, err := get(st.projects, rule.ProjectID, rule.OrgID, projectOrg); err != nil {
		return err
	}
	if rule.ServiceID != "" {
		svc, err := get(st.services, rule.ServiceID, rule.OrgID, serviceOrg)
		if err != nil {
			return err
		}
		if svc.ProjectID != rule.ProjectID {
			return control.ErrNotFound
		}
	}
	for _, d := range rule.DestinationIDs {
		if _, err := get(st.destinations, d, rule.OrgID, func(x control.Destination) control.ID { return x.OrgID }); err != nil {
			return err
		}
	}
	return nil
}

func (r alertRules) Create(_ context.Context, rule control.AlertRule) error {
	if rule.ID == "" {
		return control.ErrInvalid
	}
	rule = cloneRule(rule)
	return r.s.do(func(st *state) error {
		if err := checkRuleRefs(st, rule); err != nil {
			return err
		}
		if _, ok := st.rules[rule.ID]; ok {
			return control.Conflict("id")
		}
		st.rules[rule.ID] = rule
		return nil
	})
}

func (r alertRules) Get(_ context.Context, orgID, id control.ID) (control.AlertRule, error) {
	var out control.AlertRule
	err := r.s.do(func(st *state) error {
		rule, err := get(st.rules, id, orgID, ruleOrg)
		out = cloneRule(rule)
		return err
	})
	return out, err
}

func (r alertRules) ListByProject(_ context.Context, orgID, projectID control.ID) ([]control.AlertRule, error) {
	var out []control.AlertRule
	err := r.s.do(func(st *state) error {
		for _, rule := range sorted(st.rules, func(x control.AlertRule) bool { return x.OrgID == orgID && x.ProjectID == projectID }, func(x control.AlertRule) control.ID { return x.ID }) {
			out = append(out, cloneRule(rule))
		}
		return nil
	})
	return out, err
}

func (r alertRules) ListEnabled(_ context.Context) ([]control.AlertRule, error) {
	var out []control.AlertRule
	err := r.s.do(func(st *state) error {
		for _, rule := range sorted(st.rules, func(x control.AlertRule) bool { return x.Enabled }, func(x control.AlertRule) control.ID { return x.ID }) {
			out = append(out, cloneRule(rule))
		}
		return nil
	})
	return out, err
}

func (r alertRules) Update(_ context.Context, rule control.AlertRule) (control.AlertRule, error) {
	var out control.AlertRule
	err := r.s.do(func(st *state) error {
		old, err := get(st.rules, rule.ID, rule.OrgID, ruleOrg)
		if err != nil {
			return err
		}
		next := cloneRule(rule)
		next.ProjectID = old.ProjectID
		next.CreatedAt = old.CreatedAt
		if err := checkRuleRefs(st, next); err != nil {
			return err
		}
		next.UpdatedAt = now()
		st.rules[rule.ID] = next
		out = cloneRule(next)
		return nil
	})
	return out, err
}

func (r alertRules) Delete(_ context.Context, orgID, id control.ID) error {
	return r.s.do(func(st *state) error {
		if _, err := get(st.rules, id, orgID, ruleOrg); err != nil {
			return err
		}
		delete(st.rules, id)
		return nil
	})
}

// ---------------------------------------------------------------- destinations

type destinations struct{ s *Store }

func destOrg(d control.Destination) control.ID { return d.OrgID }

func (r destinations) Create(_ context.Context, d control.Destination) error {
	if d.ID == "" {
		return control.ErrInvalid
	}
	return r.s.do(func(st *state) error {
		if _, ok := st.orgs[d.OrgID]; !ok {
			return control.ErrNotFound
		}
		if _, ok := st.destinations[d.ID]; ok {
			return control.Conflict("id")
		}
		st.destinations[d.ID] = d
		return nil
	})
}

func (r destinations) Get(_ context.Context, orgID, id control.ID) (control.Destination, error) {
	var out control.Destination
	err := r.s.do(func(st *state) (err error) { out, err = get(st.destinations, id, orgID, destOrg); return })
	return out, err
}

func (r destinations) List(_ context.Context, orgID control.ID) ([]control.Destination, error) {
	var out []control.Destination
	err := r.s.do(func(st *state) error {
		out = sorted(st.destinations, func(d control.Destination) bool { return d.OrgID == orgID }, func(d control.Destination) control.ID { return d.ID })
		return nil
	})
	return out, err
}

func (r destinations) Delete(_ context.Context, orgID, id control.ID) error {
	return r.s.do(func(st *state) error {
		if _, err := get(st.destinations, id, orgID, destOrg); err != nil {
			return err
		}
		delete(st.destinations, id)
		for k, rule := range st.rules {
			if rule.OrgID == orgID && slices.Contains(rule.DestinationIDs, id) {
				rule.DestinationIDs = slices.DeleteFunc(slices.Clone(rule.DestinationIDs), func(x control.ID) bool { return x == id })
				st.rules[k] = rule
			}
		}
		return nil
	})
}

// ---------------------------------------------------------------- issue states

type issueStates struct{ s *Store }

func issueKey(projectID control.ID, fingerprint string) string {
	return projectID + "\x00" + fingerprint
}

func (r issueStates) Get(_ context.Context, orgID, projectID control.ID, fingerprint string) (control.IssueState, error) {
	var out control.IssueState
	err := r.s.do(func(st *state) error {
		is, ok := st.issueStates[issueKey(projectID, fingerprint)]
		if !ok || is.OrgID != orgID {
			return control.ErrNotFound
		}
		out = is
		return nil
	})
	return out, err
}

func (r issueStates) List(_ context.Context, orgID, projectID control.ID, fingerprints []string) ([]control.IssueState, error) {
	var out []control.IssueState
	err := r.s.do(func(st *state) error {
		for _, f := range fingerprints {
			if is, ok := st.issueStates[issueKey(projectID, f)]; ok && is.OrgID == orgID {
				out = append(out, is)
			}
		}
		return nil
	})
	return out, err
}

func (r issueStates) Put(_ context.Context, is control.IssueState) error {
	if is.Fingerprint == "" {
		return control.ErrInvalid
	}
	return r.s.do(func(st *state) error {
		if _, err := get(st.projects, is.ProjectID, is.OrgID, projectOrg); err != nil {
			return err
		}
		st.issueStates[issueKey(is.ProjectID, is.Fingerprint)] = is
		return nil
	})
}

// ---------------------------------------------------------------- audit log

type auditLog struct{ s *Store }

func (r auditLog) Append(_ context.Context, e control.AuditEntry) error {
	if e.ID == "" {
		return control.ErrInvalid
	}
	return r.s.do(func(st *state) error {
		if _, ok := st.orgs[e.OrgID]; !ok {
			return control.ErrNotFound
		}
		if _, ok := st.audit[e.ID]; ok {
			return control.Conflict("id")
		}
		st.audit[e.ID] = e
		return nil
	})
}

func (r auditLog) List(_ context.Context, orgID, before control.ID, limit int) ([]control.AuditEntry, error) {
	var out []control.AuditEntry
	err := r.s.do(func(st *state) error {
		all := sorted(st.audit, func(e control.AuditEntry) bool { return e.OrgID == orgID && (before == "" || e.ID < before) }, func(e control.AuditEntry) control.ID { return e.ID })
		slices.Reverse(all)
		if limit > 0 && len(all) > limit {
			all = all[:limit]
		}
		out = all
		return nil
	})
	return out, err
}

// ---------------------------------------------------------------- alert incidents

type alertIncidents struct{ s *Store }

func cloneIncident(i control.AlertIncident) control.AlertIncident {
	i.Pending = slices.Clone(i.Pending)
	return i
}

func (r alertIncidents) Create(_ context.Context, inc control.AlertIncident) error {
	if inc.ID == "" || inc.RuleID == "" {
		return control.ErrInvalid
	}
	inc = cloneIncident(inc)
	return r.s.do(func(st *state) error {
		if _, err := get(st.projects, inc.ProjectID, inc.OrgID, projectOrg); err != nil {
			return err
		}
		if _, ok := st.incidents[inc.ID]; ok {
			return control.Conflict("id")
		}
		if inc.Open() {
			for _, other := range st.incidents {
				if other.RuleID == inc.RuleID && other.Open() {
					return control.Conflict("rule_id")
				}
			}
		}
		st.incidents[inc.ID] = inc
		return nil
	})
}

func (r alertIncidents) Update(_ context.Context, inc control.AlertIncident) error {
	return r.s.do(func(st *state) error {
		old, err := get(st.incidents, inc.ID, inc.OrgID, func(x control.AlertIncident) control.ID { return x.OrgID })
		if err != nil {
			return err
		}
		old.Value, old.ResolvedAt, old.Pending = inc.Value, inc.ResolvedAt, slices.Clone(inc.Pending)
		old.Attempts, old.LastError, old.UpdatedAt = inc.Attempts, inc.LastError, inc.UpdatedAt
		st.incidents[inc.ID] = old
		return nil
	})
}

func (r alertIncidents) Active(_ context.Context) ([]control.AlertIncident, error) {
	var out []control.AlertIncident
	err := r.s.do(func(st *state) error {
		for _, inc := range sorted(st.incidents, func(x control.AlertIncident) bool { return x.Open() || len(x.Pending) > 0 }, func(x control.AlertIncident) control.ID { return x.ID }) {
			out = append(out, cloneIncident(inc))
		}
		return nil
	})
	return out, err
}

func (r alertIncidents) ListByProject(_ context.Context, orgID, projectID control.ID, from, to time.Time, limit int) ([]control.AlertIncident, error) {
	var out []control.AlertIncident
	err := r.s.do(func(st *state) error {
		for _, inc := range st.incidents {
			if inc.OrgID != orgID || inc.ProjectID != projectID || !inc.TriggeredAt.Before(to) || (!inc.Open() && inc.ResolvedAt.Before(from)) {
				continue
			}
			out = append(out, cloneIncident(inc))
		}
		return nil
	})
	slices.SortFunc(out, func(a, b control.AlertIncident) int {
		if c := b.TriggeredAt.Compare(a.TriggeredAt); c != 0 {
			return c
		}
		return cmp.Compare(b.ID, a.ID)
	})
	return out[:min(len(out), limit)], err
}

// ---------------------------------------------------------------- leases

type leases struct{ s *Store }

func (r leases) Acquire(_ context.Context, name, holder string, ttl time.Duration, now time.Time) (bool, error) {
	ok := false
	err := r.s.do(func(st *state) error {
		if l, held := st.leases[name]; held && l.holder != holder && now.Before(l.expires) {
			return nil
		}
		st.leases[name] = lease{holder: holder, expires: now.Add(ttl)}
		ok = true
		return nil
	})
	return ok, err
}

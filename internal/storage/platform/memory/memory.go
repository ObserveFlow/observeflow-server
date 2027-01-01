// Package memory is an in-process platform.Store for tests and local development.
package memory

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/platform"
)

type state struct {
	users         map[control.ID]platform.User
	sessions      map[string]control.Session
	tokens        map[string]control.Token
	owners        map[control.ID]platform.OwnerInstallation
	keyRoutes     map[string]platform.APIKeyRoute
	inviteRoutes  map[string]platform.InvitationRoute
}

func newState() *state {
	return &state{
		users:        map[control.ID]platform.User{},
		sessions:     map[string]control.Session{},
		tokens:       map[string]control.Token{},
		owners:       map[control.ID]platform.OwnerInstallation{},
		keyRoutes:    map[string]platform.APIKeyRoute{},
		inviteRoutes: map[string]platform.InvitationRoute{},
	}
}

func (s *state) clone() *state {
	return &state{
		users:        maps.Clone(s.users),
		sessions:     maps.Clone(s.sessions),
		tokens:       maps.Clone(s.tokens),
		owners:       maps.Clone(s.owners),
		keyRoutes:    maps.Clone(s.keyRoutes),
		inviteRoutes: maps.Clone(s.inviteRoutes),
	}
}

type db struct {
	mu sync.Mutex
	st *state
}

// Store implements platform.Store.
type Store struct {
	db  *db
	tx  *state
	txn *txn
}

type txn struct{ aborted error }

var errAborted = errors.New("platform/memory: transaction aborted by an earlier conflict")

var _ platform.Store = (*Store)(nil)

// New returns an empty platform store.
func New() *Store {
	return &Store{db: &db{st: newState()}}
}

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

func (s *Store) WithTx(ctx context.Context, fn func(ctx context.Context, tx platform.Store) error) error {
	if s.tx != nil {
		return fn(ctx, s)
	}
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	work := s.db.st.clone()
	t := &txn{}
	if err := fn(ctx, &Store{db: s.db, tx: work, txn: t}); err != nil {
		return err
	}
	if t.aborted != nil {
		return fmt.Errorf("transaction aborted: %w", t.aborted)
	}
	s.db.st = work
	return nil
}

func (s *Store) Ready(context.Context) error { return nil }
func (s *Store) Close(context.Context) error  { return nil }

func (s *Store) Users() platform.Users                   { return users{s} }
func (s *Store) Sessions() platform.Sessions             { return sessions{s} }
func (s *Store) Tokens() platform.Tokens                 { return tokens{s} }
func (s *Store) Owners() platform.Owners                 { return owners{s} }
func (s *Store) APIKeyRoutes() platform.APIKeyRoutes     { return keyRoutes{s} }
func (s *Store) InvitationRoutes() platform.InvitationRoutes { return inviteRoutes{s} }

type users struct{ s *Store }

func (u users) Create(_ context.Context, user platform.User) error {
	return u.s.do(func(st *state) error {
		email := control.NormalizeEmail(user.Email)
		for _, existing := range st.users {
			if existing.Email == email {
				return control.Conflict("email")
			}
		}
		if _, ok := st.users[user.ID]; ok {
			return control.Conflict("id")
		}
		user.Email = email
		st.users[user.ID] = user
		return nil
	})
}

func (u users) Get(_ context.Context, id control.ID) (platform.User, error) {
	var out platform.User
	err := u.s.do(func(st *state) error {
		user, ok := st.users[id]
		if !ok {
			return control.ErrNotFound
		}
		out = user
		return nil
	})
	return out, err
}

func (u users) GetByEmail(_ context.Context, email string) (platform.User, error) {
	email = control.NormalizeEmail(email)
	var out platform.User
	err := u.s.do(func(st *state) error {
		for _, user := range st.users {
			if user.Email == email {
				out = user
				return nil
			}
		}
		return control.ErrNotFound
	})
	return out, err
}

func (u users) Update(_ context.Context, id control.ID, upd platform.UserUpdate) (platform.User, error) {
	var out platform.User
	err := u.s.do(func(st *state) error {
		user, ok := st.users[id]
		if !ok {
			return control.ErrNotFound
		}
		if upd.Name != nil {
			user.Name = *upd.Name
		}
		if upd.PasswordHash != nil {
			user.PasswordHash = *upd.PasswordHash
		}
		if upd.OwnerID != nil {
			user.OwnerID = *upd.OwnerID
		}
		if upd.EmailVerifiedAt != nil {
			user.EmailVerifiedAt = *upd.EmailVerifiedAt
		}
		if upd.DisabledAt != nil {
			user.DisabledAt = *upd.DisabledAt
		}
		user.UpdatedAt = time.Now().UTC()
		st.users[id] = user
		out = user
		return nil
	})
	return out, err
}

type sessions struct{ s *Store }

func (r sessions) Create(_ context.Context, sess control.Session) error {
	return r.s.do(func(st *state) error {
		if _, ok := st.sessions[sess.TokenHash]; ok {
			return control.Conflict("token")
		}
		st.sessions[sess.TokenHash] = sess
		return nil
	})
}

func (r sessions) Get(_ context.Context, hash string, now time.Time) (control.Session, error) {
	var out control.Session
	err := r.s.do(func(st *state) error {
		sess, ok := st.sessions[hash]
		if !ok || !sess.ExpiresAt.After(now) {
			return control.ErrNotFound
		}
		out = sess
		return nil
	})
	return out, err
}

func (r sessions) ListByUser(_ context.Context, userID control.ID, now time.Time) ([]control.Session, error) {
	var out []control.Session
	err := r.s.do(func(st *state) error {
		for _, sess := range st.sessions {
			if sess.UserID == userID && sess.ExpiresAt.After(now) {
				out = append(out, sess)
			}
		}
		return nil
	})
	return out, err
}

func (r sessions) Touch(_ context.Context, hash string, seen, expires time.Time) error {
	return r.s.do(func(st *state) error {
		sess, ok := st.sessions[hash]
		if !ok {
			return control.ErrNotFound
		}
		sess.LastSeenAt, sess.ExpiresAt = seen, expires
		st.sessions[hash] = sess
		return nil
	})
}

func (r sessions) Delete(_ context.Context, hash string) error {
	return r.s.do(func(st *state) error {
		delete(st.sessions, hash)
		return nil
	})
}

func (r sessions) DeleteByUser(_ context.Context, userID control.ID, except string) error {
	return r.s.do(func(st *state) error {
		for hash, sess := range st.sessions {
			if sess.UserID == userID && hash != except {
				delete(st.sessions, hash)
			}
		}
		return nil
	})
}

type tokens struct{ s *Store }

func (r tokens) Create(_ context.Context, t control.Token) error {
	return r.s.do(func(st *state) error {
		if _, ok := st.tokens[t.Hash]; ok {
			return control.Conflict("token")
		}
		st.tokens[t.Hash] = t
		return nil
	})
}

func (r tokens) Consume(_ context.Context, hash string, kind control.TokenKind, now time.Time) (control.Token, error) {
	var out control.Token
	err := r.s.do(func(st *state) error {
		t, ok := st.tokens[hash]
		if !ok || t.Kind != kind || !t.ExpiresAt.After(now) {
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
		for hash, t := range st.tokens {
			if t.UserID == userID && t.Kind == kind {
				delete(st.tokens, hash)
			}
		}
		return nil
	})
}

type owners struct{ s *Store }

func (r owners) Create(_ context.Context, o platform.OwnerInstallation) error {
	return r.s.do(func(st *state) error {
		if _, ok := st.owners[o.OwnerUserID]; ok {
			return control.Conflict("owner")
		}
		if o.Status == "" {
			o.Status = platform.OwnerStatusActive
		}
		st.owners[o.OwnerUserID] = o
		return nil
	})
}

func (r owners) Get(_ context.Context, ownerUserID control.ID) (platform.OwnerInstallation, error) {
	var out platform.OwnerInstallation
	err := r.s.do(func(st *state) error {
		o, ok := st.owners[ownerUserID]
		if !ok {
			return control.ErrNotFound
		}
		out = o
		return nil
	})
	return out, err
}

func (r owners) Count(_ context.Context) (int, error) {
	var n int
	err := r.s.do(func(st *state) error {
		n = len(st.owners)
		return nil
	})
	return n, err
}

func (r owners) List(_ context.Context) ([]platform.OwnerInstallation, error) {
	var out []platform.OwnerInstallation
	err := r.s.do(func(st *state) error {
		for _, o := range st.owners {
			out = append(out, o)
		}
		return nil
	})
	return out, err
}

type keyRoutes struct{ s *Store }

func (r keyRoutes) Upsert(_ context.Context, route platform.APIKeyRoute) error {
	return r.s.do(func(st *state) error {
		st.keyRoutes[route.Hash] = route
		return nil
	})
}

func (r keyRoutes) GetByHash(_ context.Context, hash string) (platform.APIKeyRoute, error) {
	var out platform.APIKeyRoute
	err := r.s.do(func(st *state) error {
		route, ok := st.keyRoutes[hash]
		if !ok {
			return control.ErrNotFound
		}
		out = route
		return nil
	})
	return out, err
}

func (r keyRoutes) DeleteByHash(_ context.Context, hash string) error {
	return r.s.do(func(st *state) error {
		delete(st.keyRoutes, hash)
		return nil
	})
}

func (r keyRoutes) DeleteByOwner(_ context.Context, ownerID control.ID) error {
	return r.s.do(func(st *state) error {
		for hash, route := range st.keyRoutes {
			if route.OwnerID == ownerID {
				delete(st.keyRoutes, hash)
			}
		}
		return nil
	})
}

type inviteRoutes struct{ s *Store }

func (r inviteRoutes) Upsert(_ context.Context, route platform.InvitationRoute) error {
	return r.s.do(func(st *state) error {
		st.inviteRoutes[route.Hash] = route
		return nil
	})
}

func (r inviteRoutes) GetByHash(_ context.Context, hash string) (platform.InvitationRoute, error) {
	var out platform.InvitationRoute
	err := r.s.do(func(st *state) error {
		route, ok := st.inviteRoutes[hash]
		if !ok {
			return control.ErrNotFound
		}
		out = route
		return nil
	})
	return out, err
}

func (r inviteRoutes) DeleteByHash(_ context.Context, hash string) error {
	return r.s.do(func(st *state) error {
		delete(st.inviteRoutes, hash)
		return nil
	})
}

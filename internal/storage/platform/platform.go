// Package platform defines the central registry for multi-owner installs:
// users, sessions, tokens, owner installations and API-key routing.
package platform

import (
	"context"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// Store is the platform (central) database.
type Store interface {
	Users() Users
	Sessions() Sessions
	Tokens() Tokens
	Owners() Owners
	APIKeyRoutes() APIKeyRoutes
	InvitationRoutes() InvitationRoutes

	WithTx(ctx context.Context, fn func(ctx context.Context, tx Store) error) error
	Ready(ctx context.Context) error
	Close(ctx context.Context) error
}

// User is a platform identity. OwnerID is the installation the user belongs to
// (equal to ID for the owner account itself).
type User struct {
	ID              control.ID
	Email           string
	Name            string
	PasswordHash    string
	OwnerID         control.ID
	EmailVerifiedAt time.Time
	DisabledAt      time.Time
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// ToControl maps a platform user to a control.User for management APIs.
func (u User) ToControl() control.User {
	return control.User{
		ID: u.ID, Email: u.Email, Name: u.Name, PasswordHash: u.PasswordHash,
		EmailVerifiedAt: u.EmailVerifiedAt, DisabledAt: u.DisabledAt,
		CreatedAt: u.CreatedAt, UpdatedAt: u.UpdatedAt,
	}
}

// FromControl builds a platform user from a control user and owner ID.
func FromControl(u control.User, ownerID control.ID) User {
	return User{
		ID: u.ID, Email: u.Email, Name: u.Name, PasswordHash: u.PasswordHash,
		OwnerID: ownerID, EmailVerifiedAt: u.EmailVerifiedAt, DisabledAt: u.DisabledAt,
		CreatedAt: u.CreatedAt, UpdatedAt: u.UpdatedAt,
	}
}

// UserUpdate changes the non-nil fields.
type UserUpdate struct {
	Name            *string
	PasswordHash    *string
	OwnerID         *control.ID
	EmailVerifiedAt *time.Time
	DisabledAt      *time.Time
}

// OwnerInstallation binds an owner user to a permanent database name.
type OwnerInstallation struct {
	OwnerUserID  control.ID
	DatabaseName string
	CreatedAt    time.Time
	Status       string // "active"
}

const OwnerStatusActive = "active"

// APIKeyRoute maps an API key hash to an owner installation for ingest routing.
type APIKeyRoute struct {
	Hash      string
	OwnerID   control.ID
	KeyID     control.ID
	CreatedAt time.Time
}

type Users interface {
	Create(ctx context.Context, u User) error
	Get(ctx context.Context, id control.ID) (User, error)
	GetByEmail(ctx context.Context, email string) (User, error)
	Update(ctx context.Context, id control.ID, u UserUpdate) (User, error)
}

type Sessions interface {
	Create(ctx context.Context, s control.Session) error
	Get(ctx context.Context, tokenHash string, now time.Time) (control.Session, error)
	ListByUser(ctx context.Context, userID control.ID, now time.Time) ([]control.Session, error)
	Touch(ctx context.Context, tokenHash string, seen, expires time.Time) error
	Delete(ctx context.Context, tokenHash string) error
	DeleteByUser(ctx context.Context, userID control.ID, except string) error
}

type Tokens interface {
	Create(ctx context.Context, t control.Token) error
	Consume(ctx context.Context, hash string, kind control.TokenKind, now time.Time) (control.Token, error)
	DeleteByUser(ctx context.Context, userID control.ID, kind control.TokenKind) error
}

type Owners interface {
	Create(ctx context.Context, o OwnerInstallation) error
	Get(ctx context.Context, ownerUserID control.ID) (OwnerInstallation, error)
	Count(ctx context.Context) (int, error)
	List(ctx context.Context) ([]OwnerInstallation, error)
}

type APIKeyRoutes interface {
	Upsert(ctx context.Context, r APIKeyRoute) error
	GetByHash(ctx context.Context, hash string) (APIKeyRoute, error)
	DeleteByHash(ctx context.Context, hash string) error
	DeleteByOwner(ctx context.Context, ownerID control.ID) error
}

// InvitationRoute maps an invitation token hash to an owner installation.
type InvitationRoute struct {
	Hash      string
	OwnerID   control.ID
	CreatedAt time.Time
}

type InvitationRoutes interface {
	Upsert(ctx context.Context, r InvitationRoute) error
	GetByHash(ctx context.Context, hash string) (InvitationRoute, error)
	DeleteByHash(ctx context.Context, hash string) error
}

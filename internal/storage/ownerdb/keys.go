package ownerdb

import (
	"context"
	"errors"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/platform"
)

// KeyStore looks up API keys via the platform route table, then the
// owner-scoped control store. Used in multi-owner mode.
type KeyStore struct {
	Platform platform.Store
	Owners   *Resolver
}

var _ auth.KeyStore = (*KeyStore)(nil)

func (s *KeyStore) LookupByHash(ctx context.Context, hash string) (control.KeyScope, error) {
	route, st, err := s.routeAndStore(ctx, hash)
	if err != nil {
		return control.KeyScope{}, err
	}
	scope, err := st.APIKeys().LookupByHash(ctx, hash)
	if err != nil {
		return control.KeyScope{}, err
	}
	scope.OwnerID = route.OwnerID
	return scope, nil
}

func (s *KeyStore) GetByHash(ctx context.Context, hash string) (control.APIKey, error) {
	_, st, err := s.routeAndStore(ctx, hash)
	if err != nil {
		return control.APIKey{}, err
	}
	return st.APIKeys().GetByHash(ctx, hash)
}

func (s *KeyStore) TouchLastUsed(ctx context.Context, seen map[control.ID]time.Time) error {
	// Best-effort: last-used updates are skipped in multi-owner mode without a key_id index.
	_ = seen
	return nil
}

func (s *KeyStore) routeAndStore(ctx context.Context, hash string) (platform.APIKeyRoute, control.Store, error) {
	route, err := s.Platform.APIKeyRoutes().GetByHash(ctx, hash)
	if errors.Is(err, control.ErrNotFound) {
		return platform.APIKeyRoute{}, nil, auth.ErrUnknownKey
	}
	if err != nil {
		return platform.APIKeyRoute{}, nil, err
	}
	st, err := s.Owners.Control(ctx, route.OwnerID)
	return route, st, err
}

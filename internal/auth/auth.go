// Package auth authenticates ingestion requests: it resolves API keys
// through a cache in front of the control plane, checks public keys'
// origins, and applies per-project rate limits.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// Generate returns a new random API key and its hex SHA-256 hash.
func Generate() (apiKey, sha256Hex string) {
	b := make([]byte, 32)
	rand.Read(b) // never returns an error
	apiKey = hex.EncodeToString(b)
	return apiKey, Hash(apiKey)
}

// Hash returns the hex SHA-256 of apiKey, the form keys are stored in.
func Hash(apiKey string) string {
	sum := sha256.Sum256([]byte(apiKey))
	return hex.EncodeToString(sum[:])
}

type contextKey struct{}

// NewContext returns a context carrying the authenticated key's scope.
func NewContext(ctx context.Context, scope control.KeyScope) context.Context {
	return context.WithValue(ctx, contextKey{}, scope)
}

// FromContext returns the scope that Interceptor authenticated.
func FromContext(ctx context.Context) (control.KeyScope, bool) {
	scope, ok := ctx.Value(contextKey{}).(control.KeyScope)
	return scope, ok
}

// UnaryInterceptor rejects calls without a valid "Authorization: Bearer <key>"
// metadata value, and calls with a public key from an origin the key does not allow.
func UnaryInterceptor(keys *KeyCache) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing credentials")
		}
		token, ok := bearerToken(firstMetadata(md, "authorization"))
		if !ok {
			return nil, status.Error(codes.Unauthenticated, `missing "Authorization: Bearer <api key>" metadata`)
		}
		scope, err := keys.Lookup(ctx, token)
		switch {
		case errors.Is(err, ErrUnknownKey):
			return nil, status.Error(codes.Unauthenticated, "invalid API key")
		case err != nil:
			return nil, status.Error(codes.Unavailable, "API keys cannot be checked right now")
		}
		origin := firstMetadata(md, "origin")
		if scope.Kind == control.KeyPublic && !slices.Contains(scope.AllowedOrigins, origin) {
			return nil, status.Error(codes.PermissionDenied, "this public API key is not allowed from this origin")
		}
		return next(NewContext(ctx, scope), req)
	}
}

func firstMetadata(md metadata.MD, key string) string {
	for _, v := range md.Get(key) {
		if v != "" {
			return v
		}
	}
	return ""
}

func bearerToken(header string) (string, bool) {
	scheme, token, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	token = strings.TrimSpace(token)
	return token, token != ""
}

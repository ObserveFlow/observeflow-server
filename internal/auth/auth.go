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

	"connectrpc.com/connect/v2"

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

// Interceptor rejects calls without a valid "Authorization: Bearer <key>"
// header, and calls with a public key from an origin the key does not allow.
// It runs before the request body is read, so unauthenticated clients cannot
// make the service decode their payloads.
func Interceptor(keys *KeyCache) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			info, ok := connect.CallInfoForServerContext(ctx)
			if !ok {
				return connect.NewError(connect.CodeUnauthenticated, "missing credentials")
			}
			token, ok := bearerToken(info.RequestHeader().Get("Authorization"))
			if !ok {
				return connect.NewError(connect.CodeUnauthenticated, `missing "Authorization: Bearer <api key>" header`)
			}
			scope, err := keys.Lookup(ctx, token)
			switch {
			case errors.Is(err, ErrUnknownKey):
				return connect.NewError(connect.CodeUnauthenticated, "invalid API key")
			case err != nil:
				// Not the client's fault: tell SDKs to treat it as an outage.
				return connect.NewError(connect.CodeUnavailable, "API keys cannot be checked right now").WithCause(err)
			}
			if scope.Kind == control.KeyPublic && !slices.Contains(scope.AllowedOrigins, info.RequestHeader().Get("Origin")) {
				return connect.NewError(connect.CodePermissionDenied, "this public API key is not allowed from this origin")
			}
			return next(NewContext(ctx, scope), spec, stream)
		}
	}
}

func bearerToken(header string) (string, bool) {
	scheme, token, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	token = strings.TrimSpace(token)
	return token, token != ""
}

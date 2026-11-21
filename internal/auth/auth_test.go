package auth

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectinprocess"

	observeflowv1 "github.com/ObserveFlow/observeflow-proto/observeflow/v1"
	"github.com/ObserveFlow/observeflow-proto/observeflow/v1/observeflowv1connect"
	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// fakeStore is a KeyStore whose contents and failures tests control.
type fakeStore struct {
	mu      sync.Mutex
	keys    map[string]control.APIKey // by hash
	scopes  map[string]control.KeyScope
	down    bool
	lookups atomic.Int32
	touched map[control.ID]time.Time
	block   chan struct{} // when set, lookups wait on it
}

func newFakeStore() *fakeStore {
	return &fakeStore{keys: map[string]control.APIKey{}, scopes: map[string]control.KeyScope{}, touched: map[control.ID]time.Time{}}
}

func (f *fakeStore) add(apiKey string, scope control.KeyScope) {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := Hash(apiKey)
	f.scopes[h] = scope
	f.keys[h] = control.APIKey{ID: scope.KeyID, Hash: h}
}

func (f *fakeStore) revoke(apiKey string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.scopes, Hash(apiKey))
	k := f.keys[Hash(apiKey)]
	k.RevokedAt = time.Now()
	f.keys[Hash(apiKey)] = k
}

var errDown = errors.New("control plane down")

func (f *fakeStore) LookupByHash(ctx context.Context, hash string) (control.KeyScope, error) {
	f.lookups.Add(1)
	if f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return control.KeyScope{}, errDown
	}
	s, ok := f.scopes[hash]
	if !ok {
		return control.KeyScope{}, control.ErrNotFound
	}
	return s, nil
}

func (f *fakeStore) GetByHash(ctx context.Context, hash string) (control.APIKey, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return control.APIKey{}, errDown
	}
	k, ok := f.keys[hash]
	if !ok {
		return control.APIKey{}, control.ErrNotFound
	}
	return k, nil
}

func (f *fakeStore) TouchLastUsed(ctx context.Context, seen map[control.ID]time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return errDown
	}
	for id, t := range seen {
		f.touched[id] = t
	}
	return nil
}

// clock is a settable time source.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newCache(store KeyStore, clk *clock, configKeys ...config.APIKey) *KeyCache {
	return NewKeyCache(store, KeyCacheOptions{TTL: 30 * time.Second, NegativeTTL: 5 * time.Second, StaleFor: 10 * time.Minute, ConfigKeys: configKeys, Now: clk.now})
}

var scopeA = control.KeyScope{KeyID: "key-a", OrgID: "org", ProjectID: "p", ServiceID: "s", EnvironmentID: "e", Project: "booking", Service: "api", Environment: "production", Kind: control.KeySecret}

func TestKeyCacheServesFromMemoryUntilTTL(t *testing.T) {
	store, clk := newFakeStore(), &clock{t: time.Now()}
	store.add("key-a", scopeA)
	c := newCache(store, clk)
	for range 5 {
		got, err := c.Lookup(t.Context(), "key-a")
		if err != nil || got.KeyID != "key-a" {
			t.Fatalf("Lookup = %+v, %v", got, err)
		}
	}
	if n := store.lookups.Load(); n != 1 {
		t.Errorf("control plane read %d times for 5 lookups within the TTL, want 1", n)
	}
	// Revocation takes effect once the TTL passes.
	store.revoke("key-a")
	if _, err := c.Lookup(t.Context(), "key-a"); err != nil {
		t.Errorf("revoked key refused before the TTL: %v", err)
	}
	clk.add(31 * time.Second)
	if _, err := c.Lookup(t.Context(), "key-a"); !errors.Is(err, ErrUnknownKey) {
		t.Errorf("revoked key after the TTL: %v, want ErrUnknownKey", err)
	}
}

func TestKeyCacheRemembersUnknownKeysBriefly(t *testing.T) {
	store, clk := newFakeStore(), &clock{t: time.Now()}
	c := newCache(store, clk)
	for range 3 {
		if _, err := c.Lookup(t.Context(), "nope"); !errors.Is(err, ErrUnknownKey) {
			t.Fatalf("Lookup = %v", err)
		}
	}
	if n := store.lookups.Load(); n != 1 {
		t.Errorf("unknown key read %d times, want 1", n)
	}
	// A key created after it was looked up works once the negative TTL passes.
	store.add("nope", scopeA)
	clk.add(6 * time.Second)
	if _, err := c.Lookup(t.Context(), "nope"); err != nil {
		t.Errorf("new key after the negative TTL: %v", err)
	}
}

func TestKeyCacheSharesConcurrentReads(t *testing.T) {
	store, clk := newFakeStore(), &clock{t: time.Now()}
	store.add("key-a", scopeA)
	store.block = make(chan struct{})
	c := newCache(store, clk)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if _, err := c.Lookup(t.Context(), "key-a"); err != nil {
				t.Errorf("Lookup: %v", err)
			}
		})
	}
	time.Sleep(50 * time.Millisecond)
	close(store.block)
	wg.Wait()
	if n := store.lookups.Load(); n != 1 {
		t.Errorf("20 concurrent lookups read the control plane %d times, want 1", n)
	}
}

func TestKeyCacheDuringAnOutage(t *testing.T) {
	store, clk := newFakeStore(), &clock{t: time.Now()}
	store.add("key-a", scopeA)
	c := newCache(store, clk)
	if _, err := c.Lookup(t.Context(), "key-a"); err != nil {
		t.Fatal(err)
	}
	store.down = true
	clk.add(time.Minute)
	if got, err := c.Lookup(t.Context(), "key-a"); err != nil || got.KeyID != "key-a" {
		t.Errorf("a recently seen key during an outage = %+v, %v; want it served stale", got, err)
	}
	reads := store.lookups.Load()
	for range 10 {
		_, _ = c.Lookup(t.Context(), "key-a")
	}
	if n := store.lookups.Load() - reads; n != 0 {
		t.Errorf("%d reads right after a failed one; want a short backoff", n)
	}
	_, err := c.Lookup(t.Context(), "never-seen")
	if err == nil || errors.Is(err, ErrUnknownKey) {
		t.Errorf("an unseen key during an outage = %v; want an error that is not ErrUnknownKey", err)
	}
	clk.add(11 * time.Minute)
	if _, err := c.Lookup(t.Context(), "key-a"); err == nil {
		t.Error("a key past the stale window still served during an outage")
	}
}

func TestKeyCacheConfigKeys(t *testing.T) {
	store, clk := newFakeStore(), &clock{t: time.Now()}
	c := newCache(store, clk,
		config.APIKey{ID: "legacy", Project: "Booking", SHA256: Hash("config-key")},
		config.APIKey{ID: "imported", Project: "booking", SHA256: Hash("imported-key")},
	)
	got, err := c.Lookup(t.Context(), "config-key")
	if err != nil || !got.Legacy || got.Project != "booking" || got.OrgID != "" {
		t.Errorf("config key = %+v, %v; want a legacy scope for project booking", got, err)
	}
	// Imported into the control plane, then revoked there: refused even though
	// the config file still lists it.
	store.add("imported-key", scopeA)
	store.revoke("imported-key")
	if _, err := c.Lookup(t.Context(), "imported-key"); !errors.Is(err, ErrUnknownKey) {
		t.Errorf("revoked imported key = %v, want ErrUnknownKey", err)
	}
	// A nil store serves only config keys.
	only := newCache(nil, clk, config.APIKey{ID: "k", Project: "p", SHA256: Hash("k")})
	if _, err := only.Lookup(t.Context(), "k"); err != nil {
		t.Errorf("config key without a store: %v", err)
	}
}

func TestKeyCacheFlushesLastUse(t *testing.T) {
	store, clk := newFakeStore(), &clock{t: time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)}
	store.add("key-a", scopeA)
	c := newCache(store, clk, config.APIKey{ID: "legacy", Project: "p", SHA256: Hash("config-key")})
	_, _ = c.Lookup(t.Context(), "key-a")
	clk.add(time.Second)
	_, _ = c.Lookup(t.Context(), "key-a")
	_, _ = c.Lookup(t.Context(), "config-key")

	store.down = true
	if err := c.Flush(t.Context()); err == nil {
		t.Fatal("Flush with the control plane down succeeded")
	}
	store.down = false
	if err := c.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := store.touched["key-a"]; !got.Equal(clk.now()) {
		t.Errorf("last use = %v, want %v (kept across the failed flush)", got, clk.now())
	}
	if len(store.touched) != 1 {
		t.Errorf("touched = %v; config keys are not in the control plane", store.touched)
	}
}

func TestKeyCacheEvicts(t *testing.T) {
	store, clk := newFakeStore(), &clock{t: time.Now()}
	c := NewKeyCache(store, KeyCacheOptions{MaxEntries: 100, Now: clk.now})
	for i := range 250 {
		_, _ = c.Lookup(t.Context(), fmt.Sprint("unknown-", i))
		clk.add(time.Millisecond)
	}
	if n := c.Len(); n > 100 {
		t.Errorf("cache holds %d entries, cap is 100", n)
	}
}

func TestRateLimiter(t *testing.T) {
	var r *RateLimiter
	if !r.Allow("x", 1_000_000) {
		t.Error("nil limiter refused")
	}
	if NewRateLimiter(0, 10) != nil {
		t.Error("0 events/s should turn limiting off")
	}
	r = NewRateLimiter(1, 10)
	if !r.Allow("booking", 10) || r.Allow("booking", 1) {
		t.Error("burst of 10 not enforced")
	}
	if !r.Allow("payments", 10) {
		t.Error("projects share a limiter")
	}
	// Idle limiters are dropped.
	now := time.Now()
	r.now = func() time.Time { return now.Add(time.Hour) }
	r.Allow("booking", 1)
	if r.Len() != 1 {
		t.Errorf("limiters after an idle hour = %d, want only the one just used", r.Len())
	}
}

func TestBearerToken(t *testing.T) {
	tests := map[string]string{"Bearer abc": "abc", "bearer  abc ": "abc", "Basic abc": "", "Bearer": "", "": ""}
	for header, want := range tests {
		got, ok := bearerToken(header)
		if got != want || ok != (want != "") {
			t.Errorf("bearerToken(%q) = %q, %v", header, got, ok)
		}
	}
}

func TestGenerate(t *testing.T) {
	k1, h1 := Generate()
	k2, _ := Generate()
	if k1 == k2 || len(k1) != 64 || Hash(k1) != h1 {
		t.Errorf("Generate = %q, %q", k1, h1)
	}
}

// scopeEcho returns the authenticated project in the response.
type scopeEcho struct {
	observeflowv1connect.UnimplementedObserveFlowServiceHandler
}

func (scopeEcho) Notify(ctx context.Context, _ *observeflowv1.NotifyRequest) (*observeflowv1.NotifyResponse, error) {
	scope, ok := FromContext(ctx)
	if !ok {
		return nil, connect.NewError(connect.CodeInternal, "no scope in context")
	}
	return &observeflowv1.NotifyResponse{Rejections: []*observeflowv1.Rejection{{Detail: scope.Project + "/" + scope.Service}}}, nil
}

func TestInterceptor(t *testing.T) {
	store, clk := newFakeStore(), &clock{t: time.Now()}
	store.add("secret-key", scopeA)
	pub := scopeA
	pub.KeyID, pub.Kind, pub.AllowedOrigins = "key-pub", control.KeyPublic, []string{"https://app.example.com"}
	store.add("public-key", pub)
	cache := newCache(store, clk)
	server := connect.NewServer(Interceptor(cache))
	observeflowv1connect.RegisterObserveFlowServiceHandler(server, scopeEcho{})
	client := observeflowv1connect.NewObserveFlowServiceClient(connect.NewClient(connectinprocess.New(server)))

	call := func(auth, origin string) (*observeflowv1.NotifyResponse, error) {
		ctx, info := connect.NewClientContext(t.Context())
		if auth != "" {
			info.RequestHeader().Set("Authorization", auth)
		}
		if origin != "" {
			info.RequestHeader().Set("Origin", origin)
		}
		return client.Notify(ctx, &observeflowv1.NotifyRequest{})
	}

	res, err := call("Bearer secret-key", "")
	if err != nil {
		t.Fatalf("valid key: %v", err)
	}
	if got := res.GetRejections()[0].GetDetail(); got != "booking/api" {
		t.Errorf("handler saw %q, want booking/api", got)
	}
	for _, header := range []string{"", "Bearer wrong", "Basic secret-key"} {
		if _, err := call(header, ""); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Errorf("header %q: code = %v, want Unauthenticated", header, connect.CodeOf(err))
		}
	}
	if _, err := call("Bearer public-key", "https://app.example.com"); err != nil {
		t.Errorf("public key from an allowed origin: %v", err)
	}
	for _, origin := range []string{"", "https://evil.example.com"} {
		if _, err := call("Bearer public-key", origin); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("public key from origin %q: code = %v, want PermissionDenied", origin, connect.CodeOf(err))
		}
	}
	store.down = true
	if _, err := call("Bearer unseen-key", ""); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("unseen key during an outage: code = %v, want Unavailable", connect.CodeOf(err))
	}
}

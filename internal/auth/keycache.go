package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// ErrUnknownKey means the key does not exist or was revoked.
var ErrUnknownKey = errors.New("auth: unknown API key")

// KeyStore is the part of the control plane the cache reads and writes.
type KeyStore interface {
	LookupByHash(ctx context.Context, hash string) (control.KeyScope, error)
	GetByHash(ctx context.Context, hash string) (control.APIKey, error)
	TouchLastUsed(ctx context.Context, seen map[control.ID]time.Time) error
}

type KeyCacheOptions struct {
	// TTL is how long a found key is trusted before it is read again, which
	// bounds how long a revoked key keeps working.
	TTL time.Duration
	// NegativeTTL is how long an unknown key is remembered as unknown.
	NegativeTTL time.Duration
	// StaleFor is how long past TTL a key keeps working while the control
	// plane cannot be read.
	StaleFor time.Duration
	// MaxEntries bounds memory; the least recently used entries go first.
	MaxEntries int
	// LookupTimeout bounds one read from the control plane.
	LookupTimeout time.Duration
	// ConfigKeys are the deprecated api_keys of the config file. They work
	// as legacy keys unless the control plane has a key with the same hash.
	ConfigKeys []config.APIKey
	Logger     *slog.Logger
	// Now returns the current time; it defaults to time.Now.
	Now func() time.Time
}

func (o *KeyCacheOptions) defaults() {
	if o.TTL <= 0 {
		o.TTL = 30 * time.Second
	}
	if o.NegativeTTL <= 0 {
		o.NegativeTTL = 5 * time.Second
	}
	if o.StaleFor <= 0 {
		o.StaleFor = 10 * time.Minute
	}
	if o.MaxEntries <= 0 {
		o.MaxEntries = 50_000
	}
	if o.LookupTimeout <= 0 {
		o.LookupTimeout = 2 * time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Now == nil {
		o.Now = time.Now
	}
}

// KeyCache resolves API keys for the ingest path. A found key is served from
// memory for TTL, so most requests never read the control plane. Concurrent
// misses for one key share a single read. When the control plane cannot be
// read, keys seen recently keep working for StaleFor, and unseen keys get an
// error that is not ErrUnknownKey, so the caller can report an outage rather
// than a bad key. Last-use times are collected and written by Flush.
type KeyCache struct {
	store KeyStore
	opts  KeyCacheOptions
	// static holds the config file's keys, by hash.
	static map[string]control.KeyScope

	mu       sync.Mutex
	entries  map[string]*cacheEntry
	inflight map[string]*call
	seen     map[control.ID]time.Time
}

type cacheEntry struct {
	scope      control.KeyScope
	found      bool
	fetched    time.Time
	lastAccess time.Time
	// retryAfter delays the next read after a failed one, so an outage does
	// not make every request wait for the control plane.
	retryAfter time.Time
}

type call struct {
	done  chan struct{}
	scope control.KeyScope
	err   error
}

// NewKeyCache returns a cache over store. A nil store serves only the config
// file's keys, which tests use.
func NewKeyCache(store KeyStore, opts KeyCacheOptions) *KeyCache {
	opts.defaults()
	c := &KeyCache{
		store:    store,
		opts:     opts,
		static:   make(map[string]control.KeyScope, len(opts.ConfigKeys)),
		entries:  map[string]*cacheEntry{},
		inflight: map[string]*call{},
		seen:     map[control.ID]time.Time{},
	}
	for _, k := range opts.ConfigKeys {
		c.static[strings.ToLower(k.SHA256)] = control.KeyScope{
			KeyID:   "config:" + k.ID,
			Project: control.NormalizeSlug(k.Project),
			Kind:    control.KeySecret,
			Legacy:  true,
		}
	}
	return c
}

// Lookup returns the scope of apiKey, or ErrUnknownKey.
func (c *KeyCache) Lookup(ctx context.Context, apiKey string) (control.KeyScope, error) {
	hash := Hash(apiKey)
	now := c.opts.Now()

	c.mu.Lock()
	e := c.entries[hash]
	if e != nil && (c.fresh(e, now) || c.backingOff(e, now)) {
		e.lastAccess = now
		c.mu.Unlock()
		return c.result(e, now)
	}
	// Join a read already in flight for this key, or start one.
	if cl, ok := c.inflight[hash]; ok {
		c.mu.Unlock()
		select {
		case <-cl.done:
			return cl.scope, cl.err
		case <-ctx.Done():
			return control.KeyScope{}, ctx.Err()
		}
	}
	cl := &call{done: make(chan struct{})}
	c.inflight[hash] = cl
	c.mu.Unlock()

	cl.scope, cl.err = c.fetch(hash, e, now)

	c.mu.Lock()
	delete(c.inflight, hash)
	c.mu.Unlock()
	close(cl.done)
	return cl.scope, cl.err
}

func (c *KeyCache) fresh(e *cacheEntry, now time.Time) bool {
	ttl := c.opts.NegativeTTL
	if e.found {
		ttl = c.opts.TTL
	}
	return now.Sub(e.fetched) < ttl
}

// backingOff reports whether a stale entry should be served without a read,
// because a read failed moments ago.
func (c *KeyCache) backingOff(e *cacheEntry, now time.Time) bool {
	return e.found && now.Before(e.retryAfter) && now.Sub(e.fetched) < c.opts.TTL+c.opts.StaleFor
}

// result returns a cached entry's outcome, recording the key's use.
func (c *KeyCache) result(e *cacheEntry, now time.Time) (control.KeyScope, error) {
	if !e.found {
		return control.KeyScope{}, ErrUnknownKey
	}
	c.touch(e.scope, now)
	return e.scope, nil
}

func (c *KeyCache) touch(scope control.KeyScope, now time.Time) {
	if scope.KeyID == "" || strings.HasPrefix(scope.KeyID, "config:") {
		return // config keys are not in the control plane
	}
	c.mu.Lock()
	if now.After(c.seen[scope.KeyID]) {
		c.seen[scope.KeyID] = now
	}
	c.mu.Unlock()
}

// fetch reads the key from the control plane. It runs outside the lock; old
// is the expired entry, if any, for serving stale on errors.
func (c *KeyCache) fetch(hash string, old *cacheEntry, now time.Time) (control.KeyScope, error) {
	scope, err := c.read(hash)
	switch {
	case err == nil:
		c.put(hash, &cacheEntry{scope: scope, found: true, fetched: now, lastAccess: now})
		c.touch(scope, now)
		return scope, nil
	case errors.Is(err, ErrUnknownKey):
		c.put(hash, &cacheEntry{found: false, fetched: now, lastAccess: now})
		return control.KeyScope{}, ErrUnknownKey
	}
	if old != nil && old.found && now.Sub(old.fetched) < c.opts.TTL+c.opts.StaleFor {
		c.mu.Lock()
		old.retryAfter = now.Add(c.opts.NegativeTTL)
		c.mu.Unlock()
		c.opts.Logger.Warn("serving a cached API key because the control plane cannot be read", "key_id", old.scope.KeyID, "error", err)
		c.touch(old.scope, now)
		return old.scope, nil
	}
	return control.KeyScope{}, fmt.Errorf("auth: looking up API key: %w", err)
}

// read resolves hash in the control plane, falling back to the config
// file's keys. A config key is refused when the control plane holds the same
// hash revoked: revoking an imported key must stop it.
func (c *KeyCache) read(hash string) (control.KeyScope, error) {
	staticScope, isStatic := c.static[hash]
	if c.store == nil {
		if isStatic {
			return staticScope, nil
		}
		return control.KeyScope{}, ErrUnknownKey
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.LookupTimeout)
	defer cancel()
	scope, err := c.store.LookupByHash(ctx, hash)
	if err == nil {
		return scope, nil
	}
	if !errors.Is(err, control.ErrNotFound) {
		return control.KeyScope{}, err
	}
	if !isStatic {
		return control.KeyScope{}, ErrUnknownKey
	}
	switch _, err := c.store.GetByHash(ctx, hash); {
	case err == nil:
		return control.KeyScope{}, ErrUnknownKey // present but revoked
	case errors.Is(err, control.ErrNotFound):
		return staticScope, nil
	default:
		return control.KeyScope{}, err
	}
}

func (c *KeyCache) put(hash string, e *cacheEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[hash] = e
	if len(c.entries) <= c.opts.MaxEntries {
		return
	}
	// Over the cap: drop expired entries, then the least recently used,
	// down to 90% so this does not run on every insert.
	now := c.opts.Now()
	for h, x := range c.entries {
		if !c.fresh(x, now) && now.Sub(x.fetched) > c.opts.TTL+c.opts.StaleFor {
			delete(c.entries, h)
		}
	}
	target := c.opts.MaxEntries * 9 / 10
	if len(c.entries) <= target {
		return
	}
	hashes := slices.Collect(maps.Keys(c.entries))
	slices.SortFunc(hashes, func(a, b string) int { return c.entries[a].lastAccess.Compare(c.entries[b].lastAccess) })
	for _, h := range hashes[:len(hashes)-target] {
		delete(c.entries, h)
	}
}

// Len returns the number of cached entries.
func (c *KeyCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// Flush writes the collected last-use times. On failure they are kept for
// the next flush.
func (c *KeyCache) Flush(ctx context.Context) error {
	c.mu.Lock()
	seen := c.seen
	c.seen = map[control.ID]time.Time{}
	c.mu.Unlock()
	if len(seen) == 0 || c.store == nil {
		return nil
	}
	if err := c.store.TouchLastUsed(ctx, seen); err != nil {
		c.mu.Lock()
		for id, t := range seen {
			if t.After(c.seen[id]) {
				c.seen[id] = t
			}
		}
		c.mu.Unlock()
		return err
	}
	return nil
}

// RunFlusher flushes every interval until ctx is cancelled, then once more.
func (c *KeyCache) RunFlusher(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			fctx, cancel := context.WithTimeout(context.Background(), interval)
			if err := c.Flush(fctx); err != nil {
				c.opts.Logger.Warn("recording API key use failed; will retry", "error", err)
			}
			cancel()
		case <-ctx.Done():
			fctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := c.Flush(fctx); err != nil {
				c.opts.Logger.Warn("recording API key use at shutdown failed", "error", err)
			}
			cancel()
			return
		}
	}
}

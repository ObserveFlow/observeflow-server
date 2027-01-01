// Package config loads and validates the observeflow service's JSON
// configuration file.
package config

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/mail"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/event"
)

// Production is the environment name that turns on the strictest checks.
const Production = "production"

const (
	StorageMongoDB = "mongodb"
	StorageDevLog  = "devlog"
	// StorageMemory keeps the control plane in process memory; development only.
	StorageMemory = "memory"
	// StorageClickHouse is reserved for a future telemetry adapter.
	StorageClickHouse = "clickhouse"

	// SignupSingle allows only one owner installation (default).
	SignupSingle = "single"
	// SignupMultiple allows many owner installations, each with its own database.
	SignupMultiple = "multiple"
)

type Config struct {
	// Environment of the observeflow service itself, not of the services that
	// report to it. "production" forbids plaintext and the devlog storage.
	Environment string     `json:"environment"`
	Server      Server     `json:"server"`
	Limits      Limits     `json:"limits"`
	RateLimit   RateLimit  `json:"rate_limit"`
	Redaction   Redaction  `json:"redaction"`
	APIKeys     []APIKey   `json:"api_keys"`
	Storage     Storage    `json:"storage"`
	Signup      Signup     `json:"signup"`
	Auth        Auth       `json:"auth"`
	Management  Management `json:"management"`
	Mail        Mail       `json:"mail"`
	Alerts      Alerts     `json:"alerts"`
	Log         Log        `json:"log"`

	// Warnings lists deprecated settings found by Parse. They still work.
	Warnings []string `json:"-"`
}

// Signup configures whether new owner installations may register.
type Signup struct {
	// Mode is "single" (default) or "multiple". Only applies when multi-owner
	// database templates are configured; compat (static database) installs
	// always behave as a single installation.
	Mode string `json:"mode"`
}

type Server struct {
	ListenAddress string `json:"listen_address"`
	// TLS must be set unless Insecure is true.
	TLS *TLS `json:"tls"`
	// Insecure serves plaintext HTTP/1.1 and HTTP/2 (h2c). For local
	// development only; refused in production.
	Insecure          bool     `json:"insecure"`
	ReadHeaderTimeout Duration `json:"read_header_timeout"`
	ReadTimeout       Duration `json:"read_timeout"`
	WriteTimeout      Duration `json:"write_timeout"`
	IdleTimeout       Duration `json:"idle_timeout"`
	ShutdownTimeout   Duration `json:"shutdown_timeout"`
}

type TLS struct {
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
}

type Limits struct {
	MaxRequestBytes       int      `json:"max_request_bytes"`
	MaxEventsPerRequest   int      `json:"max_events_per_request"`
	MaxInFlightRequests   int      `json:"max_in_flight_requests"`
	MaxAttributes         int      `json:"max_attributes"`
	MaxAttributeKeyLength int      `json:"max_attribute_key_length"`
	MaxCauses             int      `json:"max_causes"`
	MaxStackFrames        int      `json:"max_stack_frames"`
	MaxClockSkew          Duration `json:"max_clock_skew"`
	ProcessingTimeout     Duration `json:"processing_timeout"`
	// MaxOTLPItemsPerRequest bounds the spans or metric points in one OTLP
	// export.
	MaxOTLPItemsPerRequest int `json:"max_otlp_items_per_request"`
}

// RateLimit applies to each project separately, on each service instance.
type RateLimit struct {
	// EventsPerSecond of 0 turns rate limiting off.
	EventsPerSecond float64 `json:"events_per_second"`
	Burst           int     `json:"burst"`
	// OTLPItemsPerSecond limits spans and metric points received over
	// OTLP, separately from events; 0 turns it off.
	OTLPItemsPerSecond float64 `json:"otlp_items_per_second"`
	OTLPBurst          int     `json:"otlp_burst"`
}

type Redaction struct {
	// Filters are matched as case-insensitive substrings of attribute keys.
	Filters []string `json:"filters"`
}

// APIKey grants one project the right to submit events. Only the SHA-256 of
// the key is stored; `observeflow keygen` prints both.
//
// Keys now live in the control plane. Config keys still work, as legacy
// keys; `observeflow import-config-keys` copies them there. They will be
// deprecated once keys can be created from the dashboard.
type APIKey struct {
	ID      string `json:"id"`
	Project string `json:"project"`
	SHA256  string `json:"sha256"`
}

// Storage has three parts in multi-owner mode: platform (central users and
// owner registry), per-owner control plane, and per-owner telemetry.
// See docs/control_plane_storage.md and docs/multi_owner_storage.md.
//
// Configs written for v1 put the telemetry settings directly under storage
// ("type", "mongodb", "retention_days"). That layout is still accepted, with a
// warning, and means the same as putting them under storage.telemetry.
type Storage struct {
	Telemetry TelemetryStorage `json:"telemetry"`
	// Control is the control plane, which holds the API keys. When the file
	// leaves it out, Parse fills it in: the telemetry MongoDB settings, or
	// the memory type when telemetry is devlog.
	Control *ControlStorage `json:"control"`
	// Platform holds installation-wide users, sessions and owner registry when
	// multi-owner database templates are enabled. Nil in compat (single-DB) mode.
	Platform *PlatformStorage `json:"platform"`

	// LegacyLayout is true when the file used the v1 layout.
	LegacyLayout bool `json:"-"`
}

// PlatformStorage is the central registry for multi-owner installs.
type PlatformStorage struct {
	Type    string         `json:"type"`
	MongoDB ControlMongoDB `json:"mongodb"`
}

type TelemetryStorage struct {
	// Type is "mongodb"; during development it may also be "memory", which
	// keeps recent events in process memory, or "devlog", which only logs them.
	Type          string        `json:"type"`
	MongoDB       MongoDB       `json:"mongodb"`
	RetentionDays RetentionDays `json:"retention_days"`
}

type ControlStorage struct {
	// Type is "mongodb", or "memory" to keep everything in process memory
	// during development.
	Type    string         `json:"type"`
	MongoDB ControlMongoDB `json:"mongodb"`
}

// ControlMongoDB configures the control plane's MongoDB, which must be a
// replica set. An empty URI or Database defaults to the telemetry one. When both
// URIs are equal the two stores share one client, configured by the
// telemetry settings, so ConnectTimeout and MaxPoolSize here are then unused.
//
// When DatabaseTemplate is set (must contain "{owner_id}"), each owner
// installation uses its own database and Database is unused at runtime.
type ControlMongoDB struct {
	URI string `json:"uri"`
	// Database is the fixed database name in compat (single-install) mode.
	Database string `json:"database"`
	// DatabaseTemplate builds per-owner database names, e.g. "{owner_id}_dev".
	DatabaseTemplate string   `json:"database_template"`
	WriteConcern     string   `json:"write_concern"`
	ConnectTimeout   Duration `json:"connect_timeout"`
	MaxPoolSize      uint64   `json:"max_pool_size"`
}

// legacyStorage is the v1 layout of the storage block.
type legacyStorage struct {
	Type          string        `json:"type"`
	MongoDB       MongoDB       `json:"mongodb"`
	RetentionDays RetentionDays `json:"retention_days"`
}

// UnmarshalJSON reads either layout of the storage block, rejecting unknown
// fields and a mix of the two. Fields left out keep their current (default)
// values.
func (s *Storage) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var legacy, current []string
	for name := range fields {
		switch name {
		case "type", "mongodb", "retention_days":
			legacy = append(legacy, name)
		case "telemetry", "control", "platform":
			current = append(current, name)
		default:
			return fmt.Errorf("unknown field storage.%s", name)
		}
	}
	if len(legacy) > 0 && len(current) > 0 {
		return errors.New("storage: put type, mongodb and retention_days under storage.telemetry, or use the old layout without storage.telemetry and storage.control, not both")
	}
	if len(legacy) > 0 {
		l := legacyStorage{Type: s.Telemetry.Type, MongoDB: s.Telemetry.MongoDB, RetentionDays: s.Telemetry.RetentionDays}
		if err := decodeStrict(data, &l); err != nil {
			return fmt.Errorf("storage: %w", err)
		}
		s.Telemetry = TelemetryStorage(l)
		s.LegacyLayout = true
		return nil
	}
	if raw, ok := fields["telemetry"]; ok {
		if err := decodeStrict(raw, &s.Telemetry); err != nil {
			return fmt.Errorf("storage.telemetry: %w", err)
		}
	}
	if raw, ok := fields["control"]; ok {
		c := DefaultControlStorage()
		if err := decodeStrict(raw, &c); err != nil {
			return fmt.Errorf("storage.control: %w", err)
		}
		s.Control = &c
	}
	if raw, ok := fields["platform"]; ok {
		p := DefaultPlatformStorage()
		if err := decodeStrict(raw, &p); err != nil {
			return fmt.Errorf("storage.platform: %w", err)
		}
		s.Platform = &p
	}
	return nil
}

func decodeStrict(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

type MongoDB struct {
	URI      string `json:"uri"`
	Database string `json:"database"`
	// DatabaseTemplate builds per-owner database names when multi-owner mode
	// is enabled, e.g. "{owner_id}_dev". When set, Database is unused at runtime.
	DatabaseTemplate string `json:"database_template"`
	Collection       string `json:"collection"`
	// WriteConcern is "majority" or a number of nodes such as "1". Writes
	// always wait for the journal.
	WriteConcern   string   `json:"write_concern"`
	ConnectTimeout Duration `json:"connect_timeout"`
	MaxPoolSize    uint64   `json:"max_pool_size"`
	// SpansCollection and MetricsCollection hold OTLP spans and metric
	// points, in the same database.
	SpansCollection   string `json:"spans_collection"`
	MetricsCollection string `json:"metrics_collection"`
}

// Alerts configures the background alert evaluator, which opens and
// resolves incidents for alert rules and sends their notifications.
type Alerts struct {
	// Evaluate turns the evaluator on. With several service instances, one
	// at a time evaluates, chosen through the control plane.
	Evaluate bool `json:"evaluate"`
	// Interval is the time between evaluation rounds.
	Interval Duration `json:"interval"`
}

// RetentionDays is how long events of each severity, spans and metric
// points are kept.
type RetentionDays struct {
	Error   int `json:"error"`
	Warning int `json:"warning"`
	Info    int `json:"info"`
	Spans   int `json:"spans"`
	Metrics int `json:"metrics"`
}

// Auth configures sign-in sessions and API key handling.
type Auth struct {
	// KeyCacheTTL is how long a looked-up API key is trusted before it is
	// read again, so it bounds how long a revoked key keeps working.
	KeyCacheTTL Duration `json:"key_cache_ttl"`
	// SessionIdleTimeout signs a browser out after this much inactivity.
	SessionIdleTimeout Duration `json:"session_idle_timeout"`
	// SessionAbsoluteTimeout signs a browser out this long after sign-in.
	SessionAbsoluteTimeout Duration `json:"session_absolute_timeout"`
	// AuditRetentionDays is how long audit log entries are kept.
	AuditRetentionDays int `json:"audit_retention_days"`
}

// Management configures the dashboard's REST API (/api/v1).
type Management struct {
	// ListenAddress serves the management API (and the UI) on its own
	// address, so ingestion can be exposed more widely than management. Empty
	// serves both on server.listen_address.
	ListenAddress string `json:"listen_address"`
	// PublicURL is the dashboard's address, used in links sent by email, such
	// as "https://observeflow.example.com". Empty uses the address each
	// request came in on.
	PublicURL string `json:"public_url"`
	// AllowedOrigins may call the API from a browser in addition to the
	// server's own origin, for a dashboard hosted elsewhere.
	AllowedOrigins []string `json:"allowed_origins"`
	// UIDir is a built observeflow-ui (its dist directory) to serve at "/".
	UIDir string `json:"ui_dir"`
	// TrustedProxies are the addresses (IPs or CIDRs) whose X-Forwarded-For
	// and X-Forwarded-Proto headers are believed, for rate limits and audit.
	TrustedProxies []string `json:"trusted_proxies"`
}

// Mail configures outgoing email. Without SMTP, messages (and their links)
// are written to the log, and admins share invitation links themselves.
type Mail struct {
	SMTP *SMTP `json:"smtp"`
}

type SMTP struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Username string `json:"username"`
	Password string `json:"password"`
	// From is the sender, such as "ObserveFlow <observeflow@example.com>".
	From string `json:"from"`
	// InsecureTLS skips STARTTLS, for a local test relay. Refused in production.
	InsecureTLS bool `json:"insecure_tls"`
}

type Log struct {
	// Level is "debug", "info", "warn" or "error".
	Level string `json:"level"`
}

// Default returns the configuration used for every field the file leaves out.
func Default() Config {
	return Config{
		Environment: Production,
		Server: Server{
			ListenAddress:     ":8443",
			ReadHeaderTimeout: Duration(5 * time.Second),
			ReadTimeout:       Duration(30 * time.Second),
			WriteTimeout:      Duration(30 * time.Second),
			IdleTimeout:       Duration(2 * time.Minute),
			ShutdownTimeout:   Duration(30 * time.Second),
		},
		Limits: Limits{
			MaxRequestBytes:        1 << 20,
			MaxEventsPerRequest:    100,
			MaxInFlightRequests:    256,
			MaxAttributes:          100,
			MaxAttributeKeyLength:  128,
			MaxCauses:              32,
			MaxStackFrames:         256,
			MaxClockSkew:           Duration(24 * time.Hour),
			ProcessingTimeout:      Duration(10 * time.Second),
			MaxOTLPItemsPerRequest: 10_000,
		},
		RateLimit: RateLimit{EventsPerSecond: 100, Burst: 1000, OTLPItemsPerSecond: 2000, OTLPBurst: 20_000},
		Redaction: Redaction{Filters: []string{
			"password", "passwd", "secret", "token", "authorization",
			"cookie", "api_key", "apikey", "credential",
		}},
		Storage: Storage{
			Telemetry: TelemetryStorage{
				Type: StorageMongoDB,
				MongoDB: MongoDB{
					Database:          "observeflow",
					Collection:        "events",
					WriteConcern:      "majority",
					ConnectTimeout:    Duration(10 * time.Second),
					MaxPoolSize:       100,
					SpansCollection:   "spans",
					MetricsCollection: "metrics",
				},
				RetentionDays: RetentionDays{Error: 90, Warning: 90, Info: 14, Spans: 7, Metrics: 30},
			},
		},
		Signup: Signup{Mode: SignupSingle},
		Auth: Auth{
			KeyCacheTTL:            Duration(30 * time.Second),
			SessionIdleTimeout:     Duration(12 * time.Hour),
			SessionAbsoluteTimeout: Duration(30 * 24 * time.Hour),
			AuditRetentionDays:     365,
		},
		Alerts: Alerts{Evaluate: true, Interval: Duration(time.Minute)},
		Log:    Log{Level: "info"},
	}
}

// DefaultControlStorage returns the settings storage.control starts from.
func DefaultControlStorage() ControlStorage {
	return ControlStorage{
		Type: StorageMongoDB,
		MongoDB: ControlMongoDB{
			WriteConcern:   "majority",
			ConnectTimeout: Duration(10 * time.Second),
			MaxPoolSize:    50,
		},
	}
}

// DefaultPlatformStorage returns the settings storage.platform starts from.
func DefaultPlatformStorage() PlatformStorage {
	return PlatformStorage{
		Type: StorageMongoDB,
		MongoDB: ControlMongoDB{
			Database:       "observeflow_platform",
			WriteConcern:   "majority",
			ConnectTimeout: Duration(10 * time.Second),
			MaxPoolSize:    50,
		},
	}
}

// ownerIDPlaceholder is substituted when resolving per-owner database names.
const ownerIDPlaceholder = "{owner_id}"

// MultiOwnerEnabled reports whether per-owner databases are configured.
func (c *Config) MultiOwnerEnabled() bool {
	if c == nil || c.Storage.Control == nil {
		return false
	}
	return strings.Contains(c.Storage.Control.MongoDB.DatabaseTemplate, ownerIDPlaceholder)
}

// maxOwnerDatabaseNameLen is Atlas's shared-tier limit (self-hosted allows 64).
// Keep generated names at or under this so the same template works everywhere.
const maxOwnerDatabaseNameLen = 38

// OwnerDatabaseName builds the database name for an owner from the control
// plane template. Prefer the name stored on owner_installations at signup.
//
// Hyphens are stripped from ownerID before substitution so a UUID v7 plus a
// short suffix (e.g. "{owner_id}_dev" → 36 bytes) fits Atlas's 38-byte cap.
func (c *Config) OwnerDatabaseName(ownerID string) string {
	tmpl := c.Storage.Control.MongoDB.DatabaseTemplate
	if tmpl == "" {
		tmpl = c.Storage.Telemetry.MongoDB.DatabaseTemplate
	}
	compact := strings.ReplaceAll(ownerID, "-", "")
	name := strings.ReplaceAll(tmpl, ownerIDPlaceholder, compact)
	if len(name) > maxOwnerDatabaseNameLen {
		// Last resort: truncate the compact id inside the template result while
		// keeping any fixed prefix/suffix from the template.
		overflow := len(name) - maxOwnerDatabaseNameLen
		if overflow < len(compact) {
			compact = compact[:len(compact)-overflow]
			name = strings.ReplaceAll(tmpl, ownerIDPlaceholder, compact)
		}
	}
	return name
}

// SignupMode returns the effective signup mode (defaults to single).
func (c *Config) SignupMode() string {
	if c != nil && c.Signup.Mode == SignupMultiple {
		return SignupMultiple
	}
	return SignupSingle
}

// Load reads the JSON file at path over the defaults and validates the
// result. Unknown fields are an error, so typos do not go unnoticed.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	cfg, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return cfg, nil
}

// Parse decodes and validates a configuration file's contents. ${NAME} in
// the file is replaced by the environment variable NAME.
func Parse(data []byte) (*Config, error) {
	return ParseWithEnv(data, os.LookupEnv)
}

// ParseWithEnv is Parse with the environment supplied by lookup.
func ParseWithEnv(data []byte, lookup func(string) (string, bool)) (*Config, error) {
	data, err := expandEnv(data, lookup)
	if err != nil {
		return nil, err
	}
	cfg := Default()
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	if dec.More() {
		return nil, errors.New("invalid JSON: unexpected data after the top-level object")
	}
	cfg.resolve()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// resolve fills settings that default to other settings, and records
// deprecation warnings.
func (c *Config) resolve() {
	t := c.Storage.Telemetry
	if c.Signup.Mode == "" {
		c.Signup.Mode = SignupSingle
	}
	if c.Storage.Control == nil {
		ctl := DefaultControlStorage()
		if t.Type == StorageDevLog || t.Type == StorageMemory {
			ctl.Type = StorageMemory
		}
		c.Storage.Control = &ctl
	}
	if ctl := c.Storage.Control; ctl.Type == StorageMongoDB {
		if ctl.MongoDB.URI == "" && t.Type == StorageMongoDB {
			ctl.MongoDB.URI = t.MongoDB.URI
		}
		// Propagate template from telemetry when control leaves it empty.
		if ctl.MongoDB.DatabaseTemplate == "" && t.Type == StorageMongoDB {
			ctl.MongoDB.DatabaseTemplate = t.MongoDB.DatabaseTemplate
		}
		if ctl.MongoDB.DatabaseTemplate == "" && ctl.MongoDB.Database == "" {
			ctl.MongoDB.Database = "observeflow"
			if t.Type == StorageMongoDB && t.MongoDB.Database != "" {
				ctl.MongoDB.Database = t.MongoDB.Database
			}
		}
	}
	if c.MultiOwnerEnabled() {
		if c.Storage.Platform == nil {
			p := DefaultPlatformStorage()
			c.Storage.Platform = &p
		}
		if p := c.Storage.Platform; p.Type == StorageMongoDB {
			if p.MongoDB.URI == "" && t.Type == StorageMongoDB {
				p.MongoDB.URI = t.MongoDB.URI
			}
			if p.MongoDB.Database == "" {
				p.MongoDB.Database = "observeflow_platform"
			}
		}
		// Telemetry inherits the control template when unset.
		if t.Type == StorageMongoDB && t.MongoDB.DatabaseTemplate == "" {
			c.Storage.Telemetry.MongoDB.DatabaseTemplate = c.Storage.Control.MongoDB.DatabaseTemplate
		}
	}
	if c.Storage.LegacyLayout {
		c.Warnings = append(c.Warnings, "storage.type, storage.mongodb and storage.retention_days are deprecated: move them under storage.telemetry")
	}
}

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// expandEnv replaces ${NAME} with the value of NAME, escaped for a JSON
// string, so a value can never change the file's structure. A reference to
// an unset variable is an error rather than an empty string.
func expandEnv(data []byte, lookup func(string) (string, bool)) ([]byte, error) {
	var missing []string
	out := envRef.ReplaceAllFunc(data, func(ref []byte) []byte {
		name := string(ref[2 : len(ref)-1])
		v, ok := lookup(name)
		if !ok {
			if !slices.Contains(missing, name) {
				missing = append(missing, name)
			}
			return ref
		}
		quoted, _ := json.Marshal(v)
		return quoted[1 : len(quoted)-1]
	})
	if len(missing) > 0 {
		return nil, fmt.Errorf("environment variables not set: %s", strings.Join(missing, ", "))
	}
	return out, nil
}

// Validate reports every problem in the configuration at once.
func (c *Config) Validate() error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}

	check(event.ValidName(c.Environment), "environment %q is not a valid name", c.Environment)
	production := c.Environment == Production

	s := c.Server
	check(s.ListenAddress != "", "server.listen_address is required")
	switch {
	case s.TLS == nil && !s.Insecure:
		errs = append(errs, errors.New("set server.tls, or server.insecure for local development"))
	case s.TLS != nil && s.Insecure:
		errs = append(errs, errors.New("server.tls and server.insecure cannot both be set"))
	case s.TLS != nil:
		check(s.TLS.CertFile != "" && s.TLS.KeyFile != "", "server.tls needs cert_file and key_file")
	}
	check(!(production && s.Insecure), "server.insecure is not allowed when environment is %q", Production)
	check(s.ReadHeaderTimeout > 0, "server.read_header_timeout must be positive")
	check(s.ReadTimeout > 0, "server.read_timeout must be positive")
	check(s.WriteTimeout > 0, "server.write_timeout must be positive")
	check(s.IdleTimeout > 0, "server.idle_timeout must be positive")
	check(s.ShutdownTimeout > 0, "server.shutdown_timeout must be positive")

	if c.Alerts.Evaluate {
		check(c.Alerts.Interval >= Duration(10*time.Second), "alerts.interval must be at least 10s")
	}

	l := c.Limits
	check(l.MaxRequestBytes > 0, "limits.max_request_bytes must be positive")
	check(l.MaxEventsPerRequest > 0, "limits.max_events_per_request must be positive")
	check(l.MaxInFlightRequests > 0, "limits.max_in_flight_requests must be positive")
	check(l.MaxAttributes > 0, "limits.max_attributes must be positive")
	check(l.MaxAttributeKeyLength > 0, "limits.max_attribute_key_length must be positive")
	check(l.MaxCauses > 0, "limits.max_causes must be positive")
	check(l.MaxStackFrames > 0, "limits.max_stack_frames must be positive")
	check(l.MaxClockSkew > 0, "limits.max_clock_skew must be positive")
	check(l.ProcessingTimeout > 0, "limits.processing_timeout must be positive")
	check(l.MaxOTLPItemsPerRequest > 0, "limits.max_otlp_items_per_request must be positive")

	r := c.RateLimit
	check(r.EventsPerSecond >= 0, "rate_limit.events_per_second cannot be negative")
	if r.EventsPerSecond > 0 {
		check(r.Burst >= l.MaxEventsPerRequest,
			"rate_limit.burst (%d) must be at least limits.max_events_per_request (%d), or full requests would always be refused",
			r.Burst, l.MaxEventsPerRequest)
	}
	check(r.OTLPItemsPerSecond >= 0, "rate_limit.otlp_items_per_second cannot be negative")
	if r.OTLPItemsPerSecond > 0 {
		check(r.OTLPBurst >= l.MaxOTLPItemsPerRequest,
			"rate_limit.otlp_burst (%d) must be at least limits.max_otlp_items_per_request (%d), or full exports would always be refused",
			r.OTLPBurst, l.MaxOTLPItemsPerRequest)
	}

	for i, f := range c.Redaction.Filters {
		check(f != "", "redaction.filters[%d] is empty", i)
	}

	ids := make(map[string]bool)
	hashes := make(map[string]bool)
	for i, k := range c.APIKeys {
		check(k.ID != "", "api_keys[%d].id is required", i)
		check(!ids[k.ID], "api_keys[%d].id %q is used more than once", i, k.ID)
		ids[k.ID] = true
		check(event.ValidName(k.Project), "api_keys[%d].project %q is not a valid name", i, k.Project)
		b, err := hex.DecodeString(k.SHA256)
		check(err == nil && len(b) == 32, "api_keys[%d].sha256 must be 64 hex characters", i)
		check(!hashes[k.SHA256], "api_keys[%d].sha256 is used more than once", i)
		hashes[k.SHA256] = true
	}

	check(c.Signup.Mode == SignupSingle || c.Signup.Mode == SignupMultiple,
		`signup.mode must be %q or %q`, SignupSingle, SignupMultiple)

	t := c.Storage.Telemetry
	multiOwner := c.MultiOwnerEnabled()
	switch t.Type {
	case StorageMongoDB:
		m := t.MongoDB
		check(m.URI != "", "storage.telemetry.mongodb.uri is required")
		if multiOwner {
			check(strings.Contains(m.DatabaseTemplate, ownerIDPlaceholder),
				`storage.telemetry.mongodb.database_template must contain %q when multi-owner mode is enabled`, ownerIDPlaceholder)
		} else {
			check(m.Database != "", "storage.telemetry.mongodb.database is required")
		}
		check(m.Collection != "", "storage.telemetry.mongodb.collection is required")
		check(m.SpansCollection != "" && m.MetricsCollection != "", "storage.telemetry.mongodb.spans_collection and metrics_collection are required")
		check(m.Collection != m.SpansCollection && m.Collection != m.MetricsCollection && m.SpansCollection != m.MetricsCollection,
			"storage.telemetry.mongodb.collection, spans_collection and metrics_collection must be different")
		check(validWriteConcern(m.WriteConcern), `storage.telemetry.mongodb.write_concern must be "majority" or a positive number`)
		check(m.ConnectTimeout > 0, "storage.telemetry.mongodb.connect_timeout must be positive")
		check(m.MaxPoolSize > 0, "storage.telemetry.mongodb.max_pool_size must be positive")
	case StorageDevLog, StorageMemory:
		check(!production, "storage.telemetry.type %q is not allowed when environment is %q", t.Type, Production)
	case StorageClickHouse:
		errs = append(errs, errors.New("storage.telemetry.type \"clickhouse\" is not implemented yet; use mongodb"))
	default:
		errs = append(errs, fmt.Errorf("storage.telemetry.type must be %q, %q, %q or %q", StorageMongoDB, StorageMemory, StorageDevLog, StorageClickHouse))
	}
	rd := t.RetentionDays
	check(rd.Error > 0 && rd.Warning > 0 && rd.Info > 0 && rd.Spans > 0 && rd.Metrics > 0,
		"storage.telemetry.retention_days must be positive for error, warning, info, spans and metrics")

	if ctl := c.Storage.Control; ctl != nil {
		switch ctl.Type {
		case StorageMongoDB:
			m := ctl.MongoDB
			check(m.URI != "", "storage.control.mongodb.uri is required (it defaults to the telemetry uri when telemetry uses mongodb)")
			if multiOwner {
				check(strings.Contains(m.DatabaseTemplate, ownerIDPlaceholder),
					`storage.control.mongodb.database_template must contain %q`, ownerIDPlaceholder)
			} else {
				check(m.Database != "", "storage.control.mongodb.database is required")
			}
			check(validWriteConcern(m.WriteConcern), `storage.control.mongodb.write_concern must be "majority" or a positive number`)
			check(m.ConnectTimeout > 0, "storage.control.mongodb.connect_timeout must be positive")
			check(m.MaxPoolSize > 0, "storage.control.mongodb.max_pool_size must be positive")
		case StorageMemory:
			check(!production, "storage.control.type %q is not allowed when environment is %q", StorageMemory, Production)
			check(!multiOwner, "storage.control.type memory cannot be used with multi-owner database templates")
		default:
			errs = append(errs, fmt.Errorf("storage.control.type must be %q or %q", StorageMongoDB, StorageMemory))
		}
	}

	if multiOwner {
		check(c.Storage.Platform != nil, "storage.platform is required when multi-owner database templates are set")
		if p := c.Storage.Platform; p != nil {
			switch p.Type {
			case StorageMongoDB:
				m := p.MongoDB
				check(m.URI != "", "storage.platform.mongodb.uri is required (it defaults to the telemetry uri when telemetry uses mongodb)")
				check(m.Database != "", "storage.platform.mongodb.database is required")
				check(validWriteConcern(m.WriteConcern), `storage.platform.mongodb.write_concern must be "majority" or a positive number`)
				check(m.ConnectTimeout > 0, "storage.platform.mongodb.connect_timeout must be positive")
				check(m.MaxPoolSize > 0, "storage.platform.mongodb.max_pool_size must be positive")
			case StorageMemory:
				check(!production, "storage.platform.type %q is not allowed when environment is %q", StorageMemory, Production)
			default:
				errs = append(errs, fmt.Errorf("storage.platform.type must be %q or %q", StorageMongoDB, StorageMemory))
			}
		}
	} else if p := c.Storage.Platform; p != nil {
		switch p.Type {
		case StorageMongoDB:
			m := p.MongoDB
			check(m.URI != "", "storage.platform.mongodb.uri is required")
			check(m.Database != "", "storage.platform.mongodb.database is required")
			check(validWriteConcern(m.WriteConcern), `storage.platform.mongodb.write_concern must be "majority" or a positive number`)
			check(m.ConnectTimeout > 0, "storage.platform.mongodb.connect_timeout must be positive")
			check(m.MaxPoolSize > 0, "storage.platform.mongodb.max_pool_size must be positive")
		case StorageMemory:
			check(!production, "storage.platform.type %q is not allowed when environment is %q", StorageMemory, Production)
		default:
			errs = append(errs, fmt.Errorf("storage.platform.type must be %q or %q", StorageMongoDB, StorageMemory))
		}
	}

	m := c.Management
	if m.PublicURL != "" {
		u, err := url.Parse(m.PublicURL)
		check(err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Host != "" && (u.Path == "" || u.Path == "/") && u.RawQuery == "",
			"management.public_url must be an address such as https://observeflow.example.com, without a path")
	}
	for i, o := range m.AllowedOrigins {
		u, err := url.Parse(o)
		check(err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Host != "" && u.Path == "" && u.RawQuery == "",
			"management.allowed_origins[%d] must be an origin such as https://dashboard.example.com", i)
	}
	for i, p := range m.TrustedProxies {
		_, _, errCIDR := net.ParseCIDR(p)
		check(errCIDR == nil || net.ParseIP(p) != nil, "management.trusted_proxies[%d] must be an IP address or CIDR", i)
	}
	if m.ListenAddress != "" && !strings.HasSuffix(m.ListenAddress, ":0") {
		check(m.ListenAddress != c.Server.ListenAddress, "management.listen_address must differ from server.listen_address (leave it empty to share it)")
	}
	if s := c.Mail.SMTP; s != nil {
		check(s.Host != "", "mail.smtp.host is required")
		check(s.Port > 0 && s.Port < 65536, "mail.smtp.port must be 1 to 65535")
		_, err := mail.ParseAddress(s.From)
		check(err == nil, "mail.smtp.from must be an address such as ObserveFlow <observeflow@example.com>")
		check(!(production && s.InsecureTLS), "mail.smtp.insecure_tls is not allowed when environment is %q", Production)
	}

	a := c.Auth
	check(a.KeyCacheTTL > 0, "auth.key_cache_ttl must be positive")
	check(a.SessionIdleTimeout > 0, "auth.session_idle_timeout must be positive")
	check(a.SessionAbsoluteTimeout >= a.SessionIdleTimeout, "auth.session_absolute_timeout must be at least auth.session_idle_timeout")
	check(a.AuditRetentionDays > 0, "auth.audit_retention_days must be positive")

	var level slog.Level
	check(level.UnmarshalText([]byte(c.Log.Level)) == nil, "log.level must be debug, info, warn or error")

	return errors.Join(errs...)
}

func validWriteConcern(s string) bool {
	if s == "majority" {
		return true
	}
	n, err := strconv.Atoi(s)
	return err == nil && n > 0
}

// LogLevel returns the configured log level; Validate has already checked it.
func (c *Config) LogLevel() slog.Level {
	var level slog.Level
	_ = level.UnmarshalText([]byte(c.Log.Level))
	return level
}

// Duration is a time.Duration written in JSON as a string such as "5s".
type Duration time.Duration

func (d Duration) Std() time.Duration { return time.Duration(d) }

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf(`durations are strings such as "5s" or "2m": %w`, err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

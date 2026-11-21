package config

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const devKeyHash = "7e9f8fd111802be56c379d597842e29b2cebd35ff2133d431a49fa556a18704e"

func TestShippedConfigsAreValid(t *testing.T) {
	t.Setenv("OBSERVEFLOW_SMTP_PASSWORD", "test") // referenced by the example
	for _, path := range []string{"../../deploy/config.dev.json", "../../deploy/config.example.json"} {
		if _, err := Load(path); err != nil {
			t.Errorf("Load(%s): %v", path, err)
		}
	}
}

func TestDefaultsFillMissingFields(t *testing.T) {
	cfg, err := Parse([]byte(`{
		"environment": "development",
		"server": {"insecure": true},
		"api_keys": [{"id": "k1", "project": "booking", "sha256": "` + devKeyHash + `"}],
		"storage": {"type": "devlog"}
	}`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	def := Default()
	if cfg.Server.ListenAddress != def.Server.ListenAddress {
		t.Errorf("listen_address = %q, want default %q", cfg.Server.ListenAddress, def.Server.ListenAddress)
	}
	if cfg.Limits != def.Limits {
		t.Errorf("limits = %+v, want defaults %+v", cfg.Limits, def.Limits)
	}
	if cfg.Storage.Telemetry.RetentionDays != def.Storage.Telemetry.RetentionDays {
		t.Errorf("retention = %+v, want defaults", cfg.Storage.Telemetry.RetentionDays)
	}
	if cfg.Auth != def.Auth {
		t.Errorf("auth = %+v, want defaults", cfg.Auth)
	}
	if len(cfg.Redaction.Filters) != len(def.Redaction.Filters) {
		t.Errorf("filters = %v, want defaults", cfg.Redaction.Filters)
	}
}

func TestParseRejectsBadJSON(t *testing.T) {
	tests := map[string]string{
		"unknown field":     `{"environmnet": "production"}`,
		"trailing data":     `{} {}`,
		"duration number":   `{"server": {"shutdown_timeout": 30}}`,
		"duration nonsense": `{"server": {"shutdown_timeout": "soon"}}`,
		"not an object":     `[]`,
	}
	for name, input := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(input)); err == nil {
				t.Fatal("Parse succeeded, want error")
			}
		})
	}
}

func validConfig() Config {
	cfg := Default()
	cfg.Server.TLS = &TLS{CertFile: "server.crt", KeyFile: "server.key"}
	cfg.APIKeys = []APIKey{{ID: "k1", Project: "booking", SHA256: devKeyHash}}
	cfg.Storage.Telemetry.MongoDB.URI = "mongodb://127.0.0.1:27017"
	return cfg
}

func TestValidate(t *testing.T) {
	if cfg := validConfig(); cfg.Validate() != nil {
		t.Fatalf("validConfig().Validate() = %v", cfg.Validate())
	}

	tests := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{"no transport security", func(c *Config) { c.Server.TLS = nil }, "set server.tls"},
		{"tls and insecure", func(c *Config) { c.Server.Insecure = true }, "cannot both be set"},
		{"incomplete tls", func(c *Config) { c.Server.TLS.KeyFile = "" }, "cert_file and key_file"},
		{"insecure in production", func(c *Config) { c.Server.TLS = nil; c.Server.Insecure = true }, "not allowed"},
		{"devlog in production", func(c *Config) { c.Storage.Telemetry.Type = StorageDevLog }, "not allowed"},
		{"unknown storage", func(c *Config) { c.Storage.Telemetry.Type = "postgres" }, "storage.telemetry.type"},
		{"memory control plane in production", func(c *Config) { c.Storage.Control = &ControlStorage{Type: StorageMemory} }, "not allowed"},
		{"unknown control storage", func(c *Config) { c.Storage.Control = &ControlStorage{Type: "postgres"} }, "storage.control.type"},
		{"control plane without uri", func(c *Config) { ctl := DefaultControlStorage(); c.Storage.Control = &ctl }, "storage.control.mongodb.uri"},
		{"control plane without database", func(c *Config) {
			ctl := DefaultControlStorage()
			ctl.MongoDB.URI = "mongodb://x"
			c.Storage.Control = &ctl
		}, "storage.control.mongodb.database"},
		{"zero key cache ttl", func(c *Config) { c.Auth.KeyCacheTTL = 0 }, "auth.key_cache_ttl"},
		{"absolute below idle", func(c *Config) { c.Auth.SessionAbsoluteTimeout = Duration(time.Minute) }, "session_absolute_timeout"},
		{"zero audit retention", func(c *Config) { c.Auth.AuditRetentionDays = 0 }, "audit_retention_days"},
		{"public url with path", func(c *Config) { c.Management.PublicURL = "https://x.example.com/dash" }, "management.public_url"},
		{"bad allowed origin", func(c *Config) { c.Management.AllowedOrigins = []string{"x.example.com"} }, "management.allowed_origins[0]"},
		{"bad trusted proxy", func(c *Config) { c.Management.TrustedProxies = []string{"proxy"} }, "management.trusted_proxies[0]"},
		{"same listen address", func(c *Config) { c.Management.ListenAddress = c.Server.ListenAddress }, "management.listen_address"},
		{"smtp without host", func(c *Config) { c.Mail.SMTP = &SMTP{Port: 25, From: "a@example.com"} }, "mail.smtp.host"},
		{"smtp bad from", func(c *Config) { c.Mail.SMTP = &SMTP{Host: "h", Port: 25, From: "nobody"} }, "mail.smtp.from"},
		{"insecure smtp in production", func(c *Config) { c.Mail.SMTP = &SMTP{Host: "h", Port: 25, From: "a@example.com", InsecureTLS: true} }, "insecure_tls"},
		{"bad environment", func(c *Config) { c.Environment = "prod env" }, "environment"},
		{"zero timeout", func(c *Config) { c.Server.ShutdownTimeout = 0 }, "shutdown_timeout"},
		{"zero limit", func(c *Config) { c.Limits.MaxInFlightRequests = 0 }, "max_in_flight_requests"},
		{"burst below request size", func(c *Config) { c.RateLimit.Burst = 10 }, "rate_limit.burst"},
		{"negative rate", func(c *Config) { c.RateLimit.EventsPerSecond = -1 }, "cannot be negative"},
		{"bad key hash", func(c *Config) { c.APIKeys[0].SHA256 = "abc" }, "64 hex"},
		{"bad project", func(c *Config) { c.APIKeys[0].Project = "" }, "project"},
		{"duplicate key id", func(c *Config) {
			c.APIKeys = append(c.APIKeys, APIKey{ID: "k1", Project: "x", SHA256: strings.Repeat("ab", 32)})
		}, "more than once"},
		{"missing mongo uri", func(c *Config) { c.Storage.Telemetry.MongoDB.URI = "" }, "uri is required"},
		{"bad write concern", func(c *Config) { c.Storage.Telemetry.MongoDB.WriteConcern = "all" }, "write_concern"},
		{"zero retention", func(c *Config) { c.Storage.Telemetry.RetentionDays.Info = 0 }, "retention_days"},
		{"bad log level", func(c *Config) { c.Log.Level = "loud" }, "log.level"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			tt.mutate(&cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatal("Validate() = nil, want error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Validate() = %q, want it to mention %q", err, tt.want)
			}
		})
	}
}

func TestValidateReportsEveryProblem(t *testing.T) {
	cfg := validConfig()
	cfg.Log.Level = "loud"
	cfg.APIKeys[0].SHA256 = "abc"
	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "log.level") || !strings.Contains(err.Error(), "api_keys") {
		t.Fatalf("Validate() = %v, want both problems reported", err)
	}
}

func TestDurationJSON(t *testing.T) {
	var d Duration
	if err := json.Unmarshal([]byte(`"1m30s"`), &d); err != nil {
		t.Fatal(err)
	}
	if d.Std() != 90*time.Second {
		t.Errorf("d = %v, want 1m30s", d.Std())
	}
	out, err := json.Marshal(d)
	if err != nil || string(out) != `"1m30s"` {
		t.Errorf("Marshal = %s, %v", out, err)
	}
}

const baseConfig = `"environment": "development", "server": {"insecure": true},
	"api_keys": [{"id": "k1", "project": "booking", "sha256": "` + devKeyHash + `"}]`

func TestLegacyStorageLayout(t *testing.T) {
	cfg, err := Parse([]byte(`{` + baseConfig + `,
		"storage": {"type": "mongodb", "mongodb": {"uri": "mongodb://db:27017", "database": "obs"}, "retention_days": {"info": 7}}}`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	tel := cfg.Storage.Telemetry
	if tel.Type != StorageMongoDB || tel.MongoDB.URI != "mongodb://db:27017" || tel.MongoDB.Database != "obs" || tel.MongoDB.Collection != "events" {
		t.Errorf("telemetry = %+v, want the old fields with defaults for the rest", tel)
	}
	if tel.RetentionDays.Info != 7 || tel.RetentionDays.Error != 90 {
		t.Errorf("retention = %+v", tel.RetentionDays)
	}
	if ctl := cfg.Storage.Control; ctl == nil || ctl.Type != StorageMongoDB || ctl.MongoDB.URI != "mongodb://db:27017" || ctl.MongoDB.Database != "obs" {
		t.Errorf("control = %+v, want the telemetry MongoDB and database", cfg.Storage.Control)
	}
	if len(cfg.Warnings) != 1 || !strings.Contains(cfg.Warnings[0], "storage.telemetry") {
		t.Errorf("warnings = %q, want the layout deprecation warning", cfg.Warnings)
	}
}

func TestStorageLayout(t *testing.T) {
	cfg, err := Parse([]byte(`{` + baseConfig + `, "storage": {
		"telemetry": {"type": "mongodb", "mongodb": {"uri": "mongodb://db:27017/?replicaSet=rs0"}},
		"control": {"mongodb": {"database": "obs_control"}}}}`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	ctl := cfg.Storage.Control
	if ctl == nil || ctl.Type != StorageMongoDB || ctl.MongoDB.URI != "mongodb://db:27017/?replicaSet=rs0" || ctl.MongoDB.Database != "obs_control" {
		t.Fatalf("control = %+v, want mongodb with the telemetry uri", ctl)
	}
	if ctl.MongoDB.WriteConcern != "majority" || ctl.MongoDB.MaxPoolSize == 0 {
		t.Errorf("control defaults missing: %+v", ctl.MongoDB)
	}
	if len(cfg.Warnings) != 0 {
		t.Errorf("warnings = %q, want none", cfg.Warnings)
	}
}

func TestControlPlaneDefaults(t *testing.T) {
	cfg, err := Parse([]byte(`{"environment": "development", "server": {"insecure": true}, "storage": {"telemetry": {"type": "devlog"}}}`))
	if err != nil {
		t.Fatalf("Parse without api_keys: %v", err)
	}
	if cfg.Storage.Control == nil || cfg.Storage.Control.Type != StorageMemory {
		t.Errorf("control = %+v, want memory next to devlog telemetry", cfg.Storage.Control)
	}
	if len(cfg.APIKeys) != 0 || len(cfg.Warnings) != 0 {
		t.Errorf("keys %v, warnings %q; want neither", cfg.APIKeys, cfg.Warnings)
	}
}

func TestStorageLayoutErrors(t *testing.T) {
	tests := map[string]string{
		"mixed layouts":           `{"type": "devlog", "telemetry": {"type": "devlog"}}`,
		"unknown storage field":   `{"telemetry": {"type": "devlog"}, "cache": {}}`,
		"unknown telemetry field": `{"telemetry": {"type": "devlog", "retention": 3}}`,
		"unknown control field":   `{"telemetry": {"type": "devlog"}, "control": {"type": "memory", "url": "x"}}`,
		"unknown legacy field":    `{"type": "devlog", "mongo": {}}`,
	}
	for name, storage := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(`{` + baseConfig + `, "storage": ` + storage + `}`)); err == nil {
				t.Fatal("Parse succeeded, want error")
			}
		})
	}
}

func TestEnvironmentVariables(t *testing.T) {
	env := map[string]string{"MONGO_URI": "mongodb://u:p@db:27017", "TRICKY": `a"b\c`}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	cfg, err := ParseWithEnv([]byte(`{`+baseConfig+`, "storage": {"telemetry": {"type": "mongodb",
		"mongodb": {"uri": "${MONGO_URI}", "database": "${TRICKY}"}}}}`), lookup)
	if err != nil {
		t.Fatalf("ParseWithEnv: %v", err)
	}
	if cfg.Storage.Telemetry.MongoDB.URI != env["MONGO_URI"] {
		t.Errorf("uri = %q", cfg.Storage.Telemetry.MongoDB.URI)
	}
	if cfg.Storage.Telemetry.MongoDB.Database != env["TRICKY"] {
		t.Errorf("a value with quotes and backslashes was not kept as one string: %q", cfg.Storage.Telemetry.MongoDB.Database)
	}

	// A value cannot add JSON structure, such as an extra field.
	env["TRICKY"] = `x", "insecure": false, "y": "`
	cfg, err = ParseWithEnv([]byte(`{`+baseConfig+`, "log": {"level": "info"}, "storage": {"telemetry": {"type": "devlog", "mongodb": {"database": "${TRICKY}"}}}}`), lookup)
	if err != nil {
		t.Fatalf("ParseWithEnv: %v", err)
	}
	if cfg.Storage.Telemetry.MongoDB.Database != env["TRICKY"] || !cfg.Server.Insecure {
		t.Errorf("value changed the structure: database %q, insecure %v", cfg.Storage.Telemetry.MongoDB.Database, cfg.Server.Insecure)
	}

	_, err = ParseWithEnv([]byte(`{"environment": "${NOPE}", "log": {"level": "${ALSO_NOPE}"}}`), lookup)
	if err == nil || !strings.Contains(err.Error(), "NOPE") || !strings.Contains(err.Error(), "ALSO_NOPE") {
		t.Errorf("unset variables: err = %v, want both names reported", err)
	}
}

package main

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"uuid"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const testKeyHash = "7e9f8fd111802be56c379d597842e29b2cebd35ff2133d431a49fa556a18704e"

// writeConfig writes a development config with the given storage block.
func writeConfig(t *testing.T, storage string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	data := `{"environment": "development", "server": {"insecure": true, "listen_address": "127.0.0.1:0"},
		"api_keys": [{"id": "booking-20261112", "project": "booking", "sha256": "` + testKeyHash + `"}],
		"storage": ` + storage + `}`
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func writePasswordFile(t *testing.T, pw string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(path, []byte(pw+"\n"), mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestBootstrapAdminArguments(t *testing.T) {
	// Without storage.control, devlog telemetry gets the memory control plane.
	noControl := writeConfig(t, `{"telemetry": {"type": "devlog"}}`)
	memoryControl := writeConfig(t, `{"telemetry": {"type": "devlog"}, "control": {"type": "memory"}}`)
	pw := writePasswordFile(t, "correct-horse-9", 0o600)
	base := []string{"bootstrap-admin", "-email", "riley@example.com", "-name", "Riley", "-org", "Initech", "-password-file", pw}

	if code, _, errOut := runCmd("bootstrap-admin", "-config", noControl); code != 2 || !strings.Contains(errOut, "required") {
		t.Errorf("missing flags: %d %q", code, errOut)
	}
	if code, _, errOut := runCmd(append(base, "-config", noControl)...); code != 1 || !strings.Contains(errOut, "keeps nothing") {
		t.Errorf("default (memory) control plane: %d %q", code, errOut)
	}
	if code, _, errOut := runCmd(append(base, "-config", memoryControl)...); code != 1 || !strings.Contains(errOut, "keeps nothing") {
		t.Errorf("memory control plane: %d %q", code, errOut)
	}
	bad := append([]string{}, base...)
	bad[2] = "not-an-email"
	if code, _, errOut := runCmd(append(bad, "-config", "does-not-exist.json")...); code != 2 || !strings.Contains(errOut, "email:") {
		t.Errorf("bad email must fail before the config is even read: %d %q", code, errOut)
	}
	short := writePasswordFile(t, "short", 0o600)
	if code, _, errOut := runCmd("bootstrap-admin", "-config", noControl, "-email", "a@example.com", "-name", "A", "-org", "Org", "-password-file", short); code != 2 || !strings.Contains(errOut, "password:") {
		t.Errorf("short password: %d %q", code, errOut)
	}
	open := writePasswordFile(t, "correct-horse-9", 0o644)
	if code, _, errOut := runCmd("bootstrap-admin", "-config", noControl, "-email", "a@example.com", "-name", "A", "-org", "Org", "-password-file", open); code != 1 || !strings.Contains(errOut, "chmod 600") {
		t.Errorf("world-readable password file: %d %q", code, errOut)
	}

	// Without -password-file the terminal is used; tests stand in for it.
	saved := readPasswordFromTerminal
	t.Cleanup(func() { readPasswordFromTerminal = saved })
	readPasswordFromTerminal = func(io.Writer) (string, error) { return "", errors.New("the passwords do not match") }
	if code, _, errOut := runCmd("bootstrap-admin", "-config", noControl, "-email", "a@example.com", "-name", "A", "-org", "Org"); code != 1 || !strings.Contains(errOut, "do not match") {
		t.Errorf("terminal mismatch: %d %q", code, errOut)
	}
}

func TestImportAndMigrateArguments(t *testing.T) {
	noControl := writeConfig(t, `{"telemetry": {"type": "devlog"}}`)
	if code, _, _ := runCmd("import-config-keys", "-config", noControl); code != 2 {
		t.Errorf("import without -org: code %d, want 2", code)
	}
	if code, _, errOut := runCmd("import-config-keys", "-config", noControl, "-org", "Acme"); code != 1 || !strings.Contains(errOut, "storage.control") {
		t.Errorf("import without control plane: %d %q", code, errOut)
	}
	if code, _, errOut := runCmd("migrate", "-config", noControl); code != 1 || !strings.Contains(errOut, "storage.control") {
		t.Errorf("migrate without control plane: %d %q", code, errOut)
	}
}

// mongoConfig writes a config whose stores use OBSERVEFLOW_TEST_MONGO_URI and
// a fresh database, dropped at the end.
func mongoConfig(t *testing.T) string {
	t.Helper()
	uri := os.Getenv("OBSERVEFLOW_TEST_MONGO_URI")
	if uri == "" {
		t.Skip("OBSERVEFLOW_TEST_MONGO_URI is not set")
	}
	db := "observeflow_test_" + uuid.NewV4().String()[:8]
	t.Cleanup(func() {
		c, err := mongo.Connect(options.Client().ApplyURI(uri))
		if err == nil {
			_ = c.Database(db).Drop(context.Background())
			_ = c.Disconnect(context.Background())
		}
	})
	t.Setenv("TEST_MONGO_URI", uri)
	return writeConfig(t, `{"telemetry": {"type": "mongodb", "mongodb": {"uri": "${TEST_MONGO_URI}", "database": "`+db+`"}},
		"control": {"mongodb": {"database": "`+db+`"}}}`)
}

func TestServeNoMigrateRefusesUnmigratedDatabase(t *testing.T) {
	cfg := mongoConfig(t)
	code, out, _ := runCmd("serve", "-config", cfg, "-no-migrate")
	if code != 1 || !strings.Contains(out, "observeflow migrate") {
		t.Errorf("serve -no-migrate on a new database: %d %q", code, out)
	}
}

func TestAdminCommandsWithMongoDB(t *testing.T) {
	cfg := mongoConfig(t)
	code, out, errOut := runCmd("migrate", "-config", cfg)
	if code != 0 || !strings.Contains(out, "from version 0 to 2") {
		t.Fatalf("first migrate: %d %q %q", code, out, errOut)
	}
	if code, out, _ := runCmd("migrate", "-config", cfg); code != 0 || !strings.Contains(out, "up to date (version 2)") {
		t.Errorf("second migrate: %d %q", code, out)
	}

	code, out, errOut = runCmd("import-config-keys", "-config", cfg, "-org", "Initech")
	if code != 0 || !strings.Contains(out, "booking-20261112") || !strings.Contains(out, "1 of 1 key(s) imported") {
		t.Fatalf("import: %d %q %q", code, out, errOut)
	}
	if code, out, _ := runCmd("import-config-keys", "-config", cfg, "-org", "Initech"); code != 0 || !strings.Contains(out, "already present") || !strings.Contains(out, "0 of 1") {
		t.Errorf("second import: %d %q", code, out)
	}

	pw := writePasswordFile(t, "correct-horse-9", 0o600)
	args := []string{"bootstrap-admin", "-config", cfg, "-email", "riley@example.com", "-name", "Riley Admin", "-org", "Initech", "-password-file", pw}
	code, out, errOut = runCmd(args...)
	if code != 0 || !strings.Contains(out, "owner of the existing organization") {
		t.Fatalf("bootstrap: %d %q %q", code, out, errOut)
	}
	if code, _, errOut := runCmd(args...); code != 1 || !strings.Contains(errOut, "already has an administrator") {
		t.Errorf("second bootstrap: %d %q", code, errOut)
	}
}

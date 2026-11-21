package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"golang.org/x/term"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/setup"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/factory"
)

// adminTimeout bounds the one-off commands that talk to the control plane.
const adminTimeout = 2 * time.Minute

// openControlPlane loads the config and opens the control plane for a
// one-off command. The memory type is refused: nothing it did would be kept.
func openControlPlane(ctx context.Context, path string, stderr io.Writer) (*config.Config, control.Store, bool) {
	cfg, err := config.Load(path)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return nil, nil, false
	}
	for _, w := range cfg.Warnings {
		fmt.Fprintf(stderr, "warning: %s\n", w)
	}
	if cfg.Storage.Control == nil {
		fmt.Fprintf(stderr, "%s: %v; add a storage.control block (see docs/service.md#configuration)\n", path, factory.ErrNoControlPlane)
		return nil, nil, false
	}
	if cfg.Storage.Control.Type == config.StorageMemory {
		fmt.Fprintf(stderr, "%s: storage.control.type is %q, which keeps nothing after this command exits; use mongodb\n", path, config.StorageMemory)
		return nil, nil, false
	}
	store, err := factory.OpenControl(ctx, cfg, factory.Options{})
	if err != nil {
		fmt.Fprintf(stderr, "control plane storage: %v\n", err)
		return nil, nil, false
	}
	return cfg, store, true
}

func closeStore(store control.Store, stderr io.Writer) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := store.Close(ctx); err != nil {
		fmt.Fprintf(stderr, "closing the control plane: %v\n", err)
	}
}

// readPasswordFromTerminal prompts twice without echo. Tests replace it.
var readPasswordFromTerminal = func(stderr io.Writer) (string, error) {
	fd := int(os.Stdin.Fd())
	if !term.IsTerminal(fd) {
		return "", errors.New("no terminal to read the password from; use -password-file")
	}
	read := func(prompt string) (string, error) {
		fmt.Fprint(stderr, prompt)
		b, err := term.ReadPassword(fd)
		fmt.Fprintln(stderr)
		return string(b), err
	}
	pw, err := read("Password for the administrator: ")
	if err != nil {
		return "", err
	}
	again, err := read("Repeat the password: ")
	if err != nil {
		return "", err
	}
	if pw != again {
		return "", errors.New("the passwords do not match")
	}
	return pw, nil
}

// readPasswordFile returns the file's first line. The file must not be
// readable by other users, since it holds a password.
func readPasswordFile(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("%s is readable by other users (mode %s); chmod 600 it first", path, info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	line, _, _ := strings.Cut(string(data), "\n")
	return strings.TrimSuffix(line, "\r"), nil
}

func bootstrapAdmin(args []string, stdout, stderr io.Writer) int {
	fs, configPath := configFlag("bootstrap-admin", stderr)
	email := fs.String("email", "", "administrator's email address (required)")
	name := fs.String("name", "", "administrator's full name (required)")
	org := fs.String("org", "", "organization the administrator will own (required); an existing one with the same slug is joined")
	passwordFile := fs.String("password-file", "", "read the password from the first line of this file instead of the terminal")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *email == "" || *name == "" || *org == "" {
		fmt.Fprintln(stderr, "-email, -name and -org are required")
		fs.Usage()
		return 2
	}
	var pw string
	var err error
	if *passwordFile != "" {
		pw, err = readPasswordFile(*passwordFile)
	} else {
		pw, err = readPasswordFromTerminal(stderr)
	}
	if err != nil {
		fmt.Fprintf(stderr, "password: %v\n", err)
		return 1
	}
	in := setup.Admin{Name: *name, Email: *email, Password: pw, OrgName: *org}
	// Check the input before connecting, so typos fail fast.
	if err := setup.ValidateAdmin(in); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}

	ctx, cancel := context.WithTimeout(context.Background(), adminTimeout)
	defer cancel()
	_, store, ok := openControlPlane(ctx, *configPath, stderr)
	if !ok {
		return 1
	}
	defer closeStore(store, stderr)
	res, err := setup.BootstrapAdmin(ctx, store, in, time.Now())
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	how := "created organization"
	if res.JoinedExisting {
		how = "owner of the existing organization"
	}
	fmt.Fprintf(stdout, "Created administrator %s <%s>, %s %q (%s).\nThe installation is initialized; public sign-up stays off until you turn it on.\n",
		res.User.Name, res.User.Email, how, res.Org.Name, res.Org.Slug)
	return 0
}

func importConfigKeys(args []string, stdout, stderr io.Writer) int {
	fs, configPath := configFlag("import-config-keys", stderr)
	org := fs.String("org", "", "organization to import into (required); created if it does not exist")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *org == "" {
		fmt.Fprintln(stderr, "-org is required")
		fs.Usage()
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), adminTimeout)
	defer cancel()
	cfg, store, ok := openControlPlane(ctx, *configPath, stderr)
	if !ok {
		return 1
	}
	defer closeStore(store, stderr)
	report, err := setup.ImportConfigKeys(ctx, store, *org, cfg.APIKeys, time.Now())
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	imported := 0
	for _, r := range report {
		fmt.Fprintf(stdout, "  %-30s project %-20s %s\n", r.ConfigID, r.Project, r.Outcome)
		if r.Outcome == setup.Imported {
			imported++
		}
	}
	fmt.Fprintf(stdout, "%d of %d key(s) imported into %q as legacy keys (service %q, environment %q).\n",
		imported, len(report), *org, setup.LegacyService, setup.LegacyEnvironment)
	fmt.Fprintln(stdout, "Services keep using the same keys. Rotate them to per-service keys from the dashboard when it is available.")
	return 0
}

func migrate(args []string, stdout, stderr io.Writer) int {
	fs, configPath := configFlag("migrate", stderr)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), adminTimeout)
	defer cancel()
	_, store, ok := openControlPlane(ctx, *configPath, stderr)
	if !ok {
		return 1
	}
	defer closeStore(store, stderr)
	m, ok := store.(interface{ Migrated() (from, to int) })
	if !ok {
		fmt.Fprintln(stdout, "This control plane store has no schema to migrate.")
		return 0
	}
	from, to := m.Migrated()
	if from == to {
		fmt.Fprintf(stdout, "Control plane schema is up to date (version %d).\n", to)
	} else {
		fmt.Fprintf(stdout, "Migrated the control plane schema from version %d to %d.\n", from, to)
	}
	return 0
}

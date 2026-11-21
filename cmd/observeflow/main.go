// Command observeflow runs the observeflow service, which receives log and error
// events from applications and stores them in MongoDB.
//
//	observeflow serve -config /etc/observeflow/config.json
//	observeflow check-config -config /etc/observeflow/config.json
//	observeflow keygen -project booking
//	observeflow bootstrap-admin -config ... -email ... -name ... -org ...
//	observeflow import-config-keys -config ... -org ...
//	observeflow migrate -config ...
//	observeflow version
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/app"
	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/storage/factory"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `Usage:
  observeflow serve -config <file> [-no-migrate]  start the service
  observeflow check-config -config <file>         validate a configuration file
  observeflow keygen -project <name>              create an API key for a project
  observeflow bootstrap-admin -config <file> -email <email> -name <name> -org <organization> [-password-file <file>]
                                                  create the first administrator
  observeflow import-config-keys -config <file> -org <organization>
                                                  copy the config file's api_keys into the control plane
  observeflow migrate -config <file>              apply control plane schema migrations
  observeflow version                             print the version

bootstrap-admin, import-config-keys and migrate need storage.control in the config.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch cmd, rest := args[0], args[1:]; cmd {
	case "serve":
		return serve(rest, stdout, stderr)
	case "check-config":
		return checkConfig(rest, stdout, stderr)
	case "keygen":
		return keygen(rest, stdout, stderr)
	case "bootstrap-admin":
		return bootstrapAdmin(rest, stdout, stderr)
	case "import-config-keys":
		return importConfigKeys(rest, stdout, stderr)
	case "migrate":
		return migrate(rest, stdout, stderr)
	case "version":
		fmt.Fprintln(stdout, version)
		return 0
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n%s", cmd, usage)
		return 2
	}
}

func configFlag(name string, stderr io.Writer) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", "config.json", "path to the JSON configuration file")
	return fs, path
}

func serve(args []string, stdout, stderr io.Writer) int {
	fs, configPath := configFlag("serve", stderr)
	noMigrate := fs.Bool("no-migrate", false, "do not change the control plane schema; fail if `observeflow migrate` is needed")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	logger := slog.New(slog.NewJSONHandler(stdout, &slog.HandlerOptions{Level: cfg.LogLevel()})).
		With("app", "observeflow", "version", version)
	warnIfReadableByOthers(logger, *configPath)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	a, err := app.New(ctx, cfg, logger, app.Options{NoMigrate: *noMigrate, Version: version})
	if err != nil {
		logger.Error("startup failed", "error", err)
		return 1
	}
	if err := a.Serve(ctx); err != nil {
		logger.Error("service stopped with an error", "error", err)
		return 1
	}
	return 0
}

// warnIfReadableByOthers flags a config file every user on the machine can
// read, since it may contain the MongoDB password. Group access is fine: the
// recommended setup is 0640 owned by root and the service's group.
func warnIfReadableByOthers(logger *slog.Logger, path string) {
	info, err := os.Stat(path)
	if err != nil {
		return
	}
	if perm := info.Mode().Perm(); perm&0o007 != 0 {
		logger.Warn("config file is readable by all users and may contain the MongoDB password",
			"path", path, "mode", perm.String(), "fix", "chmod o-rwx "+path)
	}
}

func checkConfig(args []string, stdout, stderr io.Writer) int {
	fs, configPath := configFlag("check-config", stderr)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	transport := "TLS"
	if cfg.Server.Insecure {
		transport = "plaintext (development only)"
	}
	fmt.Fprintf(stdout, "%s is valid: environment %s, listening on %s with %s, %d API key(s)\n",
		*configPath, cfg.Environment, cfg.Server.ListenAddress, transport, len(cfg.APIKeys))
	fmt.Fprintf(stdout, "storage: %s\n", factory.Describe(cfg))
	for _, w := range cfg.Warnings {
		fmt.Fprintf(stdout, "warning: %s\n", w)
	}
	return 0
}

func keygen(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("keygen", flag.ContinueOnError)
	fs.SetOutput(stderr)
	project := fs.String("project", "", "project the key belongs to (required)")
	id := fs.String("id", "", "name for the key in the config file (default <project>-<date>)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if !event.ValidName(*project) {
		fmt.Fprintln(stderr, errors.New("-project is required: 1 to 100 letters, digits, '.', '_' or '-'"))
		return 2
	}
	if *id == "" {
		*id = *project + "-" + time.Now().UTC().Format("20060102")
	}

	apiKey, hash := auth.Generate()
	entry, err := json.MarshalIndent(config.APIKey{ID: *id, Project: *project, SHA256: hash}, "    ", "  ")
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, `API key for project %q. It is shown only once; give it to the services that report for this project:

    %s

Add this entry to "api_keys" in the service's config file and restart the service:

    %s
`, *project, apiKey, entry)
	return 0
}

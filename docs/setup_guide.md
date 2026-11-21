# Setup guide: run the observeflow service and report from your Go service

This guide walks through two jobs:

1. [Install and run the observeflow service](#part-1-install-and-run-the-observeflow-service) on a server, using `go install`.
2. [Report errors and events from your Go service](#part-2-report-from-your-go-service) with the Go SDK, `observeflow-go`.

Do part 1 first, or get the service's URL and an API key for your project from whoever runs it. The reference guides, [service.md](service.md) and [the SDK guide](https://github.com/ObserveFlow/observeflow-go#readme), cover every setting and edge case.

## Before you start

You need Go 1.27 or newer; check with `go version`.

The repository, `github.com/ObserveFlow/observeflow-server`, is public. `go install`, `go get` and `git clone` need no credentials or extra Go settings.

## Part 1: Install and run the observeflow service

### What the server needs

- **Go 1.27 or newer**, but only to build the binary, which has no runtime dependencies.
- **MongoDB**: a replica set in production. See [service.md › MongoDB](service.md#mongodb) for the database users to create.
- **A TLS certificate and key** for the hostname clients will use, such as `observeflow.internal`.
- **systemd**, to run the binary as a service.
- **An open port** (8443 by default) that the reporting services can reach.

To try the service before setting up MongoDB and TLS, see [Trying it without MongoDB or TLS](#trying-it-without-mongodb-or-tls).

### Step 1: Install the binary

**From a release tag.** One command, with nothing to clone:

```sh
VERSION=v0.1.0
CGO_ENABLED=0 go install -trimpath -ldflags "-s -w -X main.version=$VERSION" \
  github.com/ObserveFlow/observeflow-server/cmd/observeflow@$VERSION
```

> [!IMPORTANT]
> This works only for tagged releases. To install an untagged commit, install from a clone.

**From a clone.** This works for any branch, tag or commit:

```sh
git clone https://github.com/ObserveFlow/observeflow-server.git
cd observeflow-server
git checkout main   # or a tag
CGO_ENABLED=0 go install -trimpath -ldflags "-s -w -X main.version=$(git describe --tags --always)" ./cmd/observeflow
```

What the flags do:
- `CGO_ENABLED=0` builds a static binary.
- `-trimpath -s -w` keep local paths and debug data out of the binary.
- `-X main.version=...` sets what `observeflow version` prints. Without it, it prints `dev`.

`go install` puts the binary in `$GOBIN`, or in `~/go/bin` if `GOBIN` isn't set. Copy it to the path the systemd unit uses:

```sh
BIN=$(go env GOBIN); BIN=${BIN:-$(go env GOPATH)/bin}
sudo install -m 0755 "$BIN/observeflow" /usr/local/bin/observeflow
observeflow version
```

You also need two files from the repository's `deploy/` directory: the systemd unit and the example configuration. In a clone, they're in `./deploy`. After a `go install` from a release tag, they're in Go's module cache:

```sh
SRC=$(go env GOMODCACHE)/github.com/ObserveFlow/observeflow-server@$VERSION   # or the clone's directory
ls "$SRC/deploy"   # config.dev.json  config.example.json  observeflow.service
```

> [!TIP]
> If the server has no Go, run `make build` in a clone on another Linux machine and copy `bin/observeflow` over. If the server's architecture differs, set it in the same command: `GOOS=linux GOARCH=arm64 make build`.

### Step 2: Create the service user and directories

```sh
sudo useradd --system --no-create-home --shell /usr/sbin/nologin observeflow
sudo install -d -m 0750 -o root -g observeflow /etc/observeflow /etc/observeflow/tls
sudo install -m 0640 -o root -g observeflow server.crt server.key /etc/observeflow/tls/
```

`server.crt` must contain the full certificate chain.

### Step 3: Create an API key for each project

```sh
observeflow keygen -project booking
```

The command prints two things:
- **The API key.** It's shown only once. Store it in your secrets manager and give it to the services that report for this project; all of them share it. They use it in [Part 2](#part-2-report-from-your-go-service).
- **A config entry** with the key's SHA-256 hash, which goes into `api_keys` in the next step. The service never stores the key itself.

### Step 4: Write the configuration

Any field you leave out takes its default, so a production config can be this short:

```json
{
  "environment": "production",
  "server": {
    "listen_address": ":8443",
    "tls": {
      "cert_file": "/etc/observeflow/tls/server.crt",
      "key_file": "/etc/observeflow/tls/server.key"
    }
  },
  "api_keys": [
    {"id": "booking-20261112", "project": "booking", "sha256": "<sha256 from observeflow keygen>"}
  ],
  "storage": {
    "telemetry": {
      "mongodb": {
        "uri": "${OBSERVEFLOW_MONGODB_URI}"
      }
    },
    "control": {}
  }
}
```

`${OBSERVEFLOW_MONGODB_URI}` is read from the service's environment, so the password stays out of the file. The shipped systemd unit reads `/etc/observeflow/observeflow.env` if it exists: put `OBSERVEFLOW_MONGODB_URI=...` there, mode `0640`, owned by `root:observeflow`. The URI must point at a replica set, such as `mongodb://observeflow:<password>@mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0&authSource=observeflow`. `"control": {}` turns on the control plane with its defaults: same MongoDB, same database.

To set limits, rate limits, retention or redaction, start from `$SRC/deploy/config.example.json` instead, which has every field. The [configuration table](service.md#configuration) explains each one.

The file contains the MongoDB password, so install it readable only by root and the service. Then validate it as the service user, which also confirms the service can read it:

```sh
sudo install -m 0640 -o root -g observeflow config.json /etc/observeflow/config.json
sudo -u observeflow /usr/local/bin/observeflow check-config -config /etc/observeflow/config.json
# /etc/observeflow/config.json is valid: environment production, listening on :8443 with TLS, 1 API key(s)
# storage: telemetry mongodb (database observeflow, collection events), control plane mongodb (database observeflow, shared connection)
```

### Step 5: Start the service

To watch it start, run it in the foreground first. Ctrl-C stops it.

```sh
sudo -u observeflow /usr/local/bin/observeflow serve -config /etc/observeflow/config.json
```

Then run it under systemd, which starts it at boot and restarts it if it fails:

```sh
sudo cp "$SRC/deploy/observeflow.service" /etc/systemd/system/observeflow.service
sudo systemctl daemon-reload
sudo systemctl enable --now observeflow
systemctl status observeflow
journalctl -u observeflow -f   # logs, as JSON lines
```

To listen on a port below 1024, such as 443, uncomment `AmbientCapabilities` in the unit file.

### Step 5b: Create the first administrator

With `storage.control` configured, create the account that will sign in to the dashboard. You're asked for its password twice:

```sh
sudo -u observeflow /usr/local/bin/observeflow bootstrap-admin -config /etc/observeflow/config.json \
  -email you@example.com -name "Your Name" -org "Acme Corp"
```

This works once per installation. Everyone else joins by invitation, unless you turn public sign-up on. To move the config file's API keys into the control plane at the same time, see [service.md › Moving keys to the control plane](service.md#moving-keys-to-the-control-plane).

### Step 6: Check that it works

```sh
curl -s https://observeflow.internal:8443/healthz   # "ok": the process is running
curl -s https://observeflow.internal:8443/readyz    # "ok": MongoDB is reachable and events are accepted
```

Send a test event with the API key from step 3:

```sh
curl -sS https://observeflow.internal:8443/observeflow.v1.ObserveFlowService/Notify \
  -H 'Content-Type: application/json' -H "Authorization: Bearer $OBSERVEFLOW_API_KEY" \
  -d '{"source": {"service": "smoke-test"}, "events": [{"eventId": "'"$(uuidgen)"'", "timestamp": "'"$(date -u +%FT%TZ)"'", "severity": "SEVERITY_INFO", "message": "hello"}]}'
# {"acceptedCount":1}
```

The event is now in MongoDB: `db.events.find({service: "smoke-test"})`. If the certificate comes from a private certificate authority, add `--cacert <ca file>` to the `curl` commands.

### Upgrades and changes

- **Upgrading:** repeat step 1 with the new version, then run `sudo systemctl restart observeflow`. In-flight requests finish before the old process exits. The service applies control plane schema migrations as it starts. **From this version the control plane is always used, so MongoDB must be a replica set**; a v1 install on a standalone `mongod` refuses to start until it is converted (see [service.md › Local development](service.md#local-development) for the two commands). When several instances share one database, you can run `observeflow migrate` once instead and start them with `-no-migrate`.
- **Config changes, new API keys and renewed certificates:** run `check-config`, then restart. The service reads its files only at startup.
- **Rotating or revoking a key:** see [service.md › API keys](service.md#api-keys).

### Trying it without MongoDB or TLS

For a quick trial on a laptop or test machine, use this config:
- `devlog` storage writes events to the service's log instead of storing them;
- `insecure` serves plain HTTP.

The service refuses both settings when `environment` is `production`.

```json
{
  "environment": "development",
  "server": {"listen_address": "127.0.0.1:8080", "insecure": true},
  "api_keys": [{"id": "local-dev", "project": "local", "sha256": "7e9f8fd111802be56c379d597842e29b2cebd35ff2133d431a49fa556a18704e"}],
  "storage": {"type": "devlog"}
}
```

```sh
observeflow serve -config trial.json
```

This config accepts the API key `dev-key` for the project `local`. Each event the service receives appears in its log as a line containing `"msg":"event"`.

## Part 2: Report from your Go service

From the operator of the observeflow service, you need its URL (such as `https://observeflow.internal:8443`) and your project's API key.

### Step 1: Add the SDK

Add the module to your service:

```sh
go get github.com/ObserveFlow/observeflow-go@latest
```

SDK releases are tagged `vX.Y.Z` in the [observeflow-go](https://github.com/ObserveFlow/observeflow-go) repository. To pin one, use `@vX.Y.Z`. Until the first release is tagged, `@latest` takes the newest commit on `main`.

### Step 2: Call Configure first in main

```go
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	observeflow "github.com/ObserveFlow/observeflow-go"
)

var version = "dev" // set at build time with -ldflags "-X main.version=..."

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	observeflow.Configure(observeflow.Configuration{
		Service:         "booking-api",
		AppVersion:      version,
		ProjectPackages: []string{"main*", "github.com/acme/booking-api/**"}, // your packages, highlighted in stack traces
		MainContext:     ctx,                                                // on SIGTERM, send the events still queued
	})

	// ... the rest of your program
}
```

Set the API key, URL and environment in each deployment's environment. Then the same binary runs everywhere, and the key stays out of your code:

```sh
OBSERVEFLOW_API_KEY=<your project's key>
OBSERVEFLOW_ENDPOINT=https://observeflow.internal:8443
OBSERVEFLOW_ENVIRONMENT=production   # or staging, development, ...
```

Every `Configuration` field has a matching `OBSERVEFLOW_*` variable. A value set in code takes precedence. For the full list, see [the SDK guide › Configuration](https://github.com/ObserveFlow/observeflow-go#configuration).

**Why `Configure` must come first.** On Linux and macOS, `Configure` starts crash reporting by running your program a second time as a monitor process, so `ps` shows two processes. That second copy runs `main` until it reaches `Configure`, so any code before it runs twice. Only side-effect-free lines, like creating the signal context above, belong before it.

### Step 3: Report errors and events

```go
if err := chargeCard(ctx, booking); err != nil {
	observeflow.Error(err, observeflow.Fields{"booking_id": booking.ID, "amount": booking.Amount})
	return err
}

observeflow.Info("booking created", observeflow.Fields{"booking_id": booking.ID})
observeflow.Warn("payment provider slow", observeflow.Fields{"took": elapsed})
```

| Call | Severity | Stack trace |
|---|---|---|
| `observeflow.Error(err, ...)` | error | yes |
| `observeflow.Notify(err, ...)` | warning | yes |
| `observeflow.Warn(msg, ...)` | warning | no |
| `observeflow.Info(msg, ...)` | info | no |

You can pass these optional arguments in any order:
- **`observeflow.Fields{...}`:** attributes you can search for later.
- **`observeflow.SeverityError`, `SeverityWarning` or `SeverityInfo`:** overrides the severity.
- **`observeflow.ErrorClass{Name: "PaymentError"}`:** overrides the error type. By default, it's the error's Go type, such as `*fs.PathError`.

**Sensitive data.** Before an event is sent, the SDK replaces the value of any field whose key contains `password`, `passwd`, `secret`, `token`, `authorization`, `cookie`, `api_key`, `apikey` or `credential` (ignoring case) with `[FILTERED]`. Messages and error texts aren't filtered, so keep secrets and personal data out of them.

**Wrapped errors.** For an error wrapped with `fmt.Errorf("...: %w", err)`, every error in the chain is sent as a cause.

**Shared fields.** To add the same fields to every event from one part of your code, create a notifier:

```go
billing := observeflow.New(observeflow.Fields{"component": "billing"})
billing.Error(err)
```

**Calls don't block.** Events are queued and sent in the background. A call returns an error only when nothing will be sent: the error is nil, the SDK isn't configured, or it's shutting down.

### Step 4: Catch panics

| Where the panic happens | What to do |
|---|---|
| Anywhere, crashing the program | Nothing. The crash monitor reports it as an unhandled error. Your program's output and exit code don't change. |
| In an HTTP handler | Wrap your handler: `http.ListenAndServe(addr, observeflow.Handler(mux))`. net/http recovers panics in handlers itself, so the program doesn't crash and the monitor never sees them. |
| In a goroutine or job that should keep running | Put `defer observeflow.Recover()` at its top. The panic is reported as a handled warning and stopped. |
| Somewhere you want reported, and still crashing | Put `defer observeflow.AutoNotify()` at its top. |

`Recover` and `AutoNotify` only work when deferred directly, as shown.

If your router recovers panics itself, for example gin's `Recovery` middleware, `observeflow.Handler` never sees them. In that case, call `observeflow.Error` from the router's recovery hook.

### Step 5: Send queued events on shutdown

Events still in the queue when the program exits are lost. With `MainContext` set as in step 2, cancelling the context (by SIGTERM or Ctrl-C) stops new events and sends the queued ones in the background. Give that a moment before `main` returns, for example by finishing your server's graceful shutdown first.

Short-lived programs, such as command-line tools and cron jobs, should set `OBSERVEFLOW_SYNCHRONOUS=1` or `Synchronous: true`. Each call then sends its event before it returns.

### Step 6: Check that it works

Run a local service as in [Trying it without MongoDB or TLS](#trying-it-without-mongodb-or-tls), then start your service against it:

```sh
OBSERVEFLOW_API_KEY=dev-key OBSERVEFLOW_ENDPOINT=http://127.0.0.1:8080 OBSERVEFLOW_ENVIRONMENT=development go run .
```

Each event appears in the observeflow service's log.

In production:
- **Counts:** `observeflow.Stats()` returns how many events were sent, failed, dropped and rejected. Export these counts to your metrics to catch lost events.
- **SDK problems** are logged through the standard `log` package, with the prefix `observeflow:`.

### If the service uses a private certificate authority

If the observeflow service's certificate comes from an internal certificate authority (CA), sending fails with `x509: certificate signed by unknown authority`. There are two fixes:

- **Trust the CA on each machine.** On Debian or Ubuntu, copy the CA certificate to `/usr/local/share/ca-certificates/` and run `sudo update-ca-certificates`. No code change is needed.
- **Trust the CA in code.** gRPC needs HTTP/2, so enable it on the transport:

  ```go
  caPEM, err := os.ReadFile("/etc/ssl/internal-ca.crt")
  if err != nil {
  	log.Fatal(err)
  }
  roots, err := x509.SystemCertPool()
  if err != nil {
  	roots = x509.NewCertPool()
  }
  roots.AppendCertsFromPEM(caPEM)
  protocols := new(http.Protocols)
  protocols.SetHTTP2(true)

  observeflow.Configure(observeflow.Configuration{
  	Transport: &http.Transport{
  		Proxy:           http.ProxyFromEnvironment,
  		TLSClientConfig: &tls.Config{RootCAs: roots},
  		Protocols:       protocols,
  	},
  	// ... the other fields from step 2
  })
  ```

## Troubleshooting

| What you see | Cause |
|---|---|
| `observeflow: not configured, events will not be sent: missing APIKey` | `OBSERVEFLOW_API_KEY` isn't set in your service's environment. |
| `observeflow: failed to send event ...: unauthenticated: invalid API key` | The key's hash isn't in the service's `api_keys`, or the service wasn't restarted after the key was added. |
| `observeflow: failed to send event ...: unavailable: ... certificate signed by unknown authority` | The certificate comes from a private CA. See [the section above](#if-the-service-uses-a-private-certificate-authority). |
| `observeflow: failed to send event ...: unavailable: ... connection refused`, or a timeout | `OBSERVEFLOW_ENDPOINT` is wrong, or a firewall blocks the service's port. |
| No events arrive, and nothing is logged | `EnabledEnvironments` (`OBSERVEFLOW_ENABLED_ENVIRONMENTS`) doesn't include this environment. |
| The observeflow service doesn't start | Run `journalctl -u observeflow -e`, then see [service.md › Troubleshooting](service.md#troubleshooting). |

## For maintainers: releasing

ObserveFlow is split across three Go repositories. Each one requires tagged versions of the ones it depends on, so release them in this order:

| Repository | Module | Depends on |
|---|---|---|
| [observeflow-proto](https://github.com/ObserveFlow/observeflow-proto) | `github.com/ObserveFlow/observeflow-proto` | — |
| [observeflow-go](https://github.com/ObserveFlow/observeflow-go) | `github.com/ObserveFlow/observeflow-go` | proto |
| [observeflow-server](https://github.com/ObserveFlow/observeflow-server) | `github.com/ObserveFlow/observeflow-server` | proto, and the SDK in tests |

None of the `go.mod` files has a `replace` directive, so `go install …@version` works for every tagged server release.

1. If the contract changed, tag and push `observeflow-proto`:
   ```sh
   git tag vX.Y.Z && git push origin vX.Y.Z
   ```
2. In `observeflow-go`, require that version, then tag and push the SDK:
   ```sh
   GOWORK=off go get github.com/ObserveFlow/observeflow-proto@vX.Y.Z
   GOWORK=off go mod tidy
   ```
3. In `observeflow-server`, do the same for both modules, then tag and push the service:
   ```sh
   GOWORK=off go get github.com/ObserveFlow/observeflow-proto@vX.Y.Z github.com/ObserveFlow/observeflow-go@vX.Y.Z
   GOWORK=off go mod tidy
   ```
4. On a machine without a clone, check that `go install github.com/ObserveFlow/observeflow-server/cmd/observeflow@vX.Y.Z` works.

### Developing across repositories

To change the contract, SDK and service together before tagging, clone the three repositories side by side and create a Go workspace in the parent directory. Don't commit it:

```sh
go work init ./observeflow-proto ./observeflow-go ./observeflow-server
# Point the versions the go.mod files require at the local clones:
go work edit -replace github.com/ObserveFlow/observeflow-proto@vX.Y.Z=./observeflow-proto \
             -replace github.com/ObserveFlow/observeflow-go@vX.Y.Z=./observeflow-go
```

Run step 2 or 3 above with `GOWORK=off`, as shown, so the release `go.mod` and `go.sum` don't depend on the workspace.

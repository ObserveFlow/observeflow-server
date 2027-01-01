// Package app wires the observeflow service together and runs its listeners.
//
// The telemetry port serves gRPC (Go SDK) plus /healthz and /readyz over HTTP.
// The management REST API and UI use Gin when a control plane is configured.
package app

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/grpc"

	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/grpcapi"
	"github.com/ObserveFlow/observeflow-server/internal/httpapi"
	"github.com/ObserveFlow/observeflow-server/internal/ingest"
	"github.com/ObserveFlow/observeflow-server/internal/mail"
	"github.com/ObserveFlow/observeflow-server/internal/otlp"
	"github.com/ObserveFlow/observeflow-server/internal/manage"
	"github.com/ObserveFlow/observeflow-server/internal/storage/factory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/ownerdb"
)

const (
	requestOverheadBytes  = 64 << 10
	maxHeaderBytes        = 64 << 10
	readinessTimeout      = 2 * time.Second
	closeStorageTimeout   = 10 * time.Second
	lastUsedFlushInterval = time.Minute
)

type backend = factory.Telemetry

type App struct {
	cfg          *config.Config
	logger       *slog.Logger
	stores       *factory.Stores
	keys         *auth.KeyCache
	listener     net.Listener
	server       *http.Server
	grpc         *grpc.Server
	mgmt         *http.Server
	mgmtListener net.Listener
	ready        atomic.Bool

	stopFlusher context.CancelFunc
	flusherDone chan struct{}

	// manager runs the alert evaluator when it is configured; nil without
	// a control plane.
	manager       *manage.Service
	stopEvaluator context.CancelFunc
	evaluatorDone chan struct{}
}

type Options struct {
	NoMigrate bool
	Version   string
}

func New(ctx context.Context, cfg *config.Config, logger *slog.Logger, opts Options) (*App, error) {
	for _, w := range cfg.Warnings {
		logger.Warn("deprecated configuration", "detail", w)
	}
	stores, err := factory.Open(ctx, cfg, logger, factory.Options{NoMigrate: opts.NoMigrate})
	if err != nil {
		return nil, err
	}
	a, err := build(cfg, logger, stores, opts)
	if err != nil {
		_ = stores.Close(context.Background())
		return nil, err
	}
	return a, nil
}

func build(cfg *config.Config, logger *slog.Logger, stores *factory.Stores, opts Options) (*App, error) {
	gin.SetMode(gin.ReleaseMode)

	var keyStore auth.KeyStore
	switch {
	case stores.MultiOwner && stores.Platform != nil && stores.Owners != nil:
		keyStore = &ownerdb.KeyStore{Platform: stores.Platform, Owners: stores.Owners}
		stores.Telemetry = &ownerdb.Telemetry{Owners: stores.Owners}
	case stores.Control != nil:
		keyStore = stores.Control.APIKeys()
	}
	keys := auth.NewKeyCache(keyStore, auth.KeyCacheOptions{
		TTL:        cfg.Auth.KeyCacheTTL.Std(),
		ConfigKeys: cfg.APIKeys,
		Logger:     logger,
	})

	l := cfg.Limits
	svc := ingest.NewService(stores.Telemetry, ingest.Options{
		Limits: event.Limits{
			MaxAttributes:         l.MaxAttributes,
			MaxAttributeKeyLength: l.MaxAttributeKeyLength,
			MaxCauses:             l.MaxCauses,
			MaxStackFrames:        l.MaxStackFrames,
			MaxClockSkew:          l.MaxClockSkew.Std(),
		},
		MaxEventsPerRequest: l.MaxEventsPerRequest,
		ProcessingTimeout:   l.ProcessingTimeout.Std(),
		Redactor:            event.NewRedactor(cfg.Redaction.Filters),
		RateLimiter:         auth.NewRateLimiter(cfg.RateLimit.EventsPerSecond, cfg.RateLimit.Burst),
		Logger:              logger,
	})

	a := &App{cfg: cfg, logger: logger, stores: stores, keys: keys}
	// gRPC and HTTP ingestion share one in-flight limit.
	slots := make(chan struct{}, l.MaxInFlightRequests)
	a.grpc = grpcapi.NewServer(grpcapi.Options{
		Keys:                keys,
		Logger:              logger,
		MaxRecvMsgSize:      l.MaxRequestBytes,
		MaxInFlightRequests: l.MaxInFlightRequests,
		Slots:               slots,
	})
	grpcapi.Register(a.grpc, svc)
	// Notify also takes plain HTTP POSTs with JSON or protobuf, for services
	// without a gRPC client.
	notifyHTTP := svc.HTTPHandler(ingest.HTTPOptions{Keys: keys, MaxBodyBytes: int64(l.MaxRequestBytes), Slots: slots, Logger: logger})

	// Traces and metrics arrive in OpenTelemetry's protocol, over gRPC on
	// this server and over HTTP at /v1/traces and /v1/metrics.
	receiver := otlp.NewReceiver(stores.Telemetry, otlp.Options{
		MaxItemsPerRequest:    l.MaxOTLPItemsPerRequest,
		MaxAttributes:         l.MaxAttributes,
		MaxAttributeKeyLength: l.MaxAttributeKeyLength,
		MaxClockSkew:          l.MaxClockSkew.Std(),
		ProcessingTimeout:     l.ProcessingTimeout.Std(),
		Redactor:              event.NewRedactor(cfg.Redaction.Filters),
		RateLimiter:           auth.NewRateLimiter(cfg.RateLimit.OTLPItemsPerSecond, cfg.RateLimit.OTLPBurst),
		Logger:                logger,
	})
	grpcapi.RegisterOTLP(a.grpc, receiver, receiver.Metrics())
	// Decompressed OTLP bodies may be larger than what arrived.
	otlpHTTP := receiver.HTTPHandler(keys, int64(l.MaxRequestBytes)*8)

	telemetryHTTP := http.NewServeMux()
	telemetryHTTP.HandleFunc("GET /healthz", a.handleHealth)
	telemetryHTTP.HandleFunc("GET /readyz", a.handleReady)
	telemetryHTTP.Handle(ingest.NotifyPath, notifyHTTP)
	telemetryHTTP.Handle("POST "+otlp.TracesPath, otlpHTTP)
	telemetryHTTP.Handle("POST "+otlp.MetricsPath, otlpHTTP)

	s := cfg.Server
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	var tlsConfig *tls.Config
	if s.TLS != nil {
		cert, err := tls.LoadX509KeyPair(s.TLS.CertFile, s.TLS.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load TLS certificate: %w", err)
		}
		tlsConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
		protocols.SetHTTP2(true)
	}

	newHTTPServer := func(h http.Handler, proto *http.Protocols, tls *tls.Config) *http.Server {
		return &http.Server{
			Handler:           http.MaxBytesHandler(h, int64(l.MaxRequestBytes)+requestOverheadBytes),
			Protocols:         proto,
			TLSConfig:         tls,
			ReadHeaderTimeout: s.ReadHeaderTimeout.Std(),
			ReadTimeout:       s.ReadTimeout.Std(),
			WriteTimeout:      s.WriteTimeout.Std(),
			IdleTimeout:       s.IdleTimeout.Std(),
			MaxHeaderBytes:    maxHeaderBytes,
			ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
		}
	}

	rootHandler := grpcapi.RouteHTTP(a.grpc, telemetryHTTP)
	if s.TLS == nil {
		protocols.SetUnencryptedHTTP2(true)
		h2 := &http2.Server{}
		rootHandler = h2c.NewHandler(rootHandler, h2)
	}

	if stores.Control != nil || stores.MultiOwner {
		manager := manage.New(manage.Options{
			Store: stores.Control, Telemetry: stores.Telemetry, Signals: stores.Telemetry, Events: stores.Telemetry,
			Platform: stores.Platform, Owners: stores.Owners, MultiOwner: stores.MultiOwner,
			SignupMode: cfg.SignupMode(),
			Mailer:     mail.New(cfg.Mail, logger), Logger: logger,
			Auth: cfg.Auth, Version: opts.Version, PublicURL: cfg.Management.PublicURL,
			RecordedAlerts: cfg.Alerts.Evaluate,
		})
		a.manager = manager
		api, err := httpapi.New(httpapi.Options{Service: manager, Config: cfg.Management, Secure: s.TLS != nil, Logger: logger})
		if err != nil {
			return nil, err
		}

		if cfg.Management.ListenAddress == "" {
			engine := gin.New()
			engine.Use(gin.Recovery())
			engine.GET("/healthz", gin.WrapF(a.handleHealth))
			engine.GET("/readyz", gin.WrapF(a.handleReady))
			engine.POST(ingest.NotifyPath, gin.WrapH(notifyHTTP))
			engine.OPTIONS(ingest.NotifyPath, gin.WrapH(notifyHTTP))
			engine.POST(otlp.TracesPath, gin.WrapH(otlpHTTP))
			engine.POST(otlp.MetricsPath, gin.WrapH(otlpHTTP))
			api.Register(engine)
			if dir := cfg.Management.UIDir; dir != "" {
				ui, err := httpapi.UIHandler(dir)
				if err != nil {
					return nil, err
				}
				engine.NoRoute(managementNoRoute(api, ui))
			} else {
				engine.NoRoute(func(c *gin.Context) {
					if strings.HasPrefix(c.Request.URL.Path, httpapi.Prefix) {
						api.HandleNotFound(c)
						return
					}
					c.Status(http.StatusNotFound)
				})
			}
			rootHandler = grpcapi.RouteHTTP(a.grpc, engine)
			if s.TLS == nil {
				rootHandler = h2c.NewHandler(rootHandler, &http2.Server{})
			}
		} else {
			mgmtEngine := gin.New()
			mgmtEngine.Use(gin.Recovery())
			mgmtEngine.GET("/healthz", gin.WrapF(a.handleHealth))
			mgmtEngine.GET("/readyz", gin.WrapF(a.handleReady))
			api.Register(mgmtEngine)
			if dir := cfg.Management.UIDir; dir != "" {
				ui, err := httpapi.UIHandler(dir)
				if err != nil {
					return nil, err
				}
				mgmtEngine.NoRoute(managementNoRoute(api, ui))
			} else {
				mgmtEngine.NoRoute(func(c *gin.Context) {
					if strings.HasPrefix(c.Request.URL.Path, httpapi.Prefix) {
						api.HandleNotFound(c)
						return
					}
					c.Status(http.StatusNotFound)
				})
			}
			mgmtProto := new(http.Protocols)
			mgmtProto.SetHTTP1(true)
			if tlsConfig != nil {
				mgmtProto.SetHTTP2(true)
			}
			a.mgmt = newHTTPServer(mgmtEngine, mgmtProto, tlsConfig)
			var err error
			if a.mgmtListener, err = net.Listen("tcp", cfg.Management.ListenAddress); err != nil {
				return nil, fmt.Errorf("listen on %s: %w", cfg.Management.ListenAddress, err)
			}
		}
	}

	a.server = newHTTPServer(rootHandler, protocols, tlsConfig)

	var err error
	a.listener, err = net.Listen("tcp", s.ListenAddress)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", s.ListenAddress, err)
	}
	return a, nil
}

func (a *App) Addr() net.Addr {
	return a.listener.Addr()
}

func (a *App) ManagementAddr() net.Addr {
	if a.mgmtListener != nil {
		return a.mgmtListener.Addr()
	}
	return a.listener.Addr()
}

func (a *App) servers() ([]*http.Server, []net.Listener) {
	if a.mgmt == nil {
		return []*http.Server{a.server}, []net.Listener{a.listener}
	}
	return []*http.Server{a.server, a.mgmt}, []net.Listener{a.listener, a.mgmtListener}
}

func (a *App) Serve(ctx context.Context) error {
	flushCtx, stop := context.WithCancel(context.Background())
	a.stopFlusher, a.flusherDone = stop, make(chan struct{})
	go func() {
		defer close(a.flusherDone)
		a.keys.RunFlusher(flushCtx, lastUsedFlushInterval)
	}()
	if a.manager != nil && a.cfg.Alerts.Evaluate {
		// Like the flusher, it stops after the servers, before storage closes.
		evalCtx, stopEval := context.WithCancel(context.Background())
		a.stopEvaluator, a.evaluatorDone = stopEval, make(chan struct{})
		go func() {
			defer close(a.evaluatorDone)
			a.manager.RunAlertEvaluator(evalCtx, a.cfg.Alerts.Interval.Std(), evaluatorHolder())
		}()
	}

	servers, listeners := a.servers()
	served := make(chan error, len(servers))
	for i, srv := range servers {
		go func() {
			if srv.TLSConfig != nil {
				served <- srv.ServeTLS(listeners[i], "", "")
			} else {
				served <- srv.Serve(listeners[i])
			}
		}()
	}
	a.ready.Store(true)
	a.logger.Info("observeflow service started",
		"address", a.Addr().String(),
		"management_address", a.ManagementAddr().String(),
		"tls", a.server.TLSConfig != nil,
		"environment", a.cfg.Environment,
		"storage", factory.Describe(a.cfg))

	select {
	case err := <-served:
		a.ready.Store(false)
		for _, srv := range servers {
			_ = srv.Close()
		}
		for range len(servers) - 1 {
			<-served
		}
		a.grpc.Stop()
		a.closeStores()
		return fmt.Errorf("server stopped: %w", err)
	case <-ctx.Done():
	}

	a.ready.Store(false)
	timeout := a.cfg.Server.ShutdownTimeout.Std()
	a.logger.Info("shutting down", "timeout", timeout.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var result error
	for _, srv := range servers {
		if err := srv.Shutdown(shutdownCtx); err != nil {
			result = fmt.Errorf("requests still running after %s were cut off", timeout)
			_ = srv.Close()
		}
	}
	for range servers {
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			a.logger.Warn("server returned an unexpected error during shutdown", "error", err)
		}
	}
	a.grpc.Stop()
	a.closeStores()
	if result == nil {
		a.logger.Info("observeflow service stopped")
	}
	return result
}

func (a *App) closeStores() {
	if a.stopEvaluator != nil {
		a.stopEvaluator()
		<-a.evaluatorDone
	}
	if a.stopFlusher != nil {
		a.stopFlusher()
		<-a.flusherDone
	}
	ctx, cancel := context.WithTimeout(context.Background(), closeStorageTimeout)
	defer cancel()
	if err := a.stores.Close(ctx); err != nil {
		a.logger.Warn("closing storage failed", "error", err)
	}
}

func managementNoRoute(api *httpapi.Server, ui http.Handler) gin.HandlerFunc {
	return func(c *gin.Context) {
		if strings.HasPrefix(c.Request.URL.Path, httpapi.Prefix) {
			api.HandleNotFound(c)
			return
		}
		gin.WrapH(ui)(c)
	}
}

func (a *App) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = io.WriteString(w, "ok\n")
}

func (a *App) handleReady(w http.ResponseWriter, r *http.Request) {
	if !a.ready.Load() {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
	defer cancel()
	if err := a.stores.Ready(ctx); err != nil {
		a.logger.Warn("readiness check failed", "error", err)
		http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = io.WriteString(w, "ok\n")
}

// evaluatorHolder names this instance for the alert evaluator lease.
func evaluatorHolder() string {
	host, _ := os.Hostname()
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return host + "/" + hex.EncodeToString(b)
}

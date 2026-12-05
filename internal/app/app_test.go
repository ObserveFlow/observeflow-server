package app

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	observeflowv1 "github.com/ObserveFlow/observeflow-proto/observeflow/v1"
	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/processor/memory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/factory"
)

// testBackend is an in-memory backend whose behaviour tests can control.
type testBackend struct {
	*memory.Store
	// onProcess, when set before the app starts, runs at the start of every
	// Process call.
	onProcess func(ctx context.Context)
	readyErr  atomic.Pointer[error]
	closed    atomic.Bool
}

func newTestBackend() *testBackend { return &testBackend{Store: memory.New()} }

func (b *testBackend) Process(ctx context.Context, events []event.Event) error {
	if b.onProcess != nil {
		b.onProcess(ctx)
	}
	return b.Store.Process(ctx, events)
}

func (b *testBackend) Ready(context.Context) error {
	if err := b.readyErr.Load(); err != nil {
		return *err
	}
	return nil
}

func (b *testBackend) Close(context.Context) error {
	b.closed.Store(true)
	return nil
}

func testConfig(t *testing.T) (*config.Config, string) {
	t.Helper()
	cfg := config.Default()
	cfg.Environment = "test"
	cfg.Server.ListenAddress = "127.0.0.1:0"
	cfg.Server.Insecure = true
	cfg.Server.ShutdownTimeout = config.Duration(5 * time.Second)
	cfg.Storage.Telemetry.Type = config.StorageDevLog
	apiKey, hash := auth.Generate()
	cfg.APIKeys = []config.APIKey{{ID: "test", Project: "booking", SHA256: hash}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("test config: %v", err)
	}
	return &cfg, apiKey
}

func testLogger(t *testing.T) *slog.Logger {
	return slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelDebug}))
}

type running struct {
	app      *App
	baseURL  string
	shutdown func() error
}

func start(t *testing.T, cfg *config.Config, b backend) *running {
	t.Helper()
	a, err := build(cfg, testLogger(t), &factory.Stores{Telemetry: b}, Options{})
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	return serve(t, a)
}

func serve(t *testing.T, a *App) *running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Serve(ctx) }()
	scheme := "http"
	if a.cfg.Server.TLS != nil {
		scheme = "https"
	}
	r := &running{
		app:     a,
		baseURL: scheme + "://" + a.Addr().String(),
		shutdown: sync.OnceValue(func() error {
			cancel()
			return <-done
		}),
	}
	t.Cleanup(func() { _ = r.shutdown() })
	return r
}

func grpcClient(t *testing.T, baseURL string, tlsCfg *tls.Config) observeflowv1.ObserveFlowServiceClient {
	t.Helper()
	host := strings.TrimPrefix(strings.TrimPrefix(baseURL, "https://"), "http://")
	var opts []grpc.DialOption
	if tlsCfg != nil {
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	} else {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	conn, err := grpc.NewClient(host, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return observeflowv1.NewObserveFlowServiceClient(conn)
}

func withKey(ctx context.Context, apiKey string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+apiKey)
}

func notifyRequest() *observeflowv1.NotifyRequest {
	return &observeflowv1.NotifyRequest{
		Source: &observeflowv1.Source{Service: "booking-api", Environment: "production", SdkName: "observeflow-go"},
		Events: []*observeflowv1.Event{{
			EventId:   uuid.NewV7().String(),
			Timestamp: timestamppb.Now(),
			Severity:  observeflowv1.Severity_SEVERITY_ERROR,
			Message:   "payment failed",
			ErrorType: "*errors.errorString",
		}},
	}
}

func notifyGRPC(t *testing.T, r *running, apiKey string, req *observeflowv1.NotifyRequest) (*observeflowv1.NotifyResponse, error) {
	t.Helper()
	return grpcClient(t, r.baseURL, nil).Notify(withKey(t.Context(), apiKey), req)
}

func TestGRPCIngest(t *testing.T) {
	cfg, apiKey := testConfig(t)
	b := newTestBackend()
	r := start(t, cfg, b)

	good := &observeflowv1.Event{
		EventId:   uuid.NewV7().String(),
		Timestamp: timestamppb.Now(),
		Severity:  observeflowv1.Severity_SEVERITY_WARNING,
		Message:   "invoice retry scheduled",
		Attributes: map[string]*observeflowv1.AttributeValue{
			"invoice_id":  {Kind: &observeflowv1.AttributeValue_StringValue{StringValue: "inv_123"}},
			"attempt":     {Kind: &observeflowv1.AttributeValue_IntValue{IntValue: 2}},
			"api_token":   {Kind: &observeflowv1.AttributeValue_StringValue{StringValue: "secret-value"}},
		},
	}
	bad := &observeflowv1.Event{
		EventId:   "not-a-uuid",
		Timestamp: timestamppb.Now(),
		Severity:  observeflowv1.Severity_SEVERITY_INFO,
		Message:   "x",
	}
	req := &observeflowv1.NotifyRequest{
		Source: &observeflowv1.Source{Service: "billing-worker", Environment: "staging", AppVersion: "2.0.1"},
		Events: []*observeflowv1.Event{good, bad},
	}
	res, err := notifyGRPC(t, r, apiKey, req)
	if err != nil {
		t.Fatalf("Notify: %v", err)
	}
	if res.GetAcceptedCount() != 1 || len(res.GetRejections()) != 1 {
		t.Fatalf("response = %+v", res)
	}
	stored := b.All()
	if len(stored) != 1 || stored[0].Source.Service != "billing-worker" {
		t.Fatalf("stored = %+v", stored)
	}
}

func TestGRPCClient(t *testing.T) {
	cfg, apiKey := testConfig(t)
	b := newTestBackend()
	var sawPeer atomic.Bool
	b.onProcess = func(ctx context.Context) {
		if _, ok := peer.FromContext(ctx); ok {
			sawPeer.Store(true)
		}
	}
	r := start(t, cfg, b)
	client := grpcClient(t, r.baseURL, nil)

	res, err := client.Notify(withKey(t.Context(), apiKey), notifyRequest())
	if err != nil {
		t.Fatalf("Notify: %v", err)
	}
	if res.GetAcceptedCount() != 1 || b.CountProject("booking") != 1 {
		t.Errorf("accepted %d, stored %d", res.GetAcceptedCount(), b.CountProject("booking"))
	}
	if !sawPeer.Load() {
		t.Error("server did not see a gRPC peer")
	}

	_, err = client.Notify(withKey(t.Context(), "wrong"), notifyRequest())
	if status.Code(err) != codes.Unauthenticated {
		t.Errorf("wrong key: code = %v", status.Code(err))
	}

	big := notifyRequest()
	big.Events[0].Message = strings.Repeat("x", cfg.Limits.MaxRequestBytes+1)
	_, err = client.Notify(withKey(t.Context(), apiKey), big)
	if status.Code(err) != codes.ResourceExhausted {
		t.Errorf("oversized request: code = %v", status.Code(err))
	}
}

func TestTLS(t *testing.T) {
	cfg, apiKey := testConfig(t)
	certFile, keyFile, pool := writeTestCert(t)
	cfg.Server.Insecure = false
	cfg.Server.TLS = &config.TLS{CertFile: certFile, KeyFile: keyFile}
	b := newTestBackend()
	r := start(t, cfg, b)

	tlsCfg := &tls.Config{RootCAs: pool}
	if _, err := grpcClient(t, r.baseURL, tlsCfg).Notify(withKey(t.Context(), apiKey), notifyRequest()); err != nil {
		t.Fatalf("gRPC over TLS: %v", err)
	}

	plain, err := http.Get("http://" + r.app.Addr().String() + "/healthz")
	if err == nil {
		plain.Body.Close()
		if plain.StatusCode == http.StatusOK {
			t.Error("plaintext request to the TLS port succeeded")
		}
	}
	if b.CountProject("booking") != 1 {
		t.Errorf("stored %d events, want 1", b.CountProject("booking"))
	}
}

func TestBuildFailsWithMissingCertificate(t *testing.T) {
	cfg, _ := testConfig(t)
	cfg.Server.Insecure = false
	cfg.Server.TLS = &config.TLS{CertFile: "missing.crt", KeyFile: "missing.key"}
	if _, err := build(cfg, testLogger(t), &factory.Stores{Telemetry: newTestBackend()}, Options{}); err == nil {
		t.Fatal("build succeeded without a certificate")
	}
}

func TestInFlightLimit(t *testing.T) {
	cfg, apiKey := testConfig(t)
	cfg.Limits.MaxInFlightRequests = 1
	b := newTestBackend()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	b.onProcess = func(ctx context.Context) {
		if calls.Add(1) == 1 {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	r := start(t, cfg, b)
	client := grpcClient(t, r.baseURL, nil)

	first := make(chan error, 1)
	go func() {
		_, err := client.Notify(withKey(context.Background(), apiKey), notifyRequest())
		first <- err
	}()
	<-entered

	_, err := client.Notify(withKey(t.Context(), apiKey), notifyRequest())
	if status.Code(err) != codes.Unavailable {
		t.Errorf("second call: code = %v, want Unavailable", status.Code(err))
	}
	close(release)
	if err := <-first; err != nil {
		t.Errorf("first call: %v", err)
	}
	if _, err := client.Notify(withKey(t.Context(), apiKey), notifyRequest()); err != nil {
		t.Errorf("call after the slot was freed: %v", err)
	}
}

func TestHealthAndReadiness(t *testing.T) {
	cfg, _ := testConfig(t)
	b := newTestBackend()
	r := start(t, cfg, b)

	get := func(path string) int {
		res, err := http.Get(r.baseURL + path)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res.StatusCode
	}
	if got := get("/healthz"); got != http.StatusOK {
		t.Errorf("/healthz = %d", got)
	}
	if got := get("/readyz"); got != http.StatusOK {
		t.Errorf("/readyz = %d", got)
	}
	storageDown := errors.New("storage down")
	b.readyErr.Store(&storageDown)
	if got := get("/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz with storage down = %d, want 503", got)
	}
	if got := get("/healthz"); got != http.StatusOK {
		t.Errorf("/healthz with storage down = %d, want 200", got)
	}
	if got := get("/nothing-here"); got != http.StatusNotFound {
		t.Errorf("unknown path = %d, want 404", got)
	}
}

func TestPanicIsRecovered(t *testing.T) {
	cfg, apiKey := testConfig(t)
	b := newTestBackend()
	var calls atomic.Int32
	b.onProcess = func(context.Context) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
	}
	r := start(t, cfg, b)
	client := grpcClient(t, r.baseURL, nil)

	if _, err := client.Notify(withKey(t.Context(), apiKey), notifyRequest()); status.Code(err) != codes.Internal {
		t.Errorf("panicking call: code = %v, want Internal", status.Code(err))
	}
	if _, err := client.Notify(withKey(t.Context(), apiKey), notifyRequest()); err != nil {
		t.Errorf("call after the panic: %v", err)
	}
}

func TestGracefulShutdown(t *testing.T) {
	cfg, apiKey := testConfig(t)
	b := newTestBackend()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	b.onProcess = func(context.Context) {
		entered <- struct{}{}
		<-release
	}
	r := start(t, cfg, b)
	client := grpcClient(t, r.baseURL, nil)

	inFlight := make(chan error, 1)
	go func() {
		_, err := client.Notify(withKey(context.Background(), apiKey), notifyRequest())
		inFlight <- err
	}()
	<-entered

	stopped := make(chan error, 1)
	go func() { stopped <- r.shutdown() }()
	waitFor(t, "readiness to turn off", func() bool { return !r.app.ready.Load() })
	waitFor(t, "new connections to be refused", func() bool {
		c := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
		res, err := c.Get(r.baseURL + "/healthz")
		if err == nil {
			res.Body.Close()
		}
		return err != nil
	})

	close(release)
	if err := <-inFlight; err != nil {
		t.Errorf("in-flight call failed during shutdown: %v", err)
	}
	if err := <-stopped; err != nil {
		t.Errorf("Serve returned %v, want nil after a graceful shutdown", err)
	}
	if b.CountProject("booking") != 1 {
		t.Error("the in-flight event was not stored")
	}
	if !b.closed.Load() {
		t.Error("storage was not closed")
	}
}

func TestShutdownTimeout(t *testing.T) {
	cfg, apiKey := testConfig(t)
	cfg.Server.ShutdownTimeout = config.Duration(200 * time.Millisecond)
	b := newTestBackend()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)
	b.onProcess = func(ctx context.Context) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
	r := start(t, cfg, b)
	go func() {
		_, _ = grpcClient(t, r.baseURL, nil).Notify(withKey(context.Background(), apiKey), notifyRequest())
	}()
	<-entered

	begin := time.Now()
	if err := r.shutdown(); err == nil {
		t.Error("Serve returned nil although a request was cut off")
	}
	if elapsed := time.Since(begin); elapsed > 3*time.Second {
		t.Errorf("shutdown took %v, want about the 200ms timeout", elapsed)
	}
	if !b.closed.Load() {
		t.Error("storage was not closed")
	}
}

// TestServeWithMongoDB runs the whole service against a real MongoDB.
func TestServeWithMongoDB(t *testing.T) {
	uri := os.Getenv("OBSERVEFLOW_TEST_MONGO_URI")
	if uri == "" {
		t.Skip("OBSERVEFLOW_TEST_MONGO_URI is not set")
	}
	cfg, apiKey := testConfig(t)
	cfg.Storage.Telemetry.Type = config.StorageMongoDB
	cfg.Storage.Telemetry.MongoDB.URI = uri
	cfg.Storage.Telemetry.MongoDB.Database = "observeflow_test_" + uuid.NewV4().String()[:8]
	ctl := config.DefaultControlStorage()
	ctl.MongoDB.URI = uri
	ctl.MongoDB.Database = cfg.Storage.Telemetry.MongoDB.Database
	cfg.Storage.Control = &ctl

	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	db := client.Database(cfg.Storage.Telemetry.MongoDB.Database)
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
		_ = client.Disconnect(context.Background())
	})

	a, err := New(t.Context(), cfg, testLogger(t), Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r := serve(t, a)

	req := notifyRequest()
	req.Events[0].Message = "stored"
	res, err := notifyGRPC(t, r, apiKey, req)
	if err != nil || res.GetAcceptedCount() != 1 {
		t.Fatalf("Notify: %v %+v", err, res)
	}
	readyRes, err := http.Get(r.baseURL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	readyRes.Body.Close()
	if readyRes.StatusCode != http.StatusOK {
		t.Errorf("/readyz = %d", readyRes.StatusCode)
	}

	n, err := db.Collection("events").CountDocuments(t.Context(), bson.D{{Key: "project", Value: "booking"}, {Key: "message", Value: "stored"}})
	if err != nil || n != 1 {
		t.Errorf("documents = %d, %v; want 1", n, err)
	}
	if err := r.shutdown(); err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// writeTestCert writes a self-signed certificate for 127.0.0.1 and returns
// its files and a pool that trusts it.
func writeTestCert(t *testing.T) (certFile, keyFile string, pool *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "observeflow-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile = filepath.Join(dir, "server.crt")
	keyFile = filepath.Join(dir, "server.key")
	writePEM(t, certFile, "CERTIFICATE", der)
	writePEM(t, keyFile, "PRIVATE KEY", keyDER)

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool = x509.NewCertPool()
	pool.AddCert(cert)
	return certFile, keyFile, pool
}

func writePEM(t *testing.T, path, blockType string, der []byte) {
	t.Helper()
	data := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

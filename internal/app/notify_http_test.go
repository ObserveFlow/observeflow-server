package app

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	observeflowv1 "github.com/ObserveFlow/observeflow-proto/observeflow/v1"
	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	controlmemory "github.com/ObserveFlow/observeflow-server/internal/storage/control/memory"
	"github.com/ObserveFlow/observeflow-server/internal/storage/factory"
)

const notifyPath = "/observeflow.v1.ObserveFlowService/Notify"

func postNotify(t *testing.T, url string, headers map[string]string, body []byte) (int, http.Header, []byte) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url+notifyPath, bytes.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	return res.StatusCode, res.Header, data
}

func jsonHeaders(key string) map[string]string {
	h := map[string]string{"Content-Type": "application/json"}
	if key != "" {
		h["Authorization"] = "Bearer " + key
	}
	return h
}

// docExample is the request from docs/api.md, with fresh IDs and times.
func docExample() string {
	return `{
    "source": {"service": "billing-worker", "environment": "production", "appVersion": "2.0.1", "hostname": "worker-3",
      "sdkName": "billing-python-client", "sdkVersion": "0.1.0"},
    "events": [{
      "eventId": "` + uuid.NewV7().String() + `",
      "timestamp": "` + time.Now().UTC().Format(time.RFC3339Nano) + `",
      "severity": "SEVERITY_ERROR",
      "unhandled": false,
      "message": "invoice could not be sent: connection refused",
      "errorType": "ConnectionRefusedError",
      "stack": [{"function": "send_invoice", "file": "billing/send.py", "line": 42, "inProject": true}],
      "causes": [{"errorType": "OSError", "message": "[Errno 111] Connection refused"}],
      "attributes": {
        "invoice_id": {"stringValue": "inv_123"}, "attempt": {"intValue": "2"},
        "amount": {"doubleValue": 19.99}, "retry_scheduled": {"boolValue": true}
      },
      "traceId": "4bf92f3577b34da6a3ce929d0e0e4736"
    }]
  }`
}

func TestNotifyOverHTTPWithJSON(t *testing.T) {
	cfg, configKey := testConfig(t)
	b := newTestBackend()
	r := start(t, cfg, b)

	code, h, body := postNotify(t, r.baseURL, jsonHeaders(configKey), []byte(docExample()))
	if code != 200 || string(body) != `{"acceptedCount":1}` || h.Get("Content-Type") != "application/json" {
		t.Fatalf("documented example = %d %s %v", code, body, h)
	}
	ev := b.All()[0]
	if ev.Source.Service != "billing-worker" || ev.ErrorType != "ConnectionRefusedError" || len(ev.Stack) != 1 || !ev.Stack[0].InProject ||
		len(ev.Causes) != 1 || len(ev.Attributes) != 4 || ev.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || ev.Fingerprint == "" {
		t.Errorf("stored event = %+v", ev)
	}
	for _, a := range ev.Attributes {
		if a.Key == "attempt" && a.Value != int64(2) {
			t.Errorf("attempt = %#v, want int64 2", a.Value)
		}
	}

	// Some events rejected: 200 with the rejections listed.
	id := uuid.NewV7().String()
	partial := `{"source":{"service":"billing-worker"},"events":[
		{"eventId":"` + id + `","timestamp":"` + time.Now().UTC().Format(time.RFC3339) + `","severity":"SEVERITY_INFO","message":"ok"},
		{"eventId":"` + id + `","timestamp":"` + time.Now().UTC().Format(time.RFC3339) + `","severity":"SEVERITY_INFO","message":"dup"}]}`
	code, _, body = postNotify(t, r.baseURL, jsonHeaders(configKey), []byte(partial))
	var res struct {
		AcceptedCount int `json:"acceptedCount"`
		Rejections    []struct {
			Index  int    `json:"index"`
			Reason string `json:"reason"`
		} `json:"rejections"`
	}
	if err := json.Unmarshal(body, &res); err != nil || code != 200 || res.AcceptedCount != 1 || len(res.Rejections) != 1 ||
		res.Rejections[0].Index != 1 || res.Rejections[0].Reason != "REJECTION_REASON_DUPLICATE_EVENT_ID" {
		t.Errorf("partial = %d %s", code, body)
	}

	// Fields from a newer contract are ignored.
	newer := strings.Replace(docExample(), `"source": {`, `"futureField": {"x": 1}, "source": {`, 1)
	if code, _, body := postNotify(t, r.baseURL, jsonHeaders(configKey), []byte(newer)); code != 200 {
		t.Errorf("unknown fields = %d %s", code, body)
	}

	// gzip.
	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	_, _ = zw.Write([]byte(docExample()))
	_ = zw.Close()
	hdr := jsonHeaders(configKey)
	hdr["Content-Encoding"] = "gzip"
	if code, _, body := postNotify(t, r.baseURL, hdr, zipped.Bytes()); code != 200 {
		t.Errorf("gzip = %d %s", code, body)
	}

	// Failures answer with a status and {"code","message"}.
	big := `{"source":{"service":"s"},"events":[{"message":"` + strings.Repeat("x", cfg.Limits.MaxRequestBytes) + `"}]}`
	for _, c := range []struct {
		name    string
		headers map[string]string
		body    string
		status  int
		code    string
	}{
		{"no key", jsonHeaders(""), docExample(), 401, "unauthenticated"},
		{"unknown key", jsonHeaders("nope"), docExample(), 401, "unauthenticated"},
		{"malformed JSON", jsonHeaders(configKey), `{"events": [`, 400, "invalid_argument"},
		{"no events", jsonHeaders(configKey), `{"source":{"service":"billing-worker"}}`, 400, "invalid_argument"},
		{"legacy key without service", jsonHeaders(configKey), `{"events":[{"message":"x"}]}`, 400, "invalid_argument"},
		{"too large", jsonHeaders(configKey), big, 429, "resource_exhausted"},
		{"form body", map[string]string{"Content-Type": "application/x-www-form-urlencoded", "Authorization": "Bearer " + configKey}, "a=b", 415, "invalid_argument"},
	} {
		code, _, body := postNotify(t, r.baseURL, c.headers, []byte(c.body))
		var e struct{ Code, Message string }
		if err := json.Unmarshal(body, &e); err != nil || code != c.status || e.Code != c.code || e.Message == "" {
			t.Errorf("%s: %d %.200s, want %d %s", c.name, code, body, c.status, c.code)
		}
	}

	res2, err := http.Get(r.baseURL + notifyPath)
	if err != nil {
		t.Fatal(err)
	}
	res2.Body.Close()
	if res2.StatusCode != 405 {
		t.Errorf("GET = %d, want 405", res2.StatusCode)
	}
}

func TestNotifyOverHTTPWithProtobuf(t *testing.T) {
	cfg, configKey := testConfig(t)
	b := newTestBackend()
	r := start(t, cfg, b)
	pb, _ := proto.Marshal(notifyRequest())
	code, h, body := postNotify(t, r.baseURL, map[string]string{"Content-Type": "application/proto", "Authorization": "Bearer " + configKey}, pb)
	var res observeflowv1.NotifyResponse
	if code != 200 || h.Get("Content-Type") != "application/proto" || proto.Unmarshal(body, &res) != nil || res.GetAcceptedCount() != 1 {
		t.Fatalf("protobuf = %d %v %+v", code, h, &res)
	}
	if len(b.All()) != 1 {
		t.Errorf("stored %d events", len(b.All()))
	}
}

func TestNotifyOverHTTPFromBrowsers(t *testing.T) {
	cfg, _ := testConfig(t)
	store := controlmemory.New()
	secretKey, key := controlKey(t, store)
	publicKey, hash := auth.Generate()
	pk := control.APIKey{ID: control.NewID(), OrgID: key.OrgID, ProjectID: key.ProjectID, ServiceID: key.ServiceID, EnvironmentID: key.EnvironmentID,
		Hash: hash, Kind: control.KeyPublic, AllowedOrigins: []string{"https://shop.example.com"}}
	if err := store.APIKeys().Create(t.Context(), pk); err != nil {
		t.Fatal(err)
	}
	b := newTestBackend()
	a, err := build(cfg, testLogger(t), &factory.Stores{Telemetry: b, Control: store}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := serve(t, a)
	body := func() []byte {
		return []byte(`{"events":[{"eventId":"` + uuid.NewV7().String() + `","timestamp":"` + time.Now().UTC().Format(time.RFC3339) + `","severity":"SEVERITY_ERROR","message":"boom"}]}`)
	}

	// Preflight.
	req, _ := http.NewRequest(http.MethodOptions, r.baseURL+notifyPath, nil)
	req.Header.Set("Origin", "https://shop.example.com")
	req.Header.Set("Access-Control-Request-Method", "POST")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 204 || res.Header.Get("Access-Control-Allow-Origin") != "https://shop.example.com" ||
		!strings.Contains(res.Header.Get("Access-Control-Allow-Headers"), "Authorization") {
		t.Errorf("preflight = %d %v", res.StatusCode, res.Header)
	}

	h := jsonHeaders(publicKey)
	h["Origin"] = "https://shop.example.com"
	code, hdr, out := postNotify(t, r.baseURL, h, body())
	if code != 200 || hdr.Get("Access-Control-Allow-Origin") != "https://shop.example.com" {
		t.Errorf("public key from an allowed origin = %d %s %v", code, out, hdr)
	}
	h["Origin"] = "https://evil.example.com"
	if code, _, out := postNotify(t, r.baseURL, h, body()); code != 403 || !strings.Contains(string(out), "permission_denied") {
		t.Errorf("public key from another origin = %d %s", code, out)
	}
	// A secret key decides service and environment, so source can be left out.
	if code, _, out := postNotify(t, r.baseURL, jsonHeaders(secretKey), body()); code != 200 {
		t.Errorf("secret key = %d %s", code, out)
	}
	if got := b.All(); len(got) != 2 || got[1].Source.Service != "booking-api" || got[1].ServiceID != key.ServiceID {
		t.Errorf("stored = %+v", got)
	}
}

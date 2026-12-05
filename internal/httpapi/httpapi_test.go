package httpapi

import (
	"bytes"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/manage"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control/memory"
)

var update = flag.Bool("update", false, "rewrite docs/openapi.json")

// testServer runs the API over the memory store, mail not delivered.
func testServer(t *testing.T, mc config.Management) (*httptest.Server, *Server) {
	t.Helper()
	svc := manage.New(manage.Options{Store: memory.New(),
		Auth: config.Auth{SessionIdleTimeout: config.Duration(time.Hour), SessionAbsoluteTimeout: config.Duration(24 * time.Hour)}})
	api, err := New(Options{Service: svc, Config: mc})
	if err != nil {
		t.Fatal(err)
	}
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	api.Register(engine)
	engine.NoRoute(func(c *gin.Context) {
		if strings.HasPrefix(c.Request.URL.Path, Prefix) {
			api.HandleNotFound(c)
			return
		}
		c.Status(http.StatusNotFound)
	})
	ts := httptest.NewServer(engine)
	t.Cleanup(ts.Close)
	return ts, api
}

type client struct {
	t    *testing.T
	base string
	http *http.Client
}

func newClient(t *testing.T, ts *httptest.Server) *client {
	jar, _ := cookiejar.New(nil)
	return &client{t: t, base: ts.URL, http: &http.Client{Jar: jar}}
}

// do sends a same-origin JSON request and decodes the response into out.
func (c *client) do(method, path string, body any, out any, headers ...string) (int, http.Header, ErrorBody) {
	c.t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, c.base+Prefix+path, r)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Origin", c.base)
	for i := 0; i+1 < len(headers); i += 2 {
		if headers[i+1] == "" {
			req.Header.Del(headers[i])
		} else {
			req.Header.Set(headers[i], headers[i+1])
		}
	}
	res, err := c.http.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	var eb ErrorBody
	if res.StatusCode >= 400 {
		_ = json.Unmarshal(data, &eb)
	} else if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			c.t.Fatalf("%s %s: decoding %s: %v", method, path, data, err)
		}
	}
	return res.StatusCode, res.Header, eb
}

func (c *client) must(method, path string, body, out any, want int) {
	c.t.Helper()
	if code, _, eb := c.do(method, path, body, out); code != want {
		c.t.Fatalf("%s %s = %d %+v, want %d", method, path, code, eb, want)
	}
}

func setupAdmin(t *testing.T, c *client) Session {
	var s Session
	c.must("POST", "/setup", setupRequest{Name: "Riley", Email: "riley@example.com", Password: "correct-horse-9", OrganizationName: "Initech"}, &s, 201)
	return s
}

func TestSessionCookie(t *testing.T) {
	ts, _ := testServer(t, config.Management{})
	c := newClient(t, ts)
	if code, _, _ := c.do("GET", "/auth/me", nil, nil); code != 401 {
		t.Fatalf("/auth/me signed out = %d", code)
	}
	req, _ := http.NewRequest("POST", ts.URL+Prefix+"/setup", strings.NewReader(`{"name":"Riley","email":"riley@example.com","password":"correct-horse-9","organization_name":"Initech"}`))
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	cookie := res.Header.Get("Set-Cookie")
	for _, want := range []string{"of_session=", "HttpOnly", "SameSite=Lax", "Path=/"} {
		if !strings.Contains(cookie, want) {
			t.Errorf("Set-Cookie %q lacks %s", cookie, want)
		}
	}
	if strings.Contains(cookie, "Max-Age") || strings.Contains(cookie, "Expires") {
		t.Errorf("Set-Cookie %q should be a browser-session cookie", cookie)
	}

	var me Session
	c.must("POST", "/auth/login", loginRequest{Email: "riley@example.com", Password: "correct-horse-9"}, &me, 200)
	c.must("GET", "/auth/me", nil, &me, 200)
	if me.User.Email != "riley@example.com" || len(me.Memberships) != 1 || me.Memberships[0].Role != "owner" {
		t.Errorf("/auth/me = %+v", me)
	}
	// Ingestion keys are refused outright.
	if code, _, eb := c.do("GET", "/auth/me", nil, nil, "Authorization", "Bearer of_live_x"); code != 401 || !strings.Contains(eb.Error.Message, "telemetry") {
		t.Errorf("bearer key on the management API = %d %+v", code, eb)
	}
	c.must("POST", "/auth/logout", nil, nil, 204)
	if code, _, _ := c.do("GET", "/auth/me", nil, nil); code != 401 {
		t.Errorf("/auth/me after logout = %d", code)
	}
}

func TestSecureCookieName(t *testing.T) {
	api, err := New(Options{Service: manage.New(manage.Options{Store: memory.New()}), Secure: true})
	if err != nil || api.cookie != "__Host-of_session" {
		t.Errorf("cookie over TLS = %q, %v", api.cookie, err)
	}
}

func TestCSRF(t *testing.T) {
	ts, _ := testServer(t, config.Management{AllowedOrigins: []string{"https://dash.example.com"}})
	c := newClient(t, ts)
	setupAdmin(t, c)
	body := nameRequest{Name: "Acme"}
	tests := []struct {
		name    string
		headers []string
		want    int
	}{
		{"same origin", nil, 201},
		{"allowed origin", []string{"Origin", "https://dash.example.com"}, 201},
		{"foreign origin", []string{"Origin", "https://evil.example.com"}, 403},
		{"cross-site fetch without origin", []string{"Origin", "", "Sec-Fetch-Site", "cross-site"}, 403},
		{"form content type", []string{"Content-Type", "application/x-www-form-urlencoded"}, 400},
		{"no origin (non-browser client)", []string{"Origin", ""}, 201},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, h, eb := c.do("POST", "/orgs", body, nil, tt.headers...)
			if code != tt.want {
				t.Errorf("status = %d %+v, want %d", code, eb, tt.want)
			}
			if tt.name == "allowed origin" && (h.Get("Access-Control-Allow-Origin") != "https://dash.example.com" || h.Get("Access-Control-Allow-Credentials") != "true") {
				t.Errorf("CORS headers = %v", h)
			}
			if tt.name == "same origin" && h.Get("Access-Control-Allow-Origin") != "" {
				t.Error("CORS headers sent to a same-origin request")
			}
		})
	}
	// Preflight: allowed origins only.
	for origin, want := range map[string]int{"https://dash.example.com": 204, "https://evil.example.com": 403} {
		req, _ := http.NewRequest("OPTIONS", ts.URL+Prefix+"/orgs", nil)
		req.Header.Set("Origin", origin)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != want {
			t.Errorf("preflight from %s = %d, want %d", origin, res.StatusCode, want)
		}
	}
}

func TestErrorsAndValidation(t *testing.T) {
	ts, _ := testServer(t, config.Management{})
	c := newClient(t, ts)
	code, h, eb := c.do("POST", "/setup", map[string]any{"name": "R", "email": "bad", "password": "x", "organization_name": "!"}, nil)
	if code != 400 || eb.Error.Code != "validation_failed" || eb.Error.Fields["email"] == "" || eb.Error.Fields["organization_name"] == "" {
		t.Errorf("bad setup = %d %+v", code, eb)
	}
	if h.Get("X-Request-ID") == "" || h.Get("Cache-Control") != "no-store" {
		t.Errorf("headers = %v", h)
	}
	if code, _, eb := c.do("POST", "/setup", map[string]any{"name": "R", "emial": "x"}, nil); code != 400 || eb.Error.Code != "invalid_request" {
		t.Errorf("unknown field = %d %+v", code, eb)
	}
	if code, _, eb := c.do("GET", "/no/such/thing", nil, nil); code != 404 || eb.Error.Code != "not_found" {
		t.Errorf("unknown path = %d %+v", code, eb)
	}
	setupAdmin(t, c)
	if code, _, eb := c.do("POST", "/setup", setupRequest{Name: "Xavier", Email: "x@example.com", Password: "correct-horse-9", OrganizationName: "Other Org"}, nil); code != 409 || eb.Error.Code != "already_initialized" {
		t.Errorf("second setup = %d %+v", code, eb)
	}
}

func TestLoginRateLimit(t *testing.T) {
	ts, _ := testServer(t, config.Management{})
	c := newClient(t, ts)
	setupAdmin(t, c)
	var last int
	var h http.Header
	for range 8 {
		last, h, _ = c.do("POST", "/auth/login", loginRequest{Email: "riley@example.com", Password: "wrong-password"}, nil)
		if last == 429 {
			break
		}
	}
	if last != 429 || h.Get("Retry-After") == "" {
		t.Errorf("repeated failed sign-ins: last status %d, Retry-After %q; want 429 with Retry-After", last, h.Get("Retry-After"))
	}
}

func TestProjectsServicesKeysOverHTTP(t *testing.T) {
	ts, _ := testServer(t, config.Management{})
	c := newClient(t, ts)
	s := setupAdmin(t, c)
	org := s.Memberships[0].Organization.ID

	var p Project
	c.must("POST", "/orgs/"+org+"/projects", projectRequest{Name: "Platform"}, &p, 201)
	var sv Service
	c.must("POST", "/orgs/"+org+"/projects/"+p.ID+"/services", serviceRequest{Name: "booking-api", Language: "go", Environments: []string{"production"}}, &sv, 201)
	if len(sv.Environments) != 1 || sv.LastSeenAt != nil {
		t.Errorf("service = %+v", sv)
	}
	var created CreatedAPIKey
	c.must("POST", "/orgs/"+org+"/projects/"+p.ID+"/services/"+sv.ID+"/api-keys", keyRequest{EnvironmentID: sv.Environments[0].ID}, &created, 201)
	if !strings.HasPrefix(created.Secret, "of_live_") || created.APIKey.Environment != "production" {
		t.Errorf("created key = %+v", created)
	}
	// Listing never shows the secret.
	var keys List[APIKey]
	_, _, _ = c.do("GET", "/orgs/"+org+"/projects/"+p.ID+"/api-keys", nil, &keys)
	raw, _ := json.Marshal(keys)
	if len(keys.Items) != 1 || strings.Contains(string(raw), created.Secret) || strings.Contains(string(raw), "hash") {
		t.Errorf("key list = %s", raw)
	}
	var rotated CreatedAPIKey
	c.must("POST", "/orgs/"+org+"/projects/"+p.ID+"/api-keys/"+created.APIKey.ID+"/rotate", nil, &rotated, 201)
	if rotated.Secret == created.Secret {
		t.Error("rotation returned the same secret")
	}

	// Without telemetry storage, queries answer with empty results.
	var logs Page[LogEntry]
	c.must("GET", "/orgs/"+org+"/projects/"+p.ID+"/logs", nil, &logs, 200)
	if len(logs.Items) != 0 || logs.Total != 0 || logs.NextCursor != nil {
		t.Errorf("logs without telemetry = %+v", logs)
	}

	// Delete needs the slug.
	if code, _, _ := c.do("DELETE", "/orgs/"+org+"/projects/"+p.ID, confirmRequest{Confirm: "nope"}, nil); code != 400 {
		t.Errorf("delete with a wrong confirmation = %d", code)
	}
	c.must("DELETE", "/orgs/"+org+"/projects/"+p.ID, confirmRequest{Confirm: p.Slug}, nil, 204)
}

func TestOutsidersSeeNothing(t *testing.T) {
	ts, _ := testServer(t, config.Management{})
	adminC := newClient(t, ts)
	s := setupAdmin(t, adminC)
	org := s.Memberships[0].Organization.ID
	// The invitation link comes back because mail is not delivered.
	var inv CreatedInvitation
	adminC.must("POST", "/orgs/"+org+"/invitations", invitationRequest{Email: "vic@example.com", Role: "viewer"}, &inv, 201)
	if inv.Link == nil || !strings.Contains(*inv.Link, "/accept-invite?token=") {
		t.Fatalf("invitation link = %v", inv.Link)
	}
	token := (*inv.Link)[strings.Index(*inv.Link, "token=")+6:]

	var info InvitationInfo
	anon := newClient(t, ts)
	anon.must("GET", "/invitations/"+token, nil, &info, 200)
	if info.Organization.Name != "Initech" || info.Role != "viewer" {
		t.Errorf("invitation info = %+v", info)
	}
	anon.must("POST", "/auth/signup", signupRequest{Name: "Vic", Email: "vic@example.com", Password: "viewer-pass-1", InvitationToken: token}, nil, 201)
	if code, _, _ := anon.do("POST", "/orgs/"+org+"/projects", projectRequest{Name: "Nope"}, nil); code != 403 {
		t.Errorf("viewer creating a project = %d, want 403", code)
	}

	// Public sign-up is refused while mail is not delivered.
	if code, _, eb := adminC.do("PATCH", "/system/settings", systemRequest{PublicSignup: true}, nil); code != 409 || eb.Error.Code != "email_required" {
		t.Errorf("public sign-up without mail = %d %+v", code, eb)
	}
	if code, _, _ := adminC.do("GET", "/orgs/01a1fd00-0000-7000-8000-000000000000/projects", nil, nil); code != 404 {
		t.Errorf("unknown organization = %d, want 404", code)
	}
}

func TestOpenAPIDocument(t *testing.T) {
	_, api := testServer(t, config.Management{})
	doc := api.OpenAPI()
	paths := doc["paths"].(map[string]map[string]any)
	n := 0
	for _, rt := range api.routes {
		op, ok := paths[Prefix+rt.path][strings.ToLower(rt.method)]
		if !ok {
			t.Errorf("%s %s missing from the OpenAPI document", rt.method, rt.path)
			continue
		}
		n++
		if rt.role != "" && op.(map[string]any)["x-min-role"] != string(rt.role) {
			t.Errorf("%s %s: x-min-role = %v, want %s", rt.method, rt.path, op.(map[string]any)["x-min-role"], rt.role)
		}
	}
	if n < 60 {
		t.Errorf("only %d operations documented", n)
	}
	schemas := doc["components"].(map[string]any)["schemas"].(map[string]any)
	for _, name := range []string{"Session", "Organization", "APIKey", "CreatedAPIKey", "ListMember", "ErrorBody", "KeyRequest"} {
		if schemas[name] == nil {
			t.Errorf("schema %s missing", name)
		}
	}
}

// TestOpenAPIDocumentIsCurrent keeps docs/openapi.json, which the dashboard
// generates its types from, in step with the code. Run with -update after
// changing routes or views.
func TestOpenAPIDocumentIsCurrent(t *testing.T) {
	_, api := testServer(t, config.Management{})
	got, err := json.MarshalIndent(api.OpenAPI(), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	path := filepath.Join("..", "..", "docs", "openapi.json")
	if *update {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("docs/openapi.json is out of date; run: go test ./internal/httpapi -run TestOpenAPIDocumentIsCurrent -update")
	}
}

func TestUIHandler(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "index.html"), []byte("<html>app</html>"), 0o644)
	_ = os.MkdirAll(filepath.Join(dir, "assets"), 0o755)
	_ = os.WriteFile(filepath.Join(dir, "assets", "app-1234.js"), []byte("js"), 0o644)
	ui, err := UIHandler(dir)
	if err != nil {
		t.Fatal(err)
	}
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	ts, api := testServer(t, config.Management{})
	_ = ts
	api.Register(engine)
	engine.NoRoute(func(c *gin.Context) {
		if strings.HasPrefix(c.Request.URL.Path, Prefix) {
			api.HandleNotFound(c)
			return
		}
		gin.WrapH(ui)(c)
	})
	srv := httptest.NewServer(engine)
	defer srv.Close()
	get := func(p string) (int, string, http.Header) {
		res, err := http.Get(srv.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(b), res.Header
	}
	if code, body, h := get("/o/x/p/y/overview"); code != 200 || body != "<html>app</html>" || h.Get("Cache-Control") != "no-cache" || h.Get("Content-Security-Policy") == "" {
		t.Errorf("client route = %d %q %v", code, body, h)
	}
	if code, body, h := get("/assets/app-1234.js"); code != 200 || body != "js" || !strings.Contains(h.Get("Cache-Control"), "immutable") {
		t.Errorf("asset = %d %q %v", code, body, h)
	}
	if code, body, _ := get(Prefix + "/nope"); code != 404 || !strings.Contains(body, "not_found") {
		t.Errorf("unknown API path served the UI: %d %q", code, body)
	}
	if _, err := UIHandler(t.TempDir()); err == nil {
		t.Error("a directory without index.html was accepted")
	}
}

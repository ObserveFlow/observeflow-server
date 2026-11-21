// Package httpapi serves the management API (/api/v1) that the dashboard
// uses. It translates HTTP into internal/manage calls and adds what only
// HTTP needs: sessions in cookies, CSRF checks, rate limits, request IDs and
// the error envelope. See docs/management_api.md.
package httpapi

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/manage"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// Prefix is where the API is mounted.
const Prefix = "/api/v1"

type Options struct {
	Service *manage.Service
	Config  config.Management
	// Secure is true when the server uses TLS; cookies are then Secure and
	// use the __Host- prefix.
	Secure bool
	Logger *slog.Logger
	// Now returns the current time; it defaults to time.Now.
	Now func() time.Time
}

type Server struct {
	svc            *manage.Service
	logger         *slog.Logger
	secure         bool
	cookie         string
	allowedOrigins []string
	trusted        []*net.IPNet
	now            func() time.Time
	routes         []route

	loginIP, loginEmail, anonIP *auth.RateLimiter
}

func New(o Options) (*Server, error) {
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	s := &Server{
		svc: o.Service, logger: o.Logger, secure: o.Secure, now: o.Now,
		cookie: "of_session",
		// Per instance: 10 sign-ins a minute per address, 5 per account, and
		// 10 a minute per address for the other anonymous endpoints.
		loginIP: auth.NewRateLimiter(10.0/60, 10), loginEmail: auth.NewRateLimiter(5.0/60, 5), anonIP: auth.NewRateLimiter(10.0/60, 10),
	}
	if o.Secure {
		s.cookie = "__Host-of_session"
	}
	if o.Config.PublicURL != "" {
		u, err := url.Parse(o.Config.PublicURL)
		if err != nil {
			return nil, err
		}
		s.allowedOrigins = append(s.allowedOrigins, u.Scheme+"://"+u.Host)
	}
	for _, origin := range o.Config.AllowedOrigins {
		s.allowedOrigins = append(s.allowedOrigins, strings.TrimRight(origin, "/"))
	}
	for _, p := range o.Config.TrustedProxies {
		if !strings.Contains(p, "/") {
			if ip := net.ParseIP(p); ip.To4() != nil {
				p += "/32"
			} else {
				p += "/128"
			}
		}
		_, n, err := net.ParseCIDR(p)
		if err != nil {
			return nil, fmt.Errorf("management.trusted_proxies: %w", err)
		}
		s.trusted = append(s.trusted, n)
	}
	s.routes = s.table()
	return s, nil
}

// Mount registers every route on mux.
func (s *Server) Mount(mux *http.ServeMux) {
	for _, rt := range s.routes {
		mux.Handle(rt.method+" "+Prefix+rt.path, s.wrap(rt))
	}
	// Preflight requests from allowed cross-origin dashboards, and a JSON 404
	// for unknown API paths instead of the UI's index page.
	mux.HandleFunc("OPTIONS "+Prefix+"/", s.preflight)
	mux.HandleFunc(Prefix+"/", func(w http.ResponseWriter, r *http.Request) {
		s.writeError(w, r, &manage.Error{Kind: manage.KindNotFound, Code: "not_found", Message: "no such API endpoint"})
	})
}

type authLevel int

const (
	public authLevel = iota
	session
)

// route is one endpoint. Role documents the least role needed (enforced by
// internal/manage); it feeds the OpenAPI document.
type route struct {
	method, path string
	auth         authLevel
	role         control.Role
	limit        string // "", "login" or "anon"
	summary      string
	req          any // request body type, for the OpenAPI document
	resp         any // response type; nil means 204
	status       int // success status, default 200
	handle       func(c *call) (any, error)
}

// call is one request in flight.
type call struct {
	s     *Server
	w     http.ResponseWriter
	r     *http.Request
	req   manage.Request
	actor manage.Actor
}

func (c *call) param(name string) string { return c.r.PathValue(name) }

// decode reads a JSON body into v, rejecting unknown fields. An empty body
// leaves v as it is, for endpoints whose body is optional.
func (c *call) decode(v any) error {
	body, err := io.ReadAll(c.r.Body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return badRequest("the request body is too large")
		}
		return badRequest("could not read the request body")
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return badRequest("invalid JSON: " + err.Error())
	}
	if dec.More() {
		return badRequest("invalid JSON: unexpected data after the object")
	}
	return nil
}

func badRequest(msg string) error {
	return &manage.Error{Kind: manage.KindInvalid, Code: "invalid_request", Message: msg}
}

func (c *call) setSession(token string) {
	http.SetCookie(c.w, &http.Cookie{Name: c.s.cookie, Value: token, Path: "/", HttpOnly: true, Secure: c.s.secure, SameSite: http.SameSiteLaxMode})
}

func (c *call) clearSession() {
	http.SetCookie(c.w, &http.Cookie{Name: c.s.cookie, Value: "", Path: "/", HttpOnly: true, Secure: c.s.secure, SameSite: http.SameSiteLaxMode, MaxAge: -1})
}

// limitEmail applies the per-account sign-in limit.
func (c *call) limitEmail(email string) error {
	if !c.s.loginEmail.Allow("email:"+control.NormalizeEmail(email), 1) {
		return rateLimited(12 * time.Second)
	}
	return nil
}

type rateLimitError struct{ retry time.Duration }

func (e *rateLimitError) Error() string { return "rate limited" }

func rateLimited(retry time.Duration) error { return &rateLimitError{retry: retry} }

func (s *Server) wrap(rt route) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := r.Header.Get("X-Request-ID")
		if len(reqID) == 0 || len(reqID) > 64 {
			b := make([]byte, 8)
			_, _ = rand.Read(b)
			reqID = hex.EncodeToString(b)
		}
		w.Header().Set("X-Request-ID", reqID)
		w.Header().Set("Cache-Control", "no-store")
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		c := &call{s: s, w: sw, r: r, req: manage.Request{IP: s.clientIP(r), UserAgent: r.UserAgent(), BaseURL: s.baseURL(r)}}
		err := s.serve(c, rt)
		if err != nil {
			s.writeError(sw, r, err)
		}
		attrs := []any{"method", r.Method, "route", rt.path, "status", sw.status, "duration", time.Since(start).String(), "request_id", reqID, "ip", c.req.IP}
		if c.actor.User.ID != "" {
			attrs = append(attrs, "user_id", c.actor.User.ID)
		}
		switch {
		case sw.status == http.StatusNotImplemented:
			// Endpoints whose backing store is not built yet: expected, not a fault.
			s.logger.Debug("api request not implemented", attrs...)
		case sw.status >= 500:
			s.logger.Error("api request failed", append(attrs, "error", err)...)
		default:
			s.logger.Debug("api request", attrs...)
		}
	})
}

func (s *Server) serve(c *call, rt route) error {
	r := c.r
	s.cors(c.w, r)
	if strings.HasPrefix(strings.ToLower(r.Header.Get("Authorization")), "bearer ") {
		return &manage.Error{Kind: manage.KindUnauthenticated, Code: "unauthenticated", Message: "API keys only work for sending telemetry; sign in to use the management API"}
	}
	if err := s.checkCSRF(r); err != nil {
		return err
	}
	switch rt.limit {
	case "login":
		if !s.loginIP.Allow("ip:"+c.req.IP, 1) {
			return rateLimited(6 * time.Second)
		}
	case "anon":
		if !s.anonIP.Allow("ip:"+c.req.IP, 1) {
			return rateLimited(6 * time.Second)
		}
	}
	if rt.auth == session {
		ck, err := r.Cookie(s.cookie)
		if err != nil {
			return &manage.Error{Kind: manage.KindUnauthenticated, Code: "unauthenticated", Message: "sign in to continue"}
		}
		a, err := s.svc.ResolveSession(r.Context(), ck.Value, c.req)
		if err != nil {
			c.clearSession()
			return err
		}
		c.actor = a
	}
	body, err := rt.handle(c)
	if err != nil {
		return err
	}
	status := rt.status
	if status == 0 {
		status = http.StatusOK
	}
	if body == nil {
		c.w.WriteHeader(http.StatusNoContent)
		return nil
	}
	writeJSON(c.w, status, body)
	return nil
}

// checkCSRF guards unsafe methods. SameSite=Lax already keeps the cookie
// off cross-site POSTs; on top of that, a browser's Origin must be ours or
// allowed, and bodies must be JSON, which plain cross-site forms cannot send.
func (s *Server) checkCSRF(r *http.Request) error {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return nil
	}
	if r.Header.Get("Sec-Fetch-Site") == "cross-site" && r.Header.Get("Origin") == "" {
		return forbiddenOrigin
	}
	if origin := r.Header.Get("Origin"); origin != "" && !s.originAllowed(r, origin) {
		return forbiddenOrigin
	}
	if r.ContentLength > 0 || len(r.TransferEncoding) > 0 {
		mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || mt != "application/json" {
			return &manage.Error{Kind: manage.KindInvalid, Code: "invalid_request", Message: "send the request body as application/json"}
		}
	}
	return nil
}

var forbiddenOrigin = &manage.Error{Kind: manage.KindForbidden, Code: "forbidden", Message: "requests from this origin are not allowed"}

func (s *Server) originAllowed(r *http.Request, origin string) bool {
	if origin == s.scheme(r)+"://"+r.Host {
		return true
	}
	return slices.Contains(s.allowedOrigins, origin)
}

// cors answers allowed cross-origin dashboards; same-origin needs nothing.
func (s *Server) cors(w http.ResponseWriter, r *http.Request) {
	origin := r.Header.Get("Origin")
	if origin == "" || !slices.Contains(s.allowedOrigins, origin) {
		return
	}
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", origin)
	h.Set("Access-Control-Allow-Credentials", "true")
	h.Set("Access-Control-Expose-Headers", "X-Request-ID, Retry-After")
	h.Add("Vary", "Origin")
}

func (s *Server) preflight(w http.ResponseWriter, r *http.Request) {
	origin := r.Header.Get("Origin")
	if origin == "" || !slices.Contains(s.allowedOrigins, origin) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	s.cors(w, r)
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Request-ID")
	w.Header().Set("Access-Control-Max-Age", "600")
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) fromTrusted(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(host)
	return ip != nil && s.isTrusted(ip)
}

func (s *Server) isTrusted(ip net.IP) bool {
	for _, n := range s.trusted {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// clientIP is the peer address, or, behind trusted proxies, the rightmost
// address in X-Forwarded-For that is not one of them.
func (s *Server) clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if !s.fromTrusted(r) {
		return host
	}
	hops := strings.Split(r.Header.Get("X-Forwarded-For"), ",")
	for i := len(hops) - 1; i >= 0; i-- {
		ip := net.ParseIP(strings.TrimSpace(hops[i]))
		if ip == nil {
			break
		}
		if !s.isTrusted(ip) {
			return ip.String()
		}
	}
	return host
}

func (s *Server) scheme(r *http.Request) string {
	if s.fromTrusted(r) {
		if p := r.Header.Get("X-Forwarded-Proto"); p == "https" || p == "http" {
			return p
		}
	}
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

func (s *Server) baseURL(r *http.Request) string {
	return s.scheme(r) + "://" + r.Host
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

var kindStatus = map[manage.Kind]int{
	manage.KindInvalid:         http.StatusBadRequest,
	manage.KindUnauthenticated: http.StatusUnauthorized,
	manage.KindForbidden:       http.StatusForbidden,
	manage.KindNotFound:        http.StatusNotFound,
	manage.KindConflict:        http.StatusConflict,
	manage.KindRateLimited:     http.StatusTooManyRequests,
	manage.KindUnavailable:     http.StatusServiceUnavailable,
	manage.KindNotImplemented:  http.StatusNotImplemented,
}

func (s *Server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var me *manage.Error
	var rl *rateLimitError
	switch {
	case errors.As(err, &rl):
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(rl.retry.Seconds()))))
		writeJSON(w, http.StatusTooManyRequests, ErrorBody{Error: ErrorDetail{Code: "rate_limited", Message: "too many attempts; try again shortly"}})
	case errors.As(err, &me):
		status := kindStatus[me.Kind]
		if status == 0 {
			status = http.StatusInternalServerError
		}
		writeJSON(w, status, ErrorBody{Error: ErrorDetail{Code: me.Code, Message: me.Message, Fields: me.Fields}})
	case errors.Is(err, r.Context().Err()) && r.Context().Err() != nil:
		// The client went away; nothing useful to write.
		w.WriteHeader(499)
	default:
		writeJSON(w, http.StatusInternalServerError, ErrorBody{Error: ErrorDetail{Code: "internal", Message: "something went wrong; the request ID in the X-Request-ID header identifies it in the server log"}})
	}
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

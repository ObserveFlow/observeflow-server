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

	"github.com/gin-gonic/gin"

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
	s.mount(nil) // collect the route table for OpenAPI before any engine exists
	return s, nil
}

// Register attaches every route to the Gin engine using nested groups.
func (s *Server) Register(engine *gin.Engine) {
	engine.Use(s.prefixMiddleware)
	s.mount(engine.Group(Prefix))
}

// routeGroup mounts handlers on a Gin group and records them for OpenAPI.
// Paths use OpenAPI braces ({org}); they are converted to Gin :params on bind.
type routeGroup struct {
	s    *Server
	g    *gin.RouterGroup // nil when only collecting the route table
	path string           // full path relative to Prefix, e.g. "/orgs/{org}"
}

func (s *Server) rootGroup(g *gin.RouterGroup) *routeGroup {
	s.routes = make([]route, 0, len(s.routes))
	return &routeGroup{s: s, g: g}
}

func (rg *routeGroup) Group(rel string) *routeGroup {
	var ng *gin.RouterGroup
	if rg.g != nil {
		ng = rg.g.Group(ginPath(rel))
	}
	return &routeGroup{s: rg.s, g: ng, path: joinRoutePath(rg.path, rel)}
}

func (rg *routeGroup) GET(rel string, meta route, h func(*call) (any, error)) {
	rg.bind(http.MethodGet, rel, meta, h)
}
func (rg *routeGroup) POST(rel string, meta route, h func(*call) (any, error)) {
	rg.bind(http.MethodPost, rel, meta, h)
}
func (rg *routeGroup) PUT(rel string, meta route, h func(*call) (any, error)) {
	rg.bind(http.MethodPut, rel, meta, h)
}
func (rg *routeGroup) PATCH(rel string, meta route, h func(*call) (any, error)) {
	rg.bind(http.MethodPatch, rel, meta, h)
}
func (rg *routeGroup) DELETE(rel string, meta route, h func(*call) (any, error)) {
	rg.bind(http.MethodDelete, rel, meta, h)
}

func (rg *routeGroup) bind(method, rel string, meta route, h func(*call) (any, error)) {
	rt := meta
	rt.method = method
	rt.path = joinRoutePath(rg.path, rel)
	rt.handle = h
	rg.s.routes = append(rg.s.routes, rt)
	if rg.g == nil {
		return
	}
	handler := rg.s.ginWrap(rt)
	path := ginPath(rel)
	switch method {
	case http.MethodGet:
		rg.g.GET(path, handler)
	case http.MethodPost:
		rg.g.POST(path, handler)
	case http.MethodPut:
		rg.g.PUT(path, handler)
	case http.MethodPatch:
		rg.g.PATCH(path, handler)
	case http.MethodDelete:
		rg.g.DELETE(path, handler)
	}
}

func joinRoutePath(base, rel string) string {
	switch {
	case rel == "" || rel == "/":
		return base
	case !strings.HasPrefix(rel, "/"):
		rel = "/" + rel
	}
	return base + rel
}

// HandleNotFound writes the management API's JSON 404 envelope.
func (s *Server) HandleNotFound(c *gin.Context) {
	s.writeGinError(c, &manage.Error{Kind: manage.KindNotFound, Code: "not_found", Message: "no such API endpoint"})
}

func (s *Server) prefixMiddleware(c *gin.Context) {
	if !strings.HasPrefix(c.Request.URL.Path, Prefix) {
		c.Next()
		return
	}
	if c.Request.Method == http.MethodOptions {
		s.ginPreflight(c)
		c.Abort()
		return
	}
	c.Next()
}

func ginPath(path string) string {
	var b strings.Builder
	for i := 0; i < len(path); i++ {
		if path[i] == '{' {
			j := strings.IndexByte(path[i:], '}')
			if j < 0 {
				b.WriteString(path[i:])
				break
			}
			b.WriteByte(':')
			b.WriteString(path[i+1 : i+j])
			i += j
			continue
		}
		b.WriteByte(path[i])
	}
	return b.String()
}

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
	gin   *gin.Context
	req   manage.Request
	actor manage.Actor
}

func (c *call) param(name string) string { return c.gin.Param(name) }

// decode reads a JSON body into v, rejecting unknown fields. An empty body
// leaves v as it is, for endpoints whose body is optional.
func (c *call) decode(v any) error {
	body, err := io.ReadAll(c.gin.Request.Body)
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
	c.gin.SetSameSite(http.SameSiteLaxMode)
	c.gin.SetCookie(c.s.cookie, token, 0, "/", "", c.s.secure, true)
}

func (c *call) clearSession() {
	c.gin.SetCookie(c.s.cookie, "", -1, "/", "", c.s.secure, true)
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

func (s *Server) ginWrap(rt route) gin.HandlerFunc {
	return func(gc *gin.Context) {
		start := time.Now()
		r := gc.Request
		reqID := r.Header.Get("X-Request-ID")
		if len(reqID) == 0 || len(reqID) > 64 {
			b := make([]byte, 8)
			_, _ = rand.Read(b)
			reqID = hex.EncodeToString(b)
		}
		gc.Header("X-Request-ID", reqID)
		gc.Header("Cache-Control", "no-store")
		c := &call{s: s, gin: gc, req: manage.Request{IP: s.clientIP(r), UserAgent: r.UserAgent(), BaseURL: s.baseURL(r)}}
		err := s.serve(c, rt)
		if err != nil {
			s.writeGinError(gc, err)
		}
		status := gc.Writer.Status()
		if status == 0 {
			status = http.StatusOK
		}
		attrs := []any{"method", r.Method, "route", rt.path, "status", status, "duration", time.Since(start).String(), "request_id", reqID, "ip", c.req.IP}
		if c.actor.User.ID != "" {
			attrs = append(attrs, "user_id", c.actor.User.ID)
		}
		switch {
		case status == http.StatusNotImplemented:
			s.logger.Debug("api request not implemented", attrs...)
		case status >= 500:
			s.logger.Error("api request failed", append(attrs, "error", err)...)
		default:
			s.logger.Debug("api request", attrs...)
		}
	}
}

func (s *Server) serve(c *call, rt route) error {
	r := c.gin.Request
	s.ginCORS(c.gin)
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
		c.gin.Status(http.StatusNoContent)
		return nil
	}
	c.gin.JSON(status, body)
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

func (s *Server) ginCORS(c *gin.Context) {
	origin := c.GetHeader("Origin")
	if origin == "" || !slices.Contains(s.allowedOrigins, origin) {
		return
	}
	h := c.Writer.Header()
	h.Set("Access-Control-Allow-Origin", origin)
	h.Set("Access-Control-Allow-Credentials", "true")
	h.Set("Access-Control-Expose-Headers", "X-Request-ID, Retry-After")
	h.Add("Vary", "Origin")
}

func (s *Server) ginPreflight(c *gin.Context) {
	origin := c.GetHeader("Origin")
	if origin == "" || !slices.Contains(s.allowedOrigins, origin) {
		c.Status(http.StatusForbidden)
		return
	}
	s.ginCORS(c)
	c.Header("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE")
	c.Header("Access-Control-Allow-Headers", "Content-Type, X-Request-ID")
	c.Header("Access-Control-Max-Age", "600")
	c.Status(http.StatusNoContent)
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

func (s *Server) writeGinError(c *gin.Context, err error) {
	var me *manage.Error
	var rl *rateLimitError
	switch {
	case errors.As(err, &rl):
		c.Header("Retry-After", strconv.Itoa(int(math.Ceil(rl.retry.Seconds()))))
		c.JSON(http.StatusTooManyRequests, ErrorBody{Error: ErrorDetail{Code: "rate_limited", Message: "too many attempts; try again shortly"}})
	case errors.As(err, &me):
		status := kindStatus[me.Kind]
		if status == 0 {
			status = http.StatusInternalServerError
		}
		c.JSON(status, ErrorBody{Error: ErrorDetail{Code: me.Code, Message: me.Message, Fields: me.Fields}})
	case errors.Is(err, c.Request.Context().Err()) && c.Request.Context().Err() != nil:
		c.Status(499)
	default:
		c.JSON(http.StatusInternalServerError, ErrorBody{Error: ErrorDetail{Code: "internal", Message: "something went wrong; the request ID in the X-Request-ID header identifies it in the server log"}})
	}
}

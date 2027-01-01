// Package manage holds the rules of the management API: who may do what,
// the invariants that keep organizations consistent, the audit log and the
// emails. internal/httpapi translates HTTP into these calls; nothing here
// knows about HTTP. See docs/management_api.md.
package manage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/mail"
	"github.com/ObserveFlow/observeflow-server/internal/password"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/ownerdb"
	"github.com/ObserveFlow/observeflow-server/internal/storage/platform"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// Kind classifies an Error; httpapi maps kinds to status codes.
type Kind int

const (
	KindInvalid Kind = iota + 1
	KindUnauthenticated
	KindForbidden
	KindNotFound
	KindConflict
	KindRateLimited
	KindUnavailable
	KindNotImplemented
)

// Error is a failure the caller can act on. Code is stable and machine
// readable; Message is for people; Fields maps inputs to problems.
type Error struct {
	Kind    Kind
	Code    string
	Message string
	Fields  map[string]string
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

func invalid(msg string, fields map[string]string) error {
	return &Error{Kind: KindInvalid, Code: "validation_failed", Message: msg, Fields: fields}
}

func field(name, msg string) error {
	return invalid(msg, map[string]string{name: msg})
}

func notFound(what string) error {
	return &Error{Kind: KindNotFound, Code: "not_found", Message: what + " not found"}
}

func forbidden(code, msg string) error {
	return &Error{Kind: KindForbidden, Code: code, Message: msg}
}

func conflict(code, msg string, fields map[string]string) error {
	return &Error{Kind: KindConflict, Code: code, Message: msg, Fields: fields}
}

var errUnauthenticated = &Error{Kind: KindUnauthenticated, Code: "unauthenticated", Message: "sign in to continue"}

// fromStore turns storage errors into Errors. what names the record for
// not-found messages; fieldNames maps conflict fields to input names.
func fromStore(err error, what string, fieldNames map[string]string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, control.ErrNotFound) {
		return notFound(what)
	}
	var ce *control.ConflictError
	if errors.As(err, &ce) {
		name := ce.Field
		if n, ok := fieldNames[ce.Field]; ok {
			name = n
		}
		msg := fmt.Sprintf("a %s with this %s already exists", what, name)
		return conflict("conflict", msg, map[string]string{name: msg})
	}
	return err
}

// SignalReader reads spans and metric points.
type SignalReader interface {
	telemetry.SpanReader
	telemetry.MetricReader
}

// EventWriter stores events; it is the ingest pipeline's storage.
type EventWriter interface {
	Process(ctx context.Context, events []event.Event) error
}

// Options configure a Service.
type Options struct {
	Store control.Store
	// Telemetry answers queries over stored events; nil means none are kept.
	Telemetry telemetry.Reader
	// Signals answers queries over spans and metric points; nil means none
	// are kept.
	Signals SignalReader
	// Events stores test events; nil disables them.
	Events EventWriter
	// Platform is the central registry in multi-owner mode.
	Platform platform.Store
	// Owners resolves per-owner control and telemetry stores.
	Owners *ownerdb.Resolver
	// MultiOwner enables platform + per-owner database routing.
	MultiOwner bool
	// SignupMode is config.SignupSingle or config.SignupMultiple.
	SignupMode string
	// RecordedAlerts makes alert history and rule states come from the
	// incidents the alert evaluator records. Without it, history is
	// computed from telemetry when asked for, and rules always show "ok".
	RecordedAlerts bool
	// HTTPClient delivers webhook, Slack and PagerDuty notifications; it
	// defaults to a client with a short timeout.
	HTTPClient *http.Client
	Mailer     mail.Mailer
	Logger     *slog.Logger
	Auth       config.Auth
	Version    string
	// PublicURL, when set, replaces Request.BaseURL in emailed links.
	PublicURL string
	// HashConcurrency bounds simultaneous Argon2id computations (64 MiB
	// each). Zero means max(2, GOMAXPROCS/2).
	HashConcurrency int
	// Now returns the current time; it defaults to time.Now.
	Now func() time.Time
}

// Service implements the management operations.
type Service struct {
	store      control.Store
	telemetry  telemetry.Reader
	signals    SignalReader
	events     EventWriter
	platform   platform.Store
	owners     *ownerdb.Resolver
	multiOwner bool
	signupMode string
	recorded   bool
	httpClient *http.Client
	mailer     mail.Mailer
	logger     *slog.Logger
	auth       config.Auth
	version    string
	publicURL  string
	hashSem    chan struct{}
	now        func() time.Time
	// dummyHash is verified when an email is unknown, so sign-in takes as
	// long for missing accounts as for wrong passwords.
	dummyHash string
}

func New(o Options) *Service {
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.HashConcurrency <= 0 {
		o.HashConcurrency = max(2, runtime.GOMAXPROCS(0)/2)
	}
	if o.Mailer == nil {
		o.Mailer = &mail.LogMailer{Logger: o.Logger}
	}
	if o.Telemetry == nil {
		o.Telemetry = telemetry.Empty{}
	}
	if o.Signals == nil {
		o.Signals = telemetry.EmptySignals{}
	}
	if o.HTTPClient == nil {
		o.HTTPClient = &http.Client{Timeout: deliveryTimeout}
	}
	if o.SignupMode == "" {
		o.SignupMode = config.SignupSingle
	}
	dummy, _ := password.Hash("not a real password, only spends time")
	return &Service{
		telemetry: o.Telemetry, signals: o.Signals, events: o.Events, recorded: o.RecordedAlerts, httpClient: o.HTTPClient,
		store: o.Store, platform: o.Platform, owners: o.Owners, multiOwner: o.MultiOwner, signupMode: o.SignupMode,
		mailer: o.Mailer, logger: o.Logger, auth: o.Auth, version: o.Version,
		publicURL: strings.TrimRight(o.PublicURL, "/"),
		hashSem:   make(chan struct{}, o.HashConcurrency), now: func() time.Time { return o.Now().UTC() }, dummyHash: dummy,
	}
}

// Request describes where a call came from, signed in or not.
type Request struct {
	IP        string
	UserAgent string
	// BaseURL is the address the request came in on, such as
	// "https://observeflow.example.com", for links in emails.
	BaseURL string
}

// Actor is a signed-in caller.
type Actor struct {
	Request
	User        control.User
	SessionHash string
	// OwnerID is the installation this user belongs to (multi-owner mode).
	OwnerID control.ID
	// store and telemetry are the owner-scoped backends when multi-owner is on.
	store     control.Store
	telemetry telemetry.Reader
	signals   SignalReader
	events    EventWriter
}

// ctl returns the control store for this actor (owner-scoped when set).
func (s *Service) ctl(a Actor) control.Store {
	if a.store != nil {
		return a.store
	}
	return s.store
}

// tel returns the event reader for this actor.
func (s *Service) tel(a Actor) telemetry.Reader {
	if a.telemetry != nil {
		return a.telemetry
	}
	return s.telemetry
}

// sig returns the signal reader for this actor.
func (s *Service) sig(a Actor) SignalReader {
	if a.signals != nil {
		return a.signals
	}
	return s.signals
}

// evw returns the event writer for this actor.
func (s *Service) evw(a Actor) EventWriter {
	if a.events != nil {
		return a.events
	}
	return s.events
}

// bindOwner loads owner-scoped stores onto the actor.
func (s *Service) bindOwner(ctx context.Context, a *Actor, ownerID control.ID) error {
	if !s.multiOwner || s.owners == nil || ownerID == "" {
		return nil
	}
	st, err := s.owners.Control(ctx, ownerID)
	if err != nil {
		return err
	}
	tel, err := s.owners.Telemetry(ctx, ownerID)
	if err != nil {
		return err
	}
	a.OwnerID = ownerID
	a.store = st
	a.telemetry = tel
	a.signals = tel
	a.events = tel
	return nil
}

func (s *Service) link(r Request, path string, token string) string {
	base := s.publicURL
	if base == "" {
		base = strings.TrimRight(r.BaseURL, "/")
	}
	return base + path + "?token=" + url.QueryEscape(token)
}

// hashTimeout bounds the wait for a free Argon2id slot.
const hashTimeout = 5 * time.Second

var errBusy = &Error{Kind: KindUnavailable, Code: "unavailable", Message: "the server is busy; try again in a moment"}

// withHashSlot runs fn while holding one of the limited Argon2id slots.
func (s *Service) withHashSlot(ctx context.Context, fn func()) error {
	t := time.NewTimer(hashTimeout)
	defer t.Stop()
	select {
	case s.hashSem <- struct{}{}:
	case <-t.C:
		return errBusy
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.hashSem }()
	fn()
	return nil
}

func (s *Service) hashPassword(ctx context.Context, pw string) (string, error) {
	var h string
	var err error
	if e := s.withHashSlot(ctx, func() { h, err = password.Hash(pw) }); e != nil {
		return "", e
	}
	return h, err
}

func (s *Service) verifyPassword(ctx context.Context, hash, pw string) (bool, error) {
	var ok bool
	var err error
	if e := s.withHashSlot(ctx, func() { ok, err = password.Verify(hash, pw) }); e != nil {
		return false, e
	}
	return ok, err
}

// newToken returns a random URL-safe token and the hash that is stored.
func newToken() (token, hash string) {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	token = base64.RawURLEncoding.EncodeToString(b)
	return token, hashToken(token)
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// sendAfterCommit sends m, logging failures; callers use the result to show
// links when nothing was delivered.
func (s *Service) send(ctx context.Context, m mail.Message) bool {
	if err := s.mailer.Send(ctx, m); err != nil {
		s.logger.Warn("sending email failed", "to", m.To, "subject", m.Subject, "error", err)
		return false
	}
	return s.mailer.Delivers()
}

// audit appends an entry for a management action, inside tx.
func (s *Service) audit(ctx context.Context, tx control.Store, a Actor, orgID control.ID, action, targetType string, targetID control.ID, label string) error {
	return tx.Audit().Append(ctx, control.AuditEntry{
		ID: control.NewID(), OrgID: orgID, ActorID: a.User.ID, ActorName: a.User.Name, Action: action,
		TargetType: targetType, TargetID: targetID, TargetLabel: label, IP: a.IP, CreatedAt: s.now(),
	})
}

// access is the caller's standing in one organization.
type access struct {
	org    control.Organization
	member control.Membership
}

// member checks that a belongs to orgID with at least min. A non-member gets
// "not found", never "forbidden", so organizations stay invisible to outsiders.
func (s *Service) member(ctx context.Context, a Actor, orgID control.ID, min control.Role) (access, error) {
	st := s.ctl(a)
	org, err := st.Organizations().Get(ctx, orgID)
	if err != nil {
		return access{}, fromStore(err, "organization", nil)
	}
	m, err := st.Members().Get(ctx, orgID, a.User.ID)
	if err != nil {
		return access{}, fromStore(err, "organization", nil)
	}
	if org.Settings.RequireEmailVerification && a.User.EmailVerifiedAt.IsZero() {
		return access{}, forbidden("email_unverified", "verify your email address to access this organization")
	}
	if !m.Role.AtLeast(min) {
		return access{}, forbidden("forbidden", fmt.Sprintf("this needs the %s role or higher", min))
	}
	return access{org: org, member: m}, nil
}

// project checks access to orgID with min and returns the project.
func (s *Service) project(ctx context.Context, a Actor, orgID, projectID control.ID, min control.Role) (access, control.Project, error) {
	acc, err := s.member(ctx, a, orgID, min)
	if err != nil {
		return acc, control.Project{}, err
	}
	p, err := s.ctl(a).Projects().Get(ctx, orgID, projectID)
	return acc, p, fromStore(err, "project", nil)
}

// service checks access and that serviceID is in projectID.
func (s *Service) service(ctx context.Context, a Actor, orgID, projectID, serviceID control.ID, min control.Role) (access, control.Service, error) {
	acc, _, err := s.project(ctx, a, orgID, projectID, min)
	if err != nil {
		return acc, control.Service{}, err
	}
	svc, err := s.ctl(a).Services().Get(ctx, orgID, serviceID)
	if err == nil && svc.ProjectID != projectID {
		err = control.ErrNotFound
	}
	return acc, svc, fromStore(err, "service", nil)
}

// RequireProject checks that a may read the project, for endpoints served
// elsewhere (telemetry queries) that still need the same access rules.
func (s *Service) RequireProject(ctx context.Context, a Actor, orgID, projectID control.ID) error {
	_, _, err := s.project(ctx, a, orgID, projectID, control.RoleViewer)
	return err
}

// RequireMember checks that a has at least min in the organization.
func (s *Service) RequireMember(ctx context.Context, a Actor, orgID control.ID, min control.Role) error {
	_, err := s.member(ctx, a, orgID, min)
	return err
}

func runes(s string) int { return len([]rune(s)) }

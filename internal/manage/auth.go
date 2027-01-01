package manage

import (
	"context"
	"errors"
	"net/mail"
	"strings"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/config"
	omail "github.com/ObserveFlow/observeflow-server/internal/mail"
	"github.com/ObserveFlow/observeflow-server/internal/password"
	"github.com/ObserveFlow/observeflow-server/internal/setup"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/platform"
)

const (
	verifyTokenTTL = 24 * time.Hour
	resetTokenTTL  = time.Hour
	// sessionTouchEvery limits how often activity is written per session.
	sessionTouchEvery = 5 * time.Minute
)

// SystemStatus is what an anonymous visitor may know about the installation.
type SystemStatus struct {
	Initialized        bool
	PublicSignup       bool
	EmailDelivery      bool
	Version            string
	SignupMode         string
	OwnerSignupAllowed bool
	MultiOwner         bool
}

func (s *Service) Status(ctx context.Context) (SystemStatus, error) {
	st := SystemStatus{
		EmailDelivery: s.mailer.Delivers(),
		Version:       s.version,
		SignupMode:    s.signupMode,
		MultiOwner:    s.multiOwner,
	}
	if s.multiOwner && s.platform != nil {
		n, err := s.platform.Owners().Count(ctx)
		if err != nil {
			return SystemStatus{}, err
		}
		st.Initialized = n > 0
		st.OwnerSignupAllowed = s.signupMode == config.SignupMultiple || n == 0
		// PublicSignup is per-owner; anonymous status only reflects owner signup.
		st.PublicSignup = false
		return st, nil
	}
	inst, err := s.store.Installation().Get(ctx)
	if err != nil {
		return SystemStatus{}, err
	}
	st.Initialized = inst.Initialized()
	st.PublicSignup = inst.PublicSignup
	st.OwnerSignupAllowed = !inst.Initialized()
	return st, nil
}

// SessionView is the signed-in user with their organizations.
type SessionView struct {
	User        control.User
	Memberships []control.MembershipWithOrg
	OwnerID     control.ID `json:"owner_id,omitempty"`
}

func (s *Service) view(ctx context.Context, st control.Store, u control.User, ownerID control.ID) (SessionView, error) {
	ms, err := st.Members().ListByUser(ctx, u.ID)
	return SessionView{User: u, Memberships: ms, OwnerID: ownerID}, err
}

// Me returns the caller's session view.
func (s *Service) Me(ctx context.Context, a Actor) (SessionView, error) {
	return s.view(ctx, s.ctl(a), a.User, a.OwnerID)
}

// startSession creates a session for u and returns its token, which only the
// cookie holds.
func (s *Service) startSession(ctx context.Context, u control.User, r Request) (string, error) {
	token, hash := newToken()
	now := s.now()
	sess := control.Session{
		TokenHash: hash, UserID: u.ID, CreatedAt: now, LastSeenAt: now,
		ExpiresAt: s.sessionExpiry(now, now), IP: r.IP, UserAgent: truncate(r.UserAgent, 300),
	}
	var err error
	if s.multiOwner && s.platform != nil {
		err = s.platform.Sessions().Create(ctx, sess)
	} else {
		err = s.store.Sessions().Create(ctx, sess)
	}
	return token, err
}

// sessionExpiry slides the idle timeout but never past the absolute one.
func (s *Service) sessionExpiry(created, now time.Time) time.Time {
	idle := now.Add(s.auth.SessionIdleTimeout.Std())
	abs := created.Add(s.auth.SessionAbsoluteTimeout.Std())
	if idle.After(abs) {
		return abs
	}
	return idle
}

// ResolveSession turns a cookie token into an Actor, moving the session's
// expiry on activity (at most every few minutes).
func (s *Service) ResolveSession(ctx context.Context, token string, r Request) (Actor, error) {
	if token == "" {
		return Actor{}, errUnauthenticated
	}
	hash := hashToken(token)
	now := s.now()
	if s.multiOwner && s.platform != nil {
		return s.resolvePlatformSession(ctx, hash, now, r)
	}
	ss, err := s.store.Sessions().Get(ctx, hash, now)
	if errors.Is(err, control.ErrNotFound) {
		return Actor{}, errUnauthenticated
	}
	if err != nil {
		return Actor{}, err
	}
	u, err := s.store.Users().Get(ctx, ss.UserID)
	if errors.Is(err, control.ErrNotFound) || (err == nil && !u.DisabledAt.IsZero()) {
		_ = s.store.Sessions().Delete(ctx, hash)
		return Actor{}, errUnauthenticated
	}
	if err != nil {
		return Actor{}, err
	}
	if now.Sub(ss.LastSeenAt) >= sessionTouchEvery {
		if exp := s.sessionExpiry(ss.CreatedAt, now); exp.After(now) {
			if err := s.store.Sessions().Touch(ctx, hash, now, exp); err != nil {
				s.logger.Warn("recording session activity failed", "error", err)
			}
		}
	}
	return Actor{Request: r, User: u, SessionHash: hash}, nil
}

func (s *Service) resolvePlatformSession(ctx context.Context, hash string, now time.Time, r Request) (Actor, error) {
	ss, err := s.platform.Sessions().Get(ctx, hash, now)
	if errors.Is(err, control.ErrNotFound) {
		return Actor{}, errUnauthenticated
	}
	if err != nil {
		return Actor{}, err
	}
	pu, err := s.platform.Users().Get(ctx, ss.UserID)
	if errors.Is(err, control.ErrNotFound) || (err == nil && !pu.DisabledAt.IsZero()) {
		_ = s.platform.Sessions().Delete(ctx, hash)
		return Actor{}, errUnauthenticated
	}
	if err != nil {
		return Actor{}, err
	}
	if now.Sub(ss.LastSeenAt) >= sessionTouchEvery {
		if exp := s.sessionExpiry(ss.CreatedAt, now); exp.After(now) {
			if err := s.platform.Sessions().Touch(ctx, hash, now, exp); err != nil {
				s.logger.Warn("recording session activity failed", "error", err)
			}
		}
	}
	a := Actor{Request: r, User: pu.ToControl(), SessionHash: hash, OwnerID: pu.OwnerID}
	if err := s.bindOwner(ctx, &a, pu.OwnerID); err != nil {
		return Actor{}, err
	}
	return a, nil
}

// Setup creates the first administrator (or a new owner installation) and signs them in.
func (s *Service) Setup(ctx context.Context, r Request, in setup.Admin) (SessionView, string, error) {
	in.IP = r.IP
	if s.multiOwner && s.platform != nil {
		return s.setupOwner(ctx, r, in)
	}
	res, err := setup.BootstrapAdmin(ctx, s.store, in, s.now())
	if err != nil {
		return SessionView{}, "", setupError(err)
	}
	token, err := s.startSession(ctx, res.User, r)
	if err != nil {
		return SessionView{}, "", err
	}
	v, err := s.view(ctx, s.store, res.User, "")
	return v, token, err
}

func (s *Service) setupOwner(ctx context.Context, r Request, in setup.Admin) (SessionView, string, error) {
	if err := setup.ValidateAdmin(in); err != nil {
		return SessionView{}, "", setupError(err)
	}
	n, err := s.platform.Owners().Count(ctx)
	if err != nil {
		return SessionView{}, "", err
	}
	if s.signupMode == config.SignupSingle && n > 0 {
		return SessionView{}, "", conflict("already_initialized", setup.ErrAlreadyInitialized.Error(), nil)
	}
	email := control.NormalizeEmail(in.Email)
	if _, err := s.platform.Users().GetByEmail(ctx, email); err == nil {
		return SessionView{}, "", invalid("check the highlighted fields", map[string]string{"email": "an account with this email already exists"})
	} else if !errors.Is(err, control.ErrNotFound) {
		return SessionView{}, "", err
	}
	hash, err := s.hashPassword(ctx, in.Password)
	if err != nil {
		return SessionView{}, "", err
	}
	now := s.now()
	userID := control.NewID()
	// Resolve the permanent DB name before writing platform rows so a failed
	// provision cannot leave the email reserved with no usable installation.
	dbName := s.owners.ConfigOwnerDatabaseName(userID)
	ctl, _, err := s.owners.Provision(ctx, userID, dbName)
	if err != nil {
		return SessionView{}, "", err
	}
	owner := platform.User{
		ID: userID, Email: email, Name: strings.TrimSpace(in.Name),
		PasswordHash: hash, OwnerID: userID, EmailVerifiedAt: now, CreatedAt: now,
	}
	inst := platform.OwnerInstallation{
		OwnerUserID: userID, DatabaseName: dbName, CreatedAt: now, Status: platform.OwnerStatusActive,
	}
	if err := s.platform.WithTx(ctx, func(ctx context.Context, tx platform.Store) error {
		if err := tx.Users().Create(ctx, owner); err != nil {
			return err
		}
		return tx.Owners().Create(ctx, inst)
	}); err != nil {
		return SessionView{}, "", err
	}
	// Bootstrap the owner DB with the same user ID as the platform identity.
	user := control.User{
		ID: userID, Email: email, Name: owner.Name, PasswordHash: hash,
		EmailVerifiedAt: now, CreatedAt: now,
	}
	orgName := strings.TrimSpace(in.OrgName)
	var org control.Organization
	err = ctl.WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.Installation().MarkInitialized(ctx, now); err != nil {
			return err
		}
		if err := tx.Users().Create(ctx, user); err != nil {
			return err
		}
		org = control.Organization{
			ID: control.NewID(), Name: orgName, Slug: control.Slugify(orgName), CreatedAt: now,
			Settings: control.OrgSettings{RequireEmailVerification: true, DefaultMemberRole: control.RoleMember},
		}
		if err := tx.Organizations().Create(ctx, org); err != nil {
			return err
		}
		if err := tx.Members().Add(ctx, control.Membership{
			ID: control.NewID(), OrgID: org.ID, UserID: userID, Role: control.RoleOwner, JoinedAt: now,
		}); err != nil {
			return err
		}
		return tx.Audit().Append(ctx, control.AuditEntry{
			ID: control.NewID(), OrgID: org.ID, ActorID: userID, ActorName: user.Name,
			Action: "instance.initialized", TargetType: "user", TargetID: userID, TargetLabel: user.Email, IP: in.IP, CreatedAt: now,
		})
	})
	if err != nil {
		return SessionView{}, "", setupError(err)
	}
	token, err := s.startSession(ctx, user, r)
	if err != nil {
		return SessionView{}, "", err
	}
	v, err := s.view(ctx, ctl, user, userID)
	return v, token, err
}

func setupError(err error) error {
	if errors.Is(err, setup.ErrAlreadyInitialized) {
		return conflict("already_initialized", err.Error(), nil)
	}
	fields := map[string]string{}
	var walk func(error)
	walk = func(e error) {
		var fe *setup.FieldError
		if errors.As(e, &fe) {
			name := fe.Field
			if name == "org" {
				name = "organization_name"
			}
			fields[name] = fe.Message
		}
		if j, ok := e.(interface{ Unwrap() []error }); ok {
			for _, x := range j.Unwrap() {
				walk(x)
			}
		}
	}
	walk(err)
	if len(fields) > 0 {
		return invalid("check the highlighted fields", fields)
	}
	return err
}

// validateAccount checks sign-up input.
func validateAccount(name, email, pw string) (string, string, error) {
	fields := map[string]string{}
	name = strings.TrimSpace(name)
	if name == "" || runes(name) > 100 {
		fields["name"] = "enter your name (at most 100 characters)"
	}
	email = control.NormalizeEmail(email)
	if addr, err := mail.ParseAddress(email); err != nil || addr.Address != email {
		fields["email"] = "enter an email address such as alex@example.com"
	}
	if err := password.Check(pw); err != nil {
		fields["password"] = err.Error()
	}
	if len(fields) > 0 {
		return "", "", invalid("check the highlighted fields", fields)
	}
	return name, email, nil
}

// Signup creates an account. With a valid invitation for the same email it
// joins that organization and counts as verified; otherwise public sign-up
// must be on and a verification email is sent.
func (s *Service) Signup(ctx context.Context, r Request, name, email, pw, invitationToken string) (SessionView, string, error) {
	name, email, err := validateAccount(name, email, pw)
	if err != nil {
		return SessionView{}, "", err
	}
	if s.multiOwner && s.platform != nil {
		return s.signupMultiOwner(ctx, r, name, email, pw, invitationToken)
	}
	inst, err := s.store.Installation().Get(ctx)
	if err != nil {
		return SessionView{}, "", err
	}
	if !inst.Initialized() {
		return SessionView{}, "", conflict("not_initialized", "this installation has no administrator yet; finish setup first", nil)
	}
	var inv control.Invitation
	if invitationToken != "" {
		inv, err = s.pendingInvitation(ctx, s.store, invitationToken)
		if err != nil {
			return SessionView{}, "", err
		}
		if inv.Email != email {
			return SessionView{}, "", field("email", "use the email address the invitation was sent to")
		}
	} else if !inst.PublicSignup {
		return SessionView{}, "", forbidden("signup_disabled", "sign-up is by invitation only on this installation")
	}
	hash, err := s.hashPassword(ctx, pw)
	if err != nil {
		return SessionView{}, "", err
	}
	now := s.now()
	u := control.User{ID: control.NewID(), Email: email, Name: name, PasswordHash: hash, CreatedAt: now}
	if inv.ID != "" {
		u.EmailVerifiedAt = now
	}
	err = s.store.WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if _, err := tx.Users().GetByEmail(ctx, email); err == nil {
			return conflict("conflict", "an account with this email already exists", map[string]string{"email": "already registered; sign in instead"})
		} else if !errors.Is(err, control.ErrNotFound) {
			return err
		}
		if err := tx.Users().Create(ctx, u); err != nil {
			return err
		}
		if inv.ID == "" {
			return nil
		}
		return s.joinWithInvitation(ctx, tx, Actor{Request: r, User: u}, inv)
	})
	if err != nil {
		return SessionView{}, "", err
	}
	if u.EmailVerifiedAt.IsZero() {
		s.sendVerification(ctx, r, u)
	}
	token, err := s.startSession(ctx, u, r)
	if err != nil {
		return SessionView{}, "", err
	}
	v, err := s.view(ctx, s.store, u, "")
	return v, token, err
}

func (s *Service) signupMultiOwner(ctx context.Context, r Request, name, email, pw, invitationToken string) (SessionView, string, error) {
	if invitationToken == "" {
		// Open public signup without invitation is not supported across owners;
		// use /setup for a new owner installation.
		return SessionView{}, "", forbidden("signup_disabled", "sign-up is by invitation only; owners register through setup")
	}
	st, err := s.resolveInvitationStore(ctx, invitationToken)
	if err != nil {
		return SessionView{}, "", err
	}
	inv, err := s.pendingInvitation(ctx, st, invitationToken)
	if err != nil {
		return SessionView{}, "", err
	}
	if inv.Email != email {
		return SessionView{}, "", field("email", "use the email address the invitation was sent to")
	}
	route, err := s.platform.InvitationRoutes().GetByHash(ctx, hashToken(invitationToken))
	if err != nil {
		return SessionView{}, "", err
	}
	if _, err := s.platform.Users().GetByEmail(ctx, email); err == nil {
		return SessionView{}, "", conflict("conflict", "an account with this email already exists", map[string]string{"email": "already registered; sign in instead"})
	} else if !errors.Is(err, control.ErrNotFound) {
		return SessionView{}, "", err
	}
	hash, err := s.hashPassword(ctx, pw)
	if err != nil {
		return SessionView{}, "", err
	}
	now := s.now()
	userID := control.NewID()
	u := control.User{ID: userID, Email: email, Name: name, PasswordHash: hash, EmailVerifiedAt: now, CreatedAt: now}
	pu := platform.FromControl(u, route.OwnerID)
	if err := s.platform.Users().Create(ctx, pu); err != nil {
		return SessionView{}, "", err
	}
	err = st.WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.Users().Create(ctx, u); err != nil {
			return err
		}
		return s.joinWithInvitation(ctx, tx, Actor{Request: r, User: u, OwnerID: route.OwnerID}, inv)
	})
	if err != nil {
		return SessionView{}, "", err
	}
	_ = s.platform.InvitationRoutes().DeleteByHash(ctx, hashToken(invitationToken))
	token, err := s.startSession(ctx, u, r)
	if err != nil {
		return SessionView{}, "", err
	}
	v, err := s.view(ctx, st, u, route.OwnerID)
	return v, token, err
}

var errBadCredentials = &Error{Kind: KindUnauthenticated, Code: "invalid_credentials", Message: "incorrect email or password"}

// Login checks the password and starts a session. Every failure gives the
// same error, after about the same time.
func (s *Service) Login(ctx context.Context, r Request, email, pw string) (SessionView, string, error) {
	if s.multiOwner && s.platform != nil {
		return s.loginPlatform(ctx, r, email, pw)
	}
	u, err := s.store.Users().GetByEmail(ctx, email)
	if err != nil && !errors.Is(err, control.ErrNotFound) {
		return SessionView{}, "", err
	}
	hash := u.PasswordHash
	if err != nil {
		hash = s.dummyHash
	}
	ok, verr := s.verifyPassword(ctx, hash, pw)
	if verr != nil {
		var e *Error
		if errors.As(verr, &e) {
			return SessionView{}, "", verr
		}
		s.logger.Error("stored password hash is unreadable", "user_id", u.ID, "error", verr)
		return SessionView{}, "", errBadCredentials
	}
	if err != nil || !ok || !u.DisabledAt.IsZero() {
		return SessionView{}, "", errBadCredentials
	}
	if password.NeedsRehash(u.PasswordHash) {
		if h, err := s.hashPassword(ctx, pw); err == nil {
			_, _ = s.store.Users().Update(ctx, u.ID, control.UserUpdate{PasswordHash: &h})
		}
	}
	token, err := s.startSession(ctx, u, r)
	if err != nil {
		return SessionView{}, "", err
	}
	v, err := s.view(ctx, s.store, u, "")
	return v, token, err
}

func (s *Service) loginPlatform(ctx context.Context, r Request, email, pw string) (SessionView, string, error) {
	pu, err := s.platform.Users().GetByEmail(ctx, email)
	var u control.User
	hash := s.dummyHash
	if err == nil {
		u = pu.ToControl()
		hash = u.PasswordHash
	} else if !errors.Is(err, control.ErrNotFound) {
		return SessionView{}, "", err
	}
	ok, verr := s.verifyPassword(ctx, hash, pw)
	if verr != nil {
		var e *Error
		if errors.As(verr, &e) {
			return SessionView{}, "", verr
		}
		s.logger.Error("stored password hash is unreadable", "user_id", u.ID, "error", verr)
		return SessionView{}, "", errBadCredentials
	}
	if err != nil || !ok || !u.DisabledAt.IsZero() {
		return SessionView{}, "", errBadCredentials
	}
	if password.NeedsRehash(u.PasswordHash) {
		if h, err := s.hashPassword(ctx, pw); err == nil {
			_, _ = s.platform.Users().Update(ctx, u.ID, platform.UserUpdate{PasswordHash: &h})
		}
	}
	token, err := s.startSession(ctx, u, r)
	if err != nil {
		return SessionView{}, "", err
	}
	st, err := s.owners.Control(ctx, pu.OwnerID)
	if err != nil {
		return SessionView{}, "", err
	}
	v, err := s.view(ctx, st, u, pu.OwnerID)
	return v, token, err
}

func (s *Service) Logout(ctx context.Context, a Actor) error {
	if s.multiOwner && s.platform != nil {
		return s.platform.Sessions().Delete(ctx, a.SessionHash)
	}
	return s.store.Sessions().Delete(ctx, a.SessionHash)
}

func (s *Service) UpdateProfile(ctx context.Context, a Actor, name string) (SessionView, error) {
	name = strings.TrimSpace(name)
	if name == "" || runes(name) > 100 {
		return SessionView{}, field("name", "enter your name (at most 100 characters)")
	}
	if s.multiOwner && s.platform != nil {
		pu, err := s.platform.Users().Update(ctx, a.User.ID, platform.UserUpdate{Name: &name})
		if err != nil {
			return SessionView{}, err
		}
		_, _ = s.ctl(a).Users().Update(ctx, a.User.ID, control.UserUpdate{Name: &name})
		return s.view(ctx, s.ctl(a), pu.ToControl(), a.OwnerID)
	}
	u, err := s.store.Users().Update(ctx, a.User.ID, control.UserUpdate{Name: &name})
	if err != nil {
		return SessionView{}, err
	}
	return s.view(ctx, s.store, u, "")
}

// ChangePassword replaces the password and signs out the user's other sessions.
func (s *Service) ChangePassword(ctx context.Context, a Actor, current, next string) error {
	ok, err := s.verifyPassword(ctx, a.User.PasswordHash, current)
	if err != nil {
		return err
	}
	if !ok {
		return field("current_password", "this is not your current password")
	}
	if err := password.Check(next); err != nil {
		return field("new_password", err.Error())
	}
	hash, err := s.hashPassword(ctx, next)
	if err != nil {
		return err
	}
	if s.multiOwner && s.platform != nil {
		if _, err := s.platform.Users().Update(ctx, a.User.ID, platform.UserUpdate{PasswordHash: &hash}); err != nil {
			return err
		}
		if err := s.platform.Sessions().DeleteByUser(ctx, a.User.ID, a.SessionHash); err != nil {
			return err
		}
		s.send(ctx, omail.PasswordChanged(a.User.Email, a.User.Name))
		return nil
	}
	if _, err := s.store.Users().Update(ctx, a.User.ID, control.UserUpdate{PasswordHash: &hash}); err != nil {
		return err
	}
	if err := s.store.Sessions().DeleteByUser(ctx, a.User.ID, a.SessionHash); err != nil {
		return err
	}
	s.send(ctx, omail.PasswordChanged(a.User.Email, a.User.Name))
	return nil
}

var errBadToken = &Error{Kind: KindInvalid, Code: "invalid_token", Message: "this link is invalid or has expired"}

func (s *Service) sendVerification(ctx context.Context, r Request, u control.User) {
	token, hash := newToken()
	now := s.now()
	if s.multiOwner && s.platform != nil {
		_ = s.platform.Tokens().DeleteByUser(ctx, u.ID, control.TokenVerifyEmail)
		if err := s.platform.Tokens().Create(ctx, control.Token{Hash: hash, Kind: control.TokenVerifyEmail, UserID: u.ID, CreatedAt: now, ExpiresAt: now.Add(verifyTokenTTL)}); err != nil {
			s.logger.Warn("creating a verification token failed", "error", err)
			return
		}
	} else {
		_ = s.store.Tokens().DeleteByUser(ctx, u.ID, control.TokenVerifyEmail)
		if err := s.store.Tokens().Create(ctx, control.Token{Hash: hash, Kind: control.TokenVerifyEmail, UserID: u.ID, CreatedAt: now, ExpiresAt: now.Add(verifyTokenTTL)}); err != nil {
			s.logger.Warn("creating a verification token failed", "error", err)
			return
		}
	}
	s.send(ctx, omail.VerifyEmail(u.Email, u.Name, s.link(r, "/verify-email", token)))
}

func (s *Service) VerifyEmail(ctx context.Context, token string) error {
	now := s.now()
	if s.multiOwner && s.platform != nil {
		t, err := s.platform.Tokens().Consume(ctx, hashToken(token), control.TokenVerifyEmail, now)
		if errors.Is(err, control.ErrNotFound) {
			return errBadToken
		}
		if err != nil {
			return err
		}
		_, err = s.platform.Users().Update(ctx, t.UserID, platform.UserUpdate{EmailVerifiedAt: &now})
		if err != nil {
			return err
		}
		pu, err := s.platform.Users().Get(ctx, t.UserID)
		if err != nil {
			return err
		}
		st, err := s.owners.Control(ctx, pu.OwnerID)
		if err != nil {
			return err
		}
		_, err = st.Users().Update(ctx, t.UserID, control.UserUpdate{EmailVerifiedAt: &now})
		return err
	}
	t, err := s.store.Tokens().Consume(ctx, hashToken(token), control.TokenVerifyEmail, now)
	if errors.Is(err, control.ErrNotFound) {
		return errBadToken
	}
	if err != nil {
		return err
	}
	_, err = s.store.Users().Update(ctx, t.UserID, control.UserUpdate{EmailVerifiedAt: &now})
	return err
}

func (s *Service) ResendVerification(ctx context.Context, a Actor) error {
	if a.User.EmailVerifiedAt.IsZero() {
		s.sendVerification(ctx, a.Request, a.User)
	}
	return nil
}

// RequestPasswordReset emails a reset link when the account exists. It never
// says whether it does. Without SMTP, the link goes to the service log.
func (s *Service) RequestPasswordReset(ctx context.Context, r Request, email string) error {
	var u control.User
	var err error
	if s.multiOwner && s.platform != nil {
		pu, perr := s.platform.Users().GetByEmail(ctx, email)
		err = perr
		if err == nil {
			u = pu.ToControl()
		}
	} else {
		u, err = s.store.Users().GetByEmail(ctx, email)
	}
	if errors.Is(err, control.ErrNotFound) || (err == nil && !u.DisabledAt.IsZero()) {
		return nil
	}
	if err != nil {
		return err
	}
	token, hash := newToken()
	now := s.now()
	tok := control.Token{Hash: hash, Kind: control.TokenResetPassword, UserID: u.ID, CreatedAt: now, ExpiresAt: now.Add(resetTokenTTL)}
	if s.multiOwner && s.platform != nil {
		_ = s.platform.Tokens().DeleteByUser(ctx, u.ID, control.TokenResetPassword)
		if err := s.platform.Tokens().Create(ctx, tok); err != nil {
			return err
		}
	} else {
		_ = s.store.Tokens().DeleteByUser(ctx, u.ID, control.TokenResetPassword)
		if err := s.store.Tokens().Create(ctx, tok); err != nil {
			return err
		}
	}
	s.send(ctx, omail.ResetPassword(u.Email, u.Name, s.link(r, "/reset-password", token)))
	return nil
}

// CompletePasswordReset sets a new password and signs out every session.
func (s *Service) CompletePasswordReset(ctx context.Context, token, pw string) error {
	if err := password.Check(pw); err != nil {
		return field("password", err.Error())
	}
	now := s.now()
	var t control.Token
	var err error
	if s.multiOwner && s.platform != nil {
		t, err = s.platform.Tokens().Consume(ctx, hashToken(token), control.TokenResetPassword, now)
	} else {
		t, err = s.store.Tokens().Consume(ctx, hashToken(token), control.TokenResetPassword, now)
	}
	if errors.Is(err, control.ErrNotFound) {
		return errBadToken
	}
	if err != nil {
		return err
	}
	hash, err := s.hashPassword(ctx, pw)
	if err != nil {
		return err
	}
	if s.multiOwner && s.platform != nil {
		pu, err := s.platform.Users().Update(ctx, t.UserID, platform.UserUpdate{PasswordHash: &hash})
		if err != nil {
			return err
		}
		if err := s.platform.Sessions().DeleteByUser(ctx, pu.ID, ""); err != nil {
			return err
		}
		s.send(ctx, omail.PasswordChanged(pu.Email, pu.Name))
		return nil
	}
	u, err := s.store.Users().Update(ctx, t.UserID, control.UserUpdate{PasswordHash: &hash})
	if err != nil {
		return err
	}
	if err := s.store.Sessions().DeleteByUser(ctx, u.ID, ""); err != nil {
		return err
	}
	s.send(ctx, omail.PasswordChanged(u.Email, u.Name))
	return nil
}

// SessionInfo describes one of the caller's sessions. Handle identifies it
// without revealing the token or its full hash.
type SessionInfo struct {
	Handle     string
	CreatedAt  time.Time
	LastSeenAt time.Time
	IP         string
	UserAgent  string
	Current    bool
}

const handleLen = 16

func (s *Service) ListSessions(ctx context.Context, a Actor) ([]SessionInfo, error) {
	var list []control.Session
	var err error
	if s.multiOwner && s.platform != nil {
		list, err = s.platform.Sessions().ListByUser(ctx, a.User.ID, s.now())
	} else {
		list, err = s.store.Sessions().ListByUser(ctx, a.User.ID, s.now())
	}
	if err != nil {
		return nil, err
	}
	out := make([]SessionInfo, len(list))
	for i, ss := range list {
		out[i] = SessionInfo{Handle: ss.TokenHash[:handleLen], CreatedAt: ss.CreatedAt, LastSeenAt: ss.LastSeenAt, IP: ss.IP, UserAgent: ss.UserAgent, Current: ss.TokenHash == a.SessionHash}
	}
	return out, nil
}

func (s *Service) RevokeSession(ctx context.Context, a Actor, handle string) error {
	if len(handle) != handleLen {
		return notFound("session")
	}
	var list []control.Session
	var err error
	if s.multiOwner && s.platform != nil {
		list, err = s.platform.Sessions().ListByUser(ctx, a.User.ID, s.now())
	} else {
		list, err = s.store.Sessions().ListByUser(ctx, a.User.ID, s.now())
	}
	if err != nil {
		return err
	}
	for _, ss := range list {
		if strings.HasPrefix(ss.TokenHash, handle) {
			if s.multiOwner && s.platform != nil {
				return s.platform.Sessions().Delete(ctx, ss.TokenHash)
			}
			return s.store.Sessions().Delete(ctx, ss.TokenHash)
		}
	}
	return notFound("session")
}

// UpdateSystemSettings changes installation-wide settings. Any organization
// owner counts as an installation administrator.
func (s *Service) UpdateSystemSettings(ctx context.Context, a Actor, publicSignup bool) (SystemStatus, error) {
	ms, err := s.ctl(a).Members().ListByUser(ctx, a.User.ID)
	if err != nil {
		return SystemStatus{}, err
	}
	owner := false
	for _, m := range ms {
		owner = owner || m.Role == control.RoleOwner
	}
	if !owner {
		return SystemStatus{}, forbidden("forbidden", "only an organization owner can change installation settings")
	}
	if publicSignup && !s.mailer.Delivers() {
		return SystemStatus{}, conflict("email_required", "configure mail.smtp first: people who sign up must verify their email address", nil)
	}
	if err := s.ctl(a).Installation().SetPublicSignup(ctx, publicSignup); err != nil {
		return SystemStatus{}, err
	}
	st, err := s.Status(ctx)
	if err != nil {
		return SystemStatus{}, err
	}
	inst, err := s.ctl(a).Installation().Get(ctx)
	if err != nil {
		return SystemStatus{}, err
	}
	st.PublicSignup = inst.PublicSignup
	st.Initialized = true
	return st, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

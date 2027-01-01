package manage

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/mail"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	omail "github.com/ObserveFlow/observeflow-server/internal/mail"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/platform"
)

const invitationTTL = 7 * 24 * time.Hour

// ---------------------------------------------------------------- organizations

func (s *Service) ListOrgs(ctx context.Context, a Actor) ([]control.MembershipWithOrg, error) {
	return s.ctl(a).Members().ListByUser(ctx, a.User.ID)
}

func checkOrgName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if runes(name) < 2 || runes(name) > 100 || control.Slugify(name) == "" {
		return "", field("name", "use 2 to 100 characters, including a letter or digit")
	}
	return name, nil
}

// CreateOrg creates an organization owned by the caller. Slugs are unique
// across the installation, so a taken one gets a random suffix rather than an
// error that would reveal another tenant.
func (s *Service) CreateOrg(ctx context.Context, a Actor, name string) (control.Organization, error) {
	if a.User.EmailVerifiedAt.IsZero() {
		return control.Organization{}, forbidden("email_unverified", "verify your email address before creating an organization")
	}
	name, err := checkOrgName(name)
	if err != nil {
		return control.Organization{}, err
	}
	now := s.now()
	org := control.Organization{ID: control.NewID(), Name: name, CreatedAt: now,
		Settings: control.OrgSettings{RequireEmailVerification: true, DefaultMemberRole: control.RoleMember}}
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		base := control.Slugify(name)
		org.Slug = base
		for i := 0; ; i++ {
			_, err := tx.Organizations().GetBySlug(ctx, org.Slug)
			if errors.Is(err, control.ErrNotFound) {
				break
			}
			if err != nil {
				return err
			}
			if i == 5 {
				return conflict("conflict", "could not find a free name for this organization; try another", map[string]string{"name": "try another name"})
			}
			org.Slug = base + "-" + randomHex(2)
		}
		if err := tx.Organizations().Create(ctx, org); err != nil {
			return err
		}
		if err := tx.Members().Add(ctx, control.Membership{ID: control.NewID(), OrgID: org.ID, UserID: a.User.ID, Role: control.RoleOwner, JoinedAt: now}); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, org.ID, "organization.created", "organization", org.ID, org.Name)
	})
	return org, err
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Service) GetOrg(ctx context.Context, a Actor, orgID control.ID) (control.Organization, control.Role, error) {
	acc, err := s.member(ctx, a, orgID, control.RoleViewer)
	return acc.org, acc.member.Role, err
}

// OrgChanges are the editable parts of an organization; nil means unchanged.
type OrgChanges struct {
	Name                     *string
	RequireEmailVerification *bool
	AllowedEmailDomains      *[]string
	DefaultMemberRole        *control.Role
}

var domainRE = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$`)

func (s *Service) UpdateOrg(ctx context.Context, a Actor, orgID control.ID, c OrgChanges) (control.Organization, error) {
	acc, err := s.member(ctx, a, orgID, control.RoleAdmin)
	if err != nil {
		return control.Organization{}, err
	}
	upd := control.OrganizationUpdate{}
	if c.Name != nil {
		name, err := checkOrgName(*c.Name)
		if err != nil {
			return control.Organization{}, err
		}
		upd.Name = &name
	}
	settings := acc.org.Settings
	changed := false
	if c.RequireEmailVerification != nil {
		settings.RequireEmailVerification, changed = *c.RequireEmailVerification, true
	}
	if c.AllowedEmailDomains != nil {
		var domains []string
		for _, d := range *c.AllowedEmailDomains {
			d = strings.ToLower(strings.TrimSpace(d))
			if d == "" {
				continue
			}
			if !domainRE.MatchString(d) {
				return control.Organization{}, field("allowed_email_domains", d+" is not a domain such as example.com")
			}
			if !slices.Contains(domains, d) {
				domains = append(domains, d)
			}
		}
		settings.AllowedEmailDomains, changed = domains, true
	}
	if c.DefaultMemberRole != nil {
		if r := *c.DefaultMemberRole; r != control.RoleViewer && r != control.RoleMember && r != control.RoleAdmin {
			return control.Organization{}, field("default_member_role", "choose viewer, member or admin")
		}
		settings.DefaultMemberRole, changed = *c.DefaultMemberRole, true
	}
	if changed {
		upd.Settings = &settings
	}
	var out control.Organization
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		var err error
		if out, err = tx.Organizations().Update(ctx, orgID, upd); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "organization.updated", "organization", orgID, out.Name)
	})
	return out, err
}

// DeleteOrg deletes the organization and everything in it. confirm must be
// its slug, so a stray request cannot do it.
func (s *Service) DeleteOrg(ctx context.Context, a Actor, orgID control.ID, confirm string) error {
	acc, err := s.member(ctx, a, orgID, control.RoleOwner)
	if err != nil {
		return err
	}
	if confirm != acc.org.Slug {
		return field("confirm", "type the organization's slug, "+acc.org.Slug+", to confirm")
	}
	if err := s.ctl(a).Organizations().Delete(ctx, orgID); err != nil {
		return err
	}
	s.logger.Info("organization deleted", "org_id", orgID, "name", acc.org.Name, "by", a.User.Email)
	return nil
}

// ---------------------------------------------------------------- members

func (s *Service) ListMembers(ctx context.Context, a Actor, orgID control.ID) ([]control.MemberWithUser, error) {
	if _, err := s.member(ctx, a, orgID, control.RoleViewer); err != nil {
		return nil, err
	}
	return s.ctl(a).Members().ListByOrg(ctx, orgID)
}

var errLastOwner = conflict("last_owner", "an organization needs at least one owner; make someone else an owner first", nil)

// SetRole changes a member's role. Only owners grant or take away "owner",
// and the last owner keeps it.
func (s *Service) SetRole(ctx context.Context, a Actor, orgID, userID control.ID, role control.Role) (control.MemberWithUser, error) {
	acc, err := s.member(ctx, a, orgID, control.RoleAdmin)
	if err != nil {
		return control.MemberWithUser{}, err
	}
	if !role.Valid() {
		return control.MemberWithUser{}, field("role", "choose viewer, member, admin or owner")
	}
	target, err := s.ctl(a).Members().Get(ctx, orgID, userID)
	if err != nil {
		return control.MemberWithUser{}, fromStore(err, "member", nil)
	}
	if (role == control.RoleOwner || target.Role == control.RoleOwner) && acc.member.Role != control.RoleOwner {
		return control.MemberWithUser{}, forbidden("forbidden", "only an owner can grant or remove the owner role")
	}
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.Members().SetRole(ctx, orgID, userID, role); err != nil {
			return err
		}
		if n, err := tx.Members().CountOwners(ctx, orgID); err != nil {
			return err
		} else if n == 0 {
			return errLastOwner
		}
		u, _ := tx.Users().Get(ctx, userID)
		return s.audit(ctx, tx, a, orgID, "member.role_changed", "user", userID, u.Email+" → "+string(role))
	})
	if err != nil {
		return control.MemberWithUser{}, err
	}
	return s.memberWithUser(ctx, s.ctl(a), orgID, userID)
}

func (s *Service) memberWithUser(ctx context.Context, st control.Store, orgID, userID control.ID) (control.MemberWithUser, error) {
	list, err := st.Members().ListByOrg(ctx, orgID)
	if err != nil {
		return control.MemberWithUser{}, err
	}
	for _, m := range list {
		if m.UserID == userID {
			return m, nil
		}
	}
	return control.MemberWithUser{}, notFound("member")
}

// RemoveMember removes someone from the organization. Members may remove
// themselves (leave); removing others needs admin, and an owner needs an owner.
func (s *Service) RemoveMember(ctx context.Context, a Actor, orgID, userID control.ID) error {
	min := control.RoleAdmin
	if userID == a.User.ID {
		min = control.RoleViewer
	}
	acc, err := s.member(ctx, a, orgID, min)
	if err != nil {
		return err
	}
	target, err := s.ctl(a).Members().Get(ctx, orgID, userID)
	if err != nil {
		return fromStore(err, "member", nil)
	}
	if target.Role == control.RoleOwner && acc.member.Role != control.RoleOwner {
		return forbidden("forbidden", "only an owner can remove an owner")
	}
	return s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.Members().Remove(ctx, orgID, userID); err != nil {
			return err
		}
		if n, err := tx.Members().CountOwners(ctx, orgID); err != nil {
			return err
		} else if n == 0 {
			return errLastOwner
		}
		u, _ := tx.Users().Get(ctx, userID)
		action := "member.removed"
		if userID == a.User.ID {
			action = "member.left"
		}
		return s.audit(ctx, tx, a, orgID, action, "user", userID, u.Email)
	})
}

// ---------------------------------------------------------------- invitations

// InvitationResult is a created invitation. Link is set when the email was
// not delivered, so an admin can pass it on.
type InvitationResult struct {
	Invitation control.Invitation
	Link       string
}

func (s *Service) ListInvitations(ctx context.Context, a Actor, orgID control.ID) ([]control.Invitation, error) {
	if _, err := s.member(ctx, a, orgID, control.RoleAdmin); err != nil {
		return nil, err
	}
	return s.ctl(a).Invitations().ListPending(ctx, orgID)
}

func (s *Service) CreateInvitation(ctx context.Context, a Actor, orgID control.ID, email string, role control.Role) (InvitationResult, error) {
	acc, err := s.member(ctx, a, orgID, control.RoleAdmin)
	if err != nil {
		return InvitationResult{}, err
	}
	email = control.NormalizeEmail(email)
	if addr, err := mail.ParseAddress(email); err != nil || addr.Address != email {
		return InvitationResult{}, field("email", "enter an email address such as dana@example.com")
	}
	if role == "" {
		role = acc.org.Settings.DefaultMemberRole
	}
	if !role.Valid() {
		return InvitationResult{}, field("role", "choose viewer, member, admin or owner")
	}
	if role == control.RoleOwner && acc.member.Role != control.RoleOwner {
		return InvitationResult{}, forbidden("forbidden", "only an owner can invite owners")
	}
	if d := acc.org.Settings.AllowedEmailDomains; len(d) > 0 && !slices.Contains(d, email[strings.LastIndex(email, "@")+1:]) {
		return InvitationResult{}, field("email", "only addresses at "+strings.Join(d, ", ")+" can join this organization")
	}
	token, hash := newToken()
	now := s.now()
	inv := control.Invitation{ID: control.NewID(), OrgID: orgID, Email: email, Role: role, TokenHash: hash, InvitedBy: a.User.ID,
		InvitedByName: a.User.Name, Status: control.InvitationPending, CreatedAt: now, ExpiresAt: now.Add(invitationTTL)}
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if u, err := tx.Users().GetByEmail(ctx, email); err == nil {
			if _, err := tx.Members().Get(ctx, orgID, u.ID); err == nil {
				return conflict("conflict", email+" is already a member", map[string]string{"email": "already a member"})
			}
		}
		// A new invitation replaces a pending one for the same address.
		pending, err := tx.Invitations().ListPending(ctx, orgID)
		if err != nil {
			return err
		}
		for _, p := range pending {
			if p.Email == email {
				if err := tx.Invitations().Transition(ctx, orgID, p.ID, control.InvitationPending, control.InvitationRevoked); err != nil {
					return err
				}
			}
		}
		if err := tx.Invitations().Create(ctx, inv); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "invitation.created", "invitation", inv.ID, email+" as "+string(role))
	})
	if err != nil {
		return InvitationResult{}, err
	}
	if s.multiOwner && s.platform != nil && a.OwnerID != "" {
		_ = s.platform.InvitationRoutes().Upsert(ctx, platform.InvitationRoute{
			Hash: hash, OwnerID: a.OwnerID, CreatedAt: now,
		})
	}
	link := s.link(a.Request, "/accept-invite", token)
	res := InvitationResult{Invitation: inv}
	if !s.send(ctx, omail.Invitation(email, a.User.Name, acc.org.Name, string(role), link)) {
		res.Link = link
	}
	return res, nil
}

func (s *Service) RevokeInvitation(ctx context.Context, a Actor, orgID, id control.ID) error {
	if _, err := s.member(ctx, a, orgID, control.RoleAdmin); err != nil {
		return err
	}
	return s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		inv, err := tx.Invitations().Get(ctx, orgID, id)
		if err != nil {
			return fromStore(err, "invitation", nil)
		}
		if inv.Status != control.InvitationPending {
			return conflict("conflict", "this invitation was already "+string(inv.Status), nil)
		}
		if err := tx.Invitations().Transition(ctx, orgID, id, control.InvitationPending, control.InvitationRevoked); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "invitation.revoked", "invitation", id, inv.Email)
	})
}

// InvitationInfo is what the holder of an invitation link may see.
type InvitationInfo struct {
	Email     string
	Role      control.Role
	OrgID     control.ID
	OrgName   string
	InvitedBy string
	ExpiresAt time.Time
}

var errBadInvitation = notFound("invitation (the link is invalid, expired or already used)")

func (s *Service) pendingInvitation(ctx context.Context, st control.Store, token string) (control.Invitation, error) {
	inv, err := st.Invitations().GetByToken(ctx, hashToken(token))
	if errors.Is(err, control.ErrNotFound) || (err == nil && (inv.Status != control.InvitationPending || !inv.ExpiresAt.After(s.now()))) {
		return control.Invitation{}, errBadInvitation
	}
	return inv, err
}

// resolveInvitationStore finds the control store that holds an invitation token.
func (s *Service) resolveInvitationStore(ctx context.Context, token string) (control.Store, error) {
	if !s.multiOwner || s.platform == nil {
		return s.store, nil
	}
	route, err := s.platform.InvitationRoutes().GetByHash(ctx, hashToken(token))
	if errors.Is(err, control.ErrNotFound) {
		return nil, errBadInvitation
	}
	if err != nil {
		return nil, err
	}
	return s.owners.Control(ctx, route.OwnerID)
}

func (s *Service) LookupInvitation(ctx context.Context, token string) (InvitationInfo, error) {
	st, err := s.resolveInvitationStore(ctx, token)
	if err != nil {
		return InvitationInfo{}, err
	}
	inv, err := s.pendingInvitation(ctx, st, token)
	if err != nil {
		return InvitationInfo{}, err
	}
	org, err := st.Organizations().Get(ctx, inv.OrgID)
	if err != nil {
		return InvitationInfo{}, fromStore(err, "invitation", nil)
	}
	return InvitationInfo{Email: inv.Email, Role: inv.Role, OrgID: org.ID, OrgName: org.Name, InvitedBy: inv.InvitedByName, ExpiresAt: inv.ExpiresAt}, nil
}

// AcceptInvitation adds the caller to the organization. The invitation must
// be for the caller's email; accepting it also verifies that email.
func (s *Service) AcceptInvitation(ctx context.Context, a Actor, token string) (SessionView, error) {
	inv, err := s.pendingInvitation(ctx, s.ctl(a), token)
	if err != nil {
		return SessionView{}, err
	}
	if inv.Email != a.User.Email {
		return SessionView{}, forbidden("wrong_account", "this invitation is for "+inv.Email+"; sign in with that account to accept it")
	}
	err = s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if a.User.EmailVerifiedAt.IsZero() {
			now := s.now()
			if _, err := tx.Users().Update(ctx, a.User.ID, control.UserUpdate{EmailVerifiedAt: &now}); err != nil {
				return err
			}
		}
		return s.joinWithInvitation(ctx, tx, a, inv)
	})
	if err != nil {
		return SessionView{}, err
	}
	u, err := s.ctl(a).Users().Get(ctx, a.User.ID)
	if err != nil {
		return SessionView{}, err
	}
	if s.multiOwner && s.platform != nil && a.User.EmailVerifiedAt.IsZero() && !u.EmailVerifiedAt.IsZero() {
		now := u.EmailVerifiedAt
		_, _ = s.platform.Users().Update(ctx, a.User.ID, platform.UserUpdate{EmailVerifiedAt: &now})
	}
	return s.view(ctx, s.ctl(a), u, a.OwnerID)
}

// joinWithInvitation adds the membership (unless it exists) and marks the
// invitation accepted, inside tx.
func (s *Service) joinWithInvitation(ctx context.Context, tx control.Store, a Actor, inv control.Invitation) error {
	if _, err := tx.Members().Get(ctx, inv.OrgID, a.User.ID); errors.Is(err, control.ErrNotFound) {
		if err := tx.Members().Add(ctx, control.Membership{ID: control.NewID(), OrgID: inv.OrgID, UserID: a.User.ID, Role: inv.Role, JoinedAt: s.now()}); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if err := tx.Invitations().Transition(ctx, inv.OrgID, inv.ID, control.InvitationPending, control.InvitationAccepted); err != nil {
		if errors.Is(err, control.ErrConflict) {
			return errBadInvitation
		}
		return err
	}
	return s.audit(ctx, tx, a, inv.OrgID, "invitation.accepted", "user", a.User.ID, a.User.Email)
}

// ---------------------------------------------------------------- audit log

func (s *Service) ListAudit(ctx context.Context, a Actor, orgID, before control.ID, limit int) ([]control.AuditEntry, error) {
	if _, err := s.member(ctx, a, orgID, control.RoleAdmin); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	return s.ctl(a).Audit().List(ctx, orgID, before, limit)
}

// ---------------------------------------------------------------- destinations

func (s *Service) ListDestinations(ctx context.Context, a Actor, orgID control.ID) ([]control.Destination, error) {
	if _, err := s.member(ctx, a, orgID, control.RoleViewer); err != nil {
		return nil, err
	}
	return s.ctl(a).Destinations().List(ctx, orgID)
}

func (s *Service) CreateDestination(ctx context.Context, a Actor, orgID control.ID, typ control.DestinationType, name, target string) (control.Destination, error) {
	if _, err := s.member(ctx, a, orgID, control.RoleAdmin); err != nil {
		return control.Destination{}, err
	}
	name, target = strings.TrimSpace(name), strings.TrimSpace(target)
	fields := map[string]string{}
	if name == "" || runes(name) > 80 {
		fields["name"] = "enter a name (at most 80 characters)"
	}
	switch typ {
	case control.DestinationEmail:
		if addr, err := mail.ParseAddress(target); err != nil || addr.Address != target {
			fields["target"] = "enter an email address"
		}
	case control.DestinationSlack, control.DestinationWebhook:
		if u, err := url.Parse(target); err != nil || u.Scheme != "https" || u.Host == "" {
			fields["target"] = "enter an https:// URL"
		}
	case control.DestinationPagerDuty:
		if len(target) < 20 || len(target) > 64 {
			fields["target"] = "enter the integration key from PagerDuty"
		}
	default:
		fields["type"] = "choose email, slack, webhook or pagerduty"
	}
	if len(fields) > 0 {
		return control.Destination{}, invalid("check the highlighted fields", fields)
	}
	d := control.Destination{ID: control.NewID(), OrgID: orgID, Type: typ, Name: name, Target: target, CreatedAt: s.now()}
	err := s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		if err := tx.Destinations().Create(ctx, d); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "destination.created", "destination", d.ID, name)
	})
	return d, err
}

func (s *Service) DeleteDestination(ctx context.Context, a Actor, orgID, id control.ID) error {
	if _, err := s.member(ctx, a, orgID, control.RoleAdmin); err != nil {
		return err
	}
	return s.ctl(a).WithTx(ctx, func(ctx context.Context, tx control.Store) error {
		d, err := tx.Destinations().Get(ctx, orgID, id)
		if err != nil {
			return fromStore(err, "destination", nil)
		}
		if err := tx.Destinations().Delete(ctx, orgID, id); err != nil {
			return err
		}
		return s.audit(ctx, tx, a, orgID, "destination.deleted", "destination", id, d.Name)
	})
}

// TestDestination will send a test notification once alert delivery exists.
func (s *Service) TestDestination(ctx context.Context, a Actor, orgID, id control.ID) error {
	if _, err := s.member(ctx, a, orgID, control.RoleMember); err != nil {
		return err
	}
	d, err := s.ctl(a).Destinations().Get(ctx, orgID, id)
	if err != nil {
		return fromStore(err, "destination", nil)
	}
	return s.deliver(ctx, d, Notification{
		Title:    "ObserveFlow test notification",
		Text:     fmt.Sprintf("%s sent this test to the destination %q. Alerts from ObserveFlow will arrive here.", a.User.Name, d.Name),
		Severity: "info",
	})
}

// MaskTarget hides the secret part of a destination's target.
func MaskTarget(d control.Destination) string {
	switch d.Type {
	case control.DestinationEmail:
		return d.Target
	case control.DestinationPagerDuty:
		if len(d.Target) > 4 {
			return "••••" + d.Target[len(d.Target)-4:]
		}
		return "••••"
	default:
		if u, err := url.Parse(d.Target); err == nil && u.Host != "" {
			return u.Scheme + "://" + u.Host + "/…"
		}
		return "••••"
	}
}

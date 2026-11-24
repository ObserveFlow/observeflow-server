package httpapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/ObserveFlow/observeflow-server/internal/manage"
	"github.com/ObserveFlow/observeflow-server/internal/setup"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// Request bodies. Their field tags are part of the contract.
type (
	setupRequest struct {
		Name             string `json:"name"`
		Email            string `json:"email"`
		Password         string `json:"password"`
		OrganizationName string `json:"organization_name"`
	}
	signupRequest struct {
		Name            string `json:"name"`
		Email           string `json:"email"`
		Password        string `json:"password"`
		InvitationToken string `json:"invitation_token,omitempty"`
	}
	loginRequest struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	tokenRequest struct {
		Token string `json:"token"`
	}
	emailRequest struct {
		Email string `json:"email"`
	}
	resetRequest struct {
		Token    string `json:"token"`
		Password string `json:"password"`
	}
	nameRequest struct {
		Name string `json:"name"`
	}
	passwordRequest struct {
		CurrentPassword string `json:"current_password"`
		NewPassword     string `json:"new_password"`
	}
	systemRequest struct {
		PublicSignup bool `json:"public_signup"`
	}
	orgSettingsRequest struct {
		RequireEmailVerification *bool     `json:"require_email_verification,omitempty"`
		AllowedEmailDomains      *[]string `json:"allowed_email_domains,omitempty"`
		DefaultMemberRole        *string   `json:"default_member_role,omitempty"`
	}
	orgUpdateRequest struct {
		Name     *string             `json:"name,omitempty"`
		Settings *orgSettingsRequest `json:"settings,omitempty"`
	}
	confirmRequest struct {
		Confirm string `json:"confirm"`
	}
	roleRequest struct {
		Role string `json:"role"`
	}
	invitationRequest struct {
		Email string `json:"email"`
		Role  string `json:"role,omitempty"`
	}
	destinationRequest struct {
		Type   string `json:"type"`
		Name   string `json:"name"`
		Target string `json:"target"`
	}
	projectRequest struct {
		Name        string `json:"name"`
		Description string `json:"description,omitempty"`
	}
	projectUpdateRequest struct {
		Name        *string `json:"name,omitempty"`
		Description *string `json:"description,omitempty"`
	}
	serviceRequest struct {
		Name         string   `json:"name"`
		Description  string   `json:"description,omitempty"`
		Language     string   `json:"language"`
		Framework    string   `json:"framework,omitempty"`
		Environments []string `json:"environments,omitempty"`
	}
	serviceUpdateRequest struct {
		Description *string `json:"description,omitempty"`
		Language    *string `json:"language,omitempty"`
		Framework   *string `json:"framework,omitempty"`
	}
	keyRequest struct {
		EnvironmentID  string   `json:"environment_id"`
		Name           string   `json:"name,omitempty"`
		Kind           string   `json:"kind,omitempty"`
		AllowedOrigins []string `json:"allowed_origins,omitempty"`
	}
	rotateRequest struct {
		ServiceID     string `json:"service_id,omitempty"`
		EnvironmentID string `json:"environment_id,omitempty"`
	}
	ruleRequest struct {
		Name           *string   `json:"name,omitempty"`
		Type           *string   `json:"type,omitempty"`
		ServiceID      *string   `json:"service_id,omitempty"`
		Environment    *string   `json:"environment,omitempty"`
		Threshold      *float64  `json:"threshold,omitempty"`
		WindowMinutes  *int      `json:"window_minutes,omitempty"`
		Severity       *string   `json:"severity,omitempty"`
		DestinationIDs *[]string `json:"destination_ids,omitempty"`
		Enabled        *bool     `json:"enabled,omitempty"`
	}
	issueRequest struct {
		Status     string  `json:"status"`
		AssigneeID *string `json:"assignee_id,omitempty"`
	}
)

func (r ruleRequest) apply(in *manage.RuleInput) {
	if r.Name != nil {
		in.Name = *r.Name
	}
	if r.Type != nil {
		in.Type = control.AlertRuleType(*r.Type)
	}
	if r.ServiceID != nil {
		in.ServiceID = *r.ServiceID
	}
	if r.Environment != nil {
		in.Environment = *r.Environment
	}
	if r.Threshold != nil {
		in.Threshold = *r.Threshold
	}
	if r.WindowMinutes != nil {
		in.WindowMinutes = *r.WindowMinutes
	}
	if r.Severity != nil {
		in.Severity = control.AlertSeverity(*r.Severity)
	}
	if r.DestinationIDs != nil {
		in.DestinationIDs = *r.DestinationIDs
	}
	if r.Enabled != nil {
		in.Enabled = *r.Enabled
	}
}

const (
	viewer = control.RoleViewer
	member = control.RoleMember
	admin  = control.RoleAdmin
	owner  = control.RoleOwner
)

// table lists every endpoint. Paths are relative to Prefix.
func (s *Server) table() []route {
	org := "/orgs/{org}"
	proj := org + "/projects/{project}"
	svc := proj + "/services/{service}"
	notYet := func(c *call) (any, error) {
		if err := s.svc.RequireProject(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project")); err != nil {
			return nil, err
		}
		return nil, &manage.Error{Kind: manage.KindNotImplemented, Code: "not_implemented", Message: "telemetry queries are not available on this server yet"}
	}
	rs := []route{
		// ---- system, setup, auth
		{method: "GET", path: "/system/status", summary: "Installation status", resp: SystemStatus{}, handle: func(c *call) (any, error) {
			st, err := s.svc.Status(c.gin.Request.Context())
			return statusView(st), err
		}},
		{method: "PATCH", path: "/system/settings", auth: session, summary: "Change installation settings (organization owners)", req: systemRequest{}, resp: SystemStatus{}, handle: func(c *call) (any, error) {
			var in systemRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			st, err := s.svc.UpdateSystemSettings(c.gin.Request.Context(), c.actor, in.PublicSignup)
			return statusView(st), err
		}},
		{method: "POST", path: "/setup", limit: "anon", summary: "Create the first administrator", req: setupRequest{}, resp: Session{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in setupRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			v, token, err := s.svc.Setup(c.gin.Request.Context(), c.req, setup.Admin{Name: in.Name, Email: in.Email, Password: in.Password, OrgName: in.OrganizationName})
			if err != nil {
				return nil, err
			}
			c.setSession(token)
			return sessionView(v), nil
		}},
		{method: "POST", path: "/auth/signup", limit: "anon", summary: "Create an account", req: signupRequest{}, resp: Session{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in signupRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			v, token, err := s.svc.Signup(c.gin.Request.Context(), c.req, in.Name, in.Email, in.Password, in.InvitationToken)
			if err != nil {
				return nil, err
			}
			c.setSession(token)
			return sessionView(v), nil
		}},
		{method: "POST", path: "/auth/login", limit: "login", summary: "Sign in", req: loginRequest{}, resp: Session{}, handle: func(c *call) (any, error) {
			var in loginRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			if err := c.limitEmail(in.Email); err != nil {
				return nil, err
			}
			v, token, err := s.svc.Login(c.gin.Request.Context(), c.req, in.Email, in.Password)
			if err != nil {
				return nil, err
			}
			c.setSession(token)
			return sessionView(v), nil
		}},
		{method: "POST", path: "/auth/logout", auth: session, summary: "Sign out", handle: func(c *call) (any, error) {
			c.clearSession()
			return nil, s.svc.Logout(c.gin.Request.Context(), c.actor)
		}},
		{method: "GET", path: "/auth/me", auth: session, summary: "The signed-in user and their organizations", resp: Session{}, handle: func(c *call) (any, error) {
			v, err := s.svc.Me(c.gin.Request.Context(), c.actor)
			return sessionView(v), err
		}},
		{method: "PATCH", path: "/auth/me", auth: session, summary: "Change your name", req: nameRequest{}, resp: Session{}, handle: func(c *call) (any, error) {
			var in nameRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			v, err := s.svc.UpdateProfile(c.gin.Request.Context(), c.actor, in.Name)
			return sessionView(v), err
		}},
		{method: "POST", path: "/auth/password", auth: session, summary: "Change your password (signs out other sessions)", req: passwordRequest{}, handle: func(c *call) (any, error) {
			var in passwordRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			return nil, s.svc.ChangePassword(c.gin.Request.Context(), c.actor, in.CurrentPassword, in.NewPassword)
		}},
		{method: "POST", path: "/auth/verify-email", limit: "anon", summary: "Confirm an email address", req: tokenRequest{}, handle: func(c *call) (any, error) {
			var in tokenRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			return nil, s.svc.VerifyEmail(c.gin.Request.Context(), in.Token)
		}},
		{method: "POST", path: "/auth/verify-email/resend", auth: session, limit: "anon", summary: "Send the verification email again", handle: func(c *call) (any, error) {
			return nil, s.svc.ResendVerification(c.gin.Request.Context(), c.actor)
		}},
		{method: "POST", path: "/auth/password-reset", limit: "anon", summary: "Email a password reset link (always succeeds)", req: emailRequest{}, handle: func(c *call) (any, error) {
			var in emailRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			return nil, s.svc.RequestPasswordReset(c.gin.Request.Context(), c.req, in.Email)
		}},
		{method: "POST", path: "/auth/password-reset/complete", limit: "anon", summary: "Choose a new password with a reset link", req: resetRequest{}, handle: func(c *call) (any, error) {
			var in resetRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			return nil, s.svc.CompletePasswordReset(c.gin.Request.Context(), in.Token, in.Password)
		}},
		{method: "GET", path: "/auth/sessions", auth: session, summary: "Your signed-in sessions", resp: List[SessionInfo]{}, handle: func(c *call) (any, error) {
			l, err := s.svc.ListSessions(c.gin.Request.Context(), c.actor)
			return mapList(l, sessionInfoView), err
		}},
		{method: "DELETE", path: "/auth/sessions/{id}", auth: session, summary: "Sign out one of your sessions", handle: func(c *call) (any, error) {
			return nil, s.svc.RevokeSession(c.gin.Request.Context(), c.actor, c.param("id"))
		}},

		// ---- invitations, public side
		{method: "GET", path: "/invitations/{token}", limit: "anon", summary: "Look up an invitation", resp: InvitationInfo{}, handle: func(c *call) (any, error) {
			info, err := s.svc.LookupInvitation(c.gin.Request.Context(), c.param("token"))
			return InvitationInfo{Email: info.Email, Role: string(info.Role), Organization: OrgRef{ID: info.OrgID, Name: info.OrgName}, InvitedBy: info.InvitedBy, ExpiresAt: info.ExpiresAt}, err
		}},
		{method: "POST", path: "/invitations/{token}/accept", auth: session, summary: "Accept an invitation", resp: Session{}, handle: func(c *call) (any, error) {
			v, err := s.svc.AcceptInvitation(c.gin.Request.Context(), c.actor, c.param("token"))
			return sessionView(v), err
		}},

		// ---- organizations
		{method: "GET", path: "/orgs", auth: session, summary: "Your organizations", resp: List[OrganizationWithRole]{}, handle: func(c *call) (any, error) {
			l, err := s.svc.ListOrgs(c.gin.Request.Context(), c.actor)
			return mapList(l, func(m control.MembershipWithOrg) OrganizationWithRole {
				return OrganizationWithRole{Organization: orgView(m.Organization), Role: string(m.Role)}
			}), err
		}},
		{method: "POST", path: "/orgs", auth: session, summary: "Create an organization", req: nameRequest{}, resp: Organization{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in nameRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			o, err := s.svc.CreateOrg(c.gin.Request.Context(), c.actor, in.Name)
			return orgView(o), err
		}},
		{method: "GET", path: org, auth: session, role: viewer, summary: "An organization", resp: OrganizationWithRole{}, handle: func(c *call) (any, error) {
			o, role, err := s.svc.GetOrg(c.gin.Request.Context(), c.actor, c.param("org"))
			return OrganizationWithRole{Organization: orgView(o), Role: string(role)}, err
		}},
		{method: "PATCH", path: org, auth: session, role: admin, summary: "Change an organization", req: orgUpdateRequest{}, resp: Organization{}, handle: func(c *call) (any, error) {
			var in orgUpdateRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			ch := manage.OrgChanges{Name: in.Name}
			if st := in.Settings; st != nil {
				ch.RequireEmailVerification, ch.AllowedEmailDomains = st.RequireEmailVerification, st.AllowedEmailDomains
				if st.DefaultMemberRole != nil {
					r := control.Role(*st.DefaultMemberRole)
					ch.DefaultMemberRole = &r
				}
			}
			o, err := s.svc.UpdateOrg(c.gin.Request.Context(), c.actor, c.param("org"), ch)
			return orgView(o), err
		}},
		{method: "DELETE", path: org, auth: session, role: owner, summary: "Delete an organization and everything in it", req: confirmRequest{}, handle: func(c *call) (any, error) {
			var in confirmRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			return nil, s.svc.DeleteOrg(c.gin.Request.Context(), c.actor, c.param("org"), in.Confirm)
		}},
		{method: "GET", path: org + "/members", auth: session, role: viewer, summary: "Members", resp: List[Member]{}, handle: func(c *call) (any, error) {
			l, err := s.svc.ListMembers(c.gin.Request.Context(), c.actor, c.param("org"))
			return mapList(l, memberView), err
		}},
		{method: "PATCH", path: org + "/members/{user}", auth: session, role: admin, summary: "Change a member's role", req: roleRequest{}, resp: Member{}, handle: func(c *call) (any, error) {
			var in roleRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			m, err := s.svc.SetRole(c.gin.Request.Context(), c.actor, c.param("org"), c.param("user"), control.Role(in.Role))
			return memberView(m), err
		}},
		{method: "DELETE", path: org + "/members/{user}", auth: session, role: admin, summary: "Remove a member, or leave (any role)", handle: func(c *call) (any, error) {
			return nil, s.svc.RemoveMember(c.gin.Request.Context(), c.actor, c.param("org"), c.param("user"))
		}},
		{method: "GET", path: org + "/invitations", auth: session, role: admin, summary: "Pending invitations", resp: List[Invitation]{}, handle: func(c *call) (any, error) {
			l, err := s.svc.ListInvitations(c.gin.Request.Context(), c.actor, c.param("org"))
			now := s.now()
			return mapList(l, func(i control.Invitation) Invitation { return invitationView(i, now) }), err
		}},
		{method: "POST", path: org + "/invitations", auth: session, role: admin, summary: "Invite someone (link returned when email is not delivered)", req: invitationRequest{}, resp: CreatedInvitation{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in invitationRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			res, err := s.svc.CreateInvitation(c.gin.Request.Context(), c.actor, c.param("org"), in.Email, control.Role(in.Role))
			return CreatedInvitation{Invitation: invitationView(res.Invitation, s.now()), Link: sp(res.Link)}, err
		}},
		{method: "DELETE", path: org + "/invitations/{id}", auth: session, role: admin, summary: "Revoke an invitation", handle: func(c *call) (any, error) {
			return nil, s.svc.RevokeInvitation(c.gin.Request.Context(), c.actor, c.param("org"), c.param("id"))
		}},
		{method: "GET", path: org + "/audit-log", auth: session, role: admin, summary: "Audit log, newest first (?before=<id>&limit=)", resp: AuditPage{}, handle: func(c *call) (any, error) {
			limit, _ := strconv.Atoi(c.gin.Request.URL.Query().Get("limit"))
			if limit <= 0 || limit > 200 {
				limit = 50
			}
			l, err := s.svc.ListAudit(c.gin.Request.Context(), c.actor, c.param("org"), c.gin.Request.URL.Query().Get("before"), limit)
			if err != nil {
				return nil, err
			}
			page := AuditPage{Items: make([]AuditEntry, len(l))}
			for i, e := range l {
				page.Items[i] = AuditEntry{ID: e.ID, OrganizationID: e.OrgID, Actor: e.ActorName, Action: e.Action, Target: e.TargetLabel, CreatedAt: e.CreatedAt, IP: e.IP}
			}
			if len(l) == limit {
				page.NextCursor = &l[len(l)-1].ID
			}
			return page, nil
		}},
		{method: "GET", path: org + "/destinations", auth: session, role: viewer, summary: "Notification destinations (targets masked)", resp: List[Destination]{}, handle: func(c *call) (any, error) {
			l, err := s.svc.ListDestinations(c.gin.Request.Context(), c.actor, c.param("org"))
			return mapList(l, destinationView), err
		}},
		{method: "POST", path: org + "/destinations", auth: session, role: admin, summary: "Add a notification destination", req: destinationRequest{}, resp: Destination{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in destinationRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			d, err := s.svc.CreateDestination(c.gin.Request.Context(), c.actor, c.param("org"), control.DestinationType(in.Type), in.Name, in.Target)
			return destinationView(d), err
		}},
		{method: "DELETE", path: org + "/destinations/{id}", auth: session, role: admin, summary: "Remove a notification destination", handle: func(c *call) (any, error) {
			return nil, s.svc.DeleteDestination(c.gin.Request.Context(), c.actor, c.param("org"), c.param("id"))
		}},
		{method: "POST", path: org + "/destinations/{id}/test", auth: session, role: member, summary: "Send a test notification (not available yet: 501)", handle: func(c *call) (any, error) {
			return nil, s.svc.TestDestination(c.gin.Request.Context(), c.actor, c.param("org"), c.param("id"))
		}},

		// ---- projects
		{method: "GET", path: org + "/projects", auth: session, role: viewer, summary: "Projects", resp: List[Project]{}, handle: func(c *call) (any, error) {
			l, err := s.svc.ListProjects(c.gin.Request.Context(), c.actor, c.param("org"))
			return mapList(l, projectView), err
		}},
		{method: "POST", path: org + "/projects", auth: session, role: admin, summary: "Create a project", req: projectRequest{}, resp: Project{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in projectRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			p, err := s.svc.CreateProject(c.gin.Request.Context(), c.actor, c.param("org"), in.Name, in.Description)
			return projectView(p), err
		}},
		{method: "GET", path: proj, auth: session, role: viewer, summary: "A project", resp: Project{}, handle: func(c *call) (any, error) {
			p, err := s.svc.GetProject(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"))
			return projectView(p), err
		}},
		{method: "PATCH", path: proj, auth: session, role: admin, summary: "Change a project", req: projectUpdateRequest{}, resp: Project{}, handle: func(c *call) (any, error) {
			var in projectUpdateRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			p, err := s.svc.UpdateProject(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), in.Name, in.Description)
			return projectView(p), err
		}},
		{method: "DELETE", path: proj, auth: session, role: admin, summary: "Delete a project and everything in it", req: confirmRequest{}, handle: func(c *call) (any, error) {
			var in confirmRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			return nil, s.svc.DeleteProject(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), in.Confirm)
		}},
		{method: "GET", path: proj + "/services", auth: session, role: viewer, summary: "Services", resp: List[Service]{}, handle: func(c *call) (any, error) {
			l, err := s.svc.ListServices(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"))
			return mapList(l, serviceView), err
		}},
		{method: "POST", path: proj + "/services", auth: session, role: admin, summary: "Add a service", req: serviceRequest{}, resp: Service{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in serviceRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			sv, err := s.svc.CreateService(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"),
				manage.NewService{Name: in.Name, Description: in.Description, Language: in.Language, Framework: in.Framework, Environments: in.Environments})
			return serviceView(sv), err
		}},
		{method: "GET", path: svc, auth: session, role: viewer, summary: "A service", resp: Service{}, handle: func(c *call) (any, error) {
			sv, err := s.svc.GetService(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"))
			return serviceView(sv), err
		}},
		{method: "PATCH", path: svc, auth: session, role: admin, summary: "Change a service (its name cannot change)", req: serviceUpdateRequest{}, resp: Service{}, handle: func(c *call) (any, error) {
			var in serviceUpdateRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			sv, err := s.svc.UpdateService(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"), in.Description, in.Language, in.Framework)
			return serviceView(sv), err
		}},
		{method: "DELETE", path: svc, auth: session, role: admin, summary: "Delete a service, its environments and keys", handle: func(c *call) (any, error) {
			return nil, s.svc.DeleteService(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"))
		}},
		{method: "GET", path: svc + "/environments", auth: session, role: viewer, summary: "Environments", resp: List[Environment]{}, handle: func(c *call) (any, error) {
			l, err := s.svc.ListEnvironments(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"))
			return mapList(l, envView), err
		}},
		{method: "POST", path: svc + "/environments", auth: session, role: admin, summary: "Add an environment", req: nameRequest{}, resp: Environment{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in nameRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			e, err := s.svc.CreateEnvironment(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"), in.Name)
			return envView(e), err
		}},
		{method: "DELETE", path: svc + "/environments/{env}", auth: session, role: admin, summary: "Remove an environment (409 while it has active keys)", handle: func(c *call) (any, error) {
			return nil, s.svc.DeleteEnvironment(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"), c.param("env"))
		}},
		{method: "POST", path: svc + "/api-keys", auth: session, role: admin, summary: "Create an ingestion key (the secret is returned only here)", req: keyRequest{}, resp: CreatedAPIKey{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in keyRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			k, err := s.svc.CreateKey(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"),
				manage.NewKey{EnvironmentID: in.EnvironmentID, Name: in.Name, Kind: control.KeyKind(in.Kind), AllowedOrigins: in.AllowedOrigins})
			return CreatedAPIKey{APIKey: keyView(k.Key), Secret: k.Secret}, err
		}},
		{method: "GET", path: proj + "/api-keys", auth: session, role: viewer, summary: "API keys (?service=<id>); never includes secrets", resp: List[APIKey]{}, handle: func(c *call) (any, error) {
			l, err := s.svc.ListKeys(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.gin.Request.URL.Query().Get("service"))
			return mapList(l, keyView), err
		}},
		{method: "POST", path: proj + "/api-keys/{key}/revoke", auth: session, role: admin, summary: "Revoke a key", resp: APIKey{}, handle: func(c *call) (any, error) {
			k, err := s.svc.RevokeKey(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("key"))
			return keyView(k), err
		}},
		{method: "POST", path: proj + "/api-keys/{key}/rotate", auth: session, role: admin, summary: "Replace a key and revoke it; a legacy key needs service_id and environment_id", req: rotateRequest{}, resp: CreatedAPIKey{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in rotateRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			k, err := s.svc.RotateKey(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("key"), in.ServiceID, in.EnvironmentID)
			return CreatedAPIKey{APIKey: keyView(k.Key), Secret: k.Secret}, err
		}},
		{method: "GET", path: proj + "/alert-rules", auth: session, role: viewer, summary: "Alert rules", resp: List[AlertRule]{}, handle: func(c *call) (any, error) {
			l, err := s.svc.ListRules(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"))
			return mapList(l, ruleView), err
		}},
		{method: "POST", path: proj + "/alert-rules", auth: session, role: member, summary: "Create an alert rule", req: ruleRequest{}, resp: AlertRule{}, status: http.StatusCreated, handle: func(c *call) (any, error) {
			var in ruleRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			ri := manage.RuleInput{Enabled: true}
			in.apply(&ri)
			r, err := s.svc.CreateRule(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), ri)
			return ruleView(r), err
		}},
		{method: "PATCH", path: proj + "/alert-rules/{rule}", auth: session, role: member, summary: "Change an alert rule", req: ruleRequest{}, resp: AlertRule{}, handle: func(c *call) (any, error) {
			var in ruleRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			r, err := s.svc.UpdateRule(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("rule"), in.apply)
			return ruleView(r), err
		}},
		{method: "DELETE", path: proj + "/alert-rules/{rule}", auth: session, role: member, summary: "Delete an alert rule", handle: func(c *call) (any, error) {
			return nil, s.svc.DeleteRule(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("rule"))
		}},
		{method: "GET", path: proj + "/issues", auth: session, role: viewer, summary: "Triage state of issues (?fingerprint=a,b); untriaged ones are left out", resp: List[IssueState]{}, handle: func(c *call) (any, error) {
			var fps []string
			for f := range strings.SplitSeq(c.gin.Request.URL.Query().Get("fingerprint"), ",") {
				if f = strings.TrimSpace(f); f != "" {
					fps = append(fps, f)
				}
			}
			l, err := s.svc.IssueStates(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), fps)
			return mapList(l, issueView), err
		}},
		{method: "PUT", path: proj + "/issues/{fingerprint}", auth: session, role: member, summary: "Set an issue's status and assignee", req: issueRequest{}, resp: IssueState{}, handle: func(c *call) (any, error) {
			var in issueRequest
			if err := c.decode(&in); err != nil {
				return nil, err
			}
			assignee := ""
			if in.AssigneeID != nil {
				assignee = *in.AssigneeID
			}
			st, err := s.svc.SetIssueState(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("fingerprint"), control.IssueStatus(in.Status), assignee)
			return issueView(st), err
		}},
		{method: "GET", path: org + "/usage", auth: session, role: viewer, summary: "Ingestion usage (telemetry query API, not available yet: 501)", handle: func(c *call) (any, error) {
			if err := s.svc.RequireMember(c.gin.Request.Context(), c.actor, c.param("org"), viewer); err != nil {
				return nil, err
			}
			return nil, &manage.Error{Kind: manage.KindNotImplemented, Code: "not_implemented", Message: "telemetry queries are not available on this server yet"}
		}},
		{method: "GET", path: "/openapi.json", summary: "This API's OpenAPI document", handle: func(c *call) (any, error) {
			return s.OpenAPI(), nil
		}},
	}
	// Telemetry queries share this API's prefix and access rules; their
	// design comes separately (docs/management_api.md §1).
	for _, p := range []string{"/overview", "/logs", "/logs/histogram", "/errors", "/errors/{issue}", "/errors/{issue}/events", "/events/{event}", "/traces", "/traces/{trace}", "/metrics", "/alerts/history"} {
		rs = append(rs, route{method: "GET", path: proj + p, auth: session, role: viewer, summary: "Telemetry query (not available yet: 501)", handle: notYet})
	}
	return rs
}

package httpapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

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

// mount registers every management API endpoint on g (when non-nil) and
// rebuilds s.routes for OpenAPI. Paths use OpenAPI braces; Gin sees :params.
func (s *Server) mount(g *gin.RouterGroup) {
	r := s.rootGroup(g)

	system := r.Group("/system")
	{
		system.GET("/status", route{summary: "Installation status", resp: SystemStatus{}}, s.handleSystemStatus)
		system.PATCH("/settings", route{auth: session, summary: "Change installation settings (organization owners)", req: systemRequest{}, resp: SystemStatus{}}, s.handleUpdateSystemSettings)
	}

	r.POST("/setup", route{limit: "anon", summary: "Create the first administrator", req: setupRequest{}, resp: Session{}, status: http.StatusCreated}, s.handleSetup)

	auth := r.Group("/auth")
	{
		auth.POST("/signup", route{limit: "anon", summary: "Create an account", req: signupRequest{}, resp: Session{}, status: http.StatusCreated}, s.handleSignup)
		auth.POST("/login", route{limit: "login", summary: "Sign in", req: loginRequest{}, resp: Session{}}, s.handleLogin)
		auth.POST("/logout", route{auth: session, summary: "Sign out"}, s.handleLogout)
		auth.GET("/me", route{auth: session, summary: "The signed-in user and their organizations", resp: Session{}}, s.handleMe)
		auth.PATCH("/me", route{auth: session, summary: "Change your name", req: nameRequest{}, resp: Session{}}, s.handleUpdateProfile)
		auth.POST("/password", route{auth: session, summary: "Change your password (signs out other sessions)", req: passwordRequest{}}, s.handleChangePassword)
		auth.POST("/verify-email", route{limit: "anon", summary: "Confirm an email address", req: tokenRequest{}}, s.handleVerifyEmail)
		auth.POST("/verify-email/resend", route{auth: session, limit: "anon", summary: "Send the verification email again"}, s.handleResendVerification)
		auth.POST("/password-reset", route{limit: "anon", summary: "Email a password reset link (always succeeds)", req: emailRequest{}}, s.handleRequestPasswordReset)
		auth.POST("/password-reset/complete", route{limit: "anon", summary: "Choose a new password with a reset link", req: resetRequest{}}, s.handleCompletePasswordReset)
		sessions := auth.Group("/sessions")
		{
			sessions.GET("", route{auth: session, summary: "Your signed-in sessions", resp: List[SessionInfo]{}}, s.handleListSessions)
			sessions.DELETE("/{id}", route{auth: session, summary: "Sign out one of your sessions"}, s.handleRevokeSession)
		}
	}

	invitations := r.Group("/invitations")
	{
		invitations.GET("/{token}", route{limit: "anon", summary: "Look up an invitation", resp: InvitationInfo{}}, s.handleLookupInvitation)
		invitations.POST("/{token}/accept", route{auth: session, summary: "Accept an invitation", resp: Session{}}, s.handleAcceptInvitation)
	}

	orgs := r.Group("/orgs")
	{
		orgs.GET("", route{auth: session, summary: "Your organizations", resp: List[OrganizationWithRole]{}}, s.handleListOrgs)
		orgs.POST("", route{auth: session, summary: "Create an organization", req: nameRequest{}, resp: Organization{}, status: http.StatusCreated}, s.handleCreateOrg)

		org := orgs.Group("/{org}")
		{
			org.GET("", route{auth: session, role: viewer, summary: "An organization", resp: OrganizationWithRole{}}, s.handleGetOrg)
			org.PATCH("", route{auth: session, role: admin, summary: "Change an organization", req: orgUpdateRequest{}, resp: Organization{}}, s.handleUpdateOrg)
			org.DELETE("", route{auth: session, role: owner, summary: "Delete an organization and everything in it", req: confirmRequest{}}, s.handleDeleteOrg)

			members := org.Group("/members")
			{
				members.GET("", route{auth: session, role: viewer, summary: "Members", resp: List[Member]{}}, s.handleListMembers)
				members.PATCH("/{user}", route{auth: session, role: admin, summary: "Change a member's role", req: roleRequest{}, resp: Member{}}, s.handleSetRole)
				members.DELETE("/{user}", route{auth: session, role: admin, summary: "Remove a member, or leave (any role)"}, s.handleRemoveMember)
			}

			orgInvites := org.Group("/invitations")
			{
				orgInvites.GET("", route{auth: session, role: admin, summary: "Pending invitations", resp: List[Invitation]{}}, s.handleListInvitations)
				orgInvites.POST("", route{auth: session, role: admin, summary: "Invite someone (link returned when email is not delivered)", req: invitationRequest{}, resp: CreatedInvitation{}, status: http.StatusCreated}, s.handleCreateInvitation)
				orgInvites.DELETE("/{id}", route{auth: session, role: admin, summary: "Revoke an invitation"}, s.handleRevokeInvitation)
			}

			org.GET("/audit-log", route{auth: session, role: admin, summary: "Audit log, newest first (?before=<id>&limit=)", resp: AuditPage{}}, s.handleListAudit)

			destinations := org.Group("/destinations")
			{
				destinations.GET("", route{auth: session, role: viewer, summary: "Notification destinations (targets masked)", resp: List[Destination]{}}, s.handleListDestinations)
				destinations.POST("", route{auth: session, role: admin, summary: "Add a notification destination", req: destinationRequest{}, resp: Destination{}, status: http.StatusCreated}, s.handleCreateDestination)
				destinations.DELETE("/{id}", route{auth: session, role: admin, summary: "Remove a notification destination"}, s.handleDeleteDestination)
				destinations.POST("/{id}/test", route{auth: session, role: member, summary: "Send a test notification to a destination"}, s.handleTestDestination)
			}

			org.GET("/usage", route{auth: session, role: viewer, summary: "Events ingested per UTC day (?days=1..31, default 14)", resp: UsageResponse{}}, s.handleOrgUsage)

			projects := org.Group("/projects")
			{
				projects.GET("", route{auth: session, role: viewer, summary: "Projects", resp: List[Project]{}}, s.handleListProjects)
				projects.POST("", route{auth: session, role: admin, summary: "Create a project", req: projectRequest{}, resp: Project{}, status: http.StatusCreated}, s.handleCreateProject)

				project := projects.Group("/{project}")
				{
					project.GET("", route{auth: session, role: viewer, summary: "A project", resp: Project{}}, s.handleGetProject)
					project.PATCH("", route{auth: session, role: admin, summary: "Change a project", req: projectUpdateRequest{}, resp: Project{}}, s.handleUpdateProject)
					project.DELETE("", route{auth: session, role: admin, summary: "Delete a project and everything in it", req: confirmRequest{}}, s.handleDeleteProject)

					services := project.Group("/services")
					{
						services.GET("", route{auth: session, role: viewer, summary: "Services", resp: List[Service]{}}, s.handleListServices)
						services.POST("", route{auth: session, role: admin, summary: "Add a service", req: serviceRequest{}, resp: Service{}, status: http.StatusCreated}, s.handleCreateService)

						service := services.Group("/{service}")
						{
							service.GET("", route{auth: session, role: viewer, summary: "A service", resp: Service{}}, s.handleGetService)
							service.PATCH("", route{auth: session, role: admin, summary: "Change a service (its name cannot change)", req: serviceUpdateRequest{}, resp: Service{}}, s.handleUpdateService)
							service.DELETE("", route{auth: session, role: admin, summary: "Delete a service, its environments and keys"}, s.handleDeleteService)

							envs := service.Group("/environments")
							{
								envs.GET("", route{auth: session, role: viewer, summary: "Environments", resp: List[Environment]{}}, s.handleListEnvironments)
								envs.POST("", route{auth: session, role: admin, summary: "Add an environment", req: nameRequest{}, resp: Environment{}, status: http.StatusCreated}, s.handleCreateEnvironment)
								envs.DELETE("/{env}", route{auth: session, role: admin, summary: "Remove an environment (409 while it has active keys)"}, s.handleDeleteEnvironment)
							}

							service.POST("/api-keys", route{auth: session, role: admin, summary: "Create an ingestion key (the secret is returned only here)", req: keyRequest{}, resp: CreatedAPIKey{}, status: http.StatusCreated}, s.handleCreateKey)
							service.POST("/test-event", route{auth: session, role: member, summary: "Store a test log line and error from the service, as its SDK would", req: testEventRequest{}, resp: TestEventResult{}}, s.handleTestEvent)
						}
					}

					keys := project.Group("/api-keys")
					{
						keys.GET("", route{auth: session, role: viewer, summary: "API keys (?service=<id>); never includes secrets", resp: List[APIKey]{}}, s.handleListKeys)
						keys.POST("/{key}/revoke", route{auth: session, role: admin, summary: "Revoke a key", resp: APIKey{}}, s.handleRevokeKey)
						keys.POST("/{key}/rotate", route{auth: session, role: admin, summary: "Replace a key and revoke it; a legacy key needs service_id and environment_id", req: rotateRequest{}, resp: CreatedAPIKey{}, status: http.StatusCreated}, s.handleRotateKey)
					}

					rules := project.Group("/alert-rules")
					{
						rules.GET("", route{auth: session, role: viewer, summary: "Alert rules", resp: List[AlertRule]{}}, s.handleListRules)
						rules.POST("", route{auth: session, role: member, summary: "Create an alert rule", req: ruleRequest{}, resp: AlertRule{}, status: http.StatusCreated}, s.handleCreateRule)
						rules.PATCH("/{rule}", route{auth: session, role: member, summary: "Change an alert rule", req: ruleRequest{}, resp: AlertRule{}}, s.handleUpdateRule)
						rules.DELETE("/{rule}", route{auth: session, role: member, summary: "Delete an alert rule"}, s.handleDeleteRule)
					}

					issues := project.Group("/issues")
					{
						issues.GET("", route{auth: session, role: viewer, summary: "Triage state of issues (?fingerprint=a,b); untriaged ones are left out", resp: List[IssueState]{}}, s.handleIssueStates)
						issues.PUT("/{fingerprint}", route{auth: session, role: member, summary: "Set an issue's status and assignee", req: issueRequest{}, resp: IssueState{}}, s.handleSetIssueState)
					}

					// Telemetry queries take from and to (epoch ms; default: the
					// last 24 hours), and service_id and environment filters,
					// comma-separated or repeated.
					project.GET("/overview", route{auth: session, role: viewer, summary: "Project overview (?environment=&service_id=)", resp: OverviewResponse{}}, s.handleOverview)
					logs := project.Group("/logs")
					{
						logs.GET("", route{auth: session, role: viewer, summary: "Log lines, newest first (?severity=&q=&trace_id=&span_id=&cursor=&limit=)", resp: Page[LogEntry]{}}, s.handleLogs)
						logs.GET("/histogram", route{auth: session, role: viewer, summary: "Log lines per time bucket and severity (?severity=)", resp: LogHistogram{}}, s.handleLogHistogram)
					}
					errs := project.Group("/errors")
					{
						errs.GET("", route{auth: session, role: viewer, summary: "Issues seen in the range (?status=&q=&sort=last_seen|first_seen|count&cursor=&limit=)", resp: Page[Issue]{}}, s.handleIssues)
						errs.GET("/{issue}", route{auth: session, role: viewer, summary: "An issue; count and trend cover the range", resp: Issue{}}, s.handleIssue)
						errs.GET("/{issue}/events", route{auth: session, role: viewer, summary: "An issue's occurrences, newest first (?environment=&cursor=&limit=; default range: 7 days)", resp: Page[ErrorEvent]{}}, s.handleIssueEvents)
					}
					project.GET("/events/{event}", route{auth: session, role: viewer, summary: "One event", resp: ErrorEvent{}}, s.handleEvent)
					traces := project.Group("/traces")
					{
						traces.GET("", route{auth: session, role: viewer, summary: "Traces with a span starting in the range, newest first (?status=ok|error&min_duration=<ms>&q=&cursor=&limit=)", resp: Page[TraceSummary]{}}, s.handleTraces)
						traces.GET("/{trace}", route{auth: session, role: viewer, summary: "A trace's spans and the errors reported in it", resp: Trace{}}, s.handleTrace)
					}
					project.GET("/metrics", route{auth: session, role: viewer, summary: "Request rate, error rate and latency from traces; CPU, memory and custom metrics from OTLP metrics", resp: MetricsResponse{}}, s.handleMetrics)
					project.GET("/alerts/history", route{auth: session, role: viewer, summary: "When alert rules fired, newest first", resp: []AlertEvent{}}, s.handleAlertHistory)
				}
			}
		}
	}

	r.GET("/openapi.json", route{summary: "This API's OpenAPI document"}, s.handleOpenAPI)
}

func (s *Server) handleSystemStatus(c *call) (any, error) {
	st, err := s.svc.Status(c.gin.Request.Context())
	return statusView(st), err
}

func (s *Server) handleUpdateSystemSettings(c *call) (any, error) {
	var in systemRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	st, err := s.svc.UpdateSystemSettings(c.gin.Request.Context(), c.actor, in.PublicSignup)
	return statusView(st), err
}

func (s *Server) handleSetup(c *call) (any, error) {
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
}

func (s *Server) handleSignup(c *call) (any, error) {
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
}

func (s *Server) handleLogin(c *call) (any, error) {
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
}

func (s *Server) handleLogout(c *call) (any, error) {
	c.clearSession()
	return nil, s.svc.Logout(c.gin.Request.Context(), c.actor)
}

func (s *Server) handleMe(c *call) (any, error) {
	v, err := s.svc.Me(c.gin.Request.Context(), c.actor)
	return sessionView(v), err
}

func (s *Server) handleUpdateProfile(c *call) (any, error) {
	var in nameRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	v, err := s.svc.UpdateProfile(c.gin.Request.Context(), c.actor, in.Name)
	return sessionView(v), err
}

func (s *Server) handleChangePassword(c *call) (any, error) {
	var in passwordRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	return nil, s.svc.ChangePassword(c.gin.Request.Context(), c.actor, in.CurrentPassword, in.NewPassword)
}

func (s *Server) handleVerifyEmail(c *call) (any, error) {
	var in tokenRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	return nil, s.svc.VerifyEmail(c.gin.Request.Context(), in.Token)
}

func (s *Server) handleResendVerification(c *call) (any, error) {
	return nil, s.svc.ResendVerification(c.gin.Request.Context(), c.actor)
}

func (s *Server) handleRequestPasswordReset(c *call) (any, error) {
	var in emailRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	return nil, s.svc.RequestPasswordReset(c.gin.Request.Context(), c.req, in.Email)
}

func (s *Server) handleCompletePasswordReset(c *call) (any, error) {
	var in resetRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	return nil, s.svc.CompletePasswordReset(c.gin.Request.Context(), in.Token, in.Password)
}

func (s *Server) handleListSessions(c *call) (any, error) {
	l, err := s.svc.ListSessions(c.gin.Request.Context(), c.actor)
	return mapList(l, sessionInfoView), err
}

func (s *Server) handleRevokeSession(c *call) (any, error) {
	return nil, s.svc.RevokeSession(c.gin.Request.Context(), c.actor, c.param("id"))
}

func (s *Server) handleLookupInvitation(c *call) (any, error) {
	info, err := s.svc.LookupInvitation(c.gin.Request.Context(), c.param("token"))
	return InvitationInfo{Email: info.Email, Role: string(info.Role), Organization: OrgRef{ID: info.OrgID, Name: info.OrgName}, InvitedBy: info.InvitedBy, ExpiresAt: info.ExpiresAt}, err
}

func (s *Server) handleAcceptInvitation(c *call) (any, error) {
	v, err := s.svc.AcceptInvitation(c.gin.Request.Context(), c.actor, c.param("token"))
	return sessionView(v), err
}

func (s *Server) handleListOrgs(c *call) (any, error) {
	l, err := s.svc.ListOrgs(c.gin.Request.Context(), c.actor)
	return mapList(l, func(m control.MembershipWithOrg) OrganizationWithRole {
		return OrganizationWithRole{Organization: orgView(m.Organization), Role: string(m.Role)}
	}), err
}

func (s *Server) handleCreateOrg(c *call) (any, error) {
	var in nameRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	o, err := s.svc.CreateOrg(c.gin.Request.Context(), c.actor, in.Name)
	return orgView(o), err
}

func (s *Server) handleGetOrg(c *call) (any, error) {
	o, role, err := s.svc.GetOrg(c.gin.Request.Context(), c.actor, c.param("org"))
	return OrganizationWithRole{Organization: orgView(o), Role: string(role)}, err
}

func (s *Server) handleUpdateOrg(c *call) (any, error) {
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
}

func (s *Server) handleDeleteOrg(c *call) (any, error) {
	var in confirmRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	return nil, s.svc.DeleteOrg(c.gin.Request.Context(), c.actor, c.param("org"), in.Confirm)
}

func (s *Server) handleListMembers(c *call) (any, error) {
	l, err := s.svc.ListMembers(c.gin.Request.Context(), c.actor, c.param("org"))
	return mapList(l, memberView), err
}

func (s *Server) handleSetRole(c *call) (any, error) {
	var in roleRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	m, err := s.svc.SetRole(c.gin.Request.Context(), c.actor, c.param("org"), c.param("user"), control.Role(in.Role))
	return memberView(m), err
}

func (s *Server) handleRemoveMember(c *call) (any, error) {
	return nil, s.svc.RemoveMember(c.gin.Request.Context(), c.actor, c.param("org"), c.param("user"))
}

func (s *Server) handleListInvitations(c *call) (any, error) {
	l, err := s.svc.ListInvitations(c.gin.Request.Context(), c.actor, c.param("org"))
	now := s.now()
	return mapList(l, func(i control.Invitation) Invitation { return invitationView(i, now) }), err
}

func (s *Server) handleCreateInvitation(c *call) (any, error) {
	var in invitationRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	res, err := s.svc.CreateInvitation(c.gin.Request.Context(), c.actor, c.param("org"), in.Email, control.Role(in.Role))
	return CreatedInvitation{Invitation: invitationView(res.Invitation, s.now()), Link: sp(res.Link)}, err
}

func (s *Server) handleRevokeInvitation(c *call) (any, error) {
	return nil, s.svc.RevokeInvitation(c.gin.Request.Context(), c.actor, c.param("org"), c.param("id"))
}

func (s *Server) handleListAudit(c *call) (any, error) {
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
}

func (s *Server) handleListDestinations(c *call) (any, error) {
	l, err := s.svc.ListDestinations(c.gin.Request.Context(), c.actor, c.param("org"))
	return mapList(l, destinationView), err
}

func (s *Server) handleCreateDestination(c *call) (any, error) {
	var in destinationRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	d, err := s.svc.CreateDestination(c.gin.Request.Context(), c.actor, c.param("org"), control.DestinationType(in.Type), in.Name, in.Target)
	return destinationView(d), err
}

func (s *Server) handleDeleteDestination(c *call) (any, error) {
	return nil, s.svc.DeleteDestination(c.gin.Request.Context(), c.actor, c.param("org"), c.param("id"))
}

func (s *Server) handleTestDestination(c *call) (any, error) {
	return nil, s.svc.TestDestination(c.gin.Request.Context(), c.actor, c.param("org"), c.param("id"))
}

func (s *Server) handleListProjects(c *call) (any, error) {
	l, err := s.svc.ListProjects(c.gin.Request.Context(), c.actor, c.param("org"))
	return mapList(l, projectView), err
}

func (s *Server) handleCreateProject(c *call) (any, error) {
	var in projectRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	p, err := s.svc.CreateProject(c.gin.Request.Context(), c.actor, c.param("org"), in.Name, in.Description)
	return projectView(p), err
}

func (s *Server) handleGetProject(c *call) (any, error) {
	p, err := s.svc.GetProject(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"))
	return projectView(p), err
}

func (s *Server) handleUpdateProject(c *call) (any, error) {
	var in projectUpdateRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	p, err := s.svc.UpdateProject(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), in.Name, in.Description)
	return projectView(p), err
}

func (s *Server) handleDeleteProject(c *call) (any, error) {
	var in confirmRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	return nil, s.svc.DeleteProject(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), in.Confirm)
}

func (s *Server) handleListServices(c *call) (any, error) {
	l, err := s.svc.ListServices(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"))
	return mapList(l, serviceView), err
}

func (s *Server) handleCreateService(c *call) (any, error) {
	var in serviceRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	sv, err := s.svc.CreateService(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"),
		manage.NewService{Name: in.Name, Description: in.Description, Language: in.Language, Framework: in.Framework, Environments: in.Environments})
	return serviceView(sv), err
}

func (s *Server) handleGetService(c *call) (any, error) {
	sv, err := s.svc.GetService(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"))
	return serviceView(sv), err
}

func (s *Server) handleUpdateService(c *call) (any, error) {
	var in serviceUpdateRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	sv, err := s.svc.UpdateService(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"), in.Description, in.Language, in.Framework)
	return serviceView(sv), err
}

func (s *Server) handleDeleteService(c *call) (any, error) {
	return nil, s.svc.DeleteService(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"))
}

func (s *Server) handleListEnvironments(c *call) (any, error) {
	l, err := s.svc.ListEnvironments(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"))
	return mapList(l, envView), err
}

func (s *Server) handleCreateEnvironment(c *call) (any, error) {
	var in nameRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	e, err := s.svc.CreateEnvironment(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"), in.Name)
	return envView(e), err
}

func (s *Server) handleDeleteEnvironment(c *call) (any, error) {
	return nil, s.svc.DeleteEnvironment(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"), c.param("env"))
}

func (s *Server) handleCreateKey(c *call) (any, error) {
	var in keyRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	k, err := s.svc.CreateKey(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("service"),
		manage.NewKey{EnvironmentID: in.EnvironmentID, Name: in.Name, Kind: control.KeyKind(in.Kind), AllowedOrigins: in.AllowedOrigins})
	return CreatedAPIKey{APIKey: keyView(k.Key), Secret: k.Secret}, err
}

func (s *Server) handleListKeys(c *call) (any, error) {
	l, err := s.svc.ListKeys(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.gin.Request.URL.Query().Get("service"))
	return mapList(l, keyView), err
}

func (s *Server) handleRevokeKey(c *call) (any, error) {
	k, err := s.svc.RevokeKey(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("key"))
	return keyView(k), err
}

func (s *Server) handleRotateKey(c *call) (any, error) {
	var in rotateRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	k, err := s.svc.RotateKey(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("key"), in.ServiceID, in.EnvironmentID)
	return CreatedAPIKey{APIKey: keyView(k.Key), Secret: k.Secret}, err
}

func (s *Server) handleListRules(c *call) (any, error) {
	ctx := c.gin.Request.Context()
	l, err := s.svc.ListRules(ctx, c.actor, c.param("org"), c.param("project"))
	if err != nil {
		return nil, err
	}
	firing, err := s.svc.FiringRules(ctx, c.actor, c.param("org"), c.param("project"))
	if err != nil {
		return nil, err
	}
	return mapList(l, func(r control.AlertRule) AlertRule { return ruleView(r, firing[r.ID]) }), nil
}

func (s *Server) handleCreateRule(c *call) (any, error) {
	var in ruleRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	ri := manage.RuleInput{Enabled: true}
	in.apply(&ri)
	r, err := s.svc.CreateRule(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), ri)
	return ruleView(r, false), err
}

func (s *Server) handleUpdateRule(c *call) (any, error) {
	var in ruleRequest
	if err := c.decode(&in); err != nil {
		return nil, err
	}
	ctx := c.gin.Request.Context()
	r, err := s.svc.UpdateRule(ctx, c.actor, c.param("org"), c.param("project"), c.param("rule"), in.apply)
	if err != nil {
		return nil, err
	}
	firing, err := s.svc.FiringRules(ctx, c.actor, c.param("org"), c.param("project"))
	return ruleView(r, firing[r.ID]), err
}

func (s *Server) handleDeleteRule(c *call) (any, error) {
	return nil, s.svc.DeleteRule(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), c.param("rule"))
}

func (s *Server) handleIssueStates(c *call) (any, error) {
	var fps []string
	for f := range strings.SplitSeq(c.gin.Request.URL.Query().Get("fingerprint"), ",") {
		if f = strings.TrimSpace(f); f != "" {
			fps = append(fps, f)
		}
	}
	l, err := s.svc.IssueStates(c.gin.Request.Context(), c.actor, c.param("org"), c.param("project"), fps)
	return mapList(l, issueView), err
}

func (s *Server) handleSetIssueState(c *call) (any, error) {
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
}

func (s *Server) handleOpenAPI(c *call) (any, error) {
	return s.OpenAPI(), nil
}

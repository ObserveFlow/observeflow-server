package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

func (s *Store) Installation() control.InstallationRepo { return installationRepo{s} }
func (s *Store) Users() control.Users                   { return users{s} }
func (s *Store) Sessions() control.Sessions             { return sessions{s} }
func (s *Store) Tokens() control.Tokens                 { return tokens{s} }
func (s *Store) Organizations() control.Organizations   { return organizations{s} }
func (s *Store) Members() control.Members               { return members{s} }
func (s *Store) Invitations() control.Invitations       { return invitations{s} }
func (s *Store) Projects() control.Projects             { return projects{s} }
func (s *Store) Services() control.Services             { return services{s} }
func (s *Store) Environments() control.Environments     { return environments{s} }
func (s *Store) APIKeys() control.APIKeys               { return apiKeys{s} }
func (s *Store) AlertRules() control.AlertRules         { return alertRules{s} }
func (s *Store) Destinations() control.Destinations     { return destinations{s} }
func (s *Store) IssueStates() control.IssueStates       { return issueStates{s} }
func (s *Store) AlertIncidents() control.AlertIncidents { return alertIncidents{s} }
func (s *Store) Leases() control.Leases                 { return leases{s} }
func (s *Store) Audit() control.AuditLog                { return auditLog{s} }

// ---------------------------------------------------------------- helpers

// d builds a bson.D from key, value pairs.
func d(kv ...any) bson.D {
	out := make(bson.D, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		out = append(out, bson.E{Key: kv[i].(string), Value: kv[i+1]})
	}
	return out
}

func byID(id string) bson.D                    { return d("_id", id) }
func scoped(orgID, id string) bson.D           { return d("_id", id, "org_id", orgID) }
func set(fields bson.D) bson.D                 { return d("$set", fields) }
func notRevoked() bson.E                       { return bson.E{Key: "revoked_at", Value: d("$exists", false)} }
func now() time.Time                           { return time.Now().UTC() }
func oldestFirst() *options.FindOptionsBuilder { return options.Find().SetSort(d("_id", 1)) }

func findOne[T any](ctx context.Context, c *mongo.Collection, filter bson.D) (T, error) {
	var doc T
	err := notFound(c.FindOne(ctx, filter).Decode(&doc))
	return doc, err
}

func findAll[T any, R any](ctx context.Context, c *mongo.Collection, filter bson.D, opts *options.FindOptionsBuilder, conv func(T) R) ([]R, error) {
	cur, err := c.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var docs []T
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}
	var out []R
	for _, doc := range docs {
		out = append(out, conv(doc))
	}
	return out, nil
}

// updateOne applies update to the document matching filter and returns it,
// or ErrNotFound.
func updateOne[T any](ctx context.Context, c *mongo.Collection, filter, update bson.D) (T, error) {
	var doc T
	err := c.FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&doc)
	return doc, notFound(err)
}

func deleteOne(ctx context.Context, c *mongo.Collection, filter bson.D) error {
	res, err := c.DeleteOne(ctx, filter)
	if err != nil {
		return err
	}
	if res.DeletedCount == 0 {
		return control.ErrNotFound
	}
	return nil
}

// deleteMany deletes the matching documents from each collection.
func (s *Store) deleteMany(ctx context.Context, filter bson.D, colls ...string) error {
	for _, coll := range colls {
		if _, err := s.c(coll).DeleteMany(ctx, filter); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------- installation

type installationRepo struct{ s *Store }

func (r installationRepo) Get(ctx context.Context) (control.Installation, error) {
	doc, err := findOne[installationDoc](ctx, r.s.c(collInstallation), byID(installationID))
	if errors.Is(err, control.ErrNotFound) {
		return control.Installation{}, nil
	}
	return control.Installation{InitializedAt: tv(doc.InitializedAt), PublicSignup: doc.PublicSignup}, err
}

func (r installationRepo) MarkInitialized(ctx context.Context, at time.Time) error {
	// Matches only an installation not yet initialized. When the document
	// exists and is initialized, the upsert tries to insert a second
	// "installation" document and fails on _id, which is the conflict.
	_, err := r.s.c(collInstallation).UpdateOne(ctx,
		d("_id", installationID, "initialized_at", d("$exists", false)),
		set(d("initialized_at", at.UTC())),
		options.UpdateOne().SetUpsert(true))
	return r.s.conflict(ctx, err, "initialized")
}

func (r installationRepo) SetPublicSignup(ctx context.Context, enabled bool) error {
	_, err := r.s.c(collInstallation).UpdateOne(ctx, byID(installationID), set(d("public_signup", enabled)), options.UpdateOne().SetUpsert(true))
	return err
}

// ---------------------------------------------------------------- users

type users struct{ s *Store }

func (r users) Create(ctx context.Context, u control.User) error {
	if u.ID == "" {
		return control.ErrInvalid
	}
	_, err := r.s.c(collUsers).InsertOne(ctx, toUserDoc(u))
	return r.s.conflict(ctx, err, "id")
}

func (r users) Get(ctx context.Context, id control.ID) (control.User, error) {
	doc, err := findOne[userDoc](ctx, r.s.c(collUsers), byID(id))
	return doc.record(), err
}

func (r users) GetByEmail(ctx context.Context, email string) (control.User, error) {
	doc, err := findOne[userDoc](ctx, r.s.c(collUsers), d("email", control.NormalizeEmail(email)))
	return doc.record(), err
}

// timeField sets a "never when zero" time, or unsets it.
func timeField(sets, unsets bson.D, name string, t time.Time) (bson.D, bson.D) {
	if t.IsZero() {
		return sets, append(unsets, bson.E{Key: name, Value: ""})
	}
	return append(sets, bson.E{Key: name, Value: t.UTC()}), unsets
}

func (r users) Update(ctx context.Context, id control.ID, u control.UserUpdate) (control.User, error) {
	sets, unsets := d("updated_at", now()), bson.D{}
	if u.Name != nil {
		sets = append(sets, bson.E{Key: "name", Value: *u.Name})
	}
	if u.PasswordHash != nil {
		sets = append(sets, bson.E{Key: "password_hash", Value: *u.PasswordHash})
	}
	if u.EmailVerifiedAt != nil {
		sets, unsets = timeField(sets, unsets, "email_verified_at", *u.EmailVerifiedAt)
	}
	if u.DisabledAt != nil {
		sets, unsets = timeField(sets, unsets, "disabled_at", *u.DisabledAt)
	}
	update := set(sets)
	if len(unsets) > 0 {
		update = append(update, bson.E{Key: "$unset", Value: unsets})
	}
	doc, err := updateOne[userDoc](ctx, r.s.c(collUsers), byID(id), update)
	return doc.record(), err
}

// ---------------------------------------------------------------- sessions

type sessions struct{ s *Store }

func (r sessions) Create(ctx context.Context, ss control.Session) error {
	if ss.TokenHash == "" || ss.UserID == "" {
		return control.ErrInvalid
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := r.s.lock(ctx, collUsers, byID(ss.UserID), nil); err != nil {
			return err
		}
		_, err := r.s.c(collSessions).InsertOne(ctx, sessionDoc{TokenHash: ss.TokenHash, UserID: ss.UserID, CreatedAt: utc(ss.CreatedAt),
			LastSeenAt: utc(ss.LastSeenAt), ExpiresAt: utc(ss.ExpiresAt), IP: ss.IP, UserAgent: ss.UserAgent})
		return r.s.conflict(ctx, err, "token")
	})
}

func (r sessions) Get(ctx context.Context, hash string, at time.Time) (control.Session, error) {
	doc, err := findOne[sessionDoc](ctx, r.s.c(collSessions), d("_id", hash, "expires_at", d("$gt", at.UTC())))
	return doc.record(), err
}

func (r sessions) ListByUser(ctx context.Context, userID control.ID, at time.Time) ([]control.Session, error) {
	return findAll(ctx, r.s.c(collSessions), d("user_id", userID, "expires_at", d("$gt", at.UTC())),
		options.Find().SetSort(d("created_at", 1, "_id", 1)), sessionDoc.record)
}

func (r sessions) Touch(ctx context.Context, hash string, seen, expires time.Time) error {
	res, err := r.s.c(collSessions).UpdateOne(ctx, byID(hash), set(d("last_seen_at", seen.UTC(), "expires_at", expires.UTC())))
	if err == nil && res.MatchedCount == 0 {
		return control.ErrNotFound
	}
	return err
}

func (r sessions) Delete(ctx context.Context, hash string) error {
	_, err := r.s.c(collSessions).DeleteOne(ctx, byID(hash))
	return err
}

func (r sessions) DeleteByUser(ctx context.Context, userID control.ID, except string) error {
	_, err := r.s.c(collSessions).DeleteMany(ctx, d("user_id", userID, "_id", d("$ne", except)))
	return err
}

// ---------------------------------------------------------------- tokens

type tokens struct{ s *Store }

func (r tokens) Create(ctx context.Context, t control.Token) error {
	if t.Hash == "" || t.UserID == "" {
		return control.ErrInvalid
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := r.s.lock(ctx, collUsers, byID(t.UserID), nil); err != nil {
			return err
		}
		_, err := r.s.c(collTokens).InsertOne(ctx, tokenDoc{Hash: t.Hash, Kind: string(t.Kind), UserID: t.UserID, CreatedAt: utc(t.CreatedAt), ExpiresAt: utc(t.ExpiresAt)})
		return r.s.conflict(ctx, err, "token")
	})
}

func (r tokens) Consume(ctx context.Context, hash string, kind control.TokenKind, at time.Time) (control.Token, error) {
	var doc tokenDoc
	err := r.s.c(collTokens).FindOneAndDelete(ctx, d("_id", hash, "kind", string(kind), "expires_at", d("$gt", at.UTC()))).Decode(&doc)
	return doc.record(), notFound(err)
}

func (r tokens) DeleteByUser(ctx context.Context, userID control.ID, kind control.TokenKind) error {
	_, err := r.s.c(collTokens).DeleteMany(ctx, d("user_id", userID, "kind", string(kind)))
	return err
}

// ---------------------------------------------------------------- organizations

type organizations struct{ s *Store }

func (r organizations) Create(ctx context.Context, o control.Organization) error {
	if o.ID == "" {
		return control.ErrInvalid
	}
	_, err := r.s.c(collOrgs).InsertOne(ctx, toOrgDoc(o))
	return r.s.conflict(ctx, err, "id")
}

func (r organizations) Get(ctx context.Context, id control.ID) (control.Organization, error) {
	doc, err := findOne[orgDoc](ctx, r.s.c(collOrgs), byID(id))
	return doc.record(), err
}

func (r organizations) GetBySlug(ctx context.Context, slug string) (control.Organization, error) {
	doc, err := findOne[orgDoc](ctx, r.s.c(collOrgs), d("slug", control.NormalizeSlug(slug)))
	return doc.record(), err
}

func (r organizations) Update(ctx context.Context, id control.ID, u control.OrganizationUpdate) (control.Organization, error) {
	sets := d("updated_at", now())
	if u.Name != nil {
		sets = append(sets, bson.E{Key: "name", Value: *u.Name})
	}
	if u.Settings != nil {
		sets = append(sets, bson.E{Key: "settings", Value: toSettingsDoc(*u.Settings)})
	}
	doc, err := updateOne[orgDoc](ctx, r.s.c(collOrgs), byID(id), set(sets))
	return doc.record(), err
}

func (r organizations) Delete(ctx context.Context, id control.ID) error {
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := deleteOne(ctx, r.s.c(collOrgs), byID(id)); err != nil {
			return err
		}
		return r.s.deleteMany(ctx, d("org_id", id),
			collMembers, collInvitations, collProjects, collServices, collEnvironments, collAPIKeys,
			collAlertRules, collDestinations, collIssueStates, collAudit, collIncidents)
	})
}

// ---------------------------------------------------------------- members

type members struct{ s *Store }

func (r members) Add(ctx context.Context, m control.Membership) error {
	if m.ID == "" || !m.Role.Valid() {
		return control.ErrInvalid
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := r.s.lock(ctx, collOrgs, byID(m.OrgID), nil); err != nil {
			return err
		}
		if err := r.s.lock(ctx, collUsers, byID(m.UserID), nil); err != nil {
			return err
		}
		_, err := r.s.c(collMembers).InsertOne(ctx, memberDoc{ID: m.ID, OrgID: m.OrgID, UserID: m.UserID, Role: string(m.Role), JoinedAt: utc(m.JoinedAt)})
		return r.s.conflict(ctx, err, "id")
	})
}

func (r members) Get(ctx context.Context, orgID, userID control.ID) (control.Membership, error) {
	doc, err := findOne[memberDoc](ctx, r.s.c(collMembers), d("org_id", orgID, "user_id", userID))
	return doc.record(), err
}

func (r members) ListByOrg(ctx context.Context, orgID control.ID) ([]control.MemberWithUser, error) {
	ms, err := findAll(ctx, r.s.c(collMembers), d("org_id", orgID), oldestFirst(), memberDoc.record)
	if err != nil || len(ms) == 0 {
		return nil, err
	}
	ids := make([]string, len(ms))
	for i, m := range ms {
		ids[i] = m.UserID
	}
	us, err := findAll(ctx, r.s.c(collUsers), d("_id", d("$in", ids)), nil, userDoc.record)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]control.User, len(us))
	for _, u := range us {
		byID[u.ID] = u
	}
	out := make([]control.MemberWithUser, len(ms))
	for i, m := range ms {
		u := byID[m.UserID]
		out[i] = control.MemberWithUser{Membership: m, User: control.UserSummary{ID: u.ID, Email: u.Email, Name: u.Name}}
	}
	return out, nil
}

func (r members) ListByUser(ctx context.Context, userID control.ID) ([]control.MembershipWithOrg, error) {
	ms, err := findAll(ctx, r.s.c(collMembers), d("user_id", userID), oldestFirst(), memberDoc.record)
	if err != nil || len(ms) == 0 {
		return nil, err
	}
	ids := make([]string, len(ms))
	for i, m := range ms {
		ids[i] = m.OrgID
	}
	orgs, err := findAll(ctx, r.s.c(collOrgs), d("_id", d("$in", ids)), nil, orgDoc.record)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]control.Organization, len(orgs))
	for _, o := range orgs {
		byID[o.ID] = o
	}
	out := make([]control.MembershipWithOrg, len(ms))
	for i, m := range ms {
		out[i] = control.MembershipWithOrg{Membership: m, Organization: byID[m.OrgID]}
	}
	return out, nil
}

func (r members) SetRole(ctx context.Context, orgID, userID control.ID, role control.Role) error {
	if !role.Valid() {
		return control.ErrInvalid
	}
	res, err := r.s.c(collMembers).UpdateOne(ctx, d("org_id", orgID, "user_id", userID), set(d("role", string(role))))
	if err == nil && res.MatchedCount == 0 {
		return control.ErrNotFound
	}
	return err
}

func (r members) Remove(ctx context.Context, orgID, userID control.ID) error {
	return deleteOne(ctx, r.s.c(collMembers), d("org_id", orgID, "user_id", userID))
}

func (r members) CountOwners(ctx context.Context, orgID control.ID) (int, error) {
	n, err := r.s.c(collMembers).CountDocuments(ctx, d("org_id", orgID, "role", string(control.RoleOwner)))
	return int(n), err
}

// ---------------------------------------------------------------- invitations

type invitations struct{ s *Store }

func (r invitations) Create(ctx context.Context, inv control.Invitation) error {
	if inv.ID == "" || inv.TokenHash == "" || !inv.Role.Valid() {
		return control.ErrInvalid
	}
	if inv.Status == "" {
		inv.Status = control.InvitationPending
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := r.s.lock(ctx, collOrgs, byID(inv.OrgID), nil); err != nil {
			return err
		}
		_, err := r.s.c(collInvitations).InsertOne(ctx, invitationDoc{ID: inv.ID, OrgID: inv.OrgID, Email: control.NormalizeEmail(inv.Email), Role: string(inv.Role),
			TokenHash: inv.TokenHash, InvitedBy: inv.InvitedBy, InvitedByName: inv.InvitedByName, Status: string(inv.Status), CreatedAt: utc(inv.CreatedAt),
			ExpiresAt: utc(inv.ExpiresAt), PurgeAt: utc(inv.ExpiresAt).Add(invitationPurgeDelay)})
		return r.s.conflict(ctx, err, "id")
	})
}

func (r invitations) Get(ctx context.Context, orgID, id control.ID) (control.Invitation, error) {
	doc, err := findOne[invitationDoc](ctx, r.s.c(collInvitations), scoped(orgID, id))
	return doc.record(), err
}

func (r invitations) GetByToken(ctx context.Context, hash string) (control.Invitation, error) {
	doc, err := findOne[invitationDoc](ctx, r.s.c(collInvitations), d("token_hash", hash))
	return doc.record(), err
}

func (r invitations) ListPending(ctx context.Context, orgID control.ID) ([]control.Invitation, error) {
	return findAll(ctx, r.s.c(collInvitations), d("org_id", orgID, "status", string(control.InvitationPending)), oldestFirst(), invitationDoc.record)
}

func (r invitations) Transition(ctx context.Context, orgID, id control.ID, from, to control.InvitationStatus) error {
	return r.s.atomic(ctx, func(ctx context.Context) error {
		res, err := r.s.c(collInvitations).UpdateOne(ctx, d("_id", id, "org_id", orgID, "status", string(from)), set(d("status", string(to))))
		if err != nil {
			return r.s.conflict(ctx, err, "id")
		}
		if res.MatchedCount == 1 {
			return nil
		}
		if _, err := findOne[invitationDoc](ctx, r.s.c(collInvitations), scoped(orgID, id)); err != nil {
			return err
		}
		return control.Conflict("status")
	})
}

// ---------------------------------------------------------------- projects

type projects struct{ s *Store }

func (r projects) Create(ctx context.Context, p control.Project) error {
	if p.ID == "" {
		return control.ErrInvalid
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := r.s.lock(ctx, collOrgs, byID(p.OrgID), nil); err != nil {
			return err
		}
		_, err := r.s.c(collProjects).InsertOne(ctx, projectDoc{ID: p.ID, OrgID: p.OrgID, Name: p.Name, Slug: control.NormalizeSlug(p.Slug),
			Description: p.Description, CreatedAt: utc(p.CreatedAt), UpdatedAt: tp(p.UpdatedAt)})
		return r.s.conflict(ctx, err, "id")
	})
}

func (r projects) Get(ctx context.Context, orgID, id control.ID) (control.Project, error) {
	doc, err := findOne[projectDoc](ctx, r.s.c(collProjects), scoped(orgID, id))
	return doc.record(), err
}

func (r projects) List(ctx context.Context, orgID control.ID) ([]control.Project, error) {
	return findAll(ctx, r.s.c(collProjects), d("org_id", orgID), oldestFirst(), projectDoc.record)
}

func (r projects) Update(ctx context.Context, orgID, id control.ID, u control.ProjectUpdate) (control.Project, error) {
	sets := d("updated_at", now())
	if u.Name != nil {
		sets = append(sets, bson.E{Key: "name", Value: *u.Name})
	}
	if u.Description != nil {
		sets = append(sets, bson.E{Key: "description", Value: *u.Description})
	}
	doc, err := updateOne[projectDoc](ctx, r.s.c(collProjects), scoped(orgID, id), set(sets))
	return doc.record(), err
}

func (r projects) Delete(ctx context.Context, orgID, id control.ID) error {
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := deleteOne(ctx, r.s.c(collProjects), scoped(orgID, id)); err != nil {
			return err
		}
		return r.s.deleteMany(ctx, d("org_id", orgID, "project_id", id),
			collServices, collEnvironments, collAPIKeys, collAlertRules, collIssueStates, collIncidents)
	})
}

// ---------------------------------------------------------------- services

type services struct{ s *Store }

func (r services) Create(ctx context.Context, svc control.Service, envs []control.Environment) error {
	if svc.ID == "" {
		return control.ErrInvalid
	}
	svc.Name = control.NormalizeSlug(svc.Name)
	seen := map[string]bool{}
	envDocs := make([]any, len(envs))
	for i, e := range envs {
		doc := toEnvDoc(e)
		if e.ID == "" || e.ServiceID != svc.ID || e.ProjectID != svc.ProjectID || e.OrgID != svc.OrgID || seen[doc.Name] {
			return control.ErrInvalid
		}
		seen[doc.Name] = true
		envDocs[i] = doc
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := r.s.lock(ctx, collProjects, scoped(svc.OrgID, svc.ProjectID), nil); err != nil {
			return err
		}
		_, err := r.s.c(collServices).InsertOne(ctx, serviceDoc{ID: svc.ID, OrgID: svc.OrgID, ProjectID: svc.ProjectID, Name: svc.Name, Description: svc.Description,
			Integration: toIntegrationDoc(svc.Integration), CreatedAt: utc(svc.CreatedAt), UpdatedAt: tp(svc.UpdatedAt)})
		if err != nil {
			return r.s.conflict(ctx, err, "id")
		}
		if len(envDocs) > 0 {
			if _, err := r.s.c(collEnvironments).InsertMany(ctx, envDocs); err != nil {
				return r.s.conflict(ctx, err, "id")
			}
		}
		return nil
	})
}

func (r services) Get(ctx context.Context, orgID, id control.ID) (control.Service, error) {
	doc, err := findOne[serviceDoc](ctx, r.s.c(collServices), scoped(orgID, id))
	return doc.record(), err
}

func (r services) ListByProject(ctx context.Context, orgID, projectID control.ID) ([]control.Service, error) {
	return findAll(ctx, r.s.c(collServices), d("org_id", orgID, "project_id", projectID), oldestFirst(), serviceDoc.record)
}

func (r services) Update(ctx context.Context, orgID, id control.ID, u control.ServiceUpdate) (control.Service, error) {
	sets := d("updated_at", now())
	if u.Description != nil {
		sets = append(sets, bson.E{Key: "description", Value: *u.Description})
	}
	if u.Integration != nil {
		sets = append(sets, bson.E{Key: "integration", Value: toIntegrationDoc(*u.Integration)})
	}
	doc, err := updateOne[serviceDoc](ctx, r.s.c(collServices), scoped(orgID, id), set(sets))
	return doc.record(), err
}

func (r services) Delete(ctx context.Context, orgID, id control.ID) error {
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := deleteOne(ctx, r.s.c(collServices), scoped(orgID, id)); err != nil {
			return err
		}
		return r.s.deleteMany(ctx, d("org_id", orgID, "service_id", id), collEnvironments, collAPIKeys, collAlertRules)
	})
}

// ---------------------------------------------------------------- environments

type environments struct{ s *Store }

func (r environments) Create(ctx context.Context, e control.Environment) error {
	if e.ID == "" {
		return control.ErrInvalid
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		var svc serviceDoc
		if err := r.s.lock(ctx, collServices, scoped(e.OrgID, e.ServiceID), &svc); err != nil {
			return err
		}
		if svc.ProjectID != e.ProjectID {
			return control.ErrInvalid
		}
		_, err := r.s.c(collEnvironments).InsertOne(ctx, toEnvDoc(e))
		return r.s.conflict(ctx, err, "id")
	})
}

func (r environments) Get(ctx context.Context, orgID, id control.ID) (control.Environment, error) {
	doc, err := findOne[environmentDoc](ctx, r.s.c(collEnvironments), scoped(orgID, id))
	return doc.record(), err
}

func (r environments) ListByService(ctx context.Context, orgID, serviceID control.ID) ([]control.Environment, error) {
	return findAll(ctx, r.s.c(collEnvironments), d("org_id", orgID, "service_id", serviceID), oldestFirst(), environmentDoc.record)
}

func (r environments) Delete(ctx context.Context, orgID, id control.ID) error {
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := deleteOne(ctx, r.s.c(collEnvironments), scoped(orgID, id)); err != nil {
			return err
		}
		return r.s.deleteMany(ctx, d("org_id", orgID, "environment_id", id), collAPIKeys)
	})
}

// ---------------------------------------------------------------- API keys

type apiKeys struct{ s *Store }

func (r apiKeys) Create(ctx context.Context, k control.APIKey) error {
	if k.ID == "" || k.Hash == "" {
		return control.ErrInvalid
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		var env environmentDoc
		if err := r.s.lock(ctx, collEnvironments, scoped(k.OrgID, k.EnvironmentID), &env); err != nil {
			return err
		}
		if env.ServiceID != k.ServiceID || env.ProjectID != k.ProjectID {
			return control.ErrInvalid
		}
		svc, err := findOne[serviceDoc](ctx, r.s.c(collServices), scoped(k.OrgID, k.ServiceID))
		if err != nil {
			return err
		}
		proj, err := findOne[projectDoc](ctx, r.s.c(collProjects), scoped(k.OrgID, k.ProjectID))
		if err != nil {
			return err
		}
		_, err = r.s.c(collAPIKeys).InsertOne(ctx, apiKeyDoc{ID: k.ID, OrgID: k.OrgID, ProjectID: k.ProjectID, ServiceID: k.ServiceID, EnvironmentID: k.EnvironmentID,
			Hash: k.Hash, Prefix: k.Prefix, Name: k.Name, Kind: string(k.Kind), AllowedOrigins: k.AllowedOrigins, CreatedBy: k.CreatedBy, CreatedByName: k.CreatedByName,
			CreatedAt: utc(k.CreatedAt), LastUsedAt: tp(k.LastUsedAt), RevokedAt: tp(k.RevokedAt), Legacy: k.Legacy, ProjectSlug: proj.Slug, ServiceName: svc.Name, EnvironmentName: env.Name})
		return r.s.conflict(ctx, err, "id")
	})
}

func (r apiKeys) Get(ctx context.Context, orgID, id control.ID) (control.APIKey, error) {
	doc, err := findOne[apiKeyDoc](ctx, r.s.c(collAPIKeys), scoped(orgID, id))
	return doc.record(), err
}

func (r apiKeys) GetByHash(ctx context.Context, hash string) (control.APIKey, error) {
	doc, err := findOne[apiKeyDoc](ctx, r.s.c(collAPIKeys), d("hash", hash))
	return doc.record(), err
}

func (r apiKeys) LookupByHash(ctx context.Context, hash string) (control.KeyScope, error) {
	doc, err := findOne[apiKeyDoc](ctx, r.s.c(collAPIKeys), bson.D{{Key: "hash", Value: hash}, notRevoked()})
	return doc.scope(), err
}

func (r apiKeys) ListByService(ctx context.Context, orgID, serviceID control.ID) ([]control.APIKey, error) {
	return findAll(ctx, r.s.c(collAPIKeys), d("org_id", orgID, "service_id", serviceID), oldestFirst(), apiKeyDoc.record)
}

func (r apiKeys) ListByProject(ctx context.Context, orgID, projectID control.ID) ([]control.APIKey, error) {
	return findAll(ctx, r.s.c(collAPIKeys), d("org_id", orgID, "project_id", projectID), oldestFirst(), apiKeyDoc.record)
}

func (r apiKeys) Revoke(ctx context.Context, orgID, id control.ID, at time.Time) error {
	res, err := r.s.c(collAPIKeys).UpdateOne(ctx, append(scoped(orgID, id), notRevoked()), set(d("revoked_at", at.UTC())))
	if err != nil || res.MatchedCount == 1 {
		return err
	}
	// Already revoked (keep the first time), or not there at all.
	_, err = findOne[apiKeyDoc](ctx, r.s.c(collAPIKeys), scoped(orgID, id))
	return err
}

func (r apiKeys) CountActiveByEnvironment(ctx context.Context, orgID, envID control.ID) (int, error) {
	n, err := r.s.c(collAPIKeys).CountDocuments(ctx, bson.D{{Key: "org_id", Value: orgID}, {Key: "environment_id", Value: envID}, notRevoked()})
	return int(n), err
}

func (r apiKeys) TouchLastUsed(ctx context.Context, seen map[control.ID]time.Time) error {
	if len(seen) == 0 {
		return nil
	}
	models := make([]mongo.WriteModel, 0, len(seen))
	for id, t := range seen {
		// $max ignores times older than the stored one, so flushes may arrive in any order.
		models = append(models, mongo.NewUpdateOneModel().SetFilter(byID(id)).SetUpdate(d("$max", d("last_used_at", t.UTC()))))
	}
	_, err := r.s.c(collAPIKeys).BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false))
	return err
}

// ---------------------------------------------------------------- alert rules

type alertRules struct{ s *Store }

// checkRefs verifies the rule's project, service and destinations, inside a transaction.
func (r alertRules) checkRefs(ctx context.Context, rule control.AlertRule) error {
	if err := r.s.lock(ctx, collProjects, scoped(rule.OrgID, rule.ProjectID), nil); err != nil {
		return err
	}
	if rule.ServiceID != "" {
		if err := r.s.lock(ctx, collServices, d("_id", rule.ServiceID, "org_id", rule.OrgID, "project_id", rule.ProjectID), nil); err != nil {
			return err
		}
	}
	for _, id := range rule.DestinationIDs {
		if err := r.s.lock(ctx, collDestinations, scoped(rule.OrgID, id), nil); err != nil {
			return err
		}
	}
	return nil
}

func (r alertRules) Create(ctx context.Context, rule control.AlertRule) error {
	if rule.ID == "" {
		return control.ErrInvalid
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := r.checkRefs(ctx, rule); err != nil {
			return err
		}
		_, err := r.s.c(collAlertRules).InsertOne(ctx, toRuleDoc(rule))
		return r.s.conflict(ctx, err, "id")
	})
}

func (r alertRules) Get(ctx context.Context, orgID, id control.ID) (control.AlertRule, error) {
	doc, err := findOne[alertRuleDoc](ctx, r.s.c(collAlertRules), scoped(orgID, id))
	return doc.record(), err
}

func (r alertRules) ListByProject(ctx context.Context, orgID, projectID control.ID) ([]control.AlertRule, error) {
	return findAll(ctx, r.s.c(collAlertRules), d("org_id", orgID, "project_id", projectID), oldestFirst(), alertRuleDoc.record)
}

func (r alertRules) ListEnabled(ctx context.Context) ([]control.AlertRule, error) {
	return findAll(ctx, r.s.c(collAlertRules), d("enabled", true), oldestFirst(), alertRuleDoc.record)
}

func (r alertRules) Update(ctx context.Context, rule control.AlertRule) (control.AlertRule, error) {
	var out control.AlertRule
	err := r.s.atomic(ctx, func(ctx context.Context) error {
		old, err := findOne[alertRuleDoc](ctx, r.s.c(collAlertRules), scoped(rule.OrgID, rule.ID))
		if err != nil {
			return err
		}
		next := rule
		next.ProjectID, next.CreatedAt, next.UpdatedAt = old.ProjectID, utc(old.CreatedAt), now()
		if err := r.checkRefs(ctx, next); err != nil {
			return err
		}
		if _, err := r.s.c(collAlertRules).ReplaceOne(ctx, scoped(rule.OrgID, rule.ID), toRuleDoc(next)); err != nil {
			return err
		}
		out = toRuleDoc(next).record()
		return nil
	})
	return out, err
}

func (r alertRules) Delete(ctx context.Context, orgID, id control.ID) error {
	return deleteOne(ctx, r.s.c(collAlertRules), scoped(orgID, id))
}

// ---------------------------------------------------------------- destinations

type destinations struct{ s *Store }

func (r destinations) Create(ctx context.Context, dest control.Destination) error {
	if dest.ID == "" {
		return control.ErrInvalid
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := r.s.lock(ctx, collOrgs, byID(dest.OrgID), nil); err != nil {
			return err
		}
		_, err := r.s.c(collDestinations).InsertOne(ctx, destinationDoc{ID: dest.ID, OrgID: dest.OrgID, Type: string(dest.Type), Name: dest.Name,
			Target: dest.Target, CreatedAt: utc(dest.CreatedAt)})
		return r.s.conflict(ctx, err, "id")
	})
}

func (r destinations) Get(ctx context.Context, orgID, id control.ID) (control.Destination, error) {
	doc, err := findOne[destinationDoc](ctx, r.s.c(collDestinations), scoped(orgID, id))
	return doc.record(), err
}

func (r destinations) List(ctx context.Context, orgID control.ID) ([]control.Destination, error) {
	return findAll(ctx, r.s.c(collDestinations), d("org_id", orgID), oldestFirst(), destinationDoc.record)
}

func (r destinations) Delete(ctx context.Context, orgID, id control.ID) error {
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := deleteOne(ctx, r.s.c(collDestinations), scoped(orgID, id)); err != nil {
			return err
		}
		_, err := r.s.c(collAlertRules).UpdateMany(ctx, d("org_id", orgID, "destination_ids", id), d("$pull", d("destination_ids", id)))
		return err
	})
}

// ---------------------------------------------------------------- issue states

type issueStates struct{ s *Store }

func (r issueStates) Get(ctx context.Context, orgID, projectID control.ID, fingerprint string) (control.IssueState, error) {
	doc, err := findOne[issueStateDoc](ctx, r.s.c(collIssueStates), d("org_id", orgID, "project_id", projectID, "fingerprint", fingerprint))
	return doc.record(), err
}

func (r issueStates) List(ctx context.Context, orgID, projectID control.ID, fingerprints []string) ([]control.IssueState, error) {
	if len(fingerprints) == 0 {
		return nil, nil
	}
	return findAll(ctx, r.s.c(collIssueStates), d("org_id", orgID, "project_id", projectID, "fingerprint", d("$in", fingerprints)), nil, issueStateDoc.record)
}

func (r issueStates) Put(ctx context.Context, is control.IssueState) error {
	if is.Fingerprint == "" {
		return control.ErrInvalid
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		if err := r.s.lock(ctx, collProjects, scoped(is.OrgID, is.ProjectID), nil); err != nil {
			return err
		}
		doc := issueStateDoc{OrgID: is.OrgID, ProjectID: is.ProjectID, Fingerprint: is.Fingerprint, Status: string(is.Status),
			AssigneeID: is.AssigneeID, UpdatedBy: is.UpdatedBy, UpdatedAt: tp(is.UpdatedAt)}
		_, err := r.s.c(collIssueStates).ReplaceOne(ctx, d("project_id", is.ProjectID, "fingerprint", is.Fingerprint), doc, options.Replace().SetUpsert(true))
		return r.s.conflict(ctx, err, "fingerprint")
	})
}

// ---------------------------------------------------------------- audit log

type auditLog struct{ s *Store }

func (r auditLog) Append(ctx context.Context, e control.AuditEntry) error {
	if e.ID == "" {
		return control.ErrInvalid
	}
	created := utc(e.CreatedAt)
	if created.IsZero() {
		created = now()
	}
	return r.s.atomic(ctx, func(ctx context.Context) error {
		// A plain check, not lock: every management action appends an entry,
		// and locking the organization would make them all conflict. An entry
		// orphaned by a racing organization delete is harmless and expires.
		if _, err := findOne[orgDoc](ctx, r.s.c(collOrgs), byID(e.OrgID)); err != nil {
			return err
		}
		_, err := r.s.c(collAudit).InsertOne(ctx, auditDoc{ID: e.ID, OrgID: e.OrgID, ActorID: e.ActorID, ActorName: e.ActorName, Action: e.Action,
			TargetType: e.TargetType, TargetID: e.TargetID, TargetLabel: e.TargetLabel, IP: e.IP, CreatedAt: created, ExpireAt: created.Add(r.s.auditRetention)})
		return r.s.conflict(ctx, err, "id")
	})
}

func (r auditLog) List(ctx context.Context, orgID, before control.ID, limit int) ([]control.AuditEntry, error) {
	filter := d("org_id", orgID)
	if before != "" {
		filter = append(filter, bson.E{Key: "_id", Value: d("$lt", before)})
	}
	opts := options.Find().SetSort(d("_id", -1))
	if limit > 0 {
		opts.SetLimit(int64(limit))
	}
	return findAll(ctx, r.s.c(collAudit), filter, opts, auditDoc.record)
}

// ---------------------------------------------------------------- alert incidents

type alertIncidents struct{ s *Store }

func (r alertIncidents) Create(ctx context.Context, inc control.AlertIncident) error {
	if inc.ID == "" || inc.RuleID == "" {
		return control.ErrInvalid
	}
	if _, err := findOne[projectDoc](ctx, r.s.c(collProjects), scoped(inc.OrgID, inc.ProjectID)); err != nil {
		return err
	}
	_, err := r.s.c(collIncidents).InsertOne(ctx, toIncidentDoc(inc))
	if mongo.IsDuplicateKeyError(err) && strings.Contains(err.Error(), "alert_incidents_open_rule") {
		return control.Conflict("rule_id")
	}
	return r.s.conflict(ctx, err, "id")
}

func (r alertIncidents) Update(ctx context.Context, inc control.AlertIncident) error {
	doc := toIncidentDoc(inc)
	res, err := r.s.c(collIncidents).UpdateOne(ctx, scoped(inc.OrgID, inc.ID), set(d(
		"value", doc.Value, "resolved_at", doc.ResolvedAt, "pending", doc.Pending, "attempts", doc.Attempts,
		"last_error", doc.LastError, "updated_at", doc.UpdatedAt, "open", doc.Open, "active", doc.Active,
	)))
	if err != nil {
		return err
	}
	if res.MatchedCount == 0 {
		return control.ErrNotFound
	}
	return nil
}

func (r alertIncidents) Active(ctx context.Context) ([]control.AlertIncident, error) {
	return findAll(ctx, r.s.c(collIncidents), d("active", true), oldestFirst(), incidentDoc.record)
}

func (r alertIncidents) ListByProject(ctx context.Context, orgID, projectID control.ID, from, to time.Time, limit int) ([]control.AlertIncident, error) {
	filter := d("org_id", orgID, "project_id", projectID, "triggered_at", d("$lt", to),
		"$or", bson.A{d("open", true), d("resolved_at", d("$gte", from))})
	opts := options.Find().SetSort(d("triggered_at", -1, "_id", -1)).SetLimit(int64(limit))
	return findAll(ctx, r.s.c(collIncidents), filter, opts, incidentDoc.record)
}

// ---------------------------------------------------------------- leases

type leases struct{ s *Store }

func (r leases) Acquire(ctx context.Context, name, holder string, ttl time.Duration, now time.Time) (bool, error) {
	_, err := r.s.c(collLeases).UpdateOne(ctx,
		d("_id", name, "$or", bson.A{d("holder", holder), d("expires_at", d("$lte", now))}),
		set(d("holder", holder, "expires_at", now.Add(ttl))),
		options.UpdateOne().SetUpsert(true))
	if mongo.IsDuplicateKeyError(err) {
		return false, nil // another holder's lease is valid: the upsert collided with it
	}
	return err == nil, err
}

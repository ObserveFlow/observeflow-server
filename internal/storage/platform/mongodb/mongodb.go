// Package mongodb is the MongoDB adapter for the platform store.
package mongodb

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/platform"
)

const (
	collUsers        = "users"
	collSessions     = "sessions"
	collTokens       = "tokens"
	collOwners       = "owner_installations"
	collKeyRoutes    = "api_key_routes"
	collInviteRoutes = "invitation_routes"
	collMeta         = "platform_meta"
)

// Options configure the platform MongoDB store.
type Options struct {
	URI            string
	Database       string
	WriteConcern   string
	ConnectTimeout time.Duration
	MaxPoolSize    uint64
}

// Store implements platform.Store.
type Store struct {
	client     *mongo.Client
	ownsClient bool
	db         *mongo.Database
	wc         *writeconcern.WriteConcern
}

var _ platform.Store = (*Store)(nil)

// Open connects and ensures indexes.
func Open(ctx context.Context, opts Options) (*Store, error) {
	if opts.ConnectTimeout <= 0 {
		opts.ConnectTimeout = 10 * time.Second
	}
	clientOpts := options.Client().
		ApplyURI(opts.URI).
		SetAppName("observeflow-platform").
		SetConnectTimeout(opts.ConnectTimeout).
		SetServerSelectionTimeout(opts.ConnectTimeout)
	if opts.MaxPoolSize > 0 {
		clientOpts.SetMaxPoolSize(opts.MaxPoolSize)
	}
	client, err := mongo.Connect(clientOpts)
	if err != nil {
		return nil, fmt.Errorf("platform mongodb: %w", err)
	}
	s, err := OpenWithClient(ctx, client, opts)
	if err != nil {
		_ = client.Disconnect(context.Background())
		return nil, err
	}
	s.ownsClient = true
	return s, nil
}

// OpenWithClient is Open with a shared client.
func OpenWithClient(ctx context.Context, client *mongo.Client, opts Options) (*Store, error) {
	if opts.Database == "" {
		return nil, errors.New("platform mongodb: database name is required")
	}
	wc, err := parseWriteConcern(opts.WriteConcern)
	if err != nil {
		return nil, err
	}
	s := &Store{
		client: client,
		db:     client.Database(opts.Database, options.Database().SetWriteConcern(wc).SetReadPreference(readpref.Primary())),
		wc:     wc,
	}
	if err := s.Ready(ctx); err != nil {
		return nil, fmt.Errorf("platform mongodb is not reachable: %w", err)
	}
	if err := s.checkTransactions(ctx); err != nil {
		return nil, err
	}
	if err := s.ensureIndexes(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

func parseWriteConcern(s string) (*writeconcern.WriteConcern, error) {
	journal := true
	if s == "" || s == "majority" {
		return &writeconcern.WriteConcern{W: "majority", Journal: &journal}, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		return nil, fmt.Errorf(`write concern must be "majority" or a positive number, got %q`, s)
	}
	return &writeconcern.WriteConcern{W: n, Journal: &journal}, nil
}

func (s *Store) checkTransactions(ctx context.Context) error {
	var hello struct {
		SetName string `bson:"setName"`
		Msg     string `bson:"msg"`
	}
	if err := s.db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return fmt.Errorf("platform mongodb: hello: %w", err)
	}
	if hello.SetName == "" && hello.Msg != "isdbgrid" {
		return errors.New("platform mongodb: needs a replica set (a single-node replica set is enough)")
	}
	return nil
}

func (s *Store) Ready(ctx context.Context) error {
	return s.client.Ping(ctx, readpref.Primary())
}

func (s *Store) Close(ctx context.Context) error {
	if s.ownsClient {
		return s.client.Disconnect(ctx)
	}
	return nil
}

func (s *Store) c(name string) *mongo.Collection { return s.db.Collection(name) }

func (s *Store) ensureIndexes(ctx context.Context) error {
	indexes := []struct {
		coll string
		models []mongo.IndexModel
	}{
		{collUsers, []mongo.IndexModel{{
			Keys: bson.D{{Key: "email", Value: 1}},
			Options: options.Index().SetUnique(true).SetName("email_unique"),
		}, {
			Keys: bson.D{{Key: "owner_id", Value: 1}},
			Options: options.Index().SetName("owner_id"),
		}}},
		{collSessions, []mongo.IndexModel{{
			Keys: bson.D{{Key: "user_id", Value: 1}},
			Options: options.Index().SetName("user_id"),
		}, {
			Keys: bson.D{{Key: "expires_at", Value: 1}},
			Options: options.Index().SetName("expires_at"),
		}}},
		{collTokens, []mongo.IndexModel{{
			Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "kind", Value: 1}},
			Options: options.Index().SetName("user_kind"),
		}}},
		{collOwners, []mongo.IndexModel{{
			Keys: bson.D{{Key: "database_name", Value: 1}},
			Options: options.Index().SetUnique(true).SetName("database_name_unique"),
		}}},
		{collKeyRoutes, []mongo.IndexModel{{
			Keys: bson.D{{Key: "owner_id", Value: 1}},
			Options: options.Index().SetName("owner_id"),
		}}},
		{collInviteRoutes, []mongo.IndexModel{{
			Keys: bson.D{{Key: "owner_id", Value: 1}},
			Options: options.Index().SetName("owner_id"),
		}}},
	}
	for _, idx := range indexes {
		if _, err := s.c(idx.coll).Indexes().CreateMany(ctx, idx.models); err != nil {
			return fmt.Errorf("platform mongodb: indexes on %s: %w", idx.coll, err)
		}
	}
	return nil
}

func (s *Store) WithTx(ctx context.Context, fn func(ctx context.Context, tx platform.Store) error) error {
	if mongo.SessionFromContext(ctx) != nil {
		return fn(ctx, s)
	}
	sess, err := s.client.StartSession()
	if err != nil {
		return fmt.Errorf("platform mongodb: start session: %w", err)
	}
	defer sess.EndSession(context.Background())
	txOpts := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetWriteConcern(s.wc)
	_, err = sess.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		return nil, fn(ctx, s)
	}, txOpts)
	return err
}

func (s *Store) Users() platform.Users                       { return usersRepo{s} }
func (s *Store) Sessions() platform.Sessions                 { return sessionsRepo{s} }
func (s *Store) Tokens() platform.Tokens                     { return tokensRepo{s} }
func (s *Store) Owners() platform.Owners                     { return ownersRepo{s} }
func (s *Store) APIKeyRoutes() platform.APIKeyRoutes         { return keyRoutesRepo{s} }
func (s *Store) InvitationRoutes() platform.InvitationRoutes { return inviteRoutesRepo{s} }

func tp(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	u := t.UTC()
	return &u
}

func tv(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.UTC()
}

func utc(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return t.UTC()
}

func isDup(err error) bool {
	var we mongo.WriteException
	if errors.As(err, &we) {
		for _, e := range we.WriteErrors {
			if e.Code == 11000 {
				return true
			}
		}
	}
	return mongo.IsDuplicateKeyError(err)
}

type userDoc struct {
	ID              string     `bson:"_id"`
	Email           string     `bson:"email"`
	Name            string     `bson:"name"`
	PasswordHash    string     `bson:"password_hash"`
	OwnerID         string     `bson:"owner_id"`
	EmailVerifiedAt *time.Time `bson:"email_verified_at,omitempty"`
	DisabledAt      *time.Time `bson:"disabled_at,omitempty"`
	CreatedAt       time.Time  `bson:"created_at"`
	UpdatedAt       *time.Time `bson:"updated_at,omitempty"`
}

func toUserDoc(u platform.User) userDoc {
	return userDoc{
		ID: u.ID, Email: control.NormalizeEmail(u.Email), Name: u.Name, PasswordHash: u.PasswordHash,
		OwnerID: u.OwnerID, EmailVerifiedAt: tp(u.EmailVerifiedAt), DisabledAt: tp(u.DisabledAt),
		CreatedAt: utc(u.CreatedAt), UpdatedAt: tp(u.UpdatedAt),
	}
}

func (d userDoc) record() platform.User {
	return platform.User{
		ID: d.ID, Email: d.Email, Name: d.Name, PasswordHash: d.PasswordHash, OwnerID: d.OwnerID,
		EmailVerifiedAt: tv(d.EmailVerifiedAt), DisabledAt: tv(d.DisabledAt),
		CreatedAt: utc(d.CreatedAt), UpdatedAt: tv(d.UpdatedAt),
	}
}

type usersRepo struct{ s *Store }

func (r usersRepo) Create(ctx context.Context, u platform.User) error {
	_, err := r.s.c(collUsers).InsertOne(ctx, toUserDoc(u))
	if isDup(err) {
		return control.Conflict("email")
	}
	return err
}

func (r usersRepo) Get(ctx context.Context, id control.ID) (platform.User, error) {
	var d userDoc
	err := r.s.c(collUsers).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return platform.User{}, control.ErrNotFound
	}
	return d.record(), err
}

func (r usersRepo) GetByEmail(ctx context.Context, email string) (platform.User, error) {
	var d userDoc
	err := r.s.c(collUsers).FindOne(ctx, bson.D{{Key: "email", Value: control.NormalizeEmail(email)}}).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return platform.User{}, control.ErrNotFound
	}
	return d.record(), err
}

func (r usersRepo) Update(ctx context.Context, id control.ID, u platform.UserUpdate) (platform.User, error) {
	set := bson.D{{Key: "updated_at", Value: time.Now().UTC()}}
	if u.Name != nil {
		set = append(set, bson.E{Key: "name", Value: *u.Name})
	}
	if u.PasswordHash != nil {
		set = append(set, bson.E{Key: "password_hash", Value: *u.PasswordHash})
	}
	if u.OwnerID != nil {
		set = append(set, bson.E{Key: "owner_id", Value: *u.OwnerID})
	}
	if u.EmailVerifiedAt != nil {
		set = append(set, bson.E{Key: "email_verified_at", Value: tp(*u.EmailVerifiedAt)})
	}
	if u.DisabledAt != nil {
		set = append(set, bson.E{Key: "disabled_at", Value: tp(*u.DisabledAt)})
	}
	var d userDoc
	err := r.s.c(collUsers).FindOneAndUpdate(ctx,
		bson.D{{Key: "_id", Value: id}},
		bson.D{{Key: "$set", Value: set}},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return platform.User{}, control.ErrNotFound
	}
	return d.record(), err
}

type sessionDoc struct {
	TokenHash  string    `bson:"_id"`
	UserID     string    `bson:"user_id"`
	CreatedAt  time.Time `bson:"created_at"`
	LastSeenAt time.Time `bson:"last_seen_at"`
	ExpiresAt  time.Time `bson:"expires_at"`
	IP         string    `bson:"ip,omitempty"`
	UserAgent  string    `bson:"user_agent,omitempty"`
}

type sessionsRepo struct{ s *Store }

func (r sessionsRepo) Create(ctx context.Context, sess control.Session) error {
	_, err := r.s.c(collSessions).InsertOne(ctx, sessionDoc{
		TokenHash: sess.TokenHash, UserID: sess.UserID, CreatedAt: utc(sess.CreatedAt),
		LastSeenAt: utc(sess.LastSeenAt), ExpiresAt: utc(sess.ExpiresAt), IP: sess.IP, UserAgent: sess.UserAgent,
	})
	if isDup(err) {
		return control.Conflict("token")
	}
	return err
}

func (r sessionsRepo) Get(ctx context.Context, hash string, now time.Time) (control.Session, error) {
	var d sessionDoc
	err := r.s.c(collSessions).FindOne(ctx, bson.D{
		{Key: "_id", Value: hash},
		{Key: "expires_at", Value: bson.D{{Key: "$gt", Value: now.UTC()}}},
	}).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return control.Session{}, control.ErrNotFound
	}
	return control.Session{
		TokenHash: d.TokenHash, UserID: d.UserID, CreatedAt: utc(d.CreatedAt),
		LastSeenAt: utc(d.LastSeenAt), ExpiresAt: utc(d.ExpiresAt), IP: d.IP, UserAgent: d.UserAgent,
	}, err
}

func (r sessionsRepo) ListByUser(ctx context.Context, userID control.ID, now time.Time) ([]control.Session, error) {
	cur, err := r.s.c(collSessions).Find(ctx, bson.D{
		{Key: "user_id", Value: userID},
		{Key: "expires_at", Value: bson.D{{Key: "$gt", Value: now.UTC()}}},
	}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var out []control.Session
	for cur.Next(ctx) {
		var d sessionDoc
		if err := cur.Decode(&d); err != nil {
			return nil, err
		}
		out = append(out, control.Session{
			TokenHash: d.TokenHash, UserID: d.UserID, CreatedAt: utc(d.CreatedAt),
			LastSeenAt: utc(d.LastSeenAt), ExpiresAt: utc(d.ExpiresAt), IP: d.IP, UserAgent: d.UserAgent,
		})
	}
	return out, cur.Err()
}

func (r sessionsRepo) Touch(ctx context.Context, hash string, seen, expires time.Time) error {
	res, err := r.s.c(collSessions).UpdateOne(ctx, bson.D{{Key: "_id", Value: hash}}, bson.D{{Key: "$set", Value: bson.D{
		{Key: "last_seen_at", Value: seen.UTC()},
		{Key: "expires_at", Value: expires.UTC()},
	}}})
	if err != nil {
		return err
	}
	if res.MatchedCount == 0 {
		return control.ErrNotFound
	}
	return nil
}

func (r sessionsRepo) Delete(ctx context.Context, hash string) error {
	_, err := r.s.c(collSessions).DeleteOne(ctx, bson.D{{Key: "_id", Value: hash}})
	return err
}

func (r sessionsRepo) DeleteByUser(ctx context.Context, userID control.ID, except string) error {
	filter := bson.D{{Key: "user_id", Value: userID}}
	if except != "" {
		filter = append(filter, bson.E{Key: "_id", Value: bson.D{{Key: "$ne", Value: except}}})
	}
	_, err := r.s.c(collSessions).DeleteMany(ctx, filter)
	return err
}

type tokenDoc struct {
	Hash      string    `bson:"_id"`
	Kind      string    `bson:"kind"`
	UserID    string    `bson:"user_id"`
	CreatedAt time.Time `bson:"created_at"`
	ExpiresAt time.Time `bson:"expires_at"`
}

type tokensRepo struct{ s *Store }

func (r tokensRepo) Create(ctx context.Context, t control.Token) error {
	_, err := r.s.c(collTokens).InsertOne(ctx, tokenDoc{
		Hash: t.Hash, Kind: string(t.Kind), UserID: t.UserID, CreatedAt: utc(t.CreatedAt), ExpiresAt: utc(t.ExpiresAt),
	})
	if isDup(err) {
		return control.Conflict("token")
	}
	return err
}

func (r tokensRepo) Consume(ctx context.Context, hash string, kind control.TokenKind, now time.Time) (control.Token, error) {
	var d tokenDoc
	err := r.s.c(collTokens).FindOneAndDelete(ctx, bson.D{
		{Key: "_id", Value: hash},
		{Key: "kind", Value: string(kind)},
		{Key: "expires_at", Value: bson.D{{Key: "$gt", Value: now.UTC()}}},
	}).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return control.Token{}, control.ErrNotFound
	}
	return control.Token{Hash: d.Hash, Kind: control.TokenKind(d.Kind), UserID: d.UserID, CreatedAt: utc(d.CreatedAt), ExpiresAt: utc(d.ExpiresAt)}, err
}

func (r tokensRepo) DeleteByUser(ctx context.Context, userID control.ID, kind control.TokenKind) error {
	_, err := r.s.c(collTokens).DeleteMany(ctx, bson.D{
		{Key: "user_id", Value: userID},
		{Key: "kind", Value: string(kind)},
	})
	return err
}

type ownerDoc struct {
	OwnerUserID  string    `bson:"_id"`
	DatabaseName string    `bson:"database_name"`
	CreatedAt    time.Time `bson:"created_at"`
	Status       string    `bson:"status"`
}

type ownersRepo struct{ s *Store }

func (r ownersRepo) Create(ctx context.Context, o platform.OwnerInstallation) error {
	if o.Status == "" {
		o.Status = platform.OwnerStatusActive
	}
	_, err := r.s.c(collOwners).InsertOne(ctx, ownerDoc{
		OwnerUserID: o.OwnerUserID, DatabaseName: o.DatabaseName, CreatedAt: utc(o.CreatedAt), Status: o.Status,
	})
	if isDup(err) {
		return control.Conflict("owner")
	}
	return err
}

func (r ownersRepo) Get(ctx context.Context, ownerUserID control.ID) (platform.OwnerInstallation, error) {
	var d ownerDoc
	err := r.s.c(collOwners).FindOne(ctx, bson.D{{Key: "_id", Value: ownerUserID}}).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return platform.OwnerInstallation{}, control.ErrNotFound
	}
	return platform.OwnerInstallation{
		OwnerUserID: d.OwnerUserID, DatabaseName: d.DatabaseName, CreatedAt: utc(d.CreatedAt), Status: d.Status,
	}, err
}

func (r ownersRepo) Count(ctx context.Context) (int, error) {
	n, err := r.s.c(collOwners).CountDocuments(ctx, bson.D{})
	return int(n), err
}

func (r ownersRepo) List(ctx context.Context) ([]platform.OwnerInstallation, error) {
	cur, err := r.s.c(collOwners).Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var out []platform.OwnerInstallation
	for cur.Next(ctx) {
		var d ownerDoc
		if err := cur.Decode(&d); err != nil {
			return nil, err
		}
		out = append(out, platform.OwnerInstallation{
			OwnerUserID: d.OwnerUserID, DatabaseName: d.DatabaseName, CreatedAt: utc(d.CreatedAt), Status: d.Status,
		})
	}
	return out, cur.Err()
}

type keyRouteDoc struct {
	Hash      string    `bson:"_id"`
	OwnerID   string    `bson:"owner_id"`
	KeyID     string    `bson:"key_id"`
	CreatedAt time.Time `bson:"created_at"`
}

type keyRoutesRepo struct{ s *Store }

func (r keyRoutesRepo) Upsert(ctx context.Context, route platform.APIKeyRoute) error {
	_, err := r.s.c(collKeyRoutes).UpdateOne(ctx,
		bson.D{{Key: "_id", Value: route.Hash}},
		bson.D{{Key: "$set", Value: keyRouteDoc{
			Hash: route.Hash, OwnerID: route.OwnerID, KeyID: route.KeyID, CreatedAt: utc(route.CreatedAt),
		}}},
		options.UpdateOne().SetUpsert(true),
	)
	return err
}

func (r keyRoutesRepo) GetByHash(ctx context.Context, hash string) (platform.APIKeyRoute, error) {
	var d keyRouteDoc
	err := r.s.c(collKeyRoutes).FindOne(ctx, bson.D{{Key: "_id", Value: hash}}).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return platform.APIKeyRoute{}, control.ErrNotFound
	}
	return platform.APIKeyRoute{Hash: d.Hash, OwnerID: d.OwnerID, KeyID: d.KeyID, CreatedAt: utc(d.CreatedAt)}, err
}

func (r keyRoutesRepo) DeleteByHash(ctx context.Context, hash string) error {
	_, err := r.s.c(collKeyRoutes).DeleteOne(ctx, bson.D{{Key: "_id", Value: hash}})
	return err
}

func (r keyRoutesRepo) DeleteByOwner(ctx context.Context, ownerID control.ID) error {
	_, err := r.s.c(collKeyRoutes).DeleteMany(ctx, bson.D{{Key: "owner_id", Value: ownerID}})
	return err
}

type inviteRouteDoc struct {
	Hash      string    `bson:"_id"`
	OwnerID   string    `bson:"owner_id"`
	CreatedAt time.Time `bson:"created_at"`
}

type inviteRoutesRepo struct{ s *Store }

func (r inviteRoutesRepo) Upsert(ctx context.Context, route platform.InvitationRoute) error {
	_, err := r.s.c(collInviteRoutes).UpdateOne(ctx,
		bson.D{{Key: "_id", Value: route.Hash}},
		bson.D{{Key: "$set", Value: inviteRouteDoc{
			Hash: route.Hash, OwnerID: route.OwnerID, CreatedAt: utc(route.CreatedAt),
		}}},
		options.UpdateOne().SetUpsert(true),
	)
	return err
}

func (r inviteRoutesRepo) GetByHash(ctx context.Context, hash string) (platform.InvitationRoute, error) {
	var d inviteRouteDoc
	err := r.s.c(collInviteRoutes).FindOne(ctx, bson.D{{Key: "_id", Value: hash}}).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return platform.InvitationRoute{}, control.ErrNotFound
	}
	return platform.InvitationRoute{Hash: d.Hash, OwnerID: d.OwnerID, CreatedAt: utc(d.CreatedAt)}, err
}

func (r inviteRoutesRepo) DeleteByHash(ctx context.Context, hash string) error {
	_, err := r.s.c(collInviteRoutes).DeleteOne(ctx, bson.D{{Key: "_id", Value: hash}})
	return err
}

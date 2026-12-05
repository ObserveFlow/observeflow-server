// Package mongostore stores events in MongoDB.
//
// Each event is one document. Attributes are stored as a list of {k, v}
// pairs so any key works and one index covers every attribute. A TTL index on
// expire_at deletes events once their severity's retention has passed.
package mongostore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/ObserveFlow/observeflow-server/internal/event"
)

// duplicateKeyCode is MongoDB's error code for a unique index violation.
const duplicateKeyCode = 11000

type Options struct {
	URI        string
	Database   string
	Collection string
	// WriteConcern is "majority" or a number of nodes such as "1".
	WriteConcern   string
	ConnectTimeout time.Duration
	MaxPoolSize    uint64
	// Retention is how long events of each severity are kept.
	Retention map[event.Severity]time.Duration
	// Logger reports background work; it defaults to discarding.
	Logger *slog.Logger
	// SpanCollection and MetricCollection hold spans and metric points,
	// in the same database; they default to "spans" and "metrics".
	SpanCollection   string
	MetricCollection string
	// SpanRetention and MetricRetention are how long spans and metric
	// points are kept; they default to 7 and 30 days.
	SpanRetention   time.Duration
	MetricRetention time.Duration
}

type Store struct {
	client     *mongo.Client
	ownsClient bool
	collection *mongo.Collection
	retention  map[event.Severity]time.Duration
	logger     *slog.Logger

	spans, metrics                 *mongo.Collection
	spanRetention, metricRetention time.Duration

	// stopBackfill ends the background grouping of old events, which then
	// closes backfillDone.
	stopBackfill context.CancelFunc
	backfillDone chan struct{}
}

// Open connects to MongoDB, checks that it is reachable and creates the
// indexes the service needs. Creating indexes that already exist is a no-op.
// Close disconnects the client.
func Open(ctx context.Context, opts Options) (*Store, error) {
	client, err := mongo.Connect(options.Client().
		ApplyURI(opts.URI).
		SetAppName("observeflow").
		SetConnectTimeout(opts.ConnectTimeout).
		SetServerSelectionTimeout(opts.ConnectTimeout).
		SetMaxPoolSize(opts.MaxPoolSize))
	if err != nil {
		return nil, fmt.Errorf("mongodb: %w", err)
	}
	s, err := OpenWithClient(ctx, client, opts)
	if err != nil {
		_ = client.Disconnect(context.Background())
		return nil, err
	}
	s.ownsClient = true
	return s, nil
}

// OpenWithClient is Open with a client shared with other stores. opts.URI
// and MaxPoolSize are ignored, ConnectTimeout bounds the startup checks, and
// Close leaves the client connected.
func OpenWithClient(ctx context.Context, client *mongo.Client, opts Options) (*Store, error) {
	wc, err := parseWriteConcern(opts.WriteConcern)
	if err != nil {
		return nil, err
	}
	for _, sev := range []event.Severity{event.SeverityInfo, event.SeverityWarning, event.SeverityError} {
		if opts.Retention[sev] <= 0 {
			return nil, fmt.Errorf("no retention set for %s events", sev)
		}
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	opts.SpanCollection = cmp.Or(opts.SpanCollection, "spans")
	opts.MetricCollection = cmp.Or(opts.MetricCollection, "metrics")
	opts.SpanRetention = cmp.Or(opts.SpanRetention, 7*24*time.Hour)
	opts.MetricRetention = cmp.Or(opts.MetricRetention, 30*24*time.Hour)
	if names := []string{opts.Collection, opts.SpanCollection, opts.MetricCollection}; names[0] == names[1] || names[0] == names[2] || names[1] == names[2] {
		return nil, fmt.Errorf("the event, span and metric collections must have different names, got %q", names)
	}
	db := client.Database(opts.Database)
	collOpts := options.Collection().SetWriteConcern(wc)
	s := &Store{
		client:          client,
		collection:      db.Collection(opts.Collection, collOpts),
		retention:       opts.Retention,
		logger:          opts.Logger,
		spans:           db.Collection(opts.SpanCollection, collOpts),
		metrics:         db.Collection(opts.MetricCollection, collOpts),
		spanRetention:   opts.SpanRetention,
		metricRetention: opts.MetricRetention,
	}
	if opts.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.ConnectTimeout)
		defer cancel()
	}
	if err := s.Ready(ctx); err != nil {
		return nil, fmt.Errorf("mongodb is not reachable: %w", err)
	}
	if err := s.ensureIndexes(ctx); err != nil {
		return nil, err
	}
	bctx, stop := context.WithCancel(context.Background())
	s.stopBackfill, s.backfillDone = stop, make(chan struct{})
	go func() {
		defer close(s.backfillDone)
		if err := s.backfill(bctx); err != nil && bctx.Err() == nil {
			s.logger.Warn("grouping stored errors into issues failed; it is retried at the next start", "error", err)
		}
	}()
	return s, nil
}

func parseWriteConcern(s string) (*writeconcern.WriteConcern, error) {
	journal := true
	if s == "majority" {
		return &writeconcern.WriteConcern{W: "majority", Journal: &journal}, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		return nil, fmt.Errorf(`write concern must be "majority" or a positive number, got %q`, s)
	}
	return &writeconcern.WriteConcern{W: n, Journal: &journal}, nil
}

// Index names are part of the deployed schema; changing one creates a second
// index instead of replacing the first.
var indexes = []mongo.IndexModel{
	{
		Keys:    bson.D{{Key: "project", Value: 1}, {Key: "event_id", Value: 1}},
		Options: options.Index().SetName("project_event_id").SetUnique(true),
	},
	{
		Keys: bson.D{
			{Key: "project", Value: 1}, {Key: "service", Value: 1}, {Key: "environment", Value: 1},
			{Key: "severity", Value: 1}, {Key: "timestamp", Value: -1},
		},
		Options: options.Index().SetName("project_service_environment_severity_timestamp"),
	},
	{
		// Tenant-scoped queries from the dashboard. Events from keys still
		// in the config file have no org_id and are not in this index's prefix.
		Keys: bson.D{
			{Key: "org_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "service_id", Value: 1},
			{Key: "severity", Value: 1}, {Key: "timestamp", Value: -1},
		},
		Options: options.Index().SetName("org_project_service_severity_timestamp"),
	},
	{
		// Newest-first pages over a whole project (logs, the overview).
		Keys:    bson.D{{Key: "org_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "timestamp", Value: -1}},
		Options: options.Index().SetName("org_project_timestamp"),
	},
	{
		Keys:    bson.D{{Key: "org_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "event_id", Value: 1}},
		Options: options.Index().SetName("org_project_event_id"),
	},
	{
		// One issue's events, and the lifetime figures of issues.
		Keys: bson.D{
			{Key: "org_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "fingerprint", Value: 1}, {Key: "timestamp", Value: -1},
		},
		Options: options.Index().SetName("org_project_fingerprint_timestamp").
			SetPartialFilterExpression(bson.D{{Key: "fingerprint", Value: bson.D{{Key: "$exists", Value: true}}}}),
	},
	{
		// Logs and errors of one trace.
		Keys: bson.D{{Key: "org_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "trace_id", Value: 1}},
		Options: options.Index().SetName("org_project_trace_id").
			SetPartialFilterExpression(bson.D{{Key: "trace_id", Value: bson.D{{Key: "$exists", Value: true}}}}),
	},
	{
		// When each service last reported, across projects.
		Keys:    bson.D{{Key: "org_id", Value: 1}, {Key: "service_id", Value: 1}, {Key: "timestamp", Value: -1}},
		Options: options.Index().SetName("org_service_timestamp"),
	},
	{
		Keys:    bson.D{{Key: "attributes.k", Value: 1}, {Key: "attributes.v", Value: 1}},
		Options: options.Index().SetName("attributes_k_v"),
	},
	{
		Keys:    bson.D{{Key: "expire_at", Value: 1}},
		Options: options.Index().SetName("expire_at_ttl").SetExpireAfterSeconds(0),
	},
}

func (s *Store) ensureIndexes(ctx context.Context) error {
	if _, err := s.collection.Indexes().CreateMany(ctx, indexes); err != nil {
		return fmt.Errorf("create mongodb indexes: %w", err)
	}
	if _, err := s.spans.Indexes().CreateMany(ctx, spanIndexes); err != nil {
		return fmt.Errorf("create mongodb span indexes: %w", err)
	}
	if _, err := s.metrics.Indexes().CreateMany(ctx, metricIndexes); err != nil {
		return fmt.Errorf("create mongodb metric indexes: %w", err)
	}
	return nil
}

// Process inserts events. Events whose (project, event_id) is already stored
// are skipped, so a client resending an event never creates a second copy.
func (s *Store) Process(ctx context.Context, events []event.Event) error {
	docs := make([]any, len(events))
	for i, e := range events {
		docs[i] = s.toDocument(e)
	}
	_, err := s.collection.InsertMany(ctx, docs, options.InsertMany().SetOrdered(false))
	if err == nil || onlyDuplicates(err) {
		return nil
	}
	return fmt.Errorf("insert events: %w", err)
}

// onlyDuplicates reports whether err means every failed insert was already
// stored and the write concern was met for the rest.
func onlyDuplicates(err error) bool {
	var bwe mongo.BulkWriteException
	if !errors.As(err, &bwe) || bwe.WriteConcernError != nil || len(bwe.WriteErrors) == 0 {
		return false
	}
	for _, we := range bwe.WriteErrors {
		if we.Code != duplicateKeyCode {
			return false
		}
	}
	return true
}

// Ready reports whether the primary is reachable.
func (s *Store) Ready(ctx context.Context) error {
	return s.client.Ping(ctx, readpref.Primary())
}

func (s *Store) Close(ctx context.Context) error {
	if s.stopBackfill != nil {
		s.stopBackfill()
		<-s.backfillDone
	}
	if !s.ownsClient {
		return nil
	}
	return s.client.Disconnect(ctx)
}

type document struct {
	EventID        string         `bson:"event_id"`
	Project        string         `bson:"project"`
	OrgID          string         `bson:"org_id,omitempty"`
	ProjectID      string         `bson:"project_id,omitempty"`
	ServiceID      string         `bson:"service_id,omitempty"`
	EnvironmentID  string         `bson:"environment_id,omitempty"`
	Service        string         `bson:"service"`
	Environment    string         `bson:"environment"`
	AppVersion     string         `bson:"app_version,omitempty"`
	Hostname       string         `bson:"hostname,omitempty"`
	OS             string         `bson:"os,omitempty"`
	RuntimeVersion string         `bson:"runtime_version,omitempty"`
	SDKName        string         `bson:"sdk_name,omitempty"`
	SDKVersion     string         `bson:"sdk_version,omitempty"`
	Timestamp      time.Time      `bson:"timestamp"`
	ReceivedAt     time.Time      `bson:"received_at"`
	ExpireAt       time.Time      `bson:"expire_at"`
	Severity       string         `bson:"severity"`
	Unhandled      bool           `bson:"unhandled"`
	Message        string         `bson:"message,omitempty"`
	ErrorType      string         `bson:"error_type,omitempty"`
	Stack          []frameDoc     `bson:"stack,omitempty"`
	Causes         []causeDoc     `bson:"causes,omitempty"`
	Attributes     []attributeDoc `bson:"attributes,omitempty"`
	TraceID        string         `bson:"trace_id,omitempty"`
	SpanID         string         `bson:"span_id,omitempty"`
	Fingerprint    string         `bson:"fingerprint,omitempty"`
	Culprit        string         `bson:"culprit,omitempty"`
}

type frameDoc struct {
	Function  string `bson:"function"`
	File      string `bson:"file"`
	Line      int    `bson:"line"`
	InProject bool   `bson:"in_project"`
}

type causeDoc struct {
	ErrorType string     `bson:"error_type,omitempty"`
	Message   string     `bson:"message,omitempty"`
	Stack     []frameDoc `bson:"stack,omitempty"`
}

type attributeDoc struct {
	K string `bson:"k"`
	V any    `bson:"v"`
}

func (s *Store) toDocument(e event.Event) document {
	d := document{
		EventID:        e.EventID,
		Project:        e.Project,
		OrgID:          e.OrgID,
		ProjectID:      e.ProjectID,
		ServiceID:      e.ServiceID,
		EnvironmentID:  e.EnvironmentID,
		Service:        e.Source.Service,
		Environment:    e.Source.Environment,
		AppVersion:     e.Source.AppVersion,
		Hostname:       e.Source.Hostname,
		OS:             e.Source.OS,
		RuntimeVersion: e.Source.RuntimeVersion,
		SDKName:        e.Source.SDKName,
		SDKVersion:     e.Source.SDKVersion,
		Timestamp:      e.Timestamp,
		ReceivedAt:     e.ReceivedAt,
		ExpireAt:       e.ReceivedAt.Add(s.retention[e.Severity]),
		Severity:       e.Severity.String(),
		Unhandled:      e.Unhandled,
		Message:        e.Message,
		ErrorType:      e.ErrorType,
		Stack:          toFrames(e.Stack),
		TraceID:        e.TraceID,
		SpanID:         e.SpanID,
		Fingerprint:    e.Fingerprint,
		Culprit:        e.Culprit,
	}
	if len(e.Causes) > 0 {
		d.Causes = make([]causeDoc, len(e.Causes))
		for i, c := range e.Causes {
			d.Causes[i] = causeDoc{ErrorType: c.ErrorType, Message: c.Message, Stack: toFrames(c.Stack)}
		}
	}
	if len(e.Attributes) > 0 {
		d.Attributes = make([]attributeDoc, len(e.Attributes))
		for i, a := range e.Attributes {
			d.Attributes[i] = attributeDoc{K: a.Key, V: a.Value}
		}
	}
	return d
}

func toFrames(frames []event.Frame) []frameDoc {
	if len(frames) == 0 {
		return nil
	}
	out := make([]frameDoc, len(frames))
	for i, f := range frames {
		out[i] = frameDoc{Function: f.Function, File: f.File, Line: f.Line, InProject: f.InProject}
	}
	return out
}

// event turns a stored document back into an event.
func (d document) event() event.Event {
	e := event.Event{
		EventID:       d.EventID,
		Project:       d.Project,
		OrgID:         d.OrgID,
		ProjectID:     d.ProjectID,
		ServiceID:     d.ServiceID,
		EnvironmentID: d.EnvironmentID,
		Source: event.Source{
			Service: d.Service, Environment: d.Environment, AppVersion: d.AppVersion, Hostname: d.Hostname,
			OS: d.OS, RuntimeVersion: d.RuntimeVersion, SDKName: d.SDKName, SDKVersion: d.SDKVersion,
		},
		Timestamp:   d.Timestamp.UTC(),
		ReceivedAt:  d.ReceivedAt.UTC(),
		Severity:    parseSeverity(d.Severity),
		Unhandled:   d.Unhandled,
		Message:     d.Message,
		ErrorType:   d.ErrorType,
		Stack:       fromFrames(d.Stack),
		TraceID:     d.TraceID,
		SpanID:      d.SpanID,
		Fingerprint: d.Fingerprint,
		Culprit:     d.Culprit,
	}
	for _, c := range d.Causes {
		e.Causes = append(e.Causes, event.Cause{ErrorType: c.ErrorType, Message: c.Message, Stack: fromFrames(c.Stack)})
	}
	for _, a := range d.Attributes {
		v := a.V
		if i, ok := v.(int32); ok { // BSON keeps small integers as int32
			v = int64(i)
		}
		e.Attributes = append(e.Attributes, event.Attribute{Key: a.K, Value: v})
	}
	return e
}

func parseSeverity(s string) event.Severity {
	for _, sev := range []event.Severity{event.SeverityInfo, event.SeverityWarning, event.SeverityError} {
		if sev.String() == s {
			return sev
		}
	}
	return 0
}

func fromFrames(frames []frameDoc) []event.Frame {
	if len(frames) == 0 {
		return nil
	}
	out := make([]event.Frame, len(frames))
	for i, f := range frames {
		out[i] = event.Frame{Function: f.Function, File: f.File, Line: f.Line, InProject: f.InProject}
	}
	return out
}

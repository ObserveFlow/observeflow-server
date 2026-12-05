package mongostore

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// Spans and metric points live in their own collections, each with a TTL
// index on expire_at. Percentiles use $percentile, which needs MongoDB 7.0.

var (
	_ telemetry.SpanReader   = (*Store)(nil)
	_ telemetry.SpanWriter   = (*Store)(nil)
	_ telemetry.MetricReader = (*Store)(nil)
	_ telemetry.MetricWriter = (*Store)(nil)
)

var spanIndexes = []mongo.IndexModel{
	{
		Keys:    bson.D{{Key: "project_id", Value: 1}, {Key: "trace_id", Value: 1}, {Key: "span_id", Value: 1}},
		Options: options.Index().SetName("project_trace_span").SetUnique(true),
	},
	{
		Keys:    bson.D{{Key: "org_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "start", Value: -1}},
		Options: options.Index().SetName("org_project_start"),
	},
	{
		Keys:    bson.D{{Key: "org_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "entry", Value: 1}, {Key: "start", Value: -1}},
		Options: options.Index().SetName("org_project_entry_start"),
	},
	{
		Keys:    bson.D{{Key: "expire_at", Value: 1}},
		Options: options.Index().SetName("expire_at_ttl").SetExpireAfterSeconds(0),
	},
}

var metricIndexes = []mongo.IndexModel{
	{
		Keys:    bson.D{{Key: "org_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "name", Value: 1}, {Key: "time", Value: -1}},
		Options: options.Index().SetName("org_project_name_time"),
	},
	{
		Keys:    bson.D{{Key: "org_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "time", Value: -1}},
		Options: options.Index().SetName("org_project_time"),
	},
	{
		Keys:    bson.D{{Key: "expire_at", Value: 1}},
		Options: options.Index().SetName("expire_at_ttl").SetExpireAfterSeconds(0),
	},
}

type spanDoc struct {
	OrgID         string    `bson:"org_id"`
	ProjectID     string    `bson:"project_id"`
	ServiceID     string    `bson:"service_id"`
	EnvironmentID string    `bson:"environment_id,omitempty"`
	Service       string    `bson:"service"`
	Environment   string    `bson:"environment"`
	TraceID       string    `bson:"trace_id"`
	SpanID        string    `bson:"span_id"`
	ParentSpanID  string    `bson:"parent_span_id"` // "" for roots, so it can be matched
	Name          string    `bson:"name"`
	Kind          string    `bson:"kind"`
	Start         time.Time `bson:"start"`
	End           time.Time `bson:"end"`
	DurationNs    int64     `bson:"duration_ns"`
	// StartNs and EndNs keep the nanoseconds that dates round away.
	StartNs       int64          `bson:"start_ns"`
	EndNs         int64          `bson:"end_ns"`
	Error         bool           `bson:"error"`
	StatusMessage string         `bson:"status_message,omitempty"`
	Entry         bool           `bson:"entry"`
	Attributes    []attributeDoc `bson:"attributes,omitempty"`
	AppVersion    string         `bson:"app_version,omitempty"`
	Hostname      string         `bson:"hostname,omitempty"`
	ReceivedAt    time.Time      `bson:"received_at"`
	ExpireAt      time.Time      `bson:"expire_at"`
}

func attrDocs(attrs []event.Attribute) []attributeDoc {
	if len(attrs) == 0 {
		return nil
	}
	out := make([]attributeDoc, len(attrs))
	for i, a := range attrs {
		out[i] = attributeDoc{K: a.Key, V: a.Value}
	}
	return out
}

func fromAttrDocs(docs []attributeDoc) []event.Attribute {
	var out []event.Attribute
	for _, a := range docs {
		v := a.V
		if i, ok := v.(int32); ok {
			v = int64(i)
		}
		out = append(out, event.Attribute{Key: a.K, Value: v})
	}
	return out
}

func (d spanDoc) span() telemetry.Span {
	return telemetry.Span{
		OrgID: d.OrgID, ProjectID: d.ProjectID, ServiceID: d.ServiceID, EnvironmentID: d.EnvironmentID,
		Service: d.Service, Environment: d.Environment, TraceID: d.TraceID, SpanID: d.SpanID, ParentSpanID: d.ParentSpanID,
		Name: d.Name, Kind: d.Kind, Start: time.Unix(0, d.StartNs).UTC(), Duration: time.Duration(d.DurationNs), Error: d.Error,
		StatusMessage: d.StatusMessage, Entry: d.Entry, Attributes: fromAttrDocs(d.Attributes),
		AppVersion: d.AppVersion, Hostname: d.Hostname, ReceivedAt: d.ReceivedAt.UTC(),
	}
}

func (s *Store) WriteSpans(ctx context.Context, spans []telemetry.Span) error {
	if len(spans) == 0 {
		return nil
	}
	docs := make([]any, len(spans))
	for i, sp := range spans {
		docs[i] = spanDoc{
			OrgID: sp.OrgID, ProjectID: sp.ProjectID, ServiceID: sp.ServiceID, EnvironmentID: sp.EnvironmentID,
			Service: sp.Service, Environment: sp.Environment, TraceID: sp.TraceID, SpanID: sp.SpanID, ParentSpanID: sp.ParentSpanID,
			Name: sp.Name, Kind: sp.Kind, Start: sp.Start, End: sp.End(), DurationNs: int64(sp.Duration), StartNs: sp.Start.UnixNano(), EndNs: sp.End().UnixNano(), Error: sp.Error,
			StatusMessage: sp.StatusMessage, Entry: sp.Entry, Attributes: attrDocs(sp.Attributes),
			AppVersion: sp.AppVersion, Hostname: sp.Hostname, ReceivedAt: sp.ReceivedAt, ExpireAt: sp.ReceivedAt.Add(s.spanRetention),
		}
	}
	_, err := s.spans.InsertMany(ctx, docs, options.InsertMany().SetOrdered(false))
	if err == nil || onlyDuplicates(err) {
		return nil
	}
	return fmt.Errorf("insert spans: %w", err)
}

func spanConditions(q telemetry.SpanQuery) bson.A {
	c := bson.A{bson.D{{Key: "org_id", Value: q.OrgID}}}
	if q.ProjectID != "" {
		c = append(c, bson.D{{Key: "project_id", Value: q.ProjectID}})
	}
	if !q.From.IsZero() {
		c = append(c, bson.D{{Key: "start", Value: bson.D{{Key: "$gte", Value: q.From}}}})
	}
	if !q.To.IsZero() {
		c = append(c, bson.D{{Key: "start", Value: bson.D{{Key: "$lt", Value: q.To}}}})
	}
	if len(q.ServiceIDs) > 0 {
		c = append(c, bson.D{{Key: "service_id", Value: bson.D{{Key: "$in", Value: q.ServiceIDs}}}})
	}
	if len(q.Environments) > 0 {
		c = append(c, bson.D{{Key: "environment", Value: bson.D{{Key: "$in", Value: q.Environments}}}})
	}
	if q.EntryOnly {
		c = append(c, bson.D{{Key: "entry", Value: true}})
	}
	if q.RootOnly {
		c = append(c, bson.D{{Key: "parent_span_id", Value: ""}})
	}
	return c
}

type traceRow struct {
	TraceID    string    `bson:"_id"`
	Start      time.Time `bson:"start"`
	StartNs    int64     `bson:"start_ns"`
	DurationNs int64     `bson:"duration_ns"`
	SpanCount  int       `bson:"span_count"`
	ErrorCount int       `bson:"error_count"`
	ServiceIDs []string  `bson:"service_ids"`
	Services   []string  `bson:"services"`
	Root       struct {
		Name        string `bson:"name"`
		Service     string `bson:"service"`
		Environment string `bson:"env"`
	} `bson:"root"`
}

func (s *Store) Traces(ctx context.Context, q telemetry.TraceQuery, after *telemetry.TraceCursor, limit int) ([]telemetry.TraceSummary, error) {
	sq := telemetry.SpanQuery{OrgID: q.OrgID, ProjectID: q.ProjectID, From: q.From, To: q.To}
	post := bson.A{}
	if len(q.ServiceIDs) > 0 {
		post = append(post, bson.D{{Key: "service_ids", Value: bson.D{{Key: "$in", Value: q.ServiceIDs}}}})
	}
	if len(q.Environments) > 0 {
		post = append(post, bson.D{{Key: "root.env", Value: bson.D{{Key: "$in", Value: q.Environments}}}})
	}
	switch q.Status {
	case "error":
		post = append(post, bson.D{{Key: "error_count", Value: bson.D{{Key: "$gt", Value: 0}}}})
	case "ok":
		post = append(post, bson.D{{Key: "error_count", Value: 0}})
	}
	if q.MinDuration > 0 {
		post = append(post, bson.D{{Key: "duration_ns", Value: bson.D{{Key: "$gte", Value: int64(q.MinDuration)}}}})
	}
	if q.Text != "" {
		re := bson.Regex{Pattern: regexp.QuoteMeta(q.Text), Options: "i"}
		post = append(post, bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "_id", Value: q.Text}},
			bson.D{{Key: "root.name", Value: re}},
			bson.D{{Key: "root.service", Value: re}},
		}}})
	}
	if after != nil {
		post = append(post, bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "start_ns", Value: bson.D{{Key: "$lt", Value: after.Start.UnixNano()}}}},
			bson.D{{Key: "start_ns", Value: after.Start.UnixNano()}, {Key: "_id", Value: bson.D{{Key: "$lt", Value: after.TraceID}}}},
		}}})
	}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "$and", Value: spanConditions(sq)}}}},
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$trace_id"},
			{Key: "start", Value: bson.D{{Key: "$min", Value: "$start"}}},
			{Key: "start_ns", Value: bson.D{{Key: "$min", Value: "$start_ns"}}},
			{Key: "end_ns", Value: bson.D{{Key: "$max", Value: "$end_ns"}}},
			{Key: "span_count", Value: bson.D{{Key: "$sum", Value: 1}}},
			{Key: "error_count", Value: bson.D{{Key: "$sum", Value: bson.D{{Key: "$cond", Value: bson.A{"$error", 1, 0}}}}}},
			{Key: "service_ids", Value: bson.D{{Key: "$addToSet", Value: "$service_id"}}},
			{Key: "services", Value: bson.D{{Key: "$addToSet", Value: "$service"}}},
			// Objects compare field by field: spans without a parent first,
			// then the earliest.
			{Key: "root", Value: bson.D{{Key: "$min", Value: bson.D{
				{Key: "r", Value: bson.D{{Key: "$cond", Value: bson.A{bson.D{{Key: "$eq", Value: bson.A{"$parent_span_id", ""}}}, 0, 1}}}},
				{Key: "t", Value: "$start"},
				{Key: "name", Value: "$name"},
				{Key: "service", Value: "$service"},
				{Key: "env", Value: "$environment"},
			}}}},
		}}},
		{{Key: "$addFields", Value: bson.D{{Key: "duration_ns", Value: bson.D{{Key: "$subtract", Value: bson.A{"$end_ns", "$start_ns"}}}}}}},
	}
	if len(post) > 0 {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "$and", Value: post}}}})
	}
	pipeline = append(pipeline,
		bson.D{{Key: "$sort", Value: bson.D{{Key: "start_ns", Value: -1}, {Key: "_id", Value: -1}}}},
		bson.D{{Key: "$limit", Value: limit}},
	)
	var rows []traceRow
	if err := aggregate(ctx, s.spans, pipeline, &rows); err != nil {
		return nil, err
	}
	out := make([]telemetry.TraceSummary, len(rows))
	for i, r := range rows {
		t := telemetry.TraceSummary{
			TraceID: r.TraceID, RootService: r.Root.Service, RootName: r.Root.Name, Environment: r.Root.Environment,
			Start: time.Unix(0, r.StartNs).UTC(), Duration: time.Duration(r.DurationNs),
			SpanCount: r.SpanCount, ErrorCount: r.ErrorCount, ServiceIDs: r.ServiceIDs, Services: r.Services,
		}
		slices.Sort(t.ServiceIDs)
		slices.Sort(t.Services)
		out[i] = t
	}
	return out, nil
}

func (s *Store) TraceSpans(ctx context.Context, orgID, projectID, traceID string) ([]telemetry.Span, error) {
	cur, err := s.spans.Find(ctx,
		bson.D{{Key: "org_id", Value: orgID}, {Key: "project_id", Value: projectID}, {Key: "trace_id", Value: traceID}},
		options.Find().SetSort(bson.D{{Key: "start_ns", Value: 1}}).SetLimit(10_000))
	if err != nil {
		return nil, fmt.Errorf("find spans: %w", err)
	}
	var docs []spanDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("read spans: %w", err)
	}
	out := make([]telemetry.Span, len(docs))
	for i, d := range docs {
		out[i] = d.span()
	}
	return out, nil
}

func (s *Store) SpanStats(ctx context.Context, q telemetry.SpanQuery, b telemetry.Bucketing, by telemetry.GroupBy) (map[string][]telemetry.SpanBucket, error) {
	if b.Width <= 0 || b.Count <= 0 {
		return map[string][]telemetry.SpanBucket{}, nil
	}
	var key any = ""
	if by == telemetry.GroupService {
		key = "$service_id"
	}
	durMs := bson.D{{Key: "$divide", Value: bson.A{"$duration_ns", 1e6}}}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "$and", Value: spanConditions(q)}}}},
		bucketStageOn("$start", b),
		inBuckets(b),
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: bson.D{{Key: "i", Value: "$i"}, {Key: "k", Value: key}}},
			{Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}},
			{Key: "errors", Value: bson.D{{Key: "$sum", Value: bson.D{{Key: "$cond", Value: bson.A{"$error", 1, 0}}}}}},
			{Key: "dsum", Value: bson.D{{Key: "$sum", Value: durMs}}},
			{Key: "p", Value: bson.D{{Key: "$percentile", Value: bson.D{
				{Key: "input", Value: durMs}, {Key: "p", Value: bson.A{0.5, 0.95, 0.99}}, {Key: "method", Value: "approximate"},
			}}}},
		}}},
	}
	var rows []struct {
		ID struct {
			I int    `bson:"i"`
			K string `bson:"k"`
		} `bson:"_id"`
		N      int64     `bson:"n"`
		Errors int64     `bson:"errors"`
		DSum   float64   `bson:"dsum"`
		P      []float64 `bson:"p"`
	}
	if err := aggregate(ctx, s.spans, pipeline, &rows); err != nil {
		return nil, err
	}
	out := map[string][]telemetry.SpanBucket{}
	for _, r := range rows {
		if out[r.ID.K] == nil {
			out[r.ID.K] = make([]telemetry.SpanBucket, b.Count)
		}
		bk := telemetry.SpanBucket{Count: r.N, Errors: r.Errors, DurationSum: r.DSum}
		if len(r.P) == 3 {
			bk.P50, bk.P95, bk.P99 = r.P[0], r.P[1], r.P[2]
		}
		out[r.ID.K][r.ID.I] = bk
	}
	return out, nil
}

func (s *Store) CountSpans(ctx context.Context, q telemetry.SpanQuery) (int64, error) {
	n, err := s.spans.CountDocuments(ctx, bson.D{{Key: "$and", Value: spanConditions(q)}})
	if err != nil {
		return 0, fmt.Errorf("count spans: %w", err)
	}
	return n, nil
}

type metricDoc struct {
	OrgID         string         `bson:"org_id"`
	ProjectID     string         `bson:"project_id"`
	ServiceID     string         `bson:"service_id"`
	EnvironmentID string         `bson:"environment_id,omitempty"`
	Service       string         `bson:"service"`
	Environment   string         `bson:"environment"`
	Name          string         `bson:"name"`
	Unit          string         `bson:"unit,omitempty"`
	Kind          string         `bson:"kind"`
	Time          time.Time      `bson:"time"`
	Value         float64        `bson:"value"`
	Count         int64          `bson:"count,omitempty"`
	Attributes    []attributeDoc `bson:"attributes,omitempty"`
	ReceivedAt    time.Time      `bson:"received_at"`
	ExpireAt      time.Time      `bson:"expire_at"`
}

func (s *Store) WriteMetrics(ctx context.Context, points []telemetry.MetricPoint) error {
	if len(points) == 0 {
		return nil
	}
	docs := make([]any, len(points))
	for i, p := range points {
		docs[i] = metricDoc{
			OrgID: p.OrgID, ProjectID: p.ProjectID, ServiceID: p.ServiceID, EnvironmentID: p.EnvironmentID,
			Service: p.Service, Environment: p.Environment, Name: p.Name, Unit: p.Unit, Kind: string(p.Kind),
			Time: p.Time, Value: p.Value, Count: int64(p.Count), Attributes: attrDocs(p.Attributes),
			ReceivedAt: p.ReceivedAt, ExpireAt: p.ReceivedAt.Add(s.metricRetention),
		}
	}
	if _, err := s.metrics.InsertMany(ctx, docs, options.InsertMany().SetOrdered(false)); err != nil {
		return fmt.Errorf("insert metric points: %w", err)
	}
	return nil
}

func metricConditions(q telemetry.MetricQuery) bson.A {
	c := bson.A{bson.D{{Key: "org_id", Value: q.OrgID}}}
	if q.ProjectID != "" {
		c = append(c, bson.D{{Key: "project_id", Value: q.ProjectID}})
	}
	if len(q.Names) > 0 {
		c = append(c, bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: q.Names}}}})
	}
	if !q.From.IsZero() {
		c = append(c, bson.D{{Key: "time", Value: bson.D{{Key: "$gte", Value: q.From}}}})
	}
	if !q.To.IsZero() {
		c = append(c, bson.D{{Key: "time", Value: bson.D{{Key: "$lt", Value: q.To}}}})
	}
	if len(q.ServiceIDs) > 0 {
		c = append(c, bson.D{{Key: "service_id", Value: bson.D{{Key: "$in", Value: q.ServiceIDs}}}})
	}
	if len(q.Environments) > 0 {
		c = append(c, bson.D{{Key: "environment", Value: bson.D{{Key: "$in", Value: q.Environments}}}})
	}
	return c
}

func (s *Store) MetricNames(ctx context.Context, q telemetry.MetricQuery) ([]telemetry.MetricInfo, error) {
	var rows []struct {
		Name string `bson:"_id"`
		Unit string `bson:"unit"`
		Kind string `bson:"kind"`
	}
	err := aggregate(ctx, s.metrics, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "$and", Value: metricConditions(q)}}}},
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$name"}, {Key: "unit", Value: bson.D{{Key: "$first", Value: "$unit"}}}, {Key: "kind", Value: bson.D{{Key: "$first", Value: "$kind"}}}}}},
		{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
	}, &rows)
	if err != nil {
		return nil, err
	}
	out := make([]telemetry.MetricInfo, len(rows))
	for i, r := range rows {
		out[i] = telemetry.MetricInfo{Name: r.Name, Unit: r.Unit, Kind: telemetry.MetricKind(r.Kind)}
	}
	return out, nil
}

func (s *Store) MetricSeries(ctx context.Context, q telemetry.MetricQuery, b telemetry.Bucketing, by telemetry.GroupBy) (map[string][]telemetry.MetricBucket, error) {
	if b.Width <= 0 || b.Count <= 0 {
		return map[string][]telemetry.MetricBucket{}, nil
	}
	var key any = ""
	if by == telemetry.GroupService {
		key = "$service_id"
	}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "$and", Value: metricConditions(q)}}}},
		bucketStageOn("$time", b),
		inBuckets(b),
		// Points of one instant (one per attribute set) add up first.
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: bson.D{{Key: "i", Value: "$i"}, {Key: "k", Value: key}, {Key: "t", Value: "$time"}}},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$value"}}},
			{Key: "count", Value: bson.D{{Key: "$sum", Value: "$count"}}},
		}}},
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: bson.D{{Key: "i", Value: "$_id.i"}, {Key: "k", Value: "$_id.k"}}},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$total"}}},
			{Key: "count", Value: bson.D{{Key: "$sum", Value: "$count"}}},
			{Key: "instants", Value: bson.D{{Key: "$sum", Value: 1}}},
		}}},
	}
	var rows []struct {
		ID struct {
			I int    `bson:"i"`
			K string `bson:"k"`
		} `bson:"_id"`
		Total    float64 `bson:"total"`
		Count    int64   `bson:"count"`
		Instants int64   `bson:"instants"`
	}
	if err := aggregate(ctx, s.metrics, pipeline, &rows); err != nil {
		return nil, err
	}
	out := map[string][]telemetry.MetricBucket{}
	for _, r := range rows {
		if out[r.ID.K] == nil {
			out[r.ID.K] = make([]telemetry.MetricBucket, b.Count)
		}
		out[r.ID.K][r.ID.I] = telemetry.MetricBucket{Total: r.Total, Count: uint64(r.Count), Instants: r.Instants}
	}
	return out, nil
}

func (s *Store) CountMetrics(ctx context.Context, q telemetry.MetricQuery) (int64, error) {
	n, err := s.metrics.CountDocuments(ctx, bson.D{{Key: "$and", Value: metricConditions(q)}})
	if err != nil {
		return 0, fmt.Errorf("count metric points: %w", err)
	}
	return n, nil
}

func aggregate(ctx context.Context, c *mongo.Collection, pipeline mongo.Pipeline, out any) error {
	cur, err := c.Aggregate(ctx, pipeline, options.Aggregate().SetAllowDiskUse(true))
	if err != nil {
		var ce mongo.CommandError
		if errors.As(err, &ce) && ce.Code == unrecognizedExpressionCode {
			return fmt.Errorf("aggregate %s: this MongoDB is too old for trace statistics (MongoDB 7.0 or newer is needed): %w", c.Name(), err)
		}
		return fmt.Errorf("aggregate %s: %w", c.Name(), err)
	}
	if err := cur.All(ctx, out); err != nil {
		return fmt.Errorf("read aggregation: %w", err)
	}
	return nil
}

// unrecognizedExpressionCode is MongoDB's error for an unknown operator such
// as $percentile on servers before 7.0.
const unrecognizedExpressionCode = 168

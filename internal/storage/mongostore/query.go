package mongostore

import (
	"cmp"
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

var _ telemetry.Reader = (*Store)(nil)

// conditions translates q into filter clauses, to be combined with $and. It
// must agree with telemetry.Matches.
func conditions(q telemetry.Query) bson.A {
	c := bson.A{bson.D{{Key: "org_id", Value: q.OrgID}}}
	if q.ProjectID != "" {
		c = append(c, bson.D{{Key: "project_id", Value: q.ProjectID}})
	}
	if !q.From.IsZero() {
		c = append(c, bson.D{{Key: "timestamp", Value: bson.D{{Key: "$gte", Value: q.From}}}})
	}
	if !q.To.IsZero() {
		c = append(c, bson.D{{Key: "timestamp", Value: bson.D{{Key: "$lt", Value: q.To}}}})
	}
	if len(q.ServiceIDs) > 0 {
		c = append(c, bson.D{{Key: "service_id", Value: bson.D{{Key: "$in", Value: q.ServiceIDs}}}})
	}
	if len(q.Environments) > 0 {
		c = append(c, bson.D{{Key: "environment", Value: bson.D{{Key: "$in", Value: q.Environments}}}})
	}
	if len(q.Severities) > 0 {
		names := make([]string, len(q.Severities))
		for i, s := range q.Severities {
			names[i] = s.String()
		}
		c = append(c, bson.D{{Key: "severity", Value: bson.D{{Key: "$in", Value: names}}}})
	}
	switch {
	case q.Fingerprint != "":
		c = append(c, bson.D{{Key: "fingerprint", Value: q.Fingerprint}})
	case q.ErrorsOnly:
		c = append(c, bson.D{{Key: "fingerprint", Value: bson.D{{Key: "$exists", Value: true}}}})
	}
	if q.TraceID != "" {
		c = append(c, bson.D{{Key: "trace_id", Value: q.TraceID}})
	}
	if q.SpanID != "" {
		c = append(c, bson.D{{Key: "span_id", Value: q.SpanID}})
	}
	if q.Text != "" {
		re := bson.Regex{Pattern: regexp.QuoteMeta(q.Text), Options: "i"}
		c = append(c, bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "message", Value: re}},
			bson.D{{Key: "error_type", Value: re}},
			bson.D{{Key: "attributes.v", Value: re}},
		}}})
	}
	return c
}

func filter(q telemetry.Query) bson.D {
	return bson.D{{Key: "$and", Value: conditions(q)}}
}

func (s *Store) Events(ctx context.Context, q telemetry.Query, after *telemetry.Cursor, limit int) ([]event.Event, error) {
	c := conditions(q)
	if after != nil {
		c = append(c, bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "timestamp", Value: bson.D{{Key: "$lt", Value: after.Timestamp}}}},
			bson.D{{Key: "timestamp", Value: after.Timestamp}, {Key: "event_id", Value: bson.D{{Key: "$lt", Value: after.EventID}}}},
		}}})
	}
	opts := options.Find().
		SetSort(bson.D{{Key: "timestamp", Value: -1}, {Key: "event_id", Value: -1}}).
		SetLimit(int64(limit))
	cur, err := s.collection.Find(ctx, bson.D{{Key: "$and", Value: c}}, opts)
	if err != nil {
		return nil, fmt.Errorf("find events: %w", err)
	}
	var docs []document
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("read events: %w", err)
	}
	out := make([]event.Event, len(docs))
	for i, d := range docs {
		out[i] = d.event()
	}
	return out, nil
}

func (s *Store) Event(ctx context.Context, orgID, projectID, eventID string) (event.Event, error) {
	var d document
	err := s.collection.FindOne(ctx, bson.D{{Key: "org_id", Value: orgID}, {Key: "project_id", Value: projectID}, {Key: "event_id", Value: eventID}}).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return event.Event{}, telemetry.ErrNotFound
	}
	if err != nil {
		return event.Event{}, fmt.Errorf("find event: %w", err)
	}
	return d.event(), nil
}

func (s *Store) Count(ctx context.Context, q telemetry.Query) (int64, error) {
	n, err := s.collection.CountDocuments(ctx, filter(q))
	if err != nil {
		return 0, fmt.Errorf("count events: %w", err)
	}
	return n, nil
}

// bucketStage adds field "i", the bucket of the event's timestamp.
func bucketStage(b telemetry.Bucketing) bson.D { return bucketStageOn("$timestamp", b) }

// bucketStageOn adds field "i", the bucket of the time in field.
func bucketStageOn(field string, b telemetry.Bucketing) bson.D {
	return bson.D{{Key: "$addFields", Value: bson.D{{Key: "i", Value: bson.D{{Key: "$floor", Value: bson.D{{Key: "$divide", Value: bson.A{
		bson.D{{Key: "$subtract", Value: bson.A{field, b.Start}}},
		b.Width.Milliseconds(),
	}}}}}}}}}
}

func inBuckets(b telemetry.Bucketing) bson.D {
	return bson.D{{Key: "$match", Value: bson.D{{Key: "i", Value: bson.D{{Key: "$gte", Value: 0}, {Key: "$lt", Value: b.Count}}}}}}
}

type bucketCount struct {
	ID struct {
		I int    `bson:"i"`
		K string `bson:"k"`
	} `bson:"_id"`
	N int64 `bson:"n"`
}

func (s *Store) Histogram(ctx context.Context, q telemetry.Query, b telemetry.Bucketing, by telemetry.GroupBy) (map[string][]int64, error) {
	if b.Width <= 0 || b.Count <= 0 {
		return map[string][]int64{}, nil
	}
	var key any = ""
	switch by {
	case telemetry.GroupSeverity:
		key = "$severity"
	case telemetry.GroupService:
		key = "$service_id"
	}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: filter(q)}},
		bucketStage(b),
		inBuckets(b),
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "i", Value: "$i"}, {Key: "k", Value: key}}}, {Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}}}}},
	}
	var rows []bucketCount
	if err := s.aggregate(ctx, pipeline, &rows); err != nil {
		return nil, err
	}
	out := map[string][]int64{}
	for _, r := range rows {
		if out[r.ID.K] == nil {
			out[r.ID.K] = make([]int64, b.Count)
		}
		out[r.ID.K][r.ID.I] += r.N
	}
	return out, nil
}

type issueRow struct {
	Fingerprint  string    `bson:"_id"`
	Count        int64     `bson:"count"`
	Last         time.Time `bson:"last"`
	Unhandled    bool      `bson:"unhandled"`
	Environments []string  `bson:"envs"`
	Services     []struct {
		ID   string `bson:"id"`
		Name string `bson:"name"`
	} `bson:"services"`
	Latest document `bson:"latest"`
}

func (s *Store) Issues(ctx context.Context, q telemetry.Query, b telemetry.Bucketing, limit int) ([]telemetry.IssueGroup, error) {
	q.ErrorsOnly = true
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: filter(q)}},
		{{Key: "$sort", Value: bson.D{{Key: "timestamp", Value: -1}, {Key: "event_id", Value: -1}}}},
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$fingerprint"},
			{Key: "count", Value: bson.D{{Key: "$sum", Value: 1}}},
			{Key: "last", Value: bson.D{{Key: "$first", Value: "$timestamp"}}},
			{Key: "unhandled", Value: bson.D{{Key: "$max", Value: "$unhandled"}}},
			{Key: "envs", Value: bson.D{{Key: "$addToSet", Value: "$environment"}}},
			{Key: "services", Value: bson.D{{Key: "$addToSet", Value: bson.D{{Key: "id", Value: "$service_id"}, {Key: "name", Value: "$service"}}}}},
			{Key: "latest", Value: bson.D{{Key: "$first", Value: "$$ROOT"}}},
		}}},
		{{Key: "$sort", Value: bson.D{{Key: "last", Value: -1}, {Key: "_id", Value: 1}}}},
		{{Key: "$limit", Value: limit}},
	}
	var rows []issueRow
	if err := s.aggregate(ctx, pipeline, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}

	// Trends for the groups found, in one more pass.
	fps := make([]string, len(rows))
	for i, r := range rows {
		fps[i] = r.Fingerprint
	}
	trends := map[string][]int64{}
	if b.Width > 0 && b.Count > 0 {
		tq := q
		tq.Fingerprint = ""
		c := append(conditions(tq), bson.D{{Key: "fingerprint", Value: bson.D{{Key: "$in", Value: fps}}}})
		var counts []bucketCount
		err := s.aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "$and", Value: c}}}},
			bucketStage(b),
			inBuckets(b),
			{{Key: "$group", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "i", Value: "$i"}, {Key: "k", Value: "$fingerprint"}}}, {Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}}}}},
		}, &counts)
		if err != nil {
			return nil, err
		}
		for _, r := range counts {
			if trends[r.ID.K] == nil {
				trends[r.ID.K] = make([]int64, b.Count)
			}
			trends[r.ID.K][r.ID.I] += r.N
		}
	}

	out := make([]telemetry.IssueGroup, len(rows))
	for i, r := range rows {
		trend := trends[r.Fingerprint]
		if trend == nil {
			trend = make([]int64, max(b.Count, 0))
		}
		g := telemetry.IssueGroup{
			Fingerprint: r.Fingerprint, Count: r.Count, Trend: trend, Last: r.Last.UTC(), Unhandled: r.Unhandled,
			Environments: r.Environments, Latest: r.Latest.event(),
		}
		slices.Sort(g.Environments)
		for _, svc := range r.Services {
			g.Services = append(g.Services, telemetry.ServiceRef{ID: svc.ID, Name: svc.Name})
		}
		slices.SortFunc(g.Services, func(a, b telemetry.ServiceRef) int { return cmp.Compare(a.Name, b.Name) })
		out[i] = g
	}
	return out, nil
}

func (s *Store) IssueTotals(ctx context.Context, orgID, projectID string, fingerprints []string) (map[string]telemetry.IssueTotal, error) {
	out := map[string]telemetry.IssueTotal{}
	if len(fingerprints) == 0 {
		return out, nil
	}
	var rows []struct {
		Fingerprint string    `bson:"_id"`
		First       time.Time `bson:"first"`
		Last        time.Time `bson:"last"`
		N           int64     `bson:"n"`
	}
	err := s.aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "org_id", Value: orgID}, {Key: "project_id", Value: projectID}, {Key: "fingerprint", Value: bson.D{{Key: "$in", Value: fingerprints}}}}}},
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$fingerprint"},
			{Key: "first", Value: bson.D{{Key: "$min", Value: "$timestamp"}}},
			{Key: "last", Value: bson.D{{Key: "$max", Value: "$timestamp"}}},
			{Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}},
		}}},
	}, &rows)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		out[r.Fingerprint] = telemetry.IssueTotal{First: r.First.UTC(), Last: r.Last.UTC(), Count: r.N}
	}
	return out, nil
}

func (s *Store) LastSeen(ctx context.Context, orgID string, serviceIDs []string) (map[string]time.Time, error) {
	out := map[string]time.Time{}
	if len(serviceIDs) == 0 {
		return out, nil
	}
	var rows []struct {
		ID   string    `bson:"_id"`
		Last time.Time `bson:"last"`
	}
	err := s.aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "org_id", Value: orgID}, {Key: "service_id", Value: bson.D{{Key: "$in", Value: serviceIDs}}}}}},
		{{Key: "$sort", Value: bson.D{{Key: "service_id", Value: 1}, {Key: "timestamp", Value: -1}}}},
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$service_id"}, {Key: "last", Value: bson.D{{Key: "$first", Value: "$timestamp"}}}}}},
	}, &rows)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		out[r.ID] = r.Last.UTC()
	}
	return out, nil
}

func (s *Store) aggregate(ctx context.Context, pipeline mongo.Pipeline, out any) error {
	cur, err := s.collection.Aggregate(ctx, pipeline, options.Aggregate().SetAllowDiskUse(true))
	if err != nil {
		return fmt.Errorf("aggregate events: %w", err)
	}
	if err := cur.All(ctx, out); err != nil {
		return fmt.Errorf("read aggregation: %w", err)
	}
	return nil
}

// backfillBatch is how many old events the backfill groups per round trip.
const backfillBatch = 500

// backfill sets fingerprint and culprit on error events stored before the
// service grouped errors. It runs once in the background after Open and
// stops when ctx ends; later runs only see what is left.
func (s *Store) backfill(ctx context.Context) error {
	sel := bson.D{
		{Key: "fingerprint", Value: bson.D{{Key: "$exists", Value: false}}},
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "error_type", Value: bson.D{{Key: "$exists", Value: true}}}},
			bson.D{{Key: "severity", Value: event.SeverityError.String()}},
		}},
	}
	total := 0
	for {
		cur, err := s.collection.Find(ctx, sel, options.Find().SetLimit(backfillBatch))
		if err != nil {
			return fmt.Errorf("find ungrouped events: %w", err)
		}
		// The document is a named, exported field: the decoder skips the
		// unexported embedded type.
		var docs []struct {
			ID  bson.ObjectID `bson:"_id"`
			Doc document      `bson:",inline"`
		}
		if err := cur.All(ctx, &docs); err != nil {
			return fmt.Errorf("read ungrouped events: %w", err)
		}
		if len(docs) == 0 {
			if total > 0 {
				s.logger.Info("grouped stored errors into issues", "events", total)
			}
			return nil
		}
		models := make([]mongo.WriteModel, len(docs))
		for i, d := range docs {
			e := d.Doc.event()
			event.Group(&e)
			if e.Fingerprint == "" { // cannot happen for the selected events; keeps the loop finite
				e.Fingerprint = "ungrouped"
			}
			set := bson.D{{Key: "fingerprint", Value: e.Fingerprint}}
			if e.Culprit != "" {
				set = append(set, bson.E{Key: "culprit", Value: e.Culprit})
			}
			models[i] = mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "_id", Value: d.ID}}).SetUpdate(bson.D{{Key: "$set", Value: set}})
		}
		if _, err := s.collection.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false)); err != nil {
			return fmt.Errorf("group stored errors: %w", err)
		}
		total += len(docs)
	}
}

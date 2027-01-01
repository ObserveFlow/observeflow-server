package ownerdb

import (
	"context"
	"fmt"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// Telemetry routes ingest writes to the owner database identified by the
// authenticated API key's OwnerID.
type Telemetry struct {
	Owners *Resolver
}

func (r *Telemetry) Process(ctx context.Context, events []event.Event) error {
	tel, err := r.fromKey(ctx)
	if err != nil {
		return err
	}
	return tel.Process(ctx, events)
}

func (r *Telemetry) Ready(context.Context) error { return nil }
func (r *Telemetry) Close(context.Context) error { return nil }

func (r *Telemetry) WriteSpans(ctx context.Context, spans []telemetry.Span) error {
	tel, err := r.fromKey(ctx)
	if err != nil {
		return err
	}
	return tel.WriteSpans(ctx, spans)
}

func (r *Telemetry) WriteMetrics(ctx context.Context, points []telemetry.MetricPoint) error {
	tel, err := r.fromKey(ctx)
	if err != nil {
		return err
	}
	return tel.WriteMetrics(ctx, points)
}

func (Telemetry) Events(context.Context, telemetry.Query, *telemetry.Cursor, int) ([]event.Event, error) {
	return nil, nil
}
func (Telemetry) Event(context.Context, string, string, string) (event.Event, error) {
	return event.Event{}, telemetry.ErrNotFound
}
func (Telemetry) Count(context.Context, telemetry.Query) (int64, error) { return 0, nil }
func (Telemetry) Histogram(context.Context, telemetry.Query, telemetry.Bucketing, telemetry.GroupBy) (map[string][]int64, error) {
	return map[string][]int64{}, nil
}
func (Telemetry) Issues(context.Context, telemetry.Query, telemetry.Bucketing, int) ([]telemetry.IssueGroup, error) {
	return nil, nil
}
func (Telemetry) IssueTotals(context.Context, string, string, []string) (map[string]telemetry.IssueTotal, error) {
	return map[string]telemetry.IssueTotal{}, nil
}
func (Telemetry) LastSeen(context.Context, string, []string) (map[string]time.Time, error) {
	return map[string]time.Time{}, nil
}
func (Telemetry) Traces(context.Context, telemetry.TraceQuery, *telemetry.TraceCursor, int) ([]telemetry.TraceSummary, error) {
	return nil, nil
}
func (Telemetry) TraceSpans(context.Context, string, string, string) ([]telemetry.Span, error) {
	return nil, nil
}
func (Telemetry) SpanStats(context.Context, telemetry.SpanQuery, telemetry.Bucketing, telemetry.GroupBy) (map[string][]telemetry.SpanBucket, error) {
	return map[string][]telemetry.SpanBucket{}, nil
}
func (Telemetry) CountSpans(context.Context, telemetry.SpanQuery) (int64, error) { return 0, nil }
func (Telemetry) MetricNames(context.Context, telemetry.MetricQuery) ([]telemetry.MetricInfo, error) {
	return nil, nil
}
func (Telemetry) MetricSeries(context.Context, telemetry.MetricQuery, telemetry.Bucketing, telemetry.GroupBy) (map[string][]telemetry.MetricBucket, error) {
	return map[string][]telemetry.MetricBucket{}, nil
}
func (Telemetry) CountMetrics(context.Context, telemetry.MetricQuery) (int64, error) {
	return 0, nil
}

func (r *Telemetry) fromKey(ctx context.Context) (interface {
	Process(context.Context, []event.Event) error
	WriteSpans(context.Context, []telemetry.Span) error
	WriteMetrics(context.Context, []telemetry.MetricPoint) error
}, error) {
	key, ok := auth.FromContext(ctx)
	if !ok || key.OwnerID == "" {
		return nil, fmt.Errorf("ownerdb: ingest requires an authenticated multi-owner API key")
	}
	return r.Owners.Telemetry(ctx, key.OwnerID)
}

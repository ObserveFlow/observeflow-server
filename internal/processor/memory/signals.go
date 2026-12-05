package memory

import (
	"context"
	"slices"
	"strings"

	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

var (
	_ telemetry.SpanReader   = (*Store)(nil)
	_ telemetry.SpanWriter   = (*Store)(nil)
	_ telemetry.MetricReader = (*Store)(nil)
	_ telemetry.MetricWriter = (*Store)(nil)
)

func spanKey(s *telemetry.Span) string { return s.ProjectID + "/" + s.TraceID + "/" + s.SpanID }

func (s *Store) WriteSpans(ctx context.Context, spans []telemetry.Span) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	if s.spanSeen == nil {
		s.spanSeen = map[string]bool{}
	}
	for _, sp := range spans {
		k := spanKey(&sp)
		if s.spanSeen[k] {
			continue
		}
		s.spanSeen[k] = true
		s.spans = append(s.spans, sp)
	}
	if s.limit > 0 && len(s.spans) > s.limit {
		drop := len(s.spans) - s.limit
		for i := range s.spans[:drop] {
			delete(s.spanSeen, spanKey(&s.spans[i]))
		}
		s.spans = slices.Delete(s.spans, 0, drop)
	}
	return nil
}

func (s *Store) WriteMetrics(ctx context.Context, points []telemetry.MetricPoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.metrics = append(s.metrics, points...)
	if s.limit > 0 && len(s.metrics) > s.limit {
		s.metrics = slices.Delete(s.metrics, 0, len(s.metrics)-s.limit)
	}
	return nil
}

// Spans returns a copy of every stored span, for tests.
func (s *Store) Spans() []telemetry.Span {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.spans)
}

// Metrics returns a copy of every stored metric point, for tests.
func (s *Store) Metrics() []telemetry.MetricPoint {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.metrics)
}

func (s *Store) Traces(ctx context.Context, q telemetry.TraceQuery, after *telemetry.TraceCursor, limit int) ([]telemetry.TraceSummary, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sq := telemetry.SpanQuery{OrgID: q.OrgID, ProjectID: q.ProjectID, From: q.From, To: q.To}
	byTrace := map[string][]telemetry.Span{}
	s.mu.Lock()
	for i := range s.spans {
		if telemetry.MatchesSpan(sq, &s.spans[i]) {
			byTrace[s.spans[i].TraceID] = append(byTrace[s.spans[i].TraceID], s.spans[i])
		}
	}
	s.mu.Unlock()
	var out []telemetry.TraceSummary
	for id, spans := range byTrace {
		t := telemetry.Summarize(id, spans)
		if telemetry.MatchesTrace(q, &t) && after.After(&t) {
			out = append(out, t)
		}
	}
	slices.SortFunc(out, func(a, b telemetry.TraceSummary) int {
		if c := b.Start.Compare(a.Start); c != 0 {
			return c
		}
		return strings.Compare(b.TraceID, a.TraceID)
	})
	return out[:min(len(out), limit)], nil
}

func (s *Store) TraceSpans(ctx context.Context, orgID, projectID, traceID string) ([]telemetry.Span, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	var out []telemetry.Span
	for _, sp := range s.spans {
		if sp.OrgID == orgID && sp.ProjectID == projectID && sp.TraceID == traceID {
			out = append(out, sp)
		}
	}
	s.mu.Unlock()
	slices.SortStableFunc(out, func(a, b telemetry.Span) int { return a.Start.Compare(b.Start) })
	return out, nil
}

func (s *Store) matchingSpans(q telemetry.SpanQuery) []telemetry.Span {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []telemetry.Span
	for i := range s.spans {
		if telemetry.MatchesSpan(q, &s.spans[i]) {
			out = append(out, s.spans[i])
		}
	}
	return out
}

func (s *Store) SpanStats(ctx context.Context, q telemetry.SpanQuery, b telemetry.Bucketing, by telemetry.GroupBy) (map[string][]telemetry.SpanBucket, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	durations := map[string][][]float64{}
	out := map[string][]telemetry.SpanBucket{}
	for _, sp := range s.matchingSpans(q) {
		i := b.Index(sp.Start)
		if i < 0 {
			continue
		}
		key := ""
		if by == telemetry.GroupService {
			key = sp.ServiceID
		}
		if out[key] == nil {
			out[key] = make([]telemetry.SpanBucket, b.Count)
			durations[key] = make([][]float64, b.Count)
		}
		ms := float64(sp.Duration) / 1e6
		bk := &out[key][i]
		bk.Count++
		if sp.Error {
			bk.Errors++
		}
		bk.DurationSum += ms
		durations[key][i] = append(durations[key][i], ms)
	}
	for key, buckets := range out {
		for i := range buckets {
			d := durations[key][i]
			slices.Sort(d)
			buckets[i].P50, buckets[i].P95, buckets[i].P99 = telemetry.Percentile(d, 50), telemetry.Percentile(d, 95), telemetry.Percentile(d, 99)
		}
	}
	return out, nil
}

func (s *Store) CountSpans(ctx context.Context, q telemetry.SpanQuery) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return int64(len(s.matchingSpans(q))), nil
}

func (s *Store) matchingMetrics(q telemetry.MetricQuery) []telemetry.MetricPoint {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []telemetry.MetricPoint
	for i := range s.metrics {
		if telemetry.MatchesMetric(q, &s.metrics[i]) {
			out = append(out, s.metrics[i])
		}
	}
	return out
}

func (s *Store) MetricNames(ctx context.Context, q telemetry.MetricQuery) ([]telemetry.MetricInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	seen := map[string]telemetry.MetricInfo{}
	for _, p := range s.matchingMetrics(q) {
		if _, ok := seen[p.Name]; !ok {
			seen[p.Name] = telemetry.MetricInfo{Name: p.Name, Unit: p.Unit, Kind: p.Kind}
		}
	}
	out := make([]telemetry.MetricInfo, 0, len(seen))
	for _, m := range seen {
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b telemetry.MetricInfo) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func (s *Store) MetricSeries(ctx context.Context, q telemetry.MetricQuery, b telemetry.Bucketing, by telemetry.GroupBy) (map[string][]telemetry.MetricBucket, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type instant struct {
		key  string
		i    int
		nano int64
	}
	instants := map[instant]bool{}
	out := map[string][]telemetry.MetricBucket{}
	for _, p := range s.matchingMetrics(q) {
		i := b.Index(p.Time)
		if i < 0 {
			continue
		}
		key := ""
		if by == telemetry.GroupService {
			key = p.ServiceID
		}
		if out[key] == nil {
			out[key] = make([]telemetry.MetricBucket, b.Count)
		}
		bk := &out[key][i]
		bk.Total += p.Value
		bk.Count += p.Count
		in := instant{key, i, p.Time.UnixNano()}
		if !instants[in] {
			instants[in] = true
			bk.Instants++
		}
	}
	return out, nil
}

func (s *Store) CountMetrics(ctx context.Context, q telemetry.MetricQuery) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return int64(len(s.matchingMetrics(q))), nil
}

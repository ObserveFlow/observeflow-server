package memory

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

var _ telemetry.Reader = (*Store)(nil)

// matching returns the stored events q matches, newest first.
func (s *Store) matching(q telemetry.Query) []event.Event {
	s.mu.Lock()
	var out []event.Event
	for i := range s.events {
		if telemetry.Matches(q, &s.events[i]) {
			out = append(out, s.events[i])
		}
	}
	s.mu.Unlock()
	slices.SortFunc(out, func(a, b event.Event) int {
		if telemetry.Newer(&a, &b) {
			return -1
		}
		return 1
	})
	return out
}

func (s *Store) Events(ctx context.Context, q telemetry.Query, after *telemetry.Cursor, limit int) ([]event.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []event.Event
	for _, e := range s.matching(q) {
		if len(out) == limit {
			break
		}
		if after.After(&e) {
			out = append(out, e)
		}
	}
	return out, nil
}

func (s *Store) Event(ctx context.Context, orgID, projectID, eventID string) (event.Event, error) {
	if err := ctx.Err(); err != nil {
		return event.Event{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.events {
		if e.OrgID == orgID && e.ProjectID == projectID && e.EventID == eventID {
			return e, nil
		}
	}
	return event.Event{}, telemetry.ErrNotFound
}

func (s *Store) Count(ctx context.Context, q telemetry.Query) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return int64(len(s.matching(q))), nil
}

func (s *Store) Histogram(ctx context.Context, q telemetry.Query, b telemetry.Bucketing, by telemetry.GroupBy) (map[string][]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := map[string][]int64{}
	for _, e := range s.matching(q) {
		i := b.Index(e.Timestamp)
		if i < 0 {
			continue
		}
		key := ""
		switch by {
		case telemetry.GroupSeverity:
			key = e.Severity.String()
		case telemetry.GroupService:
			key = e.ServiceID
		}
		if out[key] == nil {
			out[key] = make([]int64, b.Count)
		}
		out[key][i]++
	}
	return out, nil
}

func (s *Store) Issues(ctx context.Context, q telemetry.Query, b telemetry.Bucketing, limit int) ([]telemetry.IssueGroup, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q.ErrorsOnly = true
	groups := map[string]*telemetry.IssueGroup{}
	var order []string
	for _, e := range s.matching(q) { // newest first, so the first event seen is the latest
		g := groups[e.Fingerprint]
		if g == nil {
			g = &telemetry.IssueGroup{Fingerprint: e.Fingerprint, Trend: make([]int64, b.Count), Last: e.Timestamp, Latest: e}
			groups[e.Fingerprint] = g
			order = append(order, e.Fingerprint)
		}
		g.Count++
		g.Unhandled = g.Unhandled || e.Unhandled
		if i := b.Index(e.Timestamp); i >= 0 {
			g.Trend[i]++
		}
		if !slices.Contains(g.Environments, e.Source.Environment) {
			g.Environments = append(g.Environments, e.Source.Environment)
		}
		if !slices.ContainsFunc(g.Services, func(r telemetry.ServiceRef) bool { return r.ID == e.ServiceID }) {
			g.Services = append(g.Services, telemetry.ServiceRef{ID: e.ServiceID, Name: e.Source.Service})
		}
	}
	out := make([]telemetry.IssueGroup, 0, min(len(order), limit))
	for _, fp := range order[:min(len(order), limit)] {
		g := groups[fp]
		slices.Sort(g.Environments)
		slices.SortFunc(g.Services, func(a, b telemetry.ServiceRef) int { return cmp.Compare(a.Name, b.Name) })
		out = append(out, *g)
	}
	return out, nil
}

func (s *Store) IssueTotals(ctx context.Context, orgID, projectID string, fingerprints []string) (map[string]telemetry.IssueTotal, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := map[string]telemetry.IssueTotal{}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.events {
		if e.OrgID != orgID || e.ProjectID != projectID || e.Fingerprint == "" || !slices.Contains(fingerprints, e.Fingerprint) {
			continue
		}
		t, ok := out[e.Fingerprint]
		if !ok || e.Timestamp.Before(t.First) {
			t.First = e.Timestamp
		}
		if e.Timestamp.After(t.Last) {
			t.Last = e.Timestamp
		}
		t.Count++
		out[e.Fingerprint] = t
	}
	return out, nil
}

func (s *Store) LastSeen(ctx context.Context, orgID string, serviceIDs []string) (map[string]time.Time, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := map[string]time.Time{}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.events {
		if e.OrgID != orgID || !slices.Contains(serviceIDs, e.ServiceID) {
			continue
		}
		if e.Timestamp.After(out[e.ServiceID]) {
			out[e.ServiceID] = e.Timestamp
		}
	}
	return out, nil
}

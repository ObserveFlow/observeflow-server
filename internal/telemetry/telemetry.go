// Package telemetry defines how the service reads stored events back. Each
// telemetry storage implements Reader; internal/manage turns its results into
// the answers the dashboard asks for. Nothing here knows about a database.
package telemetry

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/event"
)

// ErrNotFound is returned when an event does not exist in the given scope.
var ErrNotFound = errors.New("telemetry: not found")

// Query selects events. Every field narrows the result; zero values match
// everything except OrgID, which is always required.
type Query struct {
	OrgID string
	// ProjectID limits the query to one project; empty means the whole
	// organization.
	ProjectID string
	// From is inclusive and To exclusive. Zero means unbounded.
	From, To     time.Time
	ServiceIDs   []string
	Environments []string
	Severities   []event.Severity
	// Text matches, case-insensitively, a substring of the message, the
	// error type or a string attribute value.
	Text string
	// ErrorsOnly keeps error events, the ones with a fingerprint.
	ErrorsOnly bool
	// Fingerprint keeps the events of one issue.
	Fingerprint string
	// TraceID and SpanID keep the events reported in one trace or span.
	TraceID, SpanID string
}

// Cursor marks the last event of a page; the next page starts after it in
// newest-first order.
type Cursor struct {
	Timestamp time.Time
	EventID   string
}

// Bucketing splits time into Count buckets of Width starting at Start.
// Events outside the buckets are not counted.
type Bucketing struct {
	Start time.Time
	Width time.Duration
	Count int
}

// Index returns the bucket t falls in, or -1.
func (b Bucketing) Index(t time.Time) int {
	if b.Width <= 0 || t.Before(b.Start) {
		return -1
	}
	i := int(t.Sub(b.Start) / b.Width)
	if i >= b.Count {
		return -1
	}
	return i
}

// GroupBy chooses the series a histogram splits into.
type GroupBy int

const (
	// GroupNone puts every event in one series, keyed "".
	GroupNone GroupBy = iota
	// GroupSeverity keys series by event.Severity.String().
	GroupSeverity
	// GroupService keys series by service ID.
	GroupService
)

// ServiceRef names a service an event came from.
type ServiceRef struct {
	ID   string
	Name string
}

// IssueGroup summarizes one issue's events within a query.
type IssueGroup struct {
	Fingerprint  string
	Count        int64
	Trend        []int64
	Last         time.Time
	Unhandled    bool
	Environments []string
	Services     []ServiceRef
	// Latest is the issue's most recent matching event.
	Latest event.Event
}

// IssueTotal is an issue's lifetime figures, across all retained events.
type IssueTotal struct {
	First, Last time.Time
	Count       int64
}

// Reader answers queries over stored events.
type Reader interface {
	// Events returns up to limit matching events, newest first (ties broken
	// by event ID, descending), starting after the cursor when it is set.
	Events(ctx context.Context, q Query, after *Cursor, limit int) ([]event.Event, error)
	// Event returns one event of the project, or ErrNotFound.
	Event(ctx context.Context, orgID, projectID, eventID string) (event.Event, error)
	// Count returns how many events match.
	Count(ctx context.Context, q Query) (int64, error)
	// Histogram counts matching events per bucket, split into series.
	Histogram(ctx context.Context, q Query, b Bucketing, by GroupBy) (map[string][]int64, error)
	// Issues groups matching error events by fingerprint. Trend uses b. At
	// most limit groups are returned, those seen most recently first.
	Issues(ctx context.Context, q Query, b Bucketing, limit int) ([]IssueGroup, error)
	// IssueTotals returns lifetime figures for the given issues of a project.
	IssueTotals(ctx context.Context, orgID, projectID string, fingerprints []string) (map[string]IssueTotal, error)
	// LastSeen returns when each service last sent an event; services that
	// never did are left out.
	LastSeen(ctx context.Context, orgID string, serviceIDs []string) (map[string]time.Time, error)
}

// Empty is a Reader with no events, for storage that keeps nothing.
type Empty struct{}

func (Empty) Events(context.Context, Query, *Cursor, int) ([]event.Event, error) { return nil, nil }
func (Empty) Event(context.Context, string, string, string) (event.Event, error) {
	return event.Event{}, ErrNotFound
}
func (Empty) Count(context.Context, Query) (int64, error) { return 0, nil }
func (Empty) Histogram(context.Context, Query, Bucketing, GroupBy) (map[string][]int64, error) {
	return map[string][]int64{}, nil
}
func (Empty) Issues(context.Context, Query, Bucketing, int) ([]IssueGroup, error) { return nil, nil }
func (Empty) IssueTotals(context.Context, string, string, []string) (map[string]IssueTotal, error) {
	return map[string]IssueTotal{}, nil
}
func (Empty) LastSeen(context.Context, string, []string) (map[string]time.Time, error) {
	return map[string]time.Time{}, nil
}

// Matches reports whether e satisfies q. Storage that filters in Go (the
// memory store) uses it; databases translate q into their own filters and
// must agree with it.
func Matches(q Query, e *event.Event) bool {
	switch {
	case e.OrgID != q.OrgID:
		return false
	case q.ProjectID != "" && e.ProjectID != q.ProjectID:
		return false
	case !q.From.IsZero() && e.Timestamp.Before(q.From):
		return false
	case !q.To.IsZero() && !e.Timestamp.Before(q.To):
		return false
	case len(q.ServiceIDs) > 0 && !slices.Contains(q.ServiceIDs, e.ServiceID):
		return false
	case len(q.Environments) > 0 && !slices.Contains(q.Environments, e.Source.Environment):
		return false
	case len(q.Severities) > 0 && !slices.Contains(q.Severities, e.Severity):
		return false
	case q.ErrorsOnly && e.Fingerprint == "":
		return false
	case q.Fingerprint != "" && e.Fingerprint != q.Fingerprint:
		return false
	case q.TraceID != "" && e.TraceID != q.TraceID:
		return false
	case q.SpanID != "" && e.SpanID != q.SpanID:
		return false
	}
	if q.Text == "" {
		return true
	}
	t := strings.ToLower(q.Text)
	if strings.Contains(strings.ToLower(e.Message), t) || strings.Contains(strings.ToLower(e.ErrorType), t) {
		return true
	}
	for _, a := range e.Attributes {
		if v, ok := a.Value.(string); ok && strings.Contains(strings.ToLower(v), t) {
			return true
		}
	}
	return false
}

// Newer orders events newest first, ties broken by event ID descending; it
// is the order Events returns.
func Newer(a, b *event.Event) bool {
	if !a.Timestamp.Equal(b.Timestamp) {
		return a.Timestamp.After(b.Timestamp)
	}
	return a.EventID > b.EventID
}

// After reports whether e comes after the cursor in Events order.
func (c *Cursor) After(e *event.Event) bool {
	if c == nil {
		return true
	}
	if !e.Timestamp.Equal(c.Timestamp) {
		return e.Timestamp.Before(c.Timestamp)
	}
	return e.EventID < c.EventID
}

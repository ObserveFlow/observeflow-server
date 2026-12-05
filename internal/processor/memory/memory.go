// Package memory keeps events in process memory. Tests use it, and so does
// the "memory" telemetry storage type for local development, which the
// configuration refuses in production.
package memory

import (
	"context"
	"slices"
	"sync"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

type Store struct {
	mu     sync.Mutex
	events []event.Event
	seen   map[string]bool
	err    error
	// limit, when positive, is how many events are kept, and as many spans
	// and metric points; the oldest stored are dropped first.
	limit int

	spans    []telemetry.Span
	spanSeen map[string]bool
	metrics  []telemetry.MetricPoint
}

func New() *Store {
	return &Store{seen: make(map[string]bool)}
}

// NewBounded returns a Store that keeps at most limit events.
func NewBounded(limit int) *Store {
	return &Store{seen: make(map[string]bool), limit: limit}
}

func (s *Store) Process(ctx context.Context, events []event.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	for _, e := range events {
		id := e.Project + "/" + e.EventID
		if s.seen[id] {
			continue
		}
		s.seen[id] = true
		s.events = append(s.events, e)
	}
	if s.limit > 0 && len(s.events) > s.limit {
		drop := len(s.events) - s.limit
		for _, e := range s.events[:drop] {
			delete(s.seen, e.Project+"/"+e.EventID)
		}
		s.events = slices.Delete(s.events, 0, drop)
	}
	return nil
}

// All returns a copy of everything stored so far.
func (s *Store) All() []event.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

// CountProject returns how many events are stored for project.
func (s *Store) CountProject(project string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.events {
		if e.Project == project {
			n++
		}
	}
	return n
}

// FailWith makes every later Process call return err; nil restores normal
// behaviour.
func (s *Store) FailWith(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *Store) Ready(context.Context) error { return nil }
func (s *Store) Close(context.Context) error { return nil }

package memory

import (
	"testing"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/processor/processortest"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry/telemetrytest"
)

func TestContract(t *testing.T) {
	s := New()
	processortest.Run(t, s, func(_ *testing.T, project string) int { return s.CountProject(project) })
}

func TestReaderContract(t *testing.T) {
	telemetrytest.Run(t, New())
}

func TestBoundedDropsOldest(t *testing.T) {
	s := NewBounded(2)
	events := []event.Event{
		processortest.NewEvent("p", event.SeverityInfo), processortest.NewEvent("p", event.SeverityInfo), processortest.NewEvent("p", event.SeverityInfo),
	}
	if err := s.Process(t.Context(), events); err != nil {
		t.Fatal(err)
	}
	if got := s.All(); len(got) != 2 || got[0].EventID != events[1].EventID {
		t.Errorf("kept %d events, first %v; want the newest 2", len(got), got[0].EventID)
	}
}

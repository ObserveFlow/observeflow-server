// Package telemetrytest checks that a telemetry store answers queries the
// way telemetry.Reader describes. Every storage implementation runs it.
package telemetrytest

import (
	"errors"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/ingest"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// Store is what Run needs: ways to write each signal and the readers under test.
type Store interface {
	ingest.Processor
	telemetry.Reader
	telemetry.SpanWriter
	telemetry.SpanReader
	telemetry.MetricWriter
	telemetry.MetricReader
}

// base is a fixed time all test events are relative to, truncated to the
// millisecond as databases store it.
var base = time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)

type fixture struct {
	org, project string
}

func newFixture() fixture {
	return fixture{org: "org-" + uuid.NewV4().String()[:8], project: "prj-" + uuid.NewV4().String()[:8]}
}

// ev builds an event at base+offset; errType makes it an error.
func (f fixture) ev(offset time.Duration, svc, env string, sev event.Severity, msg, errType string, fns ...string) event.Event {
	e := event.Event{
		EventID: uuid.NewV7().String(), Project: "legacy-slug", OrgID: f.org, ProjectID: f.project,
		ServiceID: "svc-" + svc, EnvironmentID: "env-" + env,
		Source:    event.Source{Service: svc, Environment: env, SDKName: "observeflow-go", SDKVersion: "0.1.0"},
		Timestamp: base.Add(offset), ReceivedAt: base.Add(offset), Severity: sev, Message: msg, ErrorType: errType,
		Attributes: []event.Attribute{{Key: "user", Value: "alice@example.com"}, {Key: "attempt", Value: int64(2)}},
	}
	for _, fn := range fns {
		e.Stack = append(e.Stack, event.Frame{Function: fn, File: "main.go", Line: 10, InProject: true})
	}
	event.Group(&e)
	return e
}

func store(t *testing.T, s Store, events ...event.Event) {
	t.Helper()
	if err := s.Process(t.Context(), events); err != nil {
		t.Fatalf("Process: %v", err)
	}
}

func ids(events []event.Event) []string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i] = e.EventID
	}
	return out
}

// Run checks s. Each subtest uses its own organization, so s may be shared.
func Run(t *testing.T, s Store) {
	t.Run("events are newest first and page with a cursor", func(t *testing.T) {
		f := newFixture()
		var all []event.Event
		for i := range 5 {
			all = append(all, f.ev(time.Duration(i)*time.Minute, "api", "production", event.SeverityInfo, "line", ""))
		}
		same := f.ev(4*time.Minute, "api", "production", event.SeverityInfo, "same time", "")
		all = append(all, same)
		store(t, s, all...)

		want := slices.Clone(all)
		slices.SortFunc(want, func(a, b event.Event) int {
			if telemetry.Newer(&a, &b) {
				return -1
			}
			return 1
		})
		q := telemetry.Query{OrgID: f.org, ProjectID: f.project}
		page1, err := s.Events(t.Context(), q, nil, 4)
		if err != nil {
			t.Fatalf("Events: %v", err)
		}
		last := page1[len(page1)-1]
		page2, err := s.Events(t.Context(), q, &telemetry.Cursor{Timestamp: last.Timestamp, EventID: last.EventID}, 4)
		if err != nil {
			t.Fatalf("Events after cursor: %v", err)
		}
		if got := append(ids(page1), ids(page2)...); !slices.Equal(got, ids(want)) {
			t.Errorf("pages = %v, want %v", got, ids(want))
		}
		if got := page1[0]; got.Attributes[1].Value != int64(2) || got.Source.SDKName != "observeflow-go" || got.Timestamp.Location() != time.UTC {
			t.Errorf("event not read back intact: %+v", got)
		}
	})

	t.Run("filters", func(t *testing.T) {
		f := newFixture()
		info := f.ev(0, "api", "production", event.SeverityInfo, "user signed in", "")
		warn := f.ev(time.Minute, "web", "staging", event.SeverityWarning, "slow page", "")
		errA := f.ev(2*time.Minute, "api", "production", event.SeverityError, "boom", "PanicError", "main.handler")
		otherProject := f.ev(3*time.Minute, "api", "production", event.SeverityInfo, "elsewhere", "")
		otherProject.ProjectID = "another"
		otherOrg := f.ev(3*time.Minute, "api", "production", event.SeverityInfo, "other org", "")
		otherOrg.OrgID = "another"
		store(t, s, info, warn, errA, otherProject, otherOrg)

		cases := []struct {
			name string
			q    telemetry.Query
			want []event.Event
		}{
			{"project", telemetry.Query{}, []event.Event{errA, warn, info}},
			{"organization", telemetry.Query{ProjectID: "-"}, []event.Event{otherProject, errA, warn, info}},
			{"range", telemetry.Query{From: base.Add(time.Minute), To: base.Add(2 * time.Minute)}, []event.Event{warn}},
			{"service", telemetry.Query{ServiceIDs: []string{"svc-web"}}, []event.Event{warn}},
			{"environment", telemetry.Query{Environments: []string{"production"}}, []event.Event{errA, info}},
			{"severity", telemetry.Query{Severities: []event.Severity{event.SeverityWarning, event.SeverityError}}, []event.Event{errA, warn}},
			{"text in message", telemetry.Query{Text: "SIGNED"}, []event.Event{info}},
			{"text in error type", telemetry.Query{Text: "panic"}, []event.Event{errA}},
			{"text in attribute", telemetry.Query{Text: "alice@"}, []event.Event{errA, warn, info}},
			{"text with regex characters", telemetry.Query{Text: "a.ice"}, nil},
			{"errors only", telemetry.Query{ErrorsOnly: true}, []event.Event{errA}},
			{"fingerprint", telemetry.Query{Fingerprint: errA.Fingerprint}, []event.Event{errA}},
		}
		for _, c := range cases {
			q := c.q
			q.OrgID = f.org
			switch q.ProjectID {
			case "":
				q.ProjectID = f.project
			case "-":
				q.ProjectID = ""
			}
			got, err := s.Events(t.Context(), q, nil, 50)
			if err != nil {
				t.Fatalf("%s: Events: %v", c.name, err)
			}
			if !slices.Equal(ids(got), ids(c.want)) {
				t.Errorf("%s: got %v, want %v", c.name, ids(got), ids(c.want))
			}
			n, err := s.Count(t.Context(), q)
			if err != nil {
				t.Fatalf("%s: Count: %v", c.name, err)
			}
			if n != int64(len(c.want)) {
				t.Errorf("%s: Count = %d, want %d", c.name, n, len(c.want))
			}
		}
	})

	t.Run("event by id stays in its project", func(t *testing.T) {
		f := newFixture()
		e := f.ev(0, "api", "production", event.SeverityError, "boom", "E", "main.run")
		store(t, s, e)
		got, err := s.Event(t.Context(), f.org, f.project, e.EventID)
		if err != nil {
			t.Fatalf("Event: %v", err)
		}
		if got.Fingerprint != e.Fingerprint || got.Culprit != e.Culprit || len(got.Stack) != 1 {
			t.Errorf("Event = %+v", got)
		}
		if _, err := s.Event(t.Context(), f.org, "another", e.EventID); !errors.Is(err, telemetry.ErrNotFound) {
			t.Errorf("Event in another project: err = %v, want ErrNotFound", err)
		}
	})

	t.Run("histogram", func(t *testing.T) {
		f := newFixture()
		store(t, s,
			f.ev(-time.Second, "api", "production", event.SeverityInfo, "before", ""),
			f.ev(0, "api", "production", event.SeverityInfo, "a", ""),
			f.ev(59*time.Second, "api", "production", event.SeverityError, "b", "E"),
			f.ev(time.Minute, "web", "production", event.SeverityInfo, "c", ""),
			f.ev(3*time.Minute, "web", "production", event.SeverityInfo, "after", ""),
		)
		b := telemetry.Bucketing{Start: base, Width: time.Minute, Count: 3}
		q := telemetry.Query{OrgID: f.org, ProjectID: f.project}
		got, err := s.Histogram(t.Context(), q, b, telemetry.GroupSeverity)
		if err != nil {
			t.Fatalf("Histogram: %v", err)
		}
		if !slices.Equal(got["info"], []int64{1, 1, 0}) || !slices.Equal(got["error"], []int64{1, 0, 0}) || len(got) != 2 {
			t.Errorf("by severity = %v", got)
		}
		got, err = s.Histogram(t.Context(), q, b, telemetry.GroupService)
		if err != nil {
			t.Fatalf("Histogram: %v", err)
		}
		if !slices.Equal(got["svc-api"], []int64{2, 0, 0}) || !slices.Equal(got["svc-web"], []int64{0, 1, 0}) {
			t.Errorf("by service = %v", got)
		}
		got, err = s.Histogram(t.Context(), q, b, telemetry.GroupNone)
		if err != nil {
			t.Fatalf("Histogram: %v", err)
		}
		if !slices.Equal(got[""], []int64{2, 1, 0}) {
			t.Errorf("ungrouped = %v", got)
		}
	})

	t.Run("issues", func(t *testing.T) {
		f := newFixture()
		a1 := f.ev(0, "api", "production", event.SeverityError, "boom 1", "PanicError", "main.handler")
		a2 := f.ev(30*time.Minute, "web", "staging", event.SeverityError, "boom 2", "PanicError", "main.handler")
		a2.Unhandled = true
		b1 := f.ev(10*time.Minute, "api", "production", event.SeverityError, "bad input", "ValueError", "main.parse")
		old := f.ev(-48*time.Hour, "api", "production", event.SeverityError, "boom 0", "PanicError", "main.handler")
		log := f.ev(5*time.Minute, "api", "production", event.SeverityInfo, "not an error", "")
		store(t, s, a1, a2, b1, old, log)
		if a1.Fingerprint != a2.Fingerprint || a1.Fingerprint == b1.Fingerprint {
			t.Fatal("fixture events are not grouped as expected")
		}

		b := telemetry.Bucketing{Start: base, Width: 20 * time.Minute, Count: 3}
		q := telemetry.Query{OrgID: f.org, ProjectID: f.project, From: base, To: base.Add(time.Hour)}
		groups, err := s.Issues(t.Context(), q, b, 10)
		if err != nil {
			t.Fatalf("Issues: %v", err)
		}
		if len(groups) != 2 || groups[0].Fingerprint != a1.Fingerprint || groups[1].Fingerprint != b1.Fingerprint {
			t.Fatalf("Issues = %+v, want a then b", groups)
		}
		a := groups[0]
		if a.Count != 2 || !a.Last.Equal(a2.Timestamp) || !a.Unhandled || a.Latest.EventID != a2.EventID ||
			!slices.Equal(a.Trend, []int64{1, 1, 0}) || !slices.Equal(a.Environments, []string{"production", "staging"}) ||
			len(a.Services) != 2 || a.Services[0].Name != "api" || a.Services[1].Name != "web" {
			t.Errorf("issue a = %+v", a)
		}

		limited, err := s.Issues(t.Context(), q, b, 1)
		if err != nil {
			t.Fatalf("Issues with limit: %v", err)
		}
		if len(limited) != 1 || limited[0].Fingerprint != a1.Fingerprint {
			t.Errorf("limit 1 = %+v", limited)
		}

		totals, err := s.IssueTotals(t.Context(), f.org, f.project, []string{a1.Fingerprint, b1.Fingerprint, "missing"})
		if err != nil {
			t.Fatalf("IssueTotals: %v", err)
		}
		if ta := totals[a1.Fingerprint]; ta.Count != 3 || !ta.First.Equal(old.Timestamp) || !ta.Last.Equal(a2.Timestamp) {
			t.Errorf("totals a = %+v", ta)
		}
		if tb := totals[b1.Fingerprint]; tb.Count != 1 || len(totals) != 2 {
			t.Errorf("totals = %+v", totals)
		}
	})

	runSpans(t, s)
	runMetrics(t, s)

	t.Run("last seen per service", func(t *testing.T) {
		f := newFixture()
		store(t, s,
			f.ev(0, "api", "production", event.SeverityInfo, "a", ""),
			f.ev(time.Hour, "api", "staging", event.SeverityInfo, "b", ""),
			f.ev(2*time.Hour, "web", "production", event.SeverityInfo, "c", ""),
		)
		got, err := s.LastSeen(t.Context(), f.org, []string{"svc-api", "svc-web", "svc-none"})
		if err != nil {
			t.Fatalf("LastSeen: %v", err)
		}
		if !got["svc-api"].Equal(base.Add(time.Hour)) || !got["svc-web"].Equal(base.Add(2*time.Hour)) || len(got) != 2 {
			t.Errorf("LastSeen = %v", got)
		}
	})
}

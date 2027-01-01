package manage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// AlertEvent is one period during which a rule's condition held.
type AlertEvent struct {
	ID          string
	RuleID      control.ID
	RuleName    string
	Severity    control.AlertSeverity
	Firing      bool
	Value       string
	TriggeredAt time.Time
	// ResolvedAt is zero while the alert is firing.
	ResolvedAt time.Time
}

// AlertHistory returns when the project's alert rules fired within the
// range, newest first.
//
// History is computed from stored telemetry when asked for, not recorded by
// a background evaluator. Rules on unhandled errors ("critical_error") and
// silence ("availability") read events; error-rate and latency rules read
// request spans, in consecutive windows of the rule's length.
func (s *Service) AlertHistory(ctx context.Context, a Actor, orgID, projectID control.ID, r TimeRange) ([]AlertEvent, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleViewer); err != nil {
		return nil, err
	}
	return s.alertHistory(ctx, a, orgID, projectID, r)
}

// maxAvailabilityWindow bounds how far back silence is looked for.
const maxAvailabilityWindow = 7 * 24 * time.Hour

func (s *Service) alertHistory(ctx context.Context, a Actor, orgID, projectID control.ID, r TimeRange) ([]AlertEvent, error) {
	if s.recorded {
		return s.incidentHistory(ctx, a, orgID, projectID, r)
	}
	rules, err := s.ctl(a).AlertRules().ListByProject(ctx, orgID, projectID)
	if err != nil {
		return nil, err
	}
	now := s.now()
	var out []AlertEvent
	for _, rule := range rules {
		if !rule.Enabled {
			continue
		}
		var events []AlertEvent
		switch rule.Type {
		case control.AlertCriticalError:
			events, err = s.crashAlerts(ctx, a, rule, r, now)
		case control.AlertAvailability:
			events, err = s.silenceAlerts(ctx, a, rule, r, now)
		case control.AlertErrorRate, control.AlertLatency:
			events, err = s.requestAlerts(ctx, a, rule, r, now)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, events...)
	}
	slices.SortStableFunc(out, func(x, y AlertEvent) int { return y.TriggeredAt.Compare(x.TriggeredAt) })
	return out, nil
}

func ruleQuery(rule control.AlertRule) telemetry.Query {
	q := telemetry.Query{OrgID: rule.OrgID, ProjectID: rule.ProjectID}
	if rule.ServiceID != "" {
		q.ServiceIDs = []string{rule.ServiceID}
	}
	if rule.Environment != "" {
		q.Environments = []string{rule.Environment}
	}
	return q
}

func alertID(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:24]
}

func window(rule control.AlertRule) time.Duration {
	return time.Duration(max(rule.WindowMinutes, 1)) * time.Minute
}

// crashAlerts fires once per issue with unhandled errors that first
// appeared in the range. It resolves once the issue has been quiet for the
// rule's window.
func (s *Service) crashAlerts(ctx context.Context, a Actor, rule control.AlertRule, r TimeRange, now time.Time) ([]AlertEvent, error) {
	q := ruleQuery(rule)
	q.From, q.To = r.From, r.To
	groups, err := s.tel(a).Issues(ctx, q, telemetry.Bucketing{}, maxIssueGroups)
	if err != nil {
		return nil, err
	}
	var fps []string
	for _, g := range groups {
		if g.Unhandled {
			fps = append(fps, g.Fingerprint)
		}
	}
	totals, err := s.tel(a).IssueTotals(ctx, rule.OrgID, rule.ProjectID, fps)
	if err != nil {
		return nil, err
	}
	var out []AlertEvent
	for _, fp := range fps {
		t, ok := totals[fp]
		if !ok || t.First.Before(r.From) {
			continue // not new in this range
		}
		ev := AlertEvent{
			ID: alertID(rule.ID, "crash", fp), RuleID: rule.ID, RuleName: rule.Name, Severity: rule.Severity,
			Value: "unhandled crash reported", TriggeredAt: t.First,
		}
		if end := t.Last.Add(window(rule)); end.After(now) {
			ev.Firing = true
		} else {
			ev.ResolvedAt = end
		}
		out = append(out, ev)
	}
	return out, nil
}

// silenceAlerts fires when the rule's scope sends nothing for threshold
// minutes after having sent something, and resolves when events return.
func (s *Service) silenceAlerts(ctx context.Context, a Actor, rule control.AlertRule, r TimeRange, now time.Time) ([]AlertEvent, error) {
	threshold := int(rule.Threshold)
	if threshold < 1 {
		return nil, nil
	}
	end := r.To
	if end.After(now) {
		end = now
	}
	start := r.From
	if end.Sub(start) > maxAvailabilityWindow {
		start = end.Add(-maxAvailabilityWindow)
	}
	// Look back far enough to know whether a gap began before the range.
	start = start.Add(-time.Duration(threshold) * time.Minute).Truncate(time.Minute)
	n := int(end.Sub(start) / time.Minute)
	if n <= 0 {
		return nil, nil
	}
	b := telemetry.Bucketing{Start: start, Width: time.Minute, Count: n}
	q := ruleQuery(rule)
	q.From, q.To = start, start.Add(time.Duration(n)*time.Minute)
	counts, err := s.tel(a).Histogram(ctx, q, b, telemetry.GroupNone)
	if err != nil {
		return nil, err
	}
	minutes := counts[""]
	if minutes == nil {
		return nil, nil // never reported in the window: nothing to compare with
	}
	var out []AlertEvent
	last := -1 // the last minute with events
	emit := func(gapStart, gapEnd int, firing bool) {
		trig := start.Add(time.Duration(gapStart+threshold) * time.Minute)
		resolved := start.Add(time.Duration(gapEnd) * time.Minute)
		if !trig.Before(r.To) || (!firing && resolved.Before(r.From)) {
			return // the alert was not active in the range
		}
		ev := AlertEvent{
			ID: alertID(rule.ID, "silence", trig.Format(time.RFC3339)), RuleID: rule.ID, RuleName: rule.Name, Severity: rule.Severity,
			Value: fmt.Sprintf("no data for %d min", gapEnd-gapStart), TriggeredAt: trig, Firing: firing,
		}
		if !firing {
			ev.ResolvedAt = resolved
		}
		out = append(out, ev)
	}
	for i, c := range minutes {
		if c == 0 {
			continue
		}
		if last >= 0 && i-last-1 >= threshold {
			emit(last+1, i, false)
		}
		last = i
	}
	if last >= 0 && n-last-1 >= threshold {
		emit(last+1, n, true)
	}
	return out, nil
}

// requestAlerts evaluates an error-rate or latency rule over consecutive
// windows of WindowMinutes. A run of windows over the threshold is one
// alert: it triggers when the first window ends and resolves when the first
// window back under it ends.
func (s *Service) requestAlerts(ctx context.Context, a Actor, rule control.AlertRule, r TimeRange, now time.Time) ([]AlertEvent, error) {
	w := window(rule)
	end := r.To
	if end.After(now) {
		end = now
	}
	start := r.From
	if end.Sub(start) > maxAvailabilityWindow {
		start = end.Add(-maxAvailabilityWindow)
	}
	start = start.Truncate(w)
	n := int((end.Sub(start) + w - 1) / w)
	if n <= 0 {
		return nil, nil
	}
	q := telemetry.SpanQuery{OrgID: rule.OrgID, ProjectID: rule.ProjectID, From: start, To: start.Add(time.Duration(n) * w), EntryOnly: true}
	if rule.ServiceID != "" {
		q.ServiceIDs = []string{rule.ServiceID}
	}
	if rule.Environment != "" {
		q.Environments = []string{rule.Environment}
	}
	stats, err := s.sig(a).SpanStats(ctx, q, telemetry.Bucketing{Start: start, Width: w, Count: n}, telemetry.GroupNone)
	if err != nil {
		return nil, err
	}
	windows := stats[""]
	if windows == nil {
		return nil, nil
	}
	value := func(bk telemetry.SpanBucket) (float64, bool) {
		if bk.Count == 0 {
			return 0, false // no requests: nothing to judge
		}
		if rule.Type == control.AlertLatency {
			return bk.P95, bk.P95 > rule.Threshold
		}
		rate := float64(bk.Errors) / float64(bk.Count) * 100
		return rate, rate > rule.Threshold
	}
	format := func(v float64) string {
		if rule.Type == control.AlertLatency {
			return fmt.Sprintf("p95 %d ms", int(math.Round(v)))
		}
		return fmt.Sprintf("%.1f%% errors", v)
	}
	var out []AlertEvent
	first, worst := -1, 0.0
	for i := 0; i <= n; i++ {
		over, v := false, 0.0
		if i < n {
			v, over = value(windows[i])
		}
		switch {
		case over && first < 0:
			first, worst = i, v
		case over:
			worst = max(worst, v)
		case first >= 0:
			// A window is judged when it ends; the current one, at the end
			// of the evaluation.
			trig := start.Add(time.Duration(first+1) * w)
			if trig.After(end) {
				trig = end
			}
			ev := AlertEvent{
				ID: alertID(rule.ID, string(rule.Type), trig.Format(time.RFC3339)), RuleID: rule.ID, RuleName: rule.Name,
				Severity: rule.Severity, Value: format(worst), TriggeredAt: trig,
			}
			resolved := start.Add(time.Duration(i+1) * w)
			if i == n || resolved.After(now) {
				ev.Firing = true // still over the threshold in the latest window
			} else {
				ev.ResolvedAt = resolved
			}
			if !trig.After(r.To) && (ev.Firing || !ev.ResolvedAt.Before(r.From)) {
				out = append(out, ev)
			}
			first = -1
		}
	}
	return out, nil
}

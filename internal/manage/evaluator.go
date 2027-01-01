package manage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// The alert evaluator checks every enabled rule on a schedule. A rule that
// starts firing opens an incident and notifies the rule's destinations; when
// its condition clears, the incident is resolved and they are told again.
// Deliveries that fail are retried on later rounds. One service instance
// evaluates at a time, chosen by a lease in the control plane.

const (
	// alertLookback is how far back a rule's current state is judged from;
	// it bounds how long a "new crash" stays new.
	alertLookback = 24 * time.Hour
	// maxDeliveryAttempts bounds the rounds spent on one notification.
	maxDeliveryAttempts = 10
	alertLease          = "alert-evaluator"
)

// ruleNow reports whether rule fires at now, with the latest measurement
// and since when, using the same logic as alert history.
func (s *Service) ruleNow(ctx context.Context, rule control.AlertRule, now time.Time) (firing bool, value string, since time.Time, err error) {
	r := TimeRange{From: now.Add(-alertLookback), To: now}
	var events []AlertEvent
	switch rule.Type {
	case control.AlertCriticalError:
		events, err = s.crashAlerts(ctx, Actor{}, rule, r, now)
	case control.AlertAvailability:
		events, err = s.silenceAlerts(ctx, Actor{}, rule, r, now)
	case control.AlertErrorRate, control.AlertLatency:
		events, err = s.requestAlerts(ctx, Actor{}, rule, r, now)
	}
	if err != nil {
		return false, "", time.Time{}, err
	}
	var current []AlertEvent
	for _, e := range events {
		if e.Firing {
			current = append(current, e)
		}
	}
	if len(current) == 0 {
		return false, "", time.Time{}, nil
	}
	slices.SortFunc(current, func(a, b AlertEvent) int { return a.TriggeredAt.Compare(b.TriggeredAt) })
	value = current[len(current)-1].Value
	if len(current) > 1 && rule.Type == control.AlertCriticalError {
		value = fmt.Sprintf("%d new unhandled crashes", len(current))
	}
	return true, value, current[0].TriggeredAt, nil
}

// EvaluateAlerts runs one round: it opens and resolves incidents for every
// enabled rule and delivers pending notifications. A rule that cannot be
// evaluated is logged and skipped; the error is for storage failures that
// stop the round.
func (s *Service) EvaluateAlerts(ctx context.Context) error {
	if s.multiOwner && s.platform != nil && s.owners != nil {
		owners, err := s.platform.Owners().List(ctx)
		if err != nil {
			return fmt.Errorf("list owners: %w", err)
		}
		for _, o := range owners {
			ctl, err := s.owners.Control(ctx, o.OwnerUserID)
			if err != nil {
				s.logger.Warn("opening owner control for alerts failed", "owner_id", o.OwnerUserID, "error", err)
				continue
			}
			tel, err := s.owners.Telemetry(ctx, o.OwnerUserID)
			if err != nil {
				s.logger.Warn("opening owner telemetry for alerts failed", "owner_id", o.OwnerUserID, "error", err)
				continue
			}
			sub := *s
			sub.store = ctl
			sub.telemetry = tel
			sub.signals = tel
			sub.events = tel
			if err := sub.evaluateAlertsOne(ctx); err != nil {
				s.logger.Warn("alert evaluation failed for owner", "owner_id", o.OwnerUserID, "error", err)
			}
		}
		return nil
	}
	return s.evaluateAlertsOne(ctx)
}

func (s *Service) evaluateAlertsOne(ctx context.Context) error {
	now := s.now()
	rules, err := s.store.AlertRules().ListEnabled(ctx)
	if err != nil {
		return fmt.Errorf("list alert rules: %w", err)
	}
	active, err := s.store.AlertIncidents().Active(ctx)
	if err != nil {
		return fmt.Errorf("list alert incidents: %w", err)
	}
	open := map[control.ID]*control.AlertIncident{}
	for i := range active {
		if active[i].Open() {
			open[active[i].RuleID] = &active[i]
		}
	}
	enabled := map[control.ID]bool{}

	for _, rule := range rules {
		enabled[rule.ID] = true
		firing, value, since, err := s.ruleNow(ctx, rule, now)
		if err != nil {
			s.logger.Warn("evaluating an alert rule failed", "rule", rule.ID, "error", err)
			continue
		}
		inc := open[rule.ID]
		switch {
		case firing && inc == nil:
			n := control.AlertIncident{
				ID: control.NewID(), OrgID: rule.OrgID, ProjectID: rule.ProjectID, RuleID: rule.ID, RuleName: rule.Name,
				RuleType: rule.Type, Severity: rule.Severity, Value: value, TriggeredAt: since, UpdatedAt: now,
				Pending: slices.Clone(rule.DestinationIDs),
			}
			if n.TriggeredAt.IsZero() || n.TriggeredAt.After(now) {
				n.TriggeredAt = now
			}
			if err := s.store.AlertIncidents().Create(ctx, n); err != nil {
				if errors.Is(err, control.ErrConflict) || errors.Is(err, control.ErrNotFound) {
					continue // opened concurrently, or the project went away
				}
				return fmt.Errorf("open alert incident: %w", err)
			}
			s.logger.Info("alert firing", "rule", rule.ID, "name", rule.Name, "value", value)
			active = append(active, n)
		case firing && inc.Value != value:
			inc.Value, inc.UpdatedAt = value, now
			if err := s.store.AlertIncidents().Update(ctx, *inc); err != nil {
				return fmt.Errorf("update alert incident: %w", err)
			}
		case !firing && inc != nil:
			// A new state: everyone hears about the resolution afresh.
			inc.ResolvedAt, inc.UpdatedAt = now, now
			inc.Pending, inc.Attempts, inc.LastError = slices.Clone(rule.DestinationIDs), 0, ""
			if err := s.store.AlertIncidents().Update(ctx, *inc); err != nil {
				return fmt.Errorf("resolve alert incident: %w", err)
			}
			s.logger.Info("alert resolved", "rule", rule.ID, "name", rule.Name)
		}
	}

	// Rules deleted or disabled while firing: close their incidents quietly.
	for i := range active {
		inc := &active[i]
		if inc.Open() && !enabled[inc.RuleID] {
			inc.ResolvedAt, inc.UpdatedAt, inc.Pending = now, now, nil
			if err := s.store.AlertIncidents().Update(ctx, *inc); err != nil {
				return fmt.Errorf("close alert incident: %w", err)
			}
		}
	}

	for i := range active {
		if len(active[i].Pending) > 0 {
			if err := s.notify(ctx, &active[i], now); err != nil {
				return err
			}
		}
	}
	return nil
}

// notify delivers an incident's pending notifications and records what is
// left for the next round.
func (s *Service) notify(ctx context.Context, inc *control.AlertIncident, now time.Time) error {
	n, err := s.incidentNotification(ctx, inc)
	if err != nil {
		return err
	}
	var left []control.ID
	var lastErr string
	for _, id := range inc.Pending {
		d, err := s.store.Destinations().Get(ctx, inc.OrgID, id)
		if errors.Is(err, control.ErrNotFound) {
			continue // removed since: nothing to deliver to
		}
		if err != nil {
			return fmt.Errorf("load destination: %w", err)
		}
		if err := s.deliver(ctx, d, n); err != nil {
			left, lastErr = append(left, id), fmt.Sprintf("%s: %s", d.Name, errorMessage(err))
			continue
		}
		s.logger.Info("alert notification sent", "incident", inc.ID, "destination", d.ID, "type", d.Type, "resolved", !inc.Open())
	}
	inc.Attempts++
	inc.Pending, inc.LastError, inc.UpdatedAt = left, lastErr, now
	if len(left) > 0 && inc.Attempts >= maxDeliveryAttempts {
		s.logger.Error("giving up on alert notifications", "incident", inc.ID, "rule", inc.RuleID, "destinations", left, "last_error", lastErr)
		inc.Pending = nil
	}
	if err := s.store.AlertIncidents().Update(ctx, *inc); err != nil {
		return fmt.Errorf("record alert notifications: %w", err)
	}
	return nil
}

func errorMessage(err error) string {
	var me *Error
	if errors.As(err, &me) {
		return me.Message
	}
	return err.Error()
}

// incidentNotification words the message for an incident's current state.
func (s *Service) incidentNotification(ctx context.Context, inc *control.AlertIncident) (Notification, error) {
	project := inc.ProjectID
	if p, err := s.store.Projects().Get(ctx, inc.OrgID, inc.ProjectID); err == nil {
		project = p.Name
	} else if !errors.Is(err, control.ErrNotFound) {
		return Notification{}, fmt.Errorf("load project: %w", err)
	}
	var b strings.Builder
	n := Notification{Severity: string(inc.Severity)}
	if inc.Open() {
		n.Title = fmt.Sprintf("[FIRING] %s", inc.RuleName)
		fmt.Fprintf(&b, "%s in %s since %s UTC.", inc.Value, project, inc.TriggeredAt.Format("2006-01-02 15:04"))
	} else {
		n.Title, n.Severity = fmt.Sprintf("[RESOLVED] %s", inc.RuleName), "info"
		fmt.Fprintf(&b, "Resolved in %s after %s (last value: %s).", project, inc.ResolvedAt.Sub(inc.TriggeredAt).Round(time.Minute), inc.Value)
	}
	if s.publicURL != "" {
		fmt.Fprintf(&b, " %s/o/%s/p/%s/alerts", s.publicURL, inc.OrgID, inc.ProjectID)
	}
	n.Text = b.String()
	return n, nil
}

// RunAlertEvaluator evaluates rules every interval until ctx ends, on the
// instance that holds the evaluator lease; holder names this instance.
func (s *Service) RunAlertEvaluator(ctx context.Context, interval time.Duration, holder string) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		run := false
		// Multi-owner mode has no shared control store; EvaluateAlerts walks
		// each owner DB. Also guard a nil store so startup cannot panic.
		if s.multiOwner || s.store == nil {
			run = true
		} else {
			ok, err := s.store.Leases().Acquire(ctx, alertLease, holder, 3*interval, s.now())
			switch {
			case err != nil && ctx.Err() == nil:
				s.logger.Warn("taking the alert evaluator lease failed", "error", err)
			case ok:
				run = true
			}
		}
		if run {
			rctx, cancel := context.WithTimeout(ctx, max(interval, 30*time.Second))
			if err := s.EvaluateAlerts(rctx); err != nil && ctx.Err() == nil {
				s.logger.Error("alert evaluation failed", "error", err)
			}
			cancel()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// FiringRules returns the project's rules that have an open incident.
func (s *Service) FiringRules(ctx context.Context, a Actor, orgID, projectID control.ID) (map[control.ID]bool, error) {
	if _, _, err := s.project(ctx, a, orgID, projectID, control.RoleViewer); err != nil {
		return nil, err
	}
	if !s.recorded {
		return map[control.ID]bool{}, nil
	}
	now := s.now()
	open, err := s.ctl(a).AlertIncidents().ListByProject(ctx, orgID, projectID, now, now.Add(time.Nanosecond), 1000)
	if err != nil {
		return nil, err
	}
	out := map[control.ID]bool{}
	for _, inc := range open {
		if inc.Open() {
			out[inc.RuleID] = true
		}
	}
	return out, nil
}

// incidentHistory is alert history as the evaluator recorded it.
func (s *Service) incidentHistory(ctx context.Context, a Actor, orgID, projectID control.ID, r TimeRange) ([]AlertEvent, error) {
	list, err := s.ctl(a).AlertIncidents().ListByProject(ctx, orgID, projectID, r.From, r.To, 500)
	if err != nil {
		return nil, err
	}
	out := make([]AlertEvent, len(list))
	for i, inc := range list {
		out[i] = AlertEvent{
			ID: inc.ID, RuleID: inc.RuleID, RuleName: inc.RuleName, Severity: inc.Severity, Firing: inc.Open(),
			Value: inc.Value, TriggeredAt: inc.TriggeredAt, ResolvedAt: inc.ResolvedAt,
		}
	}
	return out, nil
}

package httpapi

import (
	"math"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/manage"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// JSON shapes of the telemetry queries, matching observeflow-ui's
// src/types/api.ts. Time series points are [epoch ms, value].

// Page is a page of telemetry results. Total is -1 when it was not counted.
type Page[T any] struct {
	Items      []T     `json:"items"`
	Total      int64   `json:"total"`
	NextCursor *string `json:"next_cursor"`
}

func page[A, B any](in []A, total int64, next string, f func(A) B) Page[B] {
	out := make([]B, len(in))
	for i, a := range in {
		out[i] = f(a)
	}
	return Page[B]{Items: out, Total: total, NextCursor: sp(next)}
}

// Point is [epoch milliseconds, value].
type Point [2]float64

type Series struct {
	Name   string  `json:"name"`
	Points []Point `json:"points"`
}

func seriesView(h manage.Histogram) []Series {
	out := make([]Series, len(h.Series))
	for i, s := range h.Series {
		pts := make([]Point, len(s.Values))
		for j, v := range s.Values {
			pts[j] = Point{float64(h.Start.UnixMilli() + int64(j)*h.BucketMs), float64(v)}
		}
		out[i] = Series{Name: s.Name, Points: pts}
	}
	return out
}

type LogHistogram struct {
	BucketMs int64    `json:"bucket_ms"`
	Series   []Series `json:"series"`
}

func attributes(attrs []event.Attribute) map[string]any {
	out := make(map[string]any, len(attrs))
	for _, a := range attrs {
		out[a.Key] = a.Value
	}
	return out
}

type LogEntry struct {
	ID          string         `json:"id"`
	Timestamp   time.Time      `json:"timestamp"`
	Severity    string         `json:"severity"`
	Message     string         `json:"message"`
	ServiceID   string         `json:"service_id"`
	Service     string         `json:"service"`
	Environment string         `json:"environment"`
	TraceID     *string        `json:"trace_id"`
	SpanID      *string        `json:"span_id"`
	Attributes  map[string]any `json:"attributes"`
}

func logView(e event.Event) LogEntry {
	msg := e.Message
	switch {
	case e.ErrorType != "" && msg != "":
		msg = e.ErrorType + ": " + msg
	case e.ErrorType != "":
		msg = e.ErrorType
	}
	return LogEntry{
		ID: e.EventID, Timestamp: e.Timestamp, Severity: manage.SeverityName(e.Severity), Message: msg,
		ServiceID: e.ServiceID, Service: e.Source.Service, Environment: e.Source.Environment, Attributes: attributes(e.Attributes),
		TraceID: sp(e.TraceID), SpanID: sp(e.SpanID),
	}
}

type StackFrame struct {
	Function  string `json:"function"`
	File      string `json:"file"`
	Line      int    `json:"line"`
	InProject bool   `json:"in_project"`
}

func framesView(frames []event.Frame) []StackFrame {
	out := make([]StackFrame, len(frames))
	for i, f := range frames {
		out[i] = StackFrame{Function: f.Function, File: f.File, Line: f.Line, InProject: f.InProject}
	}
	return out
}

type ErrorCause struct {
	ErrorType string       `json:"error_type"`
	Message   string       `json:"message"`
	Stack     []StackFrame `json:"stack"`
}

type ErrorEvent struct {
	ID          string         `json:"id"`
	IssueID     string         `json:"issue_id"`
	Timestamp   time.Time      `json:"timestamp"`
	ServiceID   string         `json:"service_id"`
	Service     string         `json:"service"`
	Environment string         `json:"environment"`
	ErrorType   string         `json:"error_type"`
	Message     string         `json:"message"`
	Unhandled   bool           `json:"unhandled"`
	Stack       []StackFrame   `json:"stack"`
	Causes      []ErrorCause   `json:"causes"`
	Attributes  map[string]any `json:"attributes"`
	TraceID     *string        `json:"trace_id"`
	SpanID      *string        `json:"span_id"`
	AppVersion  string         `json:"app_version"`
	Hostname    string         `json:"hostname"`
	SDKName     string         `json:"sdk_name"`
	SDKVersion  string         `json:"sdk_version"`
}

func errorEventView(e event.Event) ErrorEvent {
	causes := make([]ErrorCause, len(e.Causes))
	for i, c := range e.Causes {
		causes[i] = ErrorCause{ErrorType: c.ErrorType, Message: c.Message, Stack: framesView(c.Stack)}
	}
	return ErrorEvent{
		ID: e.EventID, IssueID: e.Fingerprint, Timestamp: e.Timestamp, ServiceID: e.ServiceID, Service: e.Source.Service,
		Environment: e.Source.Environment, ErrorType: e.ErrorType, Message: e.Message, Unhandled: e.Unhandled,
		Stack: framesView(e.Stack), Causes: causes, Attributes: attributes(e.Attributes),
		AppVersion: e.Source.AppVersion, Hostname: e.Source.Hostname, SDKName: e.Source.SDKName, SDKVersion: e.Source.SDKVersion,
		TraceID: sp(e.TraceID), SpanID: sp(e.SpanID),
	}
}

type UserRef struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
}

type ServiceRef struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Issue struct {
	ID           string       `json:"id"`
	ProjectID    string       `json:"project_id"`
	ErrorType    string       `json:"error_type"`
	Message      string       `json:"message"`
	Culprit      string       `json:"culprit"`
	Status       string       `json:"status"`
	Assignee     *UserRef     `json:"assignee"`
	Unhandled    bool         `json:"unhandled"`
	FirstSeen    time.Time    `json:"first_seen"`
	LastSeen     time.Time    `json:"last_seen"`
	Count        int64        `json:"count"`
	TotalCount   int64        `json:"total_count"`
	Services     []ServiceRef `json:"services"`
	Environments []string     `json:"environments"`
	Trend        []int64      `json:"trend"`
}

func issueSummaryView(it manage.Issue) Issue {
	v := Issue{
		ID: it.Fingerprint, ProjectID: it.ProjectID, ErrorType: it.ErrorType, Message: it.Message, Culprit: it.Culprit,
		Status: string(it.Status), Unhandled: it.Unhandled, FirstSeen: it.FirstSeen, LastSeen: it.LastSeen,
		Count: it.Count, TotalCount: it.TotalCount, Services: make([]ServiceRef, len(it.Services)),
		Environments: it.Environments, Trend: it.Trend,
	}
	if it.Assignee != nil {
		v.Assignee = &UserRef{ID: it.Assignee.ID, Name: it.Assignee.Name, Email: it.Assignee.Email}
	}
	for i, s := range it.Services {
		v.Services[i] = ServiceRef(s)
	}
	if v.Environments == nil {
		v.Environments = []string{}
	}
	if v.Trend == nil {
		v.Trend = []int64{}
	}
	return v
}

// Traces and metrics, received over OTLP.

type Span struct {
	TraceID       string         `json:"trace_id"`
	SpanID        string         `json:"span_id"`
	ParentSpanID  *string        `json:"parent_span_id"`
	ServiceID     string         `json:"service_id"`
	Service       string         `json:"service"`
	Environment   string         `json:"environment"`
	Name          string         `json:"name"`
	Kind          string         `json:"kind"`
	Start         int64          `json:"start"`
	DurationMs    float64        `json:"duration_ms"`
	Status        string         `json:"status"`
	StatusMessage string         `json:"status_message"`
	Attributes    map[string]any `json:"attributes"`
}

type TraceSummary struct {
	TraceID     string    `json:"trace_id"`
	RootService string    `json:"root_service"`
	RootName    string    `json:"root_name"`
	Start       time.Time `json:"start"`
	DurationMs  float64   `json:"duration_ms"`
	SpanCount   int       `json:"span_count"`
	ErrorCount  int       `json:"error_count"`
	Services    []string  `json:"services"`
	Environment string    `json:"environment"`
}

type TraceError struct {
	IssueID   string  `json:"issue_id"`
	EventID   string  `json:"event_id"`
	SpanID    *string `json:"span_id"`
	ErrorType string  `json:"error_type"`
	Message   string  `json:"message"`
}

type Trace struct {
	TraceID string       `json:"trace_id"`
	Spans   []Span       `json:"spans"`
	Errors  []TraceError `json:"errors"`
}

func traceSummaryView(t telemetry.TraceSummary) TraceSummary {
	services := t.Services
	if services == nil {
		services = []string{}
	}
	return TraceSummary{
		TraceID: t.TraceID, RootService: t.RootService, RootName: t.RootName, Start: t.Start,
		DurationMs: ms(t.Duration), SpanCount: t.SpanCount, ErrorCount: t.ErrorCount, Services: services, Environment: t.Environment,
	}
}

func ms(d time.Duration) float64 { return math.Round(float64(d)/1e3) / 1e3 }

func traceView(t manage.TraceDetail) Trace {
	v := Trace{TraceID: t.TraceID, Spans: make([]Span, len(t.Spans)), Errors: make([]TraceError, len(t.Errors))}
	for i, s := range t.Spans {
		status := "ok"
		if s.Error {
			status = "error"
		}
		v.Spans[i] = Span{
			TraceID: s.TraceID, SpanID: s.SpanID, ParentSpanID: sp(s.ParentSpanID), ServiceID: s.ServiceID, Service: s.Service,
			Environment: s.Environment, Name: s.Name, Kind: s.Kind, Start: s.Start.UnixMilli(), DurationMs: ms(s.Duration),
			Status: status, StatusMessage: s.StatusMessage, Attributes: attributes(s.Attributes),
		}
	}
	for i, e := range t.Errors {
		v.Errors[i] = TraceError{IssueID: e.Fingerprint, EventID: e.EventID, SpanID: sp(e.SpanID), ErrorType: e.ErrorType, Message: e.Message}
	}
	return v
}

func floatSeries(start time.Time, bucketMs int64, in []manage.FloatSeries) []Series {
	out := make([]Series, len(in))
	for i, s := range in {
		pts := make([]Point, len(s.Values))
		for j, v := range s.Values {
			pts[j] = Point{float64(start.UnixMilli() + int64(j)*bucketMs), v}
		}
		out[i] = Series{Name: s.Name, Points: pts}
	}
	return out
}

func metricsView(m manage.Metrics) MetricsResponse {
	f := func(in []manage.FloatSeries) []Series { return floatSeries(m.Start, m.BucketMs, in) }
	v := MetricsResponse{
		BucketMs: m.BucketMs, RequestRate: f(m.RequestRate), ErrorRate: f(m.ErrorRate), Latency: f(m.Latency),
		CPU: f(m.CPU), Memory: f(m.Memory), Custom: make([]CustomMetric, len(m.Custom)),
	}
	for i, c := range m.Custom {
		v.Custom[i] = CustomMetric{Name: c.Name, Unit: c.Unit, Series: f(c.Series)}
	}
	return v
}

type CustomMetric struct {
	Name   string   `json:"name"`
	Unit   string   `json:"unit"`
	Series []Series `json:"series"`
}

type MetricsResponse struct {
	BucketMs    int64          `json:"bucket_ms"`
	RequestRate []Series       `json:"request_rate"`
	ErrorRate   []Series       `json:"error_rate"`
	Latency     []Series       `json:"latency"`
	CPU         []Series       `json:"cpu"`
	Memory      []Series       `json:"memory"`
	Custom      []CustomMetric `json:"custom"`
}

type OverviewTotals struct {
	Errors        int64   `json:"errors"`
	ErrorRate     float64 `json:"error_rate"`
	Logs          int64   `json:"logs"`
	Requests      int64   `json:"requests"`
	AvgResponseMs float64 `json:"avg_response_ms"`
	Traces        int64   `json:"traces"`
}

func totalsView(t manage.OverviewTotals) OverviewTotals {
	return OverviewTotals{Errors: t.Errors, ErrorRate: t.ErrorRate, Logs: t.Logs, Requests: t.Requests, AvgResponseMs: t.AvgResponseMs, Traces: t.Traces}
}

type ServiceHealth struct {
	ServiceID    string     `json:"service_id"`
	Service      string     `json:"service"`
	Language     string     `json:"language"`
	Status       string     `json:"status"`
	RequestCount int64      `json:"request_count"`
	ErrorRate    float64    `json:"error_rate"`
	P95Ms        float64    `json:"p95_ms"`
	LastSeenAt   *time.Time `json:"last_seen_at"`
}

type AlertEvent struct {
	ID          string     `json:"id"`
	RuleID      string     `json:"rule_id"`
	RuleName    string     `json:"rule_name"`
	Severity    string     `json:"severity"`
	State       string     `json:"state"`
	Value       string     `json:"value"`
	TriggeredAt time.Time  `json:"triggered_at"`
	ResolvedAt  *time.Time `json:"resolved_at"`
}

func alertEventView(e manage.AlertEvent) AlertEvent {
	state := "resolved"
	if e.Firing {
		state = "firing"
	}
	return AlertEvent{ID: e.ID, RuleID: e.RuleID, RuleName: e.RuleName, Severity: string(e.Severity), State: state,
		Value: e.Value, TriggeredAt: e.TriggeredAt, ResolvedAt: tp(e.ResolvedAt)}
}

func alertEvents(in []manage.AlertEvent) []AlertEvent {
	out := make([]AlertEvent, len(in))
	for i, e := range in {
		out[i] = alertEventView(e)
	}
	return out
}

type OverviewResponse struct {
	Totals               OverviewTotals  `json:"totals"`
	Previous             OverviewTotals  `json:"previous"`
	BucketMs             int64           `json:"bucket_ms"`
	RequestsSeries       []Series        `json:"requests_series"`
	ErrorsSeries         []Series        `json:"errors_series"`
	ServiceHealth        []ServiceHealth `json:"service_health"`
	RecentCriticalErrors []Issue         `json:"recent_critical_errors"`
	RecentAlerts         []AlertEvent    `json:"recent_alerts"`
}

func overviewView(o manage.Overview) OverviewResponse {
	v := OverviewResponse{
		Totals: totalsView(o.Totals), Previous: totalsView(o.Previous), BucketMs: o.Errors.BucketMs,
		RequestsSeries: seriesView(manage.Histogram{Start: o.Errors.Start, BucketMs: o.Errors.BucketMs, Series: o.Requests}), ErrorsSeries: seriesView(o.Errors),
		ServiceHealth: make([]ServiceHealth, len(o.Health)), RecentCriticalErrors: make([]Issue, len(o.CriticalIssues)),
		RecentAlerts: alertEvents(o.Alerts),
	}
	for i, h := range o.Health {
		v.ServiceHealth[i] = ServiceHealth{ServiceID: h.ServiceID, Service: h.Name, Language: h.Language, Status: h.Status, LastSeenAt: tp(h.LastSeen),
			RequestCount: h.Requests, ErrorRate: h.ErrorRate, P95Ms: h.P95Ms}
	}
	for i, it := range o.CriticalIssues {
		v.RecentCriticalErrors[i] = issueSummaryView(it)
	}
	return v
}

type UsageDay struct {
	Date    string `json:"date"`
	Logs    int64  `json:"logs"`
	Errors  int64  `json:"errors"`
	Spans   int64  `json:"spans"`
	Metrics int64  `json:"metrics"`
}

type UsageTotals struct {
	Logs    int64 `json:"logs"`
	Errors  int64 `json:"errors"`
	Spans   int64 `json:"spans"`
	Metrics int64 `json:"metrics"`
}

type UsageResponse struct {
	Days   []UsageDay  `json:"days"`
	Totals UsageTotals `json:"totals"`
}

func usageView(days []manage.UsageDay) UsageResponse {
	v := UsageResponse{Days: make([]UsageDay, len(days))}
	for i, d := range days {
		v.Days[i] = UsageDay{Date: d.Date.Format(time.DateOnly), Logs: d.Logs, Errors: d.Errors, Spans: d.Spans, Metrics: d.Metrics}
		v.Totals.Logs += d.Logs
		v.Totals.Errors += d.Errors
		v.Totals.Spans += d.Spans
		v.Totals.Metrics += d.Metrics
	}
	return v
}

type TestEventResult struct {
	Accepted int `json:"accepted"`
}

type testEventRequest struct {
	Environment string `json:"environment,omitempty"`
}

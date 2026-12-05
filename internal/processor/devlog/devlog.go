// Package devlog provides a Processor that writes events to the log instead of
// storing them. It is for local development only; the configuration refuses
// it in production because accepted events would not be kept.
package devlog

import (
	"context"
	"log/slog"

	"github.com/ObserveFlow/observeflow-server/internal/event"
	"github.com/ObserveFlow/observeflow-server/internal/telemetry"
)

// Processor keeps nothing, so every query finds no events, spans or metrics.
type Processor struct {
	telemetry.Empty
	telemetry.EmptySignals
	logger *slog.Logger
}

// WriteSpans logs how many spans arrived and drops them.
func (p *Processor) WriteSpans(ctx context.Context, spans []telemetry.Span) error {
	if len(spans) > 0 {
		p.logger.InfoContext(ctx, "spans", "count", len(spans), "service", spans[0].Service, "first", spans[0].Name)
	}
	return nil
}

// WriteMetrics logs how many metric points arrived and drops them.
func (p *Processor) WriteMetrics(ctx context.Context, points []telemetry.MetricPoint) error {
	if len(points) > 0 {
		p.logger.InfoContext(ctx, "metric points", "count", len(points), "service", points[0].Service, "first", points[0].Name)
	}
	return nil
}

func New(logger *slog.Logger) *Processor {
	return &Processor{logger: logger}
}

func (p *Processor) Process(ctx context.Context, events []event.Event) error {
	for _, e := range events {
		p.logger.InfoContext(ctx, "event",
			"event_id", e.EventID,
			"project", e.Project,
			"service", e.Source.Service,
			"environment", e.Source.Environment,
			"severity", e.Severity.String(),
			"unhandled", e.Unhandled,
			"error_type", e.ErrorType,
			"message", e.Message,
			"frames", len(e.Stack),
			"causes", len(e.Causes),
			"attributes", len(e.Attributes),
		)
	}
	return nil
}

func (p *Processor) Ready(context.Context) error { return nil }
func (p *Processor) Close(context.Context) error { return nil }

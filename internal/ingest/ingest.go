// Package ingest implements the ObserveFlowService RPC. It turns requests into
// internal events, validates each one and hands the accepted events to a
// Processor. It contains no storage code.
package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	observeflowv1 "github.com/ObserveFlow/observeflow-proto/observeflow/v1"
	"github.com/ObserveFlow/observeflow-server/internal/auth"
	"github.com/ObserveFlow/observeflow-server/internal/event"
)

// Processor stores accepted events. Process must return nil only once the
// events are stored, and must treat an event_id it has already stored for
// the same project as success without storing it again.
type Processor interface {
	Process(ctx context.Context, events []event.Event) error
}

// defaultEnvironment is used when a client leaves source.environment empty,
// matching Bugsnag's default release stage.
const defaultEnvironment = "production"

// maxSourceFieldLength bounds the free-text fields of a request's source.
const maxSourceFieldLength = 256

type Options struct {
	Limits              event.Limits
	MaxEventsPerRequest int
	ProcessingTimeout   time.Duration
	Redactor            *event.Redactor
	RateLimiter         *auth.RateLimiter
	Logger              *slog.Logger
	// Now returns the current time; it defaults to time.Now.
	Now func() time.Time
}

type Service struct {
	observeflowv1.UnimplementedObserveFlowServiceServer

	processor Processor
	opts      Options
}

func NewService(processor Processor, opts Options) *Service {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Redactor == nil {
		opts.Redactor = event.NewRedactor(nil)
	}
	return &Service{processor: processor, opts: opts}
}

func (s *Service) Notify(ctx context.Context, req *observeflowv1.NotifyRequest) (*observeflowv1.NotifyResponse, error) {
	key, ok := auth.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing credentials")
	}
	source, err := convertSource(req.GetSource(), key.Legacy)
	if err != nil {
		return nil, err
	}
	if !key.Legacy {
		// A key belongs to one service and environment; the payload's say is
		// ignored, so a misconfigured SDK cannot report as another service.
		if (source.Service != "" && source.Service != key.Service) || (source.Environment != "" && source.Environment != key.Environment) {
			s.opts.Logger.Debug("payload service or environment differs from the API key's; using the key's",
				"key_id", key.KeyID, "payload_service", source.Service, "payload_environment", source.Environment,
				"service", key.Service, "environment", key.Environment)
		}
		source.Service, source.Environment = key.Service, key.Environment
	} else if source.Environment == "" {
		source.Environment = defaultEnvironment
	}

	n := len(req.GetEvents())
	switch {
	case n == 0:
		return nil, status.Error(codes.InvalidArgument, "request has no events")
	case n > s.opts.MaxEventsPerRequest:
		return nil, status.Errorf(codes.InvalidArgument,
			"request has %d events, the limit is %d", n, s.opts.MaxEventsPerRequest)
	}
	limitKey := key.ProjectID
	if limitKey == "" {
		limitKey = "legacy:" + key.Project
	}
	if !s.opts.RateLimiter.Allow(limitKey, n) {
		s.opts.Logger.Warn("rate limit exceeded", "project", key.Project, "service", source.Service, "events", n)
		return nil, status.Errorf(codes.ResourceExhausted, "rate limit exceeded for project %q", key.Project)
	}

	now := s.opts.Now().UTC()
	accepted := make([]event.Event, 0, n)
	var rejections []*observeflowv1.Rejection
	seen := make(map[string]bool, n)
	for i, pe := range req.GetEvents() {
		ev, problem := convertEvent(pe)
		if problem == nil {
			problem = event.Validate(&ev, s.opts.Limits, now)
		}
		if problem == nil && seen[ev.EventID] {
			problem = &event.Problem{Reason: event.ReasonDuplicateEventID, Detail: "event_id appears more than once in this request"}
		}
		if problem != nil {
			rejections = append(rejections, &observeflowv1.Rejection{
				Index:   int32(i),
				EventId: pe.GetEventId(),
				Reason:  protoReason(problem.Reason),
				Detail:  problem.Detail,
			})
			continue
		}
		seen[ev.EventID] = true
		ev.Project = key.Project
		ev.OrgID, ev.ProjectID, ev.ServiceID, ev.EnvironmentID = key.OrgID, key.ProjectID, key.ServiceID, key.EnvironmentID
		ev.Source = source
		ev.ReceivedAt = now
		s.opts.Redactor.Apply(ev.Attributes)
		event.Group(&ev)
		accepted = append(accepted, ev)
	}

	if len(accepted) > 0 {
		pctx, cancel := context.WithTimeout(ctx, s.opts.ProcessingTimeout)
		err := s.processor.Process(pctx, accepted)
		cancel()
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				// The client gave up; gRPC reports this as Canceled or DeadlineExceeded.
				return nil, ctxErr
			}
			s.opts.Logger.Error("storing events failed",
				"project", key.Project, "service", source.Service, "events", len(accepted), "error", err)
			return nil, status.Error(codes.Unavailable, "events could not be stored")
		}
	}

	if len(rejections) > 0 {
		s.opts.Logger.Warn("events rejected",
			"project", key.Project, "service", source.Service,
			"rejected", len(rejections), "accepted", len(accepted),
			"first_reason", rejections[0].GetReason().String(), "first_detail", rejections[0].GetDetail())
	}
	s.opts.Logger.Debug("events accepted",
		"project", key.Project, "service", source.Service, "environment", source.Environment, "accepted", len(accepted))

	return &observeflowv1.NotifyResponse{AcceptedCount: int32(len(accepted)), Rejections: rejections}, nil
}

// convertSource reads the request's source. Service and environment are
// required only for legacy keys; other keys supply their own.
func convertSource(src *observeflowv1.Source, legacy bool) (event.Source, error) {
	s := event.Source{
		Service:        strings.TrimSpace(src.GetService()),
		Environment:    strings.ToLower(strings.TrimSpace(src.GetEnvironment())),
		AppVersion:     src.GetAppVersion(),
		Hostname:       src.GetHostname(),
		OS:             src.GetOs(),
		RuntimeVersion: src.GetRuntimeVersion(),
		SDKName:        src.GetSdkName(),
		SDKVersion:     src.GetSdkVersion(),
	}
	if legacy && !event.ValidName(s.Service) {
		return s, status.Error(codes.InvalidArgument,
			"source.service is required: 1 to 100 letters, digits, '.', '_' or '-'")
	}
	if s.Service != "" && !event.ValidName(s.Service) {
		return s, status.Error(codes.InvalidArgument,
			"source.service must be 1 to 100 letters, digits, '.', '_' or '-'")
	}
	if s.Environment != "" && !event.ValidName(s.Environment) {
		return s, status.Error(codes.InvalidArgument,
			"source.environment must be 1 to 100 letters, digits, '.', '_' or '-'")
	}
	for _, f := range []struct{ name, value string }{
		{"app_version", s.AppVersion},
		{"hostname", s.Hostname},
		{"os", s.OS},
		{"runtime_version", s.RuntimeVersion},
		{"sdk_name", s.SDKName},
		{"sdk_version", s.SDKVersion},
	} {
		if len(f.value) > maxSourceFieldLength {
			return s, status.Errorf(codes.InvalidArgument,
				"source.%s is longer than %d bytes", f.name, maxSourceFieldLength)
		}
	}
	return s, nil
}

// convertEvent copies a wire event into the internal form. Problems that only
// exist on the wire, such as a missing oneof value, are reported here; the
// remaining rules live in event.Validate.
func convertEvent(pe *observeflowv1.Event) (event.Event, *event.Problem) {
	ev := event.Event{
		EventID:   pe.GetEventId(),
		Unhandled: pe.GetUnhandled(),
		Message:   pe.GetMessage(),
		ErrorType: pe.GetErrorType(),
		Stack:     convertFrames(pe.GetStack()),
		// Malformed trace context is dropped rather than rejecting the event:
		// it only links the event to a trace.
		TraceID: event.ValidTraceID(pe.GetTraceId()),
		SpanID:  event.ValidSpanID(pe.GetSpanId()),
	}

	ts := pe.GetTimestamp()
	if ts == nil {
		return ev, &event.Problem{Reason: event.ReasonInvalidTimestamp, Detail: "timestamp is required"}
	}
	if err := ts.CheckValid(); err != nil {
		return ev, &event.Problem{Reason: event.ReasonInvalidTimestamp, Detail: "timestamp is out of range"}
	}
	ev.Timestamp = ts.AsTime()

	switch pe.GetSeverity() {
	case observeflowv1.Severity_SEVERITY_INFO:
		ev.Severity = event.SeverityInfo
	case observeflowv1.Severity_SEVERITY_WARNING:
		ev.Severity = event.SeverityWarning
	case observeflowv1.Severity_SEVERITY_ERROR:
		ev.Severity = event.SeverityError
	}

	if causes := pe.GetCauses(); len(causes) > 0 {
		ev.Causes = make([]event.Cause, len(causes))
		for i, c := range causes {
			ev.Causes[i] = event.Cause{ErrorType: c.GetErrorType(), Message: c.GetMessage(), Stack: convertFrames(c.GetStack())}
		}
	}

	if attrs := pe.GetAttributes(); len(attrs) > 0 {
		ev.Attributes = make([]event.Attribute, 0, len(attrs))
		for k, v := range attrs {
			ev.Attributes = append(ev.Attributes, event.Attribute{Key: k, Value: attributeValue(v)})
		}
		slices.SortFunc(ev.Attributes, func(a, b event.Attribute) int { return strings.Compare(a.Key, b.Key) })
	}
	return ev, nil
}

func convertFrames(frames []*observeflowv1.StackFrame) []event.Frame {
	if len(frames) == 0 {
		return nil
	}
	out := make([]event.Frame, len(frames))
	for i, f := range frames {
		out[i] = event.Frame{Function: f.GetFunction(), File: f.GetFile(), Line: int(f.GetLine()), InProject: f.GetInProject()}
	}
	return out
}

// attributeValue returns nil when the value's oneof is unset; event.Validate
// rejects that.
func attributeValue(v *observeflowv1.AttributeValue) any {
	switch k := v.GetKind().(type) {
	case *observeflowv1.AttributeValue_StringValue:
		return k.StringValue
	case *observeflowv1.AttributeValue_IntValue:
		return k.IntValue
	case *observeflowv1.AttributeValue_DoubleValue:
		return k.DoubleValue
	case *observeflowv1.AttributeValue_BoolValue:
		return k.BoolValue
	default:
		return nil
	}
}

func protoReason(r event.Reason) observeflowv1.RejectionReason {
	switch r {
	case event.ReasonInvalidEventID:
		return observeflowv1.RejectionReason_REJECTION_REASON_INVALID_EVENT_ID
	case event.ReasonDuplicateEventID:
		return observeflowv1.RejectionReason_REJECTION_REASON_DUPLICATE_EVENT_ID
	case event.ReasonInvalidTimestamp:
		return observeflowv1.RejectionReason_REJECTION_REASON_INVALID_TIMESTAMP
	case event.ReasonInvalidSeverity:
		return observeflowv1.RejectionReason_REJECTION_REASON_INVALID_SEVERITY
	case event.ReasonMissingMessage:
		return observeflowv1.RejectionReason_REJECTION_REASON_MISSING_MESSAGE
	case event.ReasonInvalidAttribute:
		return observeflowv1.RejectionReason_REJECTION_REASON_INVALID_ATTRIBUTE
	case event.ReasonTooManyAttributes:
		return observeflowv1.RejectionReason_REJECTION_REASON_TOO_MANY_ATTRIBUTES
	case event.ReasonTooManyCauses:
		return observeflowv1.RejectionReason_REJECTION_REASON_TOO_MANY_CAUSES
	case event.ReasonTooManyFrames:
		return observeflowv1.RejectionReason_REJECTION_REASON_TOO_MANY_FRAMES
	default:
		panic(fmt.Sprintf("ingest: no wire reason for %d", r))
	}
}

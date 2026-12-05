package ingest

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"runtime/debug"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	observeflowv1 "github.com/ObserveFlow/observeflow-proto/observeflow/v1"
	"github.com/ObserveFlow/observeflow-server/internal/auth"
)

// NotifyPath is where Notify is served over plain HTTP, the path the Connect
// protocol gives it, so Connect clients and plain HTTP clients both work.
const NotifyPath = observeflowv1.ObserveFlowService_Notify_FullMethodName

// HTTPOptions configure the HTTP endpoint.
type HTTPOptions struct {
	Keys *auth.KeyCache
	// MaxBodyBytes bounds a request body after decompression.
	MaxBodyBytes int64
	// Slots bounds concurrent requests; share it with the gRPC server so
	// both count against one limit. nil means no limit.
	Slots  chan struct{}
	Logger *slog.Logger
}

// HTTPHandler serves Notify as a plain HTTP POST, following the Connect
// protocol's unary rules: the body is a NotifyRequest as JSON
// (application/json) or binary protobuf (application/proto), the response
// uses the same encoding, and failures answer with an HTTP status and a JSON
// body {"code": "...", "message": "..."}. Browsers may call it with public
// keys: preflight requests are answered for any origin, and the key's
// allowed origins are checked on the request itself.
func (s *Service) HTTPHandler(o HTTPOptions) http.Handler {
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" {
			h := w.Header()
			h.Set("Access-Control-Allow-Origin", origin)
			h.Add("Vary", "Origin")
			h.Set("Access-Control-Expose-Headers", "Retry-After")
		}
		switch r.Method {
		case http.MethodOptions:
			h := w.Header()
			h.Set("Access-Control-Allow-Methods", "POST")
			h.Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Content-Encoding, Connect-Protocol-Version, Connect-Timeout-Ms")
			h.Set("Access-Control-Max-Age", "7200")
			w.WriteHeader(http.StatusNoContent)
			return
		case http.MethodPost:
		default:
			w.Header().Set("Allow", "POST, OPTIONS")
			writeConnectError(w, http.StatusMethodNotAllowed, status.New(codes.Unimplemented, "use POST"))
			return
		}
		if o.Slots != nil {
			select {
			case o.Slots <- struct{}{}:
				defer func() { <-o.Slots }()
			default:
				writeError(w, status.Error(codes.Unavailable, "server is busy"))
				return
			}
		}
		defer func() {
			if p := recover(); p != nil {
				o.Logger.Error("panic while handling a call", "procedure", NotifyPath, "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
				writeError(w, status.Error(codes.Internal, "internal error"))
			}
		}()
		s.serveHTTP(w, r, o, origin)
	})
}

func (s *Service) serveHTTP(w http.ResponseWriter, r *http.Request, o HTTPOptions, origin string) {
	ct, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	var binary bool
	switch ct {
	case "application/json":
	case "application/proto", "application/protobuf", "application/x-protobuf":
		binary = true
	default:
		writeConnectError(w, http.StatusUnsupportedMediaType,
			status.New(codes.InvalidArgument, "send the request as application/json or application/proto"))
		return
	}
	key, err := auth.Check(r.Context(), o.Keys, r.Header.Get("Authorization"), origin)
	if err != nil {
		writeError(w, err)
		return
	}

	body := io.Reader(r.Body)
	switch strings.ToLower(r.Header.Get("Content-Encoding")) {
	case "", "identity":
	case "gzip":
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			writeError(w, status.Error(codes.InvalidArgument, "the body is not valid gzip"))
			return
		}
		defer gz.Close()
		body = gz
	default:
		writeError(w, status.Error(codes.InvalidArgument, "Content-Encoding must be gzip or none"))
		return
	}
	data, err := io.ReadAll(io.LimitReader(body, o.MaxBodyBytes+1))
	var mbe *http.MaxBytesError
	switch {
	case errors.As(err, &mbe) || int64(len(data)) > o.MaxBodyBytes:
		writeError(w, status.Errorf(codes.ResourceExhausted, "the request is larger than %d bytes; send fewer events per request", o.MaxBodyBytes))
		return
	case err != nil:
		writeError(w, status.Error(codes.InvalidArgument, "could not read the request body"))
		return
	}

	req := &observeflowv1.NotifyRequest{}
	if binary {
		err = proto.Unmarshal(data, req)
	} else {
		// Unknown fields are ignored, as Connect does, so clients built
		// against a newer contract keep working.
		err = protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(data, req)
	}
	if err != nil {
		writeError(w, status.Errorf(codes.InvalidArgument, "the body is not a valid NotifyRequest: %v", err))
		return
	}
	resp, err := s.Notify(auth.NewContext(r.Context(), key), req)
	if err != nil {
		writeError(w, err)
		return
	}
	var out []byte
	if binary {
		w.Header().Set("Content-Type", "application/proto")
		out, _ = proto.Marshal(resp)
	} else {
		w.Header().Set("Content-Type", "application/json")
		out, _ = protojson.Marshal(resp)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}

// connectCodes are the Connect protocol's names and HTTP statuses for gRPC
// codes.
var connectCodes = map[codes.Code]struct {
	name   string
	status int
}{
	codes.Canceled:           {"canceled", 499},
	codes.Unknown:            {"unknown", http.StatusInternalServerError},
	codes.InvalidArgument:    {"invalid_argument", http.StatusBadRequest},
	codes.DeadlineExceeded:   {"deadline_exceeded", http.StatusGatewayTimeout},
	codes.NotFound:           {"not_found", http.StatusNotFound},
	codes.AlreadyExists:      {"already_exists", http.StatusConflict},
	codes.PermissionDenied:   {"permission_denied", http.StatusForbidden},
	codes.ResourceExhausted:  {"resource_exhausted", http.StatusTooManyRequests},
	codes.FailedPrecondition: {"failed_precondition", http.StatusBadRequest},
	codes.Aborted:            {"aborted", http.StatusConflict},
	codes.OutOfRange:         {"out_of_range", http.StatusBadRequest},
	codes.Unimplemented:      {"unimplemented", http.StatusNotImplemented},
	codes.Internal:           {"internal", http.StatusInternalServerError},
	codes.Unavailable:        {"unavailable", http.StatusServiceUnavailable},
	codes.DataLoss:           {"data_loss", http.StatusInternalServerError},
	codes.Unauthenticated:    {"unauthenticated", http.StatusUnauthorized},
}

// writeError answers with err's gRPC status in Connect's error form. A
// client that gave up (context canceled) gets 499.
func writeError(w http.ResponseWriter, err error) {
	st, ok := status.FromError(err)
	if !ok {
		switch {
		case errors.Is(err, context.Canceled):
			st = status.New(codes.Canceled, "the client canceled the request")
		case errors.Is(err, context.DeadlineExceeded):
			st = status.New(codes.DeadlineExceeded, "the request timed out")
		default:
			st = status.New(codes.Internal, "internal error")
		}
	}
	c, ok := connectCodes[st.Code()]
	if !ok {
		c = connectCodes[codes.Unknown]
	}
	writeConnectError(w, c.status, st)
}

func writeConnectError(w http.ResponseWriter, httpStatus int, st *status.Status) {
	c, ok := connectCodes[st.Code()]
	if !ok {
		c = connectCodes[codes.Unknown]
	}
	if st.Code() == codes.ResourceExhausted && strings.Contains(st.Message(), "rate limit") {
		w.Header().Set("Retry-After", "1")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpStatus)
	b, _ := json.Marshal(map[string]string{"code": c.name, "message": st.Message()})
	_, _ = w.Write(b)
}

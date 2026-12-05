package otlp

import (
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	collmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	"github.com/ObserveFlow/observeflow-server/internal/auth"
)

// Paths of OTLP over HTTP.
const (
	TracesPath  = "/v1/traces"
	MetricsPath = "/v1/metrics"
)

// HTTPHandler serves OTLP over HTTP. maxBody bounds a request body after
// decompression.
func (r *Receiver) HTTPHandler(keys *auth.KeyCache, maxBody int64) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+TracesPath, func(w http.ResponseWriter, req *http.Request) {
		in := &colltrace.ExportTraceServiceRequest{}
		r.serveHTTP(w, req, keys, maxBody, in, fixTraceIDs, func(ctx context.Context) (proto.Message, error) {
			return r.Export(ctx, in)
		})
	})
	mux.HandleFunc("POST "+MetricsPath, func(w http.ResponseWriter, req *http.Request) {
		in := &collmetrics.ExportMetricsServiceRequest{}
		r.serveHTTP(w, req, keys, maxBody, in, nil, func(ctx context.Context) (proto.Message, error) {
			return r.ExportMetrics(ctx, in)
		})
	})
	return mux
}

func (r *Receiver) serveHTTP(w http.ResponseWriter, req *http.Request, keys *auth.KeyCache, maxBody int64,
	in proto.Message, fixJSON func(proto.Message), export func(context.Context) (proto.Message, error)) {
	ct, _, _ := mime.ParseMediaType(req.Header.Get("Content-Type"))
	jsonBody := ct == "application/json"
	if !jsonBody && ct != "application/x-protobuf" {
		writeStatus(w, false, http.StatusUnsupportedMediaType, status.New(codes.InvalidArgument, "send application/x-protobuf or application/json"))
		return
	}
	key, err := auth.Check(req.Context(), keys, req.Header.Get("Authorization"), req.Header.Get("Origin"))
	if err != nil {
		writeError(w, jsonBody, err)
		return
	}
	body := io.Reader(req.Body)
	switch strings.ToLower(req.Header.Get("Content-Encoding")) {
	case "", "identity":
	case "gzip":
		gz, err := gzip.NewReader(req.Body)
		if err != nil {
			writeStatus(w, jsonBody, http.StatusBadRequest, status.New(codes.InvalidArgument, "the body is not valid gzip"))
			return
		}
		defer gz.Close()
		body = gz
	default:
		writeStatus(w, jsonBody, http.StatusUnsupportedMediaType, status.New(codes.InvalidArgument, "Content-Encoding must be gzip or none"))
		return
	}
	data, err := io.ReadAll(io.LimitReader(body, maxBody+1))
	var mbe *http.MaxBytesError
	switch {
	case errors.As(err, &mbe) || int64(len(data)) > maxBody:
		writeStatus(w, jsonBody, http.StatusRequestEntityTooLarge, status.New(codes.InvalidArgument, "the request body is too large"))
		return
	case err != nil:
		writeStatus(w, jsonBody, http.StatusBadRequest, status.New(codes.InvalidArgument, "could not read the request body"))
		return
	}
	if jsonBody {
		err = protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(data, in)
		if err == nil && fixJSON != nil {
			fixJSON(in)
		}
	} else {
		err = proto.Unmarshal(data, in)
	}
	if err != nil {
		writeStatus(w, jsonBody, http.StatusBadRequest, status.New(codes.InvalidArgument, "the body is not a valid OTLP export request"))
		return
	}
	resp, err := export(auth.NewContext(req.Context(), key))
	if err != nil {
		writeError(w, jsonBody, err)
		return
	}
	writeMessage(w, jsonBody, http.StatusOK, resp)
}

// httpStatus maps gRPC codes to the HTTP statuses the OTLP spec asks for;
// 429 and 503 tell exporters to retry.
var httpStatus = map[codes.Code]int{
	codes.InvalidArgument:   http.StatusBadRequest,
	codes.Unauthenticated:   http.StatusUnauthorized,
	codes.PermissionDenied:  http.StatusForbidden,
	codes.ResourceExhausted: http.StatusTooManyRequests,
	codes.Unavailable:       http.StatusServiceUnavailable,
	codes.Canceled:          499,
	codes.DeadlineExceeded:  http.StatusServiceUnavailable,
}

func writeError(w http.ResponseWriter, jsonBody bool, err error) {
	st := status.Convert(err)
	code, ok := httpStatus[st.Code()]
	if !ok {
		code = http.StatusInternalServerError
	}
	writeStatus(w, jsonBody, code, st)
}

func writeStatus(w http.ResponseWriter, jsonBody bool, code int, st *status.Status) {
	writeMessage(w, jsonBody, code, st.Proto())
}

func writeMessage(w http.ResponseWriter, jsonBody bool, code int, m proto.Message) {
	var b []byte
	if jsonBody {
		w.Header().Set("Content-Type", "application/json")
		b, _ = protojson.Marshal(m)
	} else {
		w.Header().Set("Content-Type", "application/x-protobuf")
		b, _ = proto.Marshal(m)
	}
	w.WriteHeader(code)
	_, _ = w.Write(b)
}

// fixTraceIDs repairs IDs decoded from OTLP JSON. The spec writes trace and
// span IDs as hex, but protojson reads bytes fields as base64; hex digits are
// valid base64, so the hex text can be recovered from the decoded bytes.
func fixTraceIDs(m proto.Message) {
	req := m.(*colltrace.ExportTraceServiceRequest)
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				sp.TraceId = hexID(sp.TraceId, 16)
				sp.SpanId = hexID(sp.SpanId, 8)
				if len(sp.ParentSpanId) > 0 {
					sp.ParentSpanId = hexID(sp.ParentSpanId, 8)
				}
			}
		}
	}
}

func hexID(decoded []byte, n int) []byte {
	if len(decoded) == n {
		return decoded // sent as base64 after all
	}
	raw, err := hex.DecodeString(base64.StdEncoding.EncodeToString(decoded))
	if err != nil || len(raw) != n {
		return decoded // left invalid; conversion rejects the span
	}
	return raw
}

// Package grpcapi wires the ObserveFlow gRPC ingestion server.
package grpcapi

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	observeflowv1 "github.com/ObserveFlow/observeflow-proto/observeflow/v1"
	"github.com/ObserveFlow/observeflow-server/internal/auth"
)

// Options configure the gRPC server.
type Options struct {
	Keys                *auth.KeyCache
	Logger              *slog.Logger
	MaxRecvMsgSize      int
	MaxInFlightRequests int
}

// NewServer builds a grpc.Server with the standard interceptor chain.
func NewServer(o Options) *grpc.Server {
	return grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			recoverPanics(o.Logger),
			logCalls(o.Logger),
			limitInFlight(o.MaxInFlightRequests),
			auth.UnaryInterceptor(o.Keys),
		),
		grpc.MaxRecvMsgSize(o.MaxRecvMsgSize),
	)
}

// Register installs the ObserveFlow service on s.
func Register(s *grpc.Server, svc observeflowv1.ObserveFlowServiceServer) {
	observeflowv1.RegisterObserveFlowServiceServer(s, svc)
}

// RouteHTTP sends gRPC requests to gs and everything else to next.
func RouteHTTP(gs *grpc.Server, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			gs.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func recoverPanics(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("panic while handling a call",
					"procedure", info.FullMethod, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		return handler(ctx, req)
	}
}

func logCalls(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		attrs := []any{"procedure", info.FullMethod, "duration", time.Since(start).String()}
		if p, ok := grpcPeer(ctx); ok {
			attrs = append(attrs, "peer", p)
		}
		if err != nil {
			logger.Warn("call failed", append(attrs, "code", status.Code(err).String(), "error", err)...)
		} else {
			logger.Debug("call", attrs...)
		}
		return resp, err
	}
}

func limitInFlight(n int) grpc.UnaryServerInterceptor {
	slots := make(chan struct{}, n)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			return handler(ctx, req)
		default:
			return nil, status.Error(codes.Unavailable, "server is busy")
		}
	}
}

func grpcPeer(ctx context.Context) (string, bool) {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String(), true
	}
	return "", false
}
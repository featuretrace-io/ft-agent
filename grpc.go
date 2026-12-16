package agent

import (
	"context"
	"fmt"
	"net"
	"strings"

	"google.golang.org/grpc"
	_ "google.golang.org/grpc/encoding/gzip" // SDKs compress by default

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
)

// The OTLP/gRPC source, on port 4317 by convention. With it and the HTTP
// source both on, an app points its SDK at this agent whichever of the two
// protocols the SDK exports over.

type grpcTraces struct {
	coltracepb.UnimplementedTraceServiceServer
	engine *Engine
}

func (s grpcTraces) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	s.engine.IngestTraces(req, s.engine.now())
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

type grpcLogs struct {
	collogspb.UnimplementedLogsServiceServer
	engine *Engine
}

func (s grpcLogs) Export(_ context.Context, req *collogspb.ExportLogsServiceRequest) (*collogspb.ExportLogsServiceResponse, error) {
	s.engine.IngestLogs(req, s.engine.now())
	return &collogspb.ExportLogsServiceResponse{}, nil
}

type grpcMetrics struct {
	colmetricspb.UnimplementedMetricsServiceServer
	engine *Engine
}

func (s grpcMetrics) Export(_ context.Context, req *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	s.engine.IngestMetrics(req, s.engine.now())
	return &colmetricspb.ExportMetricsServiceResponse{}, nil
}

// grpcOff reports whether grpc_listen turns the gRPC source off.
func grpcOff(addr string) bool {
	switch strings.ToLower(strings.TrimSpace(addr)) {
	case "off", "none", "false", "disabled":
		return true
	}
	return false
}

// listenGRPC binds the gRPC source. It returns nil, nil when it is off.
func (p *Engine) listenGRPC() (*grpc.Server, net.Listener, error) {
	if grpcOff(p.cfg.GRPCListen) {
		return nil, nil, nil
	}
	lis, err := net.Listen("tcp", p.cfg.GRPCListen)
	if err != nil {
		return nil, nil, fmt.Errorf("otlp grpc source: %w (set grpc_listen to another address, or to off)", err)
	}
	server := grpc.NewServer(grpc.MaxRecvMsgSize(maxBody))
	coltracepb.RegisterTraceServiceServer(server, grpcTraces{engine: p})
	collogspb.RegisterLogsServiceServer(server, grpcLogs{engine: p})
	colmetricspb.RegisterMetricsServiceServer(server, grpcMetrics{engine: p})
	return server, lis, nil
}

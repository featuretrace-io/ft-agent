package output

import (
	"context"
	"crypto/tls"
	"log"
	"net"
	"strings"
	"time"

	pb "featuretrace.io/agent/internals/ingestpb"
	"featuretrace.io/agent/internals/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// GrpcExporter sends kept spans and log records to the FeatureTrace ingest
// API, contract v2.
type GrpcExporter struct {
	IngestClient pb.IngestServiceClient
	ClientConn   *grpc.ClientConn
}

// GrpcOptions are the exporter's credentials and transport.
type GrpcOptions struct {
	// APIKey is sent with every call as "authorization: Bearer <key>".
	APIKey string
	// Insecure turns TLS off, also for port 443 (a local stack).
	Insecure bool
}

// NewGrpcExporter creates an exporter targeting the ingest API at addr
// (host:port, e.g. "acme.ingest.featuretrace.io:443"). TLS is used for port
// 443, or when no port is given, unless opts.Insecure. The connection is
// made on first use.
func NewGrpcExporter(addr string, opts GrpcOptions) (*GrpcExporter, error) {
	return newGrpcExporter(addr, opts)
}

// newGrpcExporter takes extra dial options for tests (an in-memory dialer).
func newGrpcExporter(addr string, opts GrpcOptions, extra ...grpc.DialOption) (*GrpcExporter, error) {
	secure := UsesTLS(addr, opts.Insecure)
	creds := insecure.NewCredentials()
	if secure {
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	dial := []grpc.DialOption{grpc.WithTransportCredentials(creds)}
	if opts.APIKey != "" {
		dial = append(dial, grpc.WithPerRPCCredentials(bearer(opts.APIKey)))
		if !secure && !loopback(addr) {
			log.Printf("[exporter] warning: the API key goes to %s without TLS; use port 443 unless this is a local stack", addr)
		}
	}
	conn, err := grpc.NewClient(addr, append(dial, extra...)...)
	if err != nil {
		return nil, err
	}
	return &GrpcExporter{ClientConn: conn, IngestClient: pb.NewIngestServiceClient(conn)}, nil
}

// UsesTLS reports whether the exporter uses TLS for addr: for port 443, or
// no port (gRPC's default is 443), unless insecure.
func UsesTLS(addr string, insecure bool) bool {
	if insecure {
		return false
	}
	_, port, err := net.SplitHostPort(addr)
	return err != nil || port == "443"
}

func loopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// bearer sends the API key with every call. It does not demand TLS itself:
// UsesTLS decides, so that a local stack can run without certificates.
type bearer string

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

func (bearer) RequireTransportSecurity() bool { return false }

// FeatureTrace's own stamps. The contract has fields for them, so they leave
// the attribute map on the way out.
const (
	attrReason   = "featuretrace.reason"
	attrRule     = "featuretrace.rule"
	attrFeatures = "featuretrace.features"
	attrSession  = "session.id"
)

// LogsToProto converts kept log records to contract v2.
func LogsToProto(batch []model.Record) []*pb.LogRecord {
	out := make([]*pb.LogRecord, 0, len(batch))
	for _, r := range batch {
		r.Canonicalize()
		message := r.Message
		if message == "" {
			message = r.EventName
		}
		if message == "" {
			message = r.Level
		}
		meta := r.ExportMetadata()
		rec := &pb.LogRecord{
			TimestampNs:    r.Timestamp.UnixNano(),
			Message:        message,
			Level:          r.Level,
			SeverityNumber: r.SeverityNumber,
			Service:        r.Service,
			Feature:        r.Feature,
			Features:       splitList(pop(meta, attrFeatures)),
			TraceId:        r.TraceID,
			SpanId:         r.SpanID,
			SessionId:      first(meta[attrSession], meta["resource."+attrSession]),
			KeepReason:     pop(meta, attrReason),
			KeepRule:       pop(meta, attrRule),
			Source:         r.Source,
			Container:      r.Container,
			Metadata:       meta,
		}
		if !r.ObservedTimestamp.IsZero() {
			rec.ObservedTimestampNs = r.ObservedTimestamp.UnixNano()
		}
		out = append(out, rec)
	}
	return out
}

// SpansToProto converts kept spans to contract v2.
func SpansToProto(spans []model.Span) []*pb.Span {
	out := make([]*pb.Span, 0, len(spans))
	for _, s := range spans {
		span := &pb.Span{
			TraceId:       s.TraceID,
			SpanId:        s.SpanID,
			ParentSpanId:  s.ParentSpanID,
			TraceState:    s.TraceState,
			Name:          s.Name,
			Kind:          pb.Span_SpanKind(s.Kind),
			StartTimeNs:   unixNano(s.Start),
			EndTimeNs:     unixNano(s.End),
			StatusCode:    pb.Span_StatusCode(s.StatusCode),
			StatusMessage: s.StatusMessage,
			Service:       s.Service,
			Feature:       s.Feature,
			Features:      s.Features,
			SessionId:     s.SessionID,
			KeepReason:    s.KeepReason,
			KeepRule:      s.KeepRule,
			ScopeName:     s.ScopeName,
			ScopeVersion:  s.ScopeVersion,
			Attributes:    s.Attributes,
		}
		for _, ev := range s.Events {
			span.Events = append(span.Events, &pb.Span_Event{
				TimeNs:     unixNano(ev.Time),
				Name:       ev.Name,
				Attributes: ev.Attributes,
			})
		}
		for _, link := range s.Links {
			span.Links = append(span.Links, &pb.Span_Link{
				TraceId:    link.TraceID,
				SpanId:     link.SpanID,
				TraceState: link.TraceState,
				Attributes: link.Attributes,
			})
		}
		out = append(out, span)
	}
	return out
}

// Send makes one attempt with spans and logs in one request, so a trace's
// records are stored together. The caller owns retries: FeatureTrace Agent
// queues a failed batch and tries again with backoff. Permanent reports
// whether an error is one a retry cannot fix.
func (g *GrpcExporter) Send(ctx context.Context, logs []model.Record, spans []model.Span) error {
	resp, err := g.IngestClient.Send(ctx, &pb.SendRequest{
		Logs:  LogsToProto(logs),
		Spans: SpansToProto(spans),
	})
	if err != nil {
		return err
	}
	if rejected := resp.GetRejectedLogs() + resp.GetRejectedSpans(); rejected > 0 {
		log.Printf("[exporter] the backend rejected %d logs and %d spans as invalid",
			resp.GetRejectedLogs(), resp.GetRejectedSpans())
	}
	log.Printf("[exporter] sent %d logs and %d spans", len(logs), len(spans))
	return nil
}

// Permanent reports whether the ingest API rejected the batch itself, as
// opposed to being unreachable or busy. Unimplemented means a backend from
// before contract v2.
func Permanent(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.Unauthenticated, codes.PermissionDenied, codes.Unimplemented:
		return true
	}
	return false
}

func unixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func pop(m map[string]string, key string) string {
	v := m[key]
	delete(m, key)
	return v
}

func first(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// splitList reads the comma-separated feature list the agent stamps.
func splitList(raw string) []string {
	if raw == "" {
		return nil
	}
	var out []string
	for _, name := range strings.Split(raw, ",") {
		if name = strings.TrimSpace(name); name != "" {
			out = append(out, name)
		}
	}
	return out
}

// SendMetrics sends one interval of pre-sampling metrics (contract v2).
// Like Send, it makes one attempt; the caller queues and retries.
func (g *GrpcExporter) SendMetrics(ctx context.Context, points []*pb.MetricPoint) error {
	resp, err := g.IngestClient.SendMetrics(ctx, &pb.SendMetricsRequest{Points: points})
	if err != nil {
		return err
	}
	if resp.GetRejected() > 0 {
		log.Printf("[exporter] the backend rejected %d metric points as invalid", resp.GetRejected())
	}
	return nil
}

// GetPolicy asks for the tenant's sampling policy (contract v2).
func (g *GrpcExporter) GetPolicy(ctx context.Context, req *pb.GetPolicyRequest) (*pb.GetPolicyResponse, error) {
	return g.IngestClient.GetPolicy(ctx, req)
}

// SendAppMetrics sends one interval of the applications' own metrics.
// Like Send, it makes one attempt; the caller queues and retries.
func (g *GrpcExporter) SendAppMetrics(ctx context.Context, metrics []*pb.AppMetric) error {
	resp, err := g.IngestClient.SendAppMetrics(ctx, &pb.SendAppMetricsRequest{Metrics: metrics})
	if err != nil {
		return err
	}
	if rejected := resp.GetRejected(); rejected > 0 {
		log.Printf("[exporter] the backend rejected %d application metric points: invalid, or over the plan's number of series", rejected)
	}
	return nil
}

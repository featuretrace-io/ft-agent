package output

import (
	"context"
	"log"

	pb "featuretrace.io/agent/internals/ingestpb"
	"featuretrace.io/agent/internals/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// GrpcExporter sends kept log records to the FeatureTrace ingest API.
type GrpcExporter struct {
	IngestClient pb.IngestServiceClient
	ClientConn   *grpc.ClientConn
}

// NewGrpcExporter creates an exporter targeting the ingest API at addr
// (host:port, e.g. "localhost:50051"). The connection is made on first use.
func NewGrpcExporter(addr string) (*GrpcExporter, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &GrpcExporter{ClientConn: conn, IngestClient: pb.NewIngestServiceClient(conn)}, nil
}

func recordsToProto(batch []model.Record) []*pb.LogRecord {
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
		out = append(out, &pb.LogRecord{
			TimestampNs: r.Timestamp.UnixNano(),
			Message:     message,
			Level:       r.Level,
			Service:     r.Service,
			Feature:     r.Feature,
			TraceId:     r.TraceID,
			SpanId:      r.SpanID,
			Source:      r.Source,
			Container:   r.Container,
			Metadata:    r.ExportMetadata(),
		})
	}
	return out
}

// Send makes one attempt. The caller owns retries: FeatureTrace Agent queues a
// failed batch and tries again with backoff. Permanent reports whether an
// error is one a retry cannot fix.
func (g *GrpcExporter) Send(ctx context.Context, batch []model.Record) error {
	_, err := g.IngestClient.SendLogs(ctx, &pb.SendLogsRequest{Records: recordsToProto(batch)})
	if err == nil {
		log.Printf("[exporter] sent batch of %d records", len(batch))
	}
	return err
}

// Permanent reports whether the ingest API rejected the batch itself, as
// opposed to being unreachable or busy.
func Permanent(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.Unauthenticated, codes.PermissionDenied, codes.Unimplemented:
		return true
	}
	return false
}

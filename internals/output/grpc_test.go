package output

import (
	"context"
	"net"
	"testing"

	pb "featuretrace.io/agent/internals/ingestpb"
	"featuretrace.io/agent/internals/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
)

func TestUsesTLS(t *testing.T) {
	cases := []struct {
		addr     string
		insecure bool
		want     bool
	}{
		{"acme.ingest.featuretrace.io:443", false, true},
		{"acme.ingest.featuretrace.io", false, true}, // gRPC's default port is 443
		{"acme.ingest.featuretrace.io:443", true, false},
		{"acme.ingest.localhost:8080", false, false},
		{"ingest-api:50051", false, false},
	}
	for _, c := range cases {
		if got := UsesTLS(c.addr, c.insecure); got != c.want {
			t.Errorf("UsesTLS(%q, %v) = %v", c.addr, c.insecure, got)
		}
	}
}

type ingest struct {
	pb.UnimplementedIngestServiceServer
	auth chan []string
}

func (i *ingest) Send(ctx context.Context, _ *pb.SendRequest) (*pb.SendResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	i.auth <- md.Get("authorization")
	return &pb.SendResponse{}, nil
}

func TestTheKeyGoesWithEveryCall(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	got := &ingest{auth: make(chan []string, 2)}
	pb.RegisterIngestServiceServer(srv, got)
	go srv.Serve(lis)
	defer srv.Stop()

	const key = "ftk_7k2m9q4x8p1a_0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg"
	exp, err := newGrpcExporter("passthrough:///acme.ingest.localhost:8080", GrpcOptions{APIKey: key, Insecure: true},
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer exp.ClientConn.Close()

	for range 2 {
		if err := exp.Send(context.Background(), []model.Record{{Message: "m"}}, nil); err != nil {
			t.Fatal(err)
		}
		if auth := <-got.auth; len(auth) != 1 || auth[0] != "Bearer "+key {
			t.Fatalf("authorization %q", auth)
		}
	}
}

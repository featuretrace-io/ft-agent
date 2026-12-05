package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

func TestGRPCSourceTakesTracesAndLogs(t *testing.T) {
	e := mustEngine(Config{
		GRPCListen:   "127.0.0.1:0",
		DecisionWait: time.Second,
		Policy:       Policy{Rules: []Rule{{Name: "errors", Type: RuleError}}},
	})
	server, lis, err := e.listenGRPC()
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(lis)
	defer server.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// An SDK compresses with gzip unless told not to.
	_, err = coltracepb.NewTraceServiceClient(conn).Export(ctx,
		traceReq(span("dddddddddddddddddddddddddddddddd", tracev1.Status_STATUS_CODE_ERROR, 0)),
		grpc.UseCompressor(gzip.Name))
	if err != nil {
		t.Fatalf("trace export: %v", err)
	}
	_, err = collogspb.NewLogsServiceClient(conn).Export(ctx, &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{{
			TraceId:      []byte{0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd, 0xdd},
			SeverityText: "INFO",
			Body:         &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "charging card"}},
		}}}}}},
	})
	if err != nil {
		t.Fatalf("log export: %v", err)
	}

	e.Tick(time.Now().Add(2 * time.Second))
	s := e.Snapshot()
	if s.TracesReceived != 1 || s.TracesKept != 1 || s.SpansKept != 1 || s.LogsKept != 1 {
		t.Fatalf("the span and the log should be one kept trace: %+v", s)
	}
}

func TestGRPCSourceCanBeTurnedOff(t *testing.T) {
	e := mustEngine(Config{GRPCListen: "off"})
	server, lis, err := e.listenGRPC()
	if err != nil || server != nil || lis != nil {
		t.Fatalf("server %v listener %v err %v", server, lis, err)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	e := mustEngine(Config{
		DecisionWait: time.Second,
		Policy:       Policy{Rules: []Rule{{Name: "errors", Type: RuleError}}},
	})
	start := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	e.IngestTraces(traceReq(span("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", tracev1.Status_STATUS_CODE_ERROR, 0)), start)
	e.IngestTraces(traceReq(span("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", tracev1.Status_STATUS_CODE_OK, 0)), start)
	e.Tick(start.Add(2 * time.Second))

	rec := httptest.NewRecorder()
	e.handleMetrics(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()

	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("content type %q", ct)
	}
	for _, want := range []string{
		"# TYPE featuretrace_agent_traces_total counter\n",
		`featuretrace_agent_traces_total{decision="kept"} 1` + "\n",
		`featuretrace_agent_traces_total{decision="dropped"} 1` + "\n",
		`featuretrace_agent_decisions_total{decision="kept",reason="error"} 1` + "\n",
		`featuretrace_agent_decisions_total{decision="dropped",reason="drop"} 1` + "\n",
		"featuretrace_agent_traces_buffered 0\n",
		"featuretrace_agent_dry_run 0\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
	if !strings.Contains(body, `featuretrace_agent_bytes_total{decision="kept"} `) || strings.Contains(body, `featuretrace_agent_bytes_total{decision="kept"} 0`+"\n") {
		t.Errorf("kept bytes should be counted:\n%s", body)
	}
}

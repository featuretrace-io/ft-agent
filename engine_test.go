package counternoise

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

func TestEngineKeepsErrorsAndDropsFastSuccess(t *testing.T) {
	var got []*coltracepb.ExportTraceServiceRequest
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		req := &coltracepb.ExportTraceServiceRequest{}
		if err := proto.Unmarshal(body, req); err != nil {
			t.Errorf("unmarshal upstream: %v", err)
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		got = append(got, req)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	p := mustEngine(Config{
		Upstream:     upstream.URL,
		DecisionWait: time.Second,
		MaxTraces:    100,
		Policy:       Policy{Rules: []Rule{{Name: "errors", Type: RuleError}}},
	})
	start := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)

	p.IngestTraces(traceReq(span("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", tracev1.Status_STATUS_CODE_ERROR, 0)), start)
	p.IngestTraces(traceReq(span("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", tracev1.Status_STATUS_CODE_OK, 0)), start)
	p.Tick(start.Add(2 * time.Second))
	if !p.waitExports(5 * time.Second) {
		t.Fatal("export queue did not empty")
	}

	stats := p.Snapshot()
	if stats.TracesKept != 1 || stats.TracesDropped != 1 {
		t.Fatalf("stats %+v", stats)
	}
	if stats.KeptByReason[ReasonError] != 1 {
		t.Fatalf("reasons %+v", stats.KeptByReason)
	}
	if stats.BytesKept == 0 || stats.BytesKept != stats.BytesDropped || stats.BytesSavedRatio != 0.5 {
		t.Fatalf("two spans of one size, one kept: %+v", stats)
	}
	if len(got) != 1 || len(got[0].ResourceSpans) != 1 || len(got[0].ResourceSpans[0].ScopeSpans[0].Spans) != 1 {
		t.Fatalf("upstream requests %d", len(got))
	}
	kept := got[0].ResourceSpans[0].ScopeSpans[0].Spans[0]
	if traceIDOfSpan(kept) != "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" {
		t.Fatalf("exported trace %s", traceIDOfSpan(kept))
	}
	if attr(kept, "counternoise.reason") != ReasonError {
		t.Fatalf("stamp %s", attr(kept, "counternoise.reason"))
	}
}

func TestEngineKeepsSlowTrace(t *testing.T) {
	p := mustEngine(Config{
		DecisionWait: time.Second,
		Policy: Policy{Rules: []Rule{
			{Name: "slow", Type: RuleLatency, Threshold: 500 * time.Millisecond},
		}},
	})
	start := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)
	p.IngestTraces(traceReq(span("cccccccccccccccccccccccccccccccc", tracev1.Status_STATUS_CODE_OK, 800*time.Millisecond)), start)
	p.Tick(start.Add(2 * time.Second))
	stats := p.Snapshot()
	if stats.TracesKept != 1 || stats.KeptByReason[ReasonLatency] != 1 {
		t.Fatalf("stats %+v reasons %+v", stats, stats.KeptByReason)
	}
}

func traceReq(span *tracev1.Span) *coltracepb.ExportTraceServiceRequest {
	return &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{strAttr("service.name", "checkout")}},
			ScopeSpans: []*tracev1.ScopeSpans{{
				Spans: []*tracev1.Span{span},
			}},
		}},
	}
}

func span(traceHex string, code tracev1.Status_StatusCode, dur time.Duration) *tracev1.Span {
	raw := make([]byte, len(traceHex)/2)
	for i := 0; i < len(raw); i++ {
		raw[i] = fromHex(traceHex[i*2])<<4 | fromHex(traceHex[i*2+1])
	}
	return &tracev1.Span{
		TraceId:           raw,
		SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, 8},
		Name:              "GET /pay",
		StartTimeUnixNano: uint64(time.Second),
		EndTimeUnixNano:   uint64(time.Second + dur),
		Status:            &tracev1.Status{Code: code},
	}
}

func fromHex(c byte) byte {
	switch {
	case c >= '0' && c <= '9':
		return c - '0'
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10
	default:
		return 0
	}
}

func attr(span *tracev1.Span, key string) string {
	for _, kv := range span.Attributes {
		if kv.Key == key {
			s, _ := anyToString(kv.Value)
			return s
		}
	}
	return ""
}

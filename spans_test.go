package agent

import (
	"testing"
	"time"

	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"

	"featuretrace.io/agent/internals/model"
	"featuretrace.io/agent/internals/output"
)

// A kept trace reaches FeatureTrace as spans and logs in one call, with the
// decision and the feature list as fields, not attributes.
func TestKeptSpansGoToFeatureTraceWithTheirLogs(t *testing.T) {
	e, out := newTestEngine(Config{})
	id := "33333333333333333333333333333333"

	root := span(id, tracev1.Status_STATUS_CODE_ERROR, 300*time.Millisecond)
	root.Kind = tracev1.Span_SPAN_KIND_SERVER
	root.Status.Message = "payment failed"
	root.Attributes = append(root.Attributes,
		strAttr("featuretrace.feature", "checkout"),
		strAttr("http.route", "/pay"),
		strAttr("session.id", "sess-7"),
	)
	root.Events = []*tracev1.Span_Event{{TimeUnixNano: uint64(time.Second + time.Millisecond), Name: "exception", Attributes: []*commonv1.KeyValue{strAttr("exception.message", "card declined")}}}

	child := span(id, tracev1.Status_STATUS_CODE_UNSET, 50*time.Millisecond)
	child.SpanId = []byte{9, 9, 9, 9, 9, 9, 9, 9}
	child.ParentSpanId = root.SpanId
	child.Attributes = append(child.Attributes, strAttr("featuretrace.feature", "recommendations"))

	e.IngestTraces(traceReq(root), t0)
	e.IngestTraces(traceReq(child), t0)
	e.IngestRecords([]model.Record{line(id, "charging card", t0)}, t0)
	e.Tick(t0.Add(time.Minute))

	spans := out.sentSpans()
	if len(spans) != 2 || len(out.records()) != 1 {
		t.Fatalf("sent %d spans and %d logs, want 2 and 1", len(spans), len(out.records()))
	}
	if out.callCount() != 1 {
		t.Fatalf("the trace was split over %d calls", out.callCount())
	}
	got := spans[0]
	if got.TraceID != id || got.SpanID != "0102030405060708" || got.ParentSpanID != "" ||
		got.Kind != int32(tracev1.Span_SPAN_KIND_SERVER) || got.StatusCode != int32(tracev1.Status_STATUS_CODE_ERROR) ||
		got.StatusMessage != "payment failed" || got.Service != "checkout" || got.SessionID != "sess-7" {
		t.Fatalf("root %+v", got)
	}
	if got.Feature != "checkout" || got.KeepReason != ReasonError || got.KeepRule != "errors" {
		t.Fatalf("root stamps %+v", got)
	}
	if len(got.Features) != 3 || got.Features[0] != "checkout" {
		t.Fatalf("features %v", got.Features)
	}
	for _, key := range []string{"featuretrace.reason", "featuretrace.rule", "featuretrace.features"} {
		if _, ok := got.Attributes[key]; ok {
			t.Fatalf("%s left in attributes", key)
		}
	}
	if got.Attributes["http.route"] != "/pay" || got.Attributes["resource.service.name"] != "checkout" {
		t.Fatalf("attributes %v", got.Attributes)
	}
	if got.End.Sub(got.Start) != 300*time.Millisecond || len(got.Events) != 1 || got.Events[0].Attributes["exception.message"] != "card declined" {
		t.Fatalf("timing or events %+v", got)
	}
	if spans[1].ParentSpanID != "0102030405060708" || spans[1].Feature != "recommendations" {
		t.Fatalf("child %+v", spans[1])
	}
}

func TestDroppedSpansAreNotSent(t *testing.T) {
	e, out := newTestEngine(Config{})
	e.IngestTraces(traceReq(span("44444444444444444444444444444444", tracev1.Status_STATUS_CODE_OK, time.Millisecond)), t0)
	e.Tick(t0.Add(time.Minute))
	if n := len(out.sentSpans()); n != 0 || out.callCount() != 0 {
		t.Fatalf("a dropped trace sent %d spans in %d calls", n, out.callCount())
	}
}

func TestLogsToProtoMovesStampsToFields(t *testing.T) {
	rec := line("55555555555555555555555555555555", "declined", t0)
	rec.Attributes["featuretrace.reason"] = "error"
	rec.Attributes["featuretrace.rule"] = "errors"
	rec.Attributes["featuretrace.features"] = "checkout,recommendations"
	rec.Resource["session.id"] = "sess-1"

	got := output.LogsToProto([]model.Record{rec})[0]
	if got.KeepReason != "error" || got.KeepRule != "errors" || got.SessionId != "sess-1" {
		t.Fatalf("fields %+v", got)
	}
	if len(got.Features) != 2 || got.Features[1] != "recommendations" {
		t.Fatalf("features %v", got.Features)
	}
	for _, key := range []string{"featuretrace.reason", "featuretrace.rule", "featuretrace.features"} {
		if _, ok := got.Metadata[key]; ok {
			t.Fatalf("%s left in metadata", key)
		}
	}
	if got.Metadata["featuretrace.feature"] != "create-user" {
		t.Fatalf("metadata %v", got.Metadata)
	}
}

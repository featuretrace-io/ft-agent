package parser

import (
	"testing"
	"time"

	"featuretrace.io/agent/internals/input"
	"featuretrace.io/agent/internals/model"
)

func TestParseFeatureTraceJSON(t *testing.T) {
	raw := input.RawLog{
		ContainerName: "user-api",
		ContainerID:   "abc",
		Data:          []byte(`{"message":"user created","level":"info","service":"user-api","feature":"signup","trace_id":"5b8aa5a2d2c872e8321cf37308d69df2","span_id":"051581bf3cb55c13"}`),
	}
	rec := Parse(raw)

	if rec.Body != "user created" || rec.Message != "user created" {
		t.Fatalf("body = %q message = %q", rec.Body, rec.Message)
	}
	if rec.Level != "info" || rec.SeverityNumber != 9 {
		t.Fatalf("level = %s number = %d", rec.Level, rec.SeverityNumber)
	}
	if rec.TraceID != "5b8aa5a2d2c872e8321cf37308d69df2" || rec.SpanID != "051581bf3cb55c13" {
		t.Fatalf("trace = %s span = %s", rec.TraceID, rec.SpanID)
	}
	if rec.Feature != "signup" || rec.Attributes["featuretrace.feature"] != "signup" {
		t.Fatalf("feature = %s attrs = %+v", rec.Feature, rec.Attributes)
	}
	if rec.Service != "user-api" || rec.Resource["service.name"] != "user-api" {
		t.Fatalf("service = %s resource = %+v", rec.Service, rec.Resource)
	}
	if rec.Attributes["container.id"] != "abc" {
		t.Fatalf("container.id = %s", rec.Attributes["container.id"])
	}
}

func TestParseOtelFlatJSON(t *testing.T) {
	raw := input.RawLog{Data: []byte(`{
		"timestamp": "2026-10-18T12:00:00.000Z",
		"observed_timestamp": "2026-10-18T12:00:00.100Z",
		"severity_text": "ERROR",
		"severity_number": 17,
		"body": "payment failed",
		"trace_id": "5B8AA5A2D2C872E8321CF37308D69DF2",
		"span_id": "051581BF3CB55C13",
		"trace_flags": "01",
		"event_name": "featuretrace.trace.finished",
		"attributes": {
			"featuretrace.trace.outcome": "failure",
			"http.response.status_code": "500"
		},
		"resource": {"service.name": "billing"},
		"instrumentation_scope": {"name": "billing.checkout", "version": "1.4.0"}
	}`)}

	rec := Parse(raw)
	if rec.Body != "payment failed" || rec.Level != "error" || rec.SeverityNumber != 17 {
		t.Fatalf("body=%q level=%s number=%d", rec.Body, rec.Level, rec.SeverityNumber)
	}
	if rec.TraceID != "5b8aa5a2d2c872e8321cf37308d69df2" {
		t.Fatalf("trace id %s", rec.TraceID)
	}
	if rec.TraceFlags != 1 {
		t.Fatalf("trace flags %d", rec.TraceFlags)
	}
	if rec.EventName != model.EventTraceFinished {
		t.Fatalf("event %s", rec.EventName)
	}
	if rec.Attributes[model.AttrTraceOutcome] != model.OutcomeFailure {
		t.Fatalf("outcome %s", rec.Attributes[model.AttrTraceOutcome])
	}
	if rec.Attributes["http.response.status_code"] != "500" {
		t.Fatalf("status %s", rec.Attributes["http.response.status_code"])
	}
	if rec.Service != "billing" || rec.ScopeName != "billing.checkout" || rec.ScopeVersion != "1.4.0" {
		t.Fatalf("service=%s scope=%s@%s", rec.Service, rec.ScopeName, rec.ScopeVersion)
	}
	want := time.Date(2026, 10, 18, 12, 0, 0, 100000000, time.UTC)
	if !rec.ObservedTimestamp.Equal(want) {
		t.Fatalf("observed %s", rec.ObservedTimestamp)
	}
	outcome, long := model.TraceSignal(rec)
	if outcome != model.OutcomeFailure || long {
		t.Fatalf("signal outcome=%s long=%t", outcome, long)
	}
}

func TestParseOTLPJSON(t *testing.T) {
	raw := input.RawLog{Data: []byte(`{
		"timeUnixNano": "1760000000000000000",
		"observedTimeUnixNano": "1760000000000000001",
		"severityNumber": 9,
		"severityText": "INFO",
		"body": {"stringValue": "trace marked as long process"},
		"attributes": [
			{"key": "featuretrace.trace.disposition", "value": {"stringValue": "long_process"}}
		],
		"droppedAttributesCount": 0,
		"flags": 1,
		"traceId": "5b8aa5a2d2c872e8321cf37308d69df2",
		"spanId": "051581bf3cb55c13",
		"eventName": "featuretrace.trace.long_process",
		"resource": {"attributes": [
			{"key": "service.name", "value": {"stringValue": "user-api"}}
		]},
		"instrumentationScope": {"name": "featuretrace.demo", "version": "0.1.0"}
	}`)}

	rec := Parse(raw)
	if rec.Body != "trace marked as long process" {
		t.Fatalf("body %q", rec.Body)
	}
	if rec.SeverityNumber != 9 || rec.Level != "info" {
		t.Fatalf("severity %d %s", rec.SeverityNumber, rec.Level)
	}
	if rec.TraceFlags != 1 {
		t.Fatalf("flags %d", rec.TraceFlags)
	}
	if rec.Service != "user-api" || rec.ScopeName != "featuretrace.demo" {
		t.Fatalf("service=%s scope=%s", rec.Service, rec.ScopeName)
	}
	if rec.Timestamp.UnixNano() != 1760000000000000000 {
		t.Fatalf("timestamp %d", rec.Timestamp.UnixNano())
	}
	_, long := model.TraceSignal(rec)
	if !long {
		t.Fatal("expected long process signal")
	}
}

func TestParseDockerEnvelope(t *testing.T) {
	raw := input.RawLog{
		ContainerName: "media-api",
		Data:          []byte(`{"log":"{\"message\":\"hello\",\"level\":\"warn\",\"trace_outcome\":\"success\",\"trace_id\":\"abc-123\"}\n","stream":"stdout","time":"2026-10-18T12:00:00.5Z"}`),
	}
	rec := Parse(raw)
	if rec.Body != "hello" || rec.Level != "warn" || rec.Source != "stdout" {
		t.Fatalf("body=%q level=%s source=%s", rec.Body, rec.Level, rec.Source)
	}
	if rec.Attributes[model.AttrTraceOutcome] != model.OutcomeSuccess {
		t.Fatalf("outcome %s", rec.Attributes[model.AttrTraceOutcome])
	}
	if rec.TraceID != "abc-123" {
		t.Fatalf("trace %s", rec.TraceID)
	}
}

func TestParseRejectsAllZeroTraceID(t *testing.T) {
	raw := input.RawLog{Data: []byte(`{"body":"x","trace_id":"00000000000000000000000000000000","span_id":"0000000000000000"}`)}
	rec := Parse(raw)
	if rec.TraceID != "" || rec.SpanID != "" {
		t.Fatalf("zero ids kept: %s %s", rec.TraceID, rec.SpanID)
	}
}

func TestParsePlainText(t *testing.T) {
	rec := Parse(input.RawLog{Data: []byte("connection ERROR to db")})
	if rec.Body != "connection ERROR to db" || rec.Level != "error" || rec.SeverityNumber != 17 {
		t.Fatalf("body=%q level=%s number=%d", rec.Body, rec.Level, rec.SeverityNumber)
	}
}

func TestKubernetesLineIsAlreadyUnwrapped(t *testing.T) {
	at := time.Date(2026, 11, 11, 22, 0, 0, 0, time.UTC)
	raw := input.RawLog{
		// An application line that happens to have a "log" key must not be
		// mistaken for Docker's envelope.
		Data:          []byte(`{"log":"not an envelope","message":"GET /cart","level":"warn"}`),
		ContainerName: "api",
		Unwrapped:     true,
		Stream:        "stderr",
		Time:          at,
		Service:       "shop",
		Resource:      map[string]string{"k8s.namespace.name": "prod", "k8s.pod.name": "shop-7d9f"},
	}
	rec := Parse(raw)
	if rec.Body != "GET /cart" || rec.Source != "stderr" || !rec.Timestamp.Equal(at) {
		t.Fatalf("record %+v", rec)
	}
	if rec.Service != "shop" || rec.Resource["service.name"] != "shop" || rec.Resource["k8s.pod.name"] != "shop-7d9f" {
		t.Fatalf("service %q resource %+v", rec.Service, rec.Resource)
	}

	raw.Data = []byte(`{"message":"GET /cart","service":"cart-api"}`)
	if rec := Parse(raw); rec.Service != "cart-api" {
		t.Fatalf("the line names its service, the pod label is only the fallback: %q", rec.Service)
	}
}

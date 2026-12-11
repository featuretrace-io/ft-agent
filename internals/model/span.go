package model

import "time"

// Span is a kept OpenTelemetry span, flattened for the FeatureTrace ingest
// API: resource attributes are merged into Attributes with a "resource."
// prefix, as ExportMetadata does for log records, and FeatureTrace's own
// stamps (reason, rule, feature list) are fields.
type Span struct {
	TraceID      string
	SpanID       string
	ParentSpanID string
	TraceState   string

	Name string
	// Kind and StatusCode use the OTLP enum numbers: kind 1 internal,
	// 2 server, 3 client, 4 producer, 5 consumer; status 0 unset, 1 ok,
	// 2 error.
	Kind          int32
	Start         time.Time
	End           time.Time
	StatusCode    int32
	StatusMessage string

	Service string
	Feature string
	// Features is every feature the trace touched, the primary first, when
	// there is more than one.
	Features  []string
	SessionID string

	KeepReason string
	KeepRule   string

	ScopeName    string
	ScopeVersion string

	Attributes map[string]string
	Events     []SpanEvent
	Links      []SpanLink
}

// SpanEvent is a timestamped annotation on a span, such as an exception.
type SpanEvent struct {
	Time       time.Time
	Name       string
	Attributes map[string]string
}

// SpanLink points at another span.
type SpanLink struct {
	TraceID    string
	SpanID     string
	TraceState string
	Attributes map[string]string
}

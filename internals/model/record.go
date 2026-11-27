package model

import (
	"strconv"
	"strings"
	"time"
)

// Record is one OpenTelemetry log record moving through the agent.
//
// Field names follow the OTel logs data model (timestamp, observed timestamp,
// trace id, span id, trace flags, severity number, severity text, body,
// attributes, resource, instrumentation scope, event name). Service, Feature,
// Source, and Container are FeatureTrace projections of those fields, filled
// so the existing ingest API can store the record without an OTLP dependency.
type Record struct {
	Timestamp         time.Time `json:"timestamp"`
	ObservedTimestamp time.Time `json:"observed_timestamp,omitempty"`

	TraceID    string `json:"trace_id,omitempty"`
	SpanID     string `json:"span_id,omitempty"`
	TraceFlags uint32 `json:"trace_flags,omitempty"`

	SeverityText   string `json:"severity_text,omitempty"`
	SeverityNumber int32  `json:"severity_number,omitempty"`
	Body           string `json:"body,omitempty"`
	EventName      string `json:"event_name,omitempty"`

	Attributes map[string]string `json:"attributes,omitempty"`
	Resource   map[string]string `json:"resource,omitempty"`

	ScopeName    string `json:"scope_name,omitempty"`
	ScopeVersion string `json:"scope_version,omitempty"`

	// Projections used by the FeatureTrace ingest API.
	Service   string `json:"service,omitempty"`
	Feature   string `json:"feature,omitempty"`
	Source    string `json:"source,omitempty"`
	Container string `json:"container,omitempty"`

	// Message and Level mirror Body and the severity range. Canonicalize keeps
	// them aligned with the OTel fields so exporters can read either.
	Message string `json:"message,omitempty"`
	Level   string `json:"level,omitempty"`
}

// NewRecord returns a Record with empty attribute and resource maps and the
// current UTC time as the event timestamp.
func NewRecord() Record {
	return Record{
		Timestamp:  time.Now().UTC(),
		Attributes: map[string]string{},
		Resource:   map[string]string{},
	}
}

// Canonicalize fills projections from the OpenTelemetry fields and normalizes
// trace identifiers. It is safe to call more than once.
func (r *Record) Canonicalize() {
	if r.Attributes == nil {
		r.Attributes = map[string]string{}
	}
	if r.Resource == nil {
		r.Resource = map[string]string{}
	}

	if r.EventName == EventTraceLongProcess && r.Attributes[AttrTraceDisposition] == "" {
		r.Attributes[AttrTraceDisposition] = DispositionLongProcess
	}

	if r.Body == "" {
		r.Body = r.Message
	}
	r.Message = r.Body

	if r.SeverityNumber == 0 && r.SeverityText != "" {
		r.SeverityNumber = SeverityNumber(r.SeverityText)
	}
	if r.SeverityText == "" && r.SeverityNumber != 0 {
		r.SeverityText = SeverityText(r.SeverityNumber)
	}
	r.Level = ExportLevel(r.SeverityNumber, r.SeverityText)

	r.TraceID = normalizeID(r.TraceID, 32)
	r.SpanID = normalizeID(r.SpanID, 16)

	if r.Service == "" {
		r.Service = r.Resource["service.name"]
	}
	if r.Service == "" {
		r.Service = r.Attributes["service.name"]
	}
	if r.Service != "" && r.Resource["service.name"] == "" {
		r.Resource["service.name"] = r.Service
	}

	if r.Feature == "" {
		r.Feature = first(r.Attributes["featuretrace.feature"], r.Attributes["feature"])
	}
	if r.Feature != "" {
		r.Attributes["featuretrace.feature"] = r.Feature
	}
}

// ExportMetadata flattens the OTel record into the string map the ingest API
// stores. Resource keys are prefixed so they stay distinct from event attributes.
func (r Record) ExportMetadata() map[string]string {
	meta := make(map[string]string, len(r.Attributes)+len(r.Resource)+6)
	for k, v := range r.Attributes {
		meta[k] = v
	}
	for k, v := range r.Resource {
		meta["resource."+k] = v
	}
	if r.SeverityNumber != 0 {
		meta["otel.severity_number"] = strconv.FormatInt(int64(r.SeverityNumber), 10)
	}
	if r.SeverityText != "" {
		meta["otel.severity_text"] = r.SeverityText
	}
	if r.TraceID != "" {
		meta["otel.trace_flags"] = strconv.FormatUint(uint64(r.TraceFlags), 10)
	}
	if r.EventName != "" {
		meta["otel.event_name"] = r.EventName
	}
	if !r.ObservedTimestamp.IsZero() {
		meta["otel.observed_time_unix_nano"] = strconv.FormatInt(r.ObservedTimestamp.UnixNano(), 10)
	}
	if r.ScopeName != "" {
		meta["otel.scope.name"] = r.ScopeName
	}
	if r.ScopeVersion != "" {
		meta["otel.scope.version"] = r.ScopeVersion
	}
	return meta
}

func first(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// normalizeID lowercases a W3C trace or span id and rejects the all-zero id,
// which the OTel spec treats as "not associated with a trace". Identifiers that
// are not spec-length hex are kept so manual instrumentation still correlates.
func normalizeID(id string, hexLen int) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	compact := strings.ToLower(strings.ReplaceAll(id, "-", ""))
	if len(compact) == hexLen && isHex(compact) {
		if isAllZero(compact) {
			return ""
		}
		return compact
	}
	return strings.ToLower(id)
}

func isHex(s string) bool {
	for _, c := range s {
		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'f':
		default:
			return false
		}
	}
	return true
}

func isAllZero(s string) bool {
	for _, c := range s {
		if c != '0' {
			return false
		}
	}
	return s != ""
}

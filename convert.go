package agent

import (
	"crypto/md5"
	"encoding/hex"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"

	"featuretrace.io/agent/internals/model"
)

// Container log lines become OTLP log records on the way in, so the engine
// and the OTLP destination see one shape. The FeatureTrace destination turns
// kept records and spans back into the rows its ingest API stores.

const (
	// OTLP ids are fixed-length bytes. A log line may carry any string as its
	// trace id, so a non-hex id is hashed and the original is kept here.
	attrOriginalTraceID = "featuretrace.trace_id.original"
	attrOriginalSpanID  = "featuretrace.span_id.original"
	// attrStream is the OpenTelemetry name for stdout or stderr.
	attrStream = "log.iostream"
)

// logFromRecord expects a canonicalized record.
func logFromRecord(rec model.Record, res *resourcev1.Resource) heldLog {
	attrs := make(map[string]string, len(rec.Attributes)+3)
	for k, v := range rec.Attributes {
		attrs[k] = v
	}
	if rec.Source != "" {
		attrs[attrStream] = rec.Source
	}

	traceID, exact := idBytes(rec.TraceID, 16)
	if !exact {
		attrs[attrOriginalTraceID] = rec.TraceID
	}
	spanID, exact := idBytes(rec.SpanID, 8)
	if !exact {
		attrs[attrOriginalSpanID] = rec.SpanID
	}

	out := &logsv1.LogRecord{
		TimeUnixNano:   unixNano(rec.Timestamp),
		SeverityNumber: logsv1.SeverityNumber(rec.SeverityNumber),
		SeverityText:   rec.SeverityText,
		Body:           &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: rec.Body}},
		Attributes:     sortedAttrs(attrs),
		TraceId:        traceID,
		SpanId:         spanID,
		Flags:          rec.TraceFlags,
		EventName:      rec.EventName,
	}
	out.ObservedTimeUnixNano = unixNano(rec.ObservedTimestamp)

	held := heldLog{resource: res, record: out, size: proto.Size(out)}
	if rec.ScopeName != "" {
		held.scope = &commonv1.InstrumentationScope{Name: rec.ScopeName, Version: rec.ScopeVersion}
	}
	return held
}

func recordFromLog(h heldLog) model.Record {
	rec := model.Record{Attributes: map[string]string{}, Resource: map[string]string{}}
	collectAttrs(rec.Resource, h.resource.GetAttributes())
	collectAttrs(rec.Attributes, h.record.GetAttributes())

	at := h.record.GetTimeUnixNano()
	if at == 0 {
		at = h.record.GetObservedTimeUnixNano()
	}
	if at == 0 {
		rec.Timestamp = time.Now().UTC()
	} else {
		rec.Timestamp = time.Unix(0, int64(at)).UTC()
	}
	if observed := h.record.GetObservedTimeUnixNano(); observed != 0 {
		rec.ObservedTimestamp = time.Unix(0, int64(observed)).UTC()
	}

	rec.TraceID = hexID(h.record.GetTraceId())
	if original := rec.Attributes[attrOriginalTraceID]; original != "" {
		rec.TraceID = original
		delete(rec.Attributes, attrOriginalTraceID)
	}
	rec.SpanID = hexID(h.record.GetSpanId())
	if original := rec.Attributes[attrOriginalSpanID]; original != "" {
		rec.SpanID = original
		delete(rec.Attributes, attrOriginalSpanID)
	}
	rec.TraceFlags = h.record.GetFlags() & 0xFF

	rec.SeverityText = h.record.GetSeverityText()
	rec.SeverityNumber = int32(h.record.GetSeverityNumber())
	rec.Body = bodyString(h.record.GetBody())
	rec.EventName = h.record.GetEventName()
	rec.ScopeName = h.scope.GetName()
	rec.ScopeVersion = h.scope.GetVersion()

	rec.Source = rec.Attributes[attrStream]
	delete(rec.Attributes, attrStream)
	rec.Container = rec.Attributes["container.name"]
	if rec.Container == "" {
		rec.Container = rec.Resource["container.name"]
	}
	rec.Canonicalize()
	return rec
}

// spanFromHeld flattens a kept span for the FeatureTrace ingest API. It
// runs after the span was stamped, so the feature, the feature list and the
// decision are in its attributes; the last two become fields.
func spanFromHeld(h heldSpan) model.Span {
	span := h.span
	res := map[string]string{}
	collectAttrs(res, h.resource.GetAttributes())
	attrs := make(map[string]string, len(span.GetAttributes())+len(res))
	collectAttrs(attrs, span.GetAttributes())
	for k, v := range res {
		attrs["resource."+k] = v
	}

	out := model.Span{
		TraceID:       hexID(span.GetTraceId()),
		SpanID:        hexID(span.GetSpanId()),
		ParentSpanID:  hexID(span.GetParentSpanId()),
		TraceState:    span.GetTraceState(),
		Name:          span.GetName(),
		Kind:          int32(span.GetKind()),
		Start:         unixTime(span.GetStartTimeUnixNano()),
		End:           unixTime(span.GetEndTimeUnixNano()),
		StatusCode:    int32(span.GetStatus().GetCode()),
		StatusMessage: span.GetStatus().GetMessage(),
		Service:       first(res["service.name"], attrs["service.name"]),
		Feature:       attrs[AttrFeature],
		Features:      splitFeatures(attrs[AttrFeatures]),
		SessionID:     first(attrs["session.id"], res["session.id"]),
		KeepReason:    attrs[attrReason],
		KeepRule:      attrs[attrRule],
		ScopeName:     h.scope.GetName(),
		ScopeVersion:  h.scope.GetVersion(),
		Attributes:    attrs,
	}
	delete(attrs, AttrFeatures)
	delete(attrs, attrReason)
	delete(attrs, attrRule)

	for _, ev := range span.GetEvents() {
		evAttrs := map[string]string{}
		collectAttrs(evAttrs, ev.GetAttributes())
		out.Events = append(out.Events, model.SpanEvent{
			Time:       unixTime(ev.GetTimeUnixNano()),
			Name:       ev.GetName(),
			Attributes: evAttrs,
		})
	}
	for _, link := range span.GetLinks() {
		linkAttrs := map[string]string{}
		collectAttrs(linkAttrs, link.GetAttributes())
		out.Links = append(out.Links, model.SpanLink{
			TraceID:    hexID(link.GetTraceId()),
			SpanID:     hexID(link.GetSpanId()),
			TraceState: link.GetTraceState(),
			Attributes: linkAttrs,
		})
	}
	return out
}

// The decision stamps, as stampAttrs writes them.
const (
	attrReason = "featuretrace.reason"
	attrRule   = "featuretrace.rule"
)

func unixTime(ns uint64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, int64(ns)).UTC()
}

func splitFeatures(raw string) []string {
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

func first(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func bodyString(v *commonv1.AnyValue) string {
	if v == nil {
		return ""
	}
	if s, ok := anyToString(v); ok {
		return s
	}
	b, err := protojson.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

// idBytes turns a trace or span id into OTLP bytes. exact is false when the
// id was not hex of the right length and had to be hashed.
func idBytes(id string, size int) (out []byte, exact bool) {
	if id == "" {
		return nil, true
	}
	if len(id) == size*2 {
		if b, err := hex.DecodeString(id); err == nil {
			return b, true
		}
	}
	sum := md5.Sum([]byte(id))
	return sum[:size], false
}

func unixNano(t time.Time) uint64 {
	if t.IsZero() {
		return 0
	}
	return uint64(t.UnixNano())
}

func sortedAttrs(attrs map[string]string) []*commonv1.KeyValue {
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]*commonv1.KeyValue, len(keys))
	for i, k := range keys {
		out[i] = strAttr(k, attrs[k])
	}
	return out
}

// maxResources bounds the cache of shared resources.
const maxResources = 1024

// resourceLocked returns one shared Resource per distinct attribute set, so
// records of one container are exported under one ResourceLogs.
func (p *Engine) resourceLocked(attrs map[string]string) *resourcev1.Resource {
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte(0)
		b.WriteString(attrs[k])
		b.WriteByte(0)
	}
	key := b.String()
	if res, ok := p.resources[key]; ok {
		return res
	}
	if len(p.resources) >= maxResources {
		p.resources = map[string]*resourcev1.Resource{}
	}
	res := &resourcev1.Resource{Attributes: sortedAttrs(attrs)}
	p.resources[key] = res
	return res
}

package parser

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"featuretrace.io/agent/internals/input"
	"featuretrace.io/agent/internals/model"
)

// dockerLogEntry is the JSON envelope Docker wraps around every container log line.
type dockerLogEntry struct {
	Log    string `json:"log"`
	Stream string `json:"stream"`
	Time   string `json:"time"`
}

// Parse converts a raw log line into an OpenTelemetry log record.
//
// It unwraps the Docker JSON envelope (a Kubernetes line arrives already
// unwrapped), then accepts three message shapes:
//   - OpenTelemetry flat JSON (severity_text, body, trace_id, attributes, resource)
//   - OTLP/JSON (severityText, body.stringValue, traceId, attributes as a key/value list)
//   - the existing FeatureTrace JSON line (message, level, trace_id, feature)
//
// Plain text is kept as the record body and given an inferred severity.
func Parse(raw input.RawLog) model.Record {
	rec := model.NewRecord()
	rec.ObservedTimestamp = time.Now().UTC()

	raw.Data = bytes.TrimSpace(raw.Data)
	if len(raw.Data) == 0 {
		rec.Canonicalize()
		return rec
	}

	rec.Container = raw.ContainerName
	if raw.ContainerID != "" {
		rec.Attributes["container.id"] = raw.ContainerID
	}
	if raw.ContainerName != "" {
		rec.Attributes["container.name"] = raw.ContainerName
	}

	for k, v := range raw.Resource {
		rec.Resource[k] = v
	}

	var docker dockerLogEntry
	if raw.Unwrapped {
		rec.Source = raw.Stream
		if !raw.Time.IsZero() {
			rec.ObservedTimestamp = raw.Time.UTC()
			rec.Timestamp = raw.Time.UTC()
		}
	} else if err := json.Unmarshal(raw.Data, &docker); err == nil && docker.Log != "" {
		raw.Data = []byte(strings.TrimRight(docker.Log, "\n"))
		rec.Source = docker.Stream
		if t, tErr := time.Parse(time.RFC3339Nano, docker.Time); tErr == nil {
			rec.ObservedTimestamp = t
			rec.Timestamp = t
		}
	}

	fields, err := decodeObject(raw.Data)
	if err != nil {
		rec.Body = string(raw.Data)
		rec.SeverityText = inferLevel(rec.Body)
		rec.Canonicalize()
		return withFallbackService(rec, raw.Service)
	}

	return withFallbackService(applyJSONFields(rec, fields), raw.Service)
}

// withFallbackService names the service when the line itself did not.
func withFallbackService(rec model.Record, service string) model.Record {
	if rec.Service == "" && service != "" {
		rec.Service = service
		rec.Canonicalize()
	}
	return rec
}

func decodeObject(data []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var fields map[string]any
	if err := dec.Decode(&fields); err != nil {
		return nil, err
	}
	// JSON null decodes to a nil map. That is not a log record.
	if fields == nil {
		return nil, errNotObject
	}
	return fields, nil
}

var errNotObject = errors.New("parser: not a json object")

func applyJSONFields(rec model.Record, fields map[string]any) model.Record {
	if v, ok := fields["attributes"]; ok {
		mergeAttrs(rec.Attributes, v)
	}
	if v, ok := take(fields, "resource"); ok {
		mergeResource(rec.Resource, v)
	}
	for _, key := range []string{"instrumentation_scope", "instrumentationScope", "scope"} {
		if v, ok := take(fields, key); ok {
			applyScope(&rec, v)
		}
	}

	for key, val := range fields {
		switch normKey(key) {
		case "attributes", "resource", "instrumentationscope", "scope":
			continue
		case "body":
			rec.Body = anyToString(val)
		case "msg", "message":
			if rec.Body == "" {
				rec.Body = anyToString(val)
			}
		case "severitytext":
			rec.SeverityText = anyToString(val)
		case "severitynumber":
			rec.SeverityNumber = asInt32(val)
		case "level", "severity", "lvl":
			if rec.SeverityText == "" {
				rec.SeverityText = anyToString(val)
			}
		case "traceid":
			rec.TraceID = anyToString(val)
		case "spanid":
			rec.SpanID = anyToString(val)
		case "traceflags":
			rec.TraceFlags = asTraceFlags(val)
		case "flags":
			if rec.TraceFlags == 0 {
				rec.TraceFlags = asTraceFlags(val)
			}
		case "eventname":
			rec.EventName = anyToString(val)
		case "timestamp", "time", "ts", "timeunixnano":
			if t, ok := asTime(val); ok {
				rec.Timestamp = t
			}
		case "observedtimestamp", "observedtimeunixnano":
			if t, ok := asTime(val); ok {
				rec.ObservedTimestamp = t
			}
		case "service", "servicename":
			rec.Service = anyToString(val)
		case "feature":
			rec.Feature = anyToString(val)
		case "featuretrace.trace.outcome", "traceoutcome":
			rec.Attributes[model.AttrTraceOutcome] = strings.ToLower(anyToString(val))
		case "featuretrace.trace.disposition", "tracedisposition":
			rec.Attributes[model.AttrTraceDisposition] = strings.ToLower(anyToString(val))
		default:
			if s := anyToString(val); s != "" {
				rec.Attributes[key] = s
			}
		}
	}

	if rec.Body == "" {
		for _, k := range []string{"log", "text"} {
			if v, ok := fields[k]; ok {
				if s := anyToString(v); s != "" {
					rec.Body = s
					break
				}
			}
		}
	}

	rec.Canonicalize()
	return rec
}

func take(fields map[string]any, key string) (any, bool) {
	v, ok := fields[key]
	if ok {
		delete(fields, key)
	}
	return v, ok
}

func normKey(k string) string {
	return strings.ReplaceAll(strings.ToLower(k), "_", "")
}

func mergeAttrs(dst map[string]string, v any) {
	switch t := v.(type) {
	case map[string]any:
		for k, val := range t {
			if s := anyToString(val); s != "" {
				dst[k] = s
			}
		}
	case []any:
		for _, item := range t {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			key, _ := m["key"].(string)
			if key == "" {
				continue
			}
			if val, ok := m["value"]; ok {
				if s := anyToString(val); s != "" {
					dst[key] = s
				}
			}
		}
	}
}

func mergeResource(dst map[string]string, v any) {
	m, ok := v.(map[string]any)
	if !ok {
		return
	}
	if attrs, ok := m["attributes"]; ok {
		mergeAttrs(dst, attrs)
		return
	}
	mergeAttrs(dst, m)
}

func applyScope(rec *model.Record, v any) {
	m, ok := v.(map[string]any)
	if !ok {
		return
	}
	if name, ok := m["name"].(string); ok {
		rec.ScopeName = name
	}
	if ver, ok := m["version"].(string); ok {
		rec.ScopeVersion = ver
	}
}

func anyToString(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case json.Number:
		return t.String()
	case bool:
		return strconv.FormatBool(t)
	case map[string]any:
		for _, k := range []string{"stringValue", "string_value"} {
			if s, ok := t[k].(string); ok {
				return s
			}
		}
		for _, k := range []string{"intValue", "int_value", "doubleValue", "double_value", "boolValue", "bool_value"} {
			if x, ok := t[k]; ok {
				return anyToString(x)
			}
		}
		b, err := json.Marshal(t)
		if err != nil {
			return ""
		}
		return string(b)
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return ""
		}
		return string(b)
	}
}

func asInt32(v any) int32 {
	switch t := v.(type) {
	case json.Number:
		n, err := t.Int64()
		if err != nil {
			return 0
		}
		return int32(n)
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(t), 10, 32)
		if err != nil {
			return 0
		}
		return int32(n)
	default:
		return 0
	}
}

// asTraceFlags reads W3C trace flags. Numbers are decimal. A two-digit string
// or a string containing a-f is hexadecimal, matching the traceparent header.
func asTraceFlags(v any) uint32 {
	switch t := v.(type) {
	case json.Number:
		n, err := t.Int64()
		if err != nil {
			return 0
		}
		return uint32(n) & 0xFF
	case string:
		s := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(t)), "0x")
		if s == "" {
			return 0
		}
		base := 10
		if len(s) == 2 || strings.ContainsAny(s, "abcdef") {
			base = 16
		}
		n, err := strconv.ParseUint(s, base, 32)
		if err != nil {
			return 0
		}
		return uint32(n) & 0xFF
	default:
		return 0
	}
}

func asTime(v any) (time.Time, bool) {
	switch t := v.(type) {
	case string:
		if ts, err := time.Parse(time.RFC3339Nano, t); err == nil {
			return ts.UTC(), true
		}
		n, err := strconv.ParseInt(strings.TrimSpace(t), 10, 64)
		if err != nil {
			return time.Time{}, false
		}
		return unixFlexible(n), true
	case json.Number:
		n, err := t.Int64()
		if err != nil {
			return time.Time{}, false
		}
		return unixFlexible(n), true
	default:
		return time.Time{}, false
	}
}

func unixFlexible(n int64) time.Time {
	switch {
	case n > 1e16:
		return time.Unix(0, n).UTC()
	case n > 1e14:
		return time.UnixMicro(n).UTC()
	case n > 1e11:
		return time.UnixMilli(n).UTC()
	default:
		return time.Unix(n, 0).UTC()
	}
}

func inferLevel(msg string) string {
	upper := strings.ToUpper(msg)
	switch {
	case strings.Contains(upper, "FATAL") || strings.Contains(upper, "CRITICAL"):
		return "FATAL"
	case strings.Contains(upper, "ERROR") || strings.Contains(upper, "ERR"):
		return "ERROR"
	case strings.Contains(upper, "WARN"):
		return "WARN"
	case strings.Contains(upper, "DEBUG"):
		return "DEBUG"
	default:
		return "INFO"
	}
}

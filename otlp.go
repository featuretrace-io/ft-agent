package agent

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

const maxBody = 32 << 20

func readExport(r *http.Request, msg proto.Message) error {
	body, err := readBody(r)
	if err != nil {
		return err
	}
	if strings.Contains(r.Header.Get("Content-Type"), "json") {
		body, err = hexIDsToBase64(body)
		if err != nil {
			return err
		}
		return protojson.Unmarshal(body, msg)
	}
	return proto.Unmarshal(body, msg)
}

// idFields are the OTLP fields that hold trace and span ids, in both JSON
// spellings, with the byte length of each.
var idFields = map[string]int{
	"traceId": 16, "trace_id": 16,
	"spanId": 8, "span_id": 8,
	"parentSpanId": 8, "parent_span_id": 8,
}

// hexIDsToBase64 rewrites hex trace and span ids to base64. OTLP/JSON sends
// ids as hex (the spec's one exception to the protobuf JSON mapping), and
// that is what OpenTelemetry SDKs send; protojson reads bytes as base64. An
// id that is not hex of the right length is left as it is, so base64 ids
// still work.
func hexIDsToBase64(body []byte) ([]byte, error) {
	if !bytes.Contains(body, []byte("Id")) && !bytes.Contains(body, []byte("_id")) {
		return body, nil
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber() // keep 64-bit timestamps exact
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	if !rewriteIDs(doc) {
		return body, nil
	}
	return json.Marshal(doc)
}

func rewriteIDs(v any) (changed bool) {
	switch t := v.(type) {
	case map[string]any:
		for k, child := range t {
			if n, ok := idFields[k]; ok {
				if s, ok := child.(string); ok && len(s) == 2*n {
					if b, err := hex.DecodeString(s); err == nil {
						t[k] = base64.StdEncoding.EncodeToString(b)
						changed = true
					}
				}
				continue
			}
			if rewriteIDs(child) {
				changed = true
			}
		}
	case []any:
		for _, child := range t {
			if rewriteIDs(child) {
				changed = true
			}
		}
	}
	return changed
}

func readBody(r *http.Request) ([]byte, error) {
	defer r.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxBody {
		return nil, fmt.Errorf("body exceeds %d bytes", maxBody)
	}
	if !strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") {
		return raw, nil
	}
	gz, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	body, err := io.ReadAll(io.LimitReader(gz, maxBody+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxBody {
		return nil, fmt.Errorf("body exceeds %d bytes", maxBody)
	}
	return body, nil
}

func writeExport(w http.ResponseWriter, r *http.Request, msg proto.Message) {
	jsonOut := strings.Contains(r.Header.Get("Content-Type"), "json")
	var (
		payload []byte
		err     error
	)
	if jsonOut {
		w.Header().Set("Content-Type", "application/json")
		payload, err = protojson.Marshal(msg)
	} else {
		w.Header().Set("Content-Type", "application/x-protobuf")
		payload, err = proto.Marshal(msg)
	}
	if err != nil {
		http.Error(w, `{"error":"encode response"}`, http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
}

type heldSpan struct {
	resource *resourcev1.Resource
	scope    *commonv1.InstrumentationScope
	schema   string
	scopeURL string
	span     *tracev1.Span
	size     int          // encoded size when it arrived, for the byte counters
	own      featureMatch // the feature the span names by itself, or its own rule
}

type heldLog struct {
	resource *resourcev1.Resource
	scope    *commonv1.InstrumentationScope
	schema   string
	scopeURL string
	record   *logsv1.LogRecord
	size     int
	own      featureMatch
}

func spansOf(req *coltracepb.ExportTraceServiceRequest) []heldSpan {
	if req == nil {
		return nil
	}
	var out []heldSpan
	for _, rs := range req.ResourceSpans {
		if rs == nil {
			continue
		}
		for _, ss := range rs.ScopeSpans {
			if ss == nil {
				continue
			}
			for _, span := range ss.Spans {
				if span == nil {
					continue
				}
				out = append(out, heldSpan{
					resource: rs.Resource,
					scope:    ss.Scope,
					schema:   rs.SchemaUrl,
					scopeURL: ss.SchemaUrl,
					span:     span,
					size:     proto.Size(span),
				})
			}
		}
	}
	return out
}

func logsOf(req *collogspb.ExportLogsServiceRequest) []heldLog {
	if req == nil {
		return nil
	}
	var out []heldLog
	for _, rs := range req.ResourceLogs {
		if rs == nil {
			continue
		}
		for _, ss := range rs.ScopeLogs {
			if ss == nil {
				continue
			}
			for _, rec := range ss.LogRecords {
				if rec == nil {
					continue
				}
				out = append(out, heldLog{
					resource: rs.Resource,
					scope:    ss.Scope,
					schema:   rs.SchemaUrl,
					scopeURL: ss.SchemaUrl,
					record:   rec,
					size:     proto.Size(rec),
				})
			}
		}
	}
	return out
}

func rebuildTraces(spans []heldSpan) *coltracepb.ExportTraceServiceRequest {
	if len(spans) == 0 {
		return nil
	}
	req := &coltracepb.ExportTraceServiceRequest{}
	type key struct {
		res      *resourcev1.Resource
		scope    *commonv1.InstrumentationScope
		schema   string
		scopeURL string
	}
	index := map[key]*tracev1.ScopeSpans{}
	for _, h := range spans {
		k := key{h.resource, h.scope, h.schema, h.scopeURL}
		ss, ok := index[k]
		if !ok {
			ss = &tracev1.ScopeSpans{Scope: h.scope, SchemaUrl: h.scopeURL}
			index[k] = ss
			req.ResourceSpans = append(req.ResourceSpans, &tracev1.ResourceSpans{
				Resource:   h.resource,
				SchemaUrl:  h.schema,
				ScopeSpans: []*tracev1.ScopeSpans{ss},
			})
		}
		ss.Spans = append(ss.Spans, h.span)
	}
	return req
}

func rebuildLogs(records []heldLog) *collogspb.ExportLogsServiceRequest {
	if len(records) == 0 {
		return nil
	}
	req := &collogspb.ExportLogsServiceRequest{}
	type key struct {
		res      *resourcev1.Resource
		scope    *commonv1.InstrumentationScope
		schema   string
		scopeURL string
	}
	index := map[key]*logsv1.ScopeLogs{}
	for _, h := range records {
		k := key{h.resource, h.scope, h.schema, h.scopeURL}
		ss, ok := index[k]
		if !ok {
			ss = &logsv1.ScopeLogs{Scope: h.scope, SchemaUrl: h.scopeURL}
			index[k] = ss
			req.ResourceLogs = append(req.ResourceLogs, &logsv1.ResourceLogs{
				Resource:  h.resource,
				SchemaUrl: h.schema,
				ScopeLogs: []*logsv1.ScopeLogs{ss},
			})
		}
		ss.LogRecords = append(ss.LogRecords, h.record)
	}
	return req
}

func observeSpan(h heldSpan, traceID string) observation {
	attrs := map[string]string{}
	collectAttrs(attrs, h.resource.GetAttributes())
	collectAttrs(attrs, h.span.GetAttributes())
	obs := observation{Input: Input{ID: traceID, Attributes: attrs}}
	obs.root = hexID(h.span.GetParentSpanId()) == ""
	obs.outcome, obs.long = traceMark(attrs, "")
	obs.HasError = h.span.GetStatus().GetCode() == tracev1.Status_STATUS_CODE_ERROR ||
		attrsFailed(attrs) || obs.outcome == OutcomeFailure
	if start := h.span.GetStartTimeUnixNano(); start > 0 {
		obs.start = time.Unix(0, int64(start))
	}
	if end := h.span.GetEndTimeUnixNano(); end > 0 {
		obs.end = time.Unix(0, int64(end))
		if end > h.span.GetStartTimeUnixNano() {
			obs.Duration = time.Duration(end - h.span.GetStartTimeUnixNano())
		}
	}
	return obs
}

func observeLog(h heldLog, traceID string) observation {
	attrs := map[string]string{}
	collectAttrs(attrs, h.resource.GetAttributes())
	collectAttrs(attrs, h.record.GetAttributes())
	obs := observation{Input: Input{ID: traceID, Attributes: attrs}}
	obs.outcome, obs.long = traceMark(attrs, h.record.GetEventName())
	obs.HasError = logFailed(h.record, attrs) || obs.outcome == OutcomeFailure
	if at := h.record.GetTimeUnixNano(); at > 0 {
		obs.start = time.Unix(0, int64(at))
		obs.end = obs.start
	}
	return obs
}

func logFailed(rec *logsv1.LogRecord, attrs map[string]string) bool {
	if rec.GetSeverityNumber() >= logsv1.SeverityNumber_SEVERITY_NUMBER_ERROR {
		return true
	}
	switch strings.ToUpper(strings.TrimSpace(rec.GetSeverityText())) {
	case "ERROR", "ERR", "FATAL", "CRITICAL", "CRIT", "EMERGENCY":
		return true
	}
	return attrsFailed(attrs)
}

func attrsFailed(attrs map[string]string) bool {
	if strings.EqualFold(attrs["error"], "true") {
		return true
	}
	for _, key := range []string{"http.status_code", "http.response.status_code"} {
		n, err := strconv.Atoi(attrs[key])
		if err == nil && n >= 500 {
			return true
		}
	}
	return false
}

func collectAttrs(dst map[string]string, kvs []*commonv1.KeyValue) {
	for _, kv := range kvs {
		if kv == nil || kv.Key == "" || kv.Value == nil {
			continue
		}
		if s, ok := anyToString(kv.Value); ok {
			dst[kv.Key] = s
		}
	}
}

func anyToString(v *commonv1.AnyValue) (string, bool) {
	switch x := v.Value.(type) {
	case *commonv1.AnyValue_StringValue:
		return x.StringValue, true
	case *commonv1.AnyValue_IntValue:
		return strconv.FormatInt(x.IntValue, 10), true
	case *commonv1.AnyValue_DoubleValue:
		return strconv.FormatFloat(x.DoubleValue, 'f', -1, 64), true
	case *commonv1.AnyValue_BoolValue:
		return strconv.FormatBool(x.BoolValue), true
	default:
		return "", false
	}
}

// stampSpan and stampLog write the decision onto a record that is exported.
// In a dry run a record that would have been dropped carries reason "drop".
func stampSpan(span *tracev1.Span, result Result) {
	span.Attributes = append(span.Attributes, stampAttrs(result)...)
}

func stampLog(rec *logsv1.LogRecord, result Result) {
	rec.Attributes = append(rec.Attributes, stampAttrs(result)...)
}

func stampAttrs(result Result) []*commonv1.KeyValue {
	out := []*commonv1.KeyValue{strAttr(attrReason, result.Reason)}
	if result.Rule != "" {
		out = append(out, strAttr(attrRule, result.Rule))
	}
	return out
}

func strAttr(key, value string) *commonv1.KeyValue {
	return &commonv1.KeyValue{
		Key:   key,
		Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: value}},
	}
}

func traceIDOfSpan(span *tracev1.Span) string {
	return hexID(span.GetTraceId())
}

func traceIDOfLog(rec *logsv1.LogRecord) string {
	return hexID(rec.GetTraceId())
}

func hexID(b []byte) string {
	const hexdigits = "0123456789abcdef"
	if len(b) == 0 {
		return ""
	}
	out := make([]byte, len(b)*2)
	for i, c := range b {
		out[i*2] = hexdigits[c>>4]
		out[i*2+1] = hexdigits[c&0x0f]
	}
	if strings.Trim(string(out), "0") == "" {
		return ""
	}
	return string(out)
}

// postOTLP sends one encoded OTLP request. A response that a retry cannot
// change (a rejected key, a malformed request) is a permanentError.
func postOTLP(ctx context.Context, client *http.Client, url string, headers map[string]string, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return permanentError{err}
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 300 {
		return nil
	}
	err = fmt.Errorf("upstream %s returned %s", url, resp.Status)
	retryable := resp.StatusCode >= 500 ||
		resp.StatusCode == http.StatusTooManyRequests ||
		resp.StatusCode == http.StatusRequestTimeout
	if !retryable {
		return permanentError{err}
	}
	return err
}

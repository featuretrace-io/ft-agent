package agent

import (
	"bytes"
	"encoding/hex"
	"net/http/httptest"
	"testing"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
)

// OTLP/JSON carries ids as hex; older callers of this agent sent base64.
// Both must decode to the same bytes.
func TestReadExportAcceptsHexAndBase64IDs(t *testing.T) {
	const traceHex = "5b8efff798038103d269b633813fc60c"
	const spanHex = "eee19b7ec3c1b174"
	const parentHex = "eee19b7ec3c1b173"
	cases := map[string]string{
		"hex": `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"` + traceHex + `","spanId":"` + spanHex +
			`","parentSpanId":"` + parentHex + `","name":"GET /books","kind":2,"startTimeUnixNano":"1765411200123456789","endTimeUnixNano":"1765411200223456789",` +
			`"attributes":[{"key":"traceId","value":{"stringValue":"not-an-id-field"}}]}]}]}]}`,
		"base64": `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"W47/95gDgQPSabYzgT/GDA==","spanId":"7uGbfsPBsXQ=",` +
			`"parentSpanId":"7uGbfsPBsXM=","name":"GET /books","kind":2,"startTimeUnixNano":"1765411200123456789","endTimeUnixNano":"1765411200223456789",` +
			`"attributes":[{"key":"traceId","value":{"stringValue":"not-an-id-field"}}]}]}]}]}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/v1/traces", bytes.NewBufferString(body))
			r.Header.Set("Content-Type", "application/json")
			var req coltracepb.ExportTraceServiceRequest
			if err := readExport(r, &req); err != nil {
				t.Fatal(err)
			}
			span := req.ResourceSpans[0].ScopeSpans[0].Spans[0]
			if got := hex.EncodeToString(span.TraceId); got != traceHex {
				t.Errorf("trace id %s", got)
			}
			if got := hex.EncodeToString(span.SpanId); got != spanHex {
				t.Errorf("span id %s", got)
			}
			if got := hex.EncodeToString(span.ParentSpanId); got != parentHex {
				t.Errorf("parent span id %s", got)
			}
			if span.StartTimeUnixNano != 1765411200123456789 {
				t.Errorf("start %d: 64-bit time lost precision", span.StartTimeUnixNano)
			}
			if v := span.Attributes[0].Value.GetStringValue(); v != "not-an-id-field" {
				t.Errorf("attribute rewritten: %q", v)
			}
		})
	}
}

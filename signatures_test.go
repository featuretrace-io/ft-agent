package agent

import (
	"fmt"
	"strings"
	"testing"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

func TestFoldMessage(t *testing.T) {
	for in, want := range map[string]string{
		"card 4242 declined for order 'A-17'":                  "card {n} declined for order {s}",
		`user "bob@example.com" not found`:                     "user {s} not found",
		"can't reach payments: timeout after 30.5s":            "can't reach payments: timeout after {n}s",
		"order 3f2b9c1e-8a4d-4c2b-9e1f-0a1b2c3d4e5f is locked": "order {id} is locked",
		"pointer 0xc000123abc is nil":                          "pointer {id} is nil",
		"cache key 9f86d081884c7d65 missing":                   "cache key {id} missing",
		"GET https://api.stripe.com/v1/charges?x=1 failed":     "GET {url} failed",
		"mail to sam@acme.io bounced":                          "mail to {email} bounced",
		"deadbeef facade":                                      "deadbeef facade",
		"first line\n  at stack (x.js:1:1)":                    "first line",
		"  spaced    out  ":                                    "spaced out",
		"dial tcp 10.0.0.12:5432: connect: connection refused": "dial tcp {n}: connect: connection refused",
		"": "",
	} {
		if got := foldMessage(in); got != want {
			t.Errorf("foldMessage(%q) = %q, want %q", in, got, want)
		}
	}
	long := strings.Repeat("é", 150) // 300 bytes
	if got := foldMessage(long); len(got) > maxSigMessage || !strings.HasPrefix(long, got) {
		t.Errorf("long message cut to %d bytes", len(got))
	}
}

func TestAppFrame(t *testing.T) {
	for name, c := range map[string]struct{ stack, want string }{
		"node": {`Error: card declined
    at Object.charge (/app/node_modules/stripe/lib/charge.js:10:5)
    at PaymentsService.pay (/app/dist/payments/payments.service.js:42:17)
    at process.processTicksAndRejections (node:internal/process/task_queues:95:5)`, "PaymentsService.pay (payments/payments.service.js)"},
		"node anonymous": {`TypeError: x is undefined
    at /app/src/handler.js:3:9`, "src/handler.js"},
		"go": {`goroutine 7 [running]:
runtime/debug.Stack()
	/usr/local/go/src/runtime/debug/stack.go:26 +0x5e
main.(*Server).charge(0xc000010000, {0x6b2f40, 0x4})
	/app/payments/main.go:58 +0x1d
main.main()
	/app/payments/main.go:12 +0x25`, "main.(*Server).charge (payments/main.go)"},
		"java": {`java.lang.IllegalStateException: closed
	at java.base/java.util.Objects.requireNonNull(Objects.java:233)
	at com.acme.pay.Charger.charge(Charger.java:88)
	at com.acme.pay.Api.post(Api.java:21)`, "com.acme.pay.Charger.charge (Charger.java)"},
		"python": {`Traceback (most recent call last):
  File "/app/server.py", line 40, in handle
    pay(order)
  File "/app/pay/charge.py", line 12, in pay
    raise Declined()
  File "/usr/lib/python3.12/site-packages/stripe/api.py", line 9, in call
    raise
stripe.Declined`, "pay (pay/charge.py)"},
		"only libraries": {`at Object.x (/app/node_modules/a/b.js:1:1)`, ""},
		"none":           {"", ""},
	} {
		if got := appFrame(c.stack); got != c.want {
			t.Errorf("%s: appFrame = %q, want %q", name, got, c.want)
		}
	}
}

func exceptionEvent(typ, message, stack string) *tracev1.Span_Event {
	attrs := []*commonv1.KeyValue{strAttr("exception.type", typ), strAttr("exception.message", message)}
	if stack != "" {
		attrs = append(attrs, strAttr("exception.stacktrace", stack))
	}
	return &tracev1.Span_Event{Name: "exception", Attributes: attrs}
}

func errorLog(service, traceHex, body string, attrs map[string]string) *collogspb.ExportLogsServiceRequest {
	s := span(traceHex, tracev1.Status_STATUS_CODE_OK, 0)
	rec := &logsv1.LogRecord{
		TimeUnixNano:   uint64(t0.UnixNano()),
		SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_ERROR,
		SeverityText:   "ERROR",
		Body:           &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: body}},
		Attributes:     sortedAttrs(attrs),
	}
	if traceHex != "" {
		rec.TraceId = s.TraceId
	}
	return &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logsv1.ResourceLogs{{
		Resource:  &resourcev1.Resource{Attributes: sortedAttrs(map[string]string{"service.name": service, "service.version": "2.4.1"})},
		ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{rec}}},
	}}}
}

// Signatures are counted before sampling: every failure, whatever the
// policy keeps, once per trace; examples only from kept traces.
func TestErrorSignaturesCountEveryFailureBeforeSampling(t *testing.T) {
	// Errors are not kept: only 1 in 1000 of everything.
	e, out := newFullEngine(t, Config{Policy: Policy{Rules: []Rule{{Name: "some", Type: RuleSample, Rate: 0.001}}}})
	stack := "Error: declined\n    at PaymentsService.pay (/app/dist/payments/payments.service.js:42:17)"
	for i := range 20 {
		id := fmt.Sprintf("d00000000000000000000000000000%02d", i)
		s := serverSpan(id, tracev1.Status_STATUS_CODE_ERROR, 20*time.Millisecond, "500")
		s.Events = []*tracev1.Span_Event{exceptionEvent("PaymentError", fmt.Sprintf("card %d declined for order 'A-%d'", 4000+i, i), stack)}
		e.IngestTraces(fromService("payments-api", map[string]string{"service.version": "2.4.1"}, s), t0)
		if i < 5 { // the same failure, logged too: still one
			e.IngestLogs(errorLog("payments-api", id, fmt.Sprintf("card %d declined for order 'A-%d'", 4000+i, i), nil), t0)
		}
	}
	// A failed request that says nothing more, and a log with no trace.
	e.IngestTraces(fromService("web", nil, serverSpan("d1000000000000000000000000000001", tracev1.Status_STATUS_CODE_ERROR, 5*time.Millisecond, "502")), t0)
	e.IngestLogs(errorLog("worker", "", "job 81 failed", map[string]string{"exception.type": "JobError"}), t0)
	e.Tick(t0.Add(time.Minute))
	e.FlushMetrics(t0.Add(time.Minute))
	if !e.waitExports(time.Second) {
		t.Fatal("metrics not sent")
	}

	n, p := out.sum(metricErrorSignatures, "checkout", map[string]string{"service": "payments-api"})
	if n != 20 || p == nil {
		t.Fatalf("payments signatures %v %+v", n, p)
	}
	want := map[string]string{"service": "payments-api", "version": "2.4.1", "type": "PaymentError", "message": "card {n} declined for order {s}",
		"frame": "PaymentsService.pay (payments/payments.service.js)", "kind": failureException}
	for k, v := range want {
		if p.Labels[k] != v {
			t.Errorf("label %s = %q, want %q", k, p.Labels[k], v)
		}
	}
	if len(p.Labels["signature"]) != 16 {
		t.Errorf("signature %q", p.Labels["signature"])
	}
	if web, w := out.sum(metricErrorSignatures, "checkout", map[string]string{"service": "web"}); web != 1 || w.Labels["message"] != "HTTP 502" || w.Labels["frame"] != "/pay" || w.Labels["kind"] != failureStatus {
		t.Errorf("web %v %+v", web, w)
	}
	if job, j := out.sum(metricErrorSignatures, "", map[string]string{"service": "worker"}); job != 1 || j.Labels["type"] != "JobError" || j.Labels["message"] != "job {n} failed" {
		t.Errorf("worker %v %+v", job, j)
	}
	// One signature each: the interval holds three.
	sigs := map[string]bool{}
	for _, pt := range out.points {
		if pt.Metric == metricErrorSignatures {
			sigs[pt.Labels["signature"]] = true
		}
	}
	if len(sigs) != 3 {
		t.Errorf("%d signatures, want 3", len(sigs))
	}
}

// A late log line of a decided trace does not count its failure again.
func TestErrorSignatureOncePerTrace(t *testing.T) {
	e, out := newFullEngine(t, Config{Policy: Policy{Rules: []Rule{{Name: "errors", Type: RuleError}}}})
	id := "e0000000000000000000000000000001"
	s := serverSpan(id, tracev1.Status_STATUS_CODE_ERROR, 20*time.Millisecond, "500")
	s.Status.Message = "stock 12 too low"
	e.IngestTraces(fromService("inventory", nil, s), t0)
	e.Tick(t0.Add(time.Minute))
	e.IngestLogs(errorLog("inventory", id, "stock 12 too low", nil), t0.Add(61*time.Second))
	e.IngestLogs(errorLog("inventory", id, "reserve failed", nil), t0.Add(61*time.Second))
	e.FlushMetrics(t0.Add(2 * time.Minute))
	if !e.waitExports(time.Second) {
		t.Fatal("metrics not sent")
	}
	if n, p := out.sum(metricErrorSignatures, "checkout", map[string]string{"message": "stock {n} too low"}); n != 1 || len(p.ExemplarTraceIds) != 1 || p.ExemplarTraceIds[0] != id {
		t.Errorf("stock %v %+v", n, p)
	}
	if n, _ := out.sum(metricErrorSignatures, "checkout", map[string]string{"message": "reserve failed"}); n != 1 {
		t.Errorf("reserve %v", n)
	}
}

// Past maxSignatures signatures in one interval, new ones share one.
func TestErrorSignaturesFoldPastTheLimit(t *testing.T) {
	a := newRedAggregator(t0, 10_000)
	for i := range maxSignatures + 5 {
		a.observeFailure(failure{service: "s", kind: failureStatus, message: fmt.Sprintf("bad %c%c", 'a'+i%26, 'a'+i/26)}, "")
	}
	a.observeFailure(failure{service: "s", kind: failureStatus, message: "bad aa"}, "") // already counted
	points := a.flush(t0.Add(time.Minute))
	var other float64
	for _, p := range points {
		if p.Labels["signature"] == otherSignature {
			other += p.Value
		}
	}
	if len(points) != maxSignatures+1 || other != 5 || a.foldedSignatures != 5 {
		t.Errorf("%d points, %v under other, %d folded", len(points), other, a.foldedSignatures)
	}
}

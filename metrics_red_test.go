package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "featuretrace.io/agent/internals/ingestpb"
)

// fullExporter is a FeatureTrace destination that also takes metrics and
// answers policy pulls.
type fullExporter struct {
	captureExporter
	mmu      sync.Mutex
	points   []*pb.MetricPoint
	policy   *pb.GetPolicyResponse
	requests []*pb.GetPolicyRequest
	// metricsErr is what SendMetrics answers; sends counts the calls.
	metricsErr error
	sends      int
}

func (f *fullExporter) SendMetrics(_ context.Context, points []*pb.MetricPoint) error {
	f.mmu.Lock()
	defer f.mmu.Unlock()
	f.sends++
	if f.metricsErr != nil {
		return f.metricsErr
	}
	f.points = append(f.points, points...)
	return nil
}

func (f *fullExporter) GetPolicy(_ context.Context, req *pb.GetPolicyRequest) (*pb.GetPolicyResponse, error) {
	f.mmu.Lock()
	defer f.mmu.Unlock()
	f.requests = append(f.requests, req)
	return f.policy, nil
}

func (f *fullExporter) sum(metric, feature string, labels map[string]string) (float64, *pb.MetricPoint) {
	f.mmu.Lock()
	defer f.mmu.Unlock()
	var total float64
	var last *pb.MetricPoint
	for _, p := range f.points {
		if p.Metric != metric || p.Feature != feature {
			continue
		}
		match := true
		for k, v := range labels {
			if p.Labels[k] != v {
				match = false
			}
		}
		if match {
			total += p.Value
			last = p
		}
	}
	return total, last
}

func newFullEngine(t *testing.T, cfg Config) (*Engine, *fullExporter) {
	t.Helper()
	if cfg.DecisionWait == 0 {
		cfg.DecisionWait = 30 * time.Second
	}
	e := mustEngine(cfg)
	out := &fullExporter{}
	out.engine = e
	e.setFeatureTrace(out)
	return e, out
}

// serverSpan is an entry span of feature checkout on route /pay.
func serverSpan(traceHex string, code tracev1.Status_StatusCode, dur time.Duration, httpStatus string) *tracev1.Span {
	s := span(traceHex, code, dur)
	s.Kind = tracev1.Span_SPAN_KIND_SERVER
	s.Attributes = append(s.Attributes, strAttr("featuretrace.feature", "checkout"), strAttr("http.route", "/pay"))
	if httpStatus != "" {
		s.Attributes = append(s.Attributes, strAttr("http.response.status_code", httpStatus))
	}
	return s
}

// Every request counts, kept or dropped: health does not depend on what
// the policy keeps.
func TestREDCountsEveryRequestBeforeSampling(t *testing.T) {
	e, out := newFullEngine(t, Config{Policy: Policy{Rules: []Rule{{Name: "errors", Type: RuleError}}}})
	ids := []string{
		"a0000000000000000000000000000001", "a0000000000000000000000000000002", "a0000000000000000000000000000003",
		"a0000000000000000000000000000004", "a0000000000000000000000000000005",
	}
	for i, id := range ids {
		code, status, dur := tracev1.Status_STATUS_CODE_OK, "200", 20*time.Millisecond
		if i == 4 {
			code, status, dur = tracev1.Status_STATUS_CODE_ERROR, "502", 900*time.Millisecond
		}
		root := serverSpan(id, code, dur, status)
		client := span(id, tracev1.Status_STATUS_CODE_OK, 5*time.Millisecond) // an outgoing call: not a request
		client.Kind = tracev1.Span_SPAN_KIND_CLIENT
		client.SpanId = []byte{9, 9, 9, 9, 9, 9, 9, byte(i)}
		client.ParentSpanId = root.SpanId
		e.IngestTraces(fromService("web", nil, root, client), t0)
	}
	e.Tick(t0.Add(time.Minute))
	e.FlushMetrics(t0.Add(time.Minute))
	if !e.waitExports(time.Second) {
		t.Fatal("metrics not sent")
	}

	if n, _ := out.sum(metricRequests, "checkout", map[string]string{"service": "web", "route": "/pay"}); n != 5 {
		t.Fatalf("requests %v, want 5 (4 dropped + 1 kept)", n)
	}
	if n, _ := out.sum(metricRequests, "checkout", map[string]string{"status_class": "5xx"}); n != 1 {
		t.Fatalf("5xx requests %v", n)
	}
	n, errs := out.sum(metricErrors, "checkout", map[string]string{"route": "/pay"})
	if n != 1 || len(errs.ExemplarTraceIds) != 1 || errs.ExemplarTraceIds[0] != ids[4] {
		t.Fatalf("errors %v %+v", n, errs)
	}
	n, d := out.sum(metricDuration, "checkout", nil)
	if n != 5 || len(d.BucketCounts) != len(durationBoundsMs)+1 || d.BucketCounts[3] != 4 || d.BucketCounts[13] != 1 || d.Sum != 980 {
		t.Fatalf("duration %v %+v", n, d)
	}
	if kept, p := out.sum(metricTracesKept, "checkout", map[string]string{"rule": "errors"}); kept != 1 || p.ExemplarTraceIds[0] != ids[4] {
		t.Fatalf("kept %v %+v", kept, p)
	}
	if dropped, _ := out.sum(metricTracesDropped, "checkout", map[string]string{"rule": ""}); dropped != 4 {
		t.Fatalf("dropped %v", dropped)
	}
	// Dropped traces are never exemplars: they are not stored.
	if _, p := out.sum(metricDuration, "checkout", nil); len(p.ExemplarTraceIds) != 1 {
		t.Fatalf("duration exemplars %v", p.ExemplarTraceIds)
	}
	// A flush with nothing new sends nothing.
	before := len(out.points)
	e.FlushMetrics(t0.Add(2 * time.Minute))
	e.waitExports(time.Second)
	if len(out.points) != before {
		t.Fatal("an empty interval was sent")
	}
}

// The resource's service.version is a label of the request metrics, so
// FeatureTrace sees a new version go out; two versions are two series.
func TestREDLabelsTheServiceVersion(t *testing.T) {
	e, out := newFullEngine(t, Config{Policy: Policy{Rules: []Rule{{Name: "all", Type: RuleSample, Rate: 1}}}})
	old := serverSpan("c0000000000000000000000000000001", tracev1.Status_STATUS_CODE_OK, 20*time.Millisecond, "200")
	next := serverSpan("c0000000000000000000000000000002", tracev1.Status_STATUS_CODE_ERROR, 20*time.Millisecond, "500")
	plain := serverSpan("c0000000000000000000000000000003", tracev1.Status_STATUS_CODE_OK, 20*time.Millisecond, "200")
	e.IngestTraces(fromService("pay", map[string]string{"service.version": "2.4.0"}, old), t0)
	e.IngestTraces(fromService("pay", map[string]string{"service.version": " 2.4.1 "}, next), t0)
	e.IngestTraces(fromService("pay", map[string]string{"service.version": strings.Repeat("v", 100)}, plain), t0)
	e.Tick(t0.Add(time.Minute))
	e.FlushMetrics(t0.Add(time.Minute))
	if !e.waitExports(time.Second) {
		t.Fatal("metrics not sent")
	}
	for version, want := range map[string]float64{"2.4.0": 1, "2.4.1": 1, strings.Repeat("v", maxVersion): 1} {
		if n, _ := out.sum(metricRequests, "checkout", map[string]string{"service": "pay", "version": version}); n != want {
			t.Errorf("requests of %q: %v, want %v", version, n, want)
		}
	}
	if n, _ := out.sum(metricErrors, "checkout", map[string]string{"version": "2.4.1"}); n != 1 {
		t.Errorf("errors of 2.4.1: %v", n)
	}
	if n, _ := out.sum(metricDuration, "checkout", map[string]string{"version": "2.4.0"}); n != 1 {
		t.Errorf("durations of 2.4.0: %v", n)
	}
	// Kept and dropped counts are by rule, not by version.
	if _, p := out.sum(metricTracesKept, "checkout", nil); p == nil || p.Labels["version"] != "" {
		t.Errorf("traces_kept %+v", p)
	}
}

// A request that crosses two services is two entry spans and one edge:
// the feature counts it once, and each service once.
func TestREDMarksTheEdgeOfARequest(t *testing.T) {
	e, out := newFullEngine(t, Config{Policy: Policy{Rules: []Rule{{Name: "all", Type: RuleSample, Rate: 1}}}})
	id := "b0000000000000000000000000000001"
	front := serverSpan(id, tracev1.Status_STATUS_CODE_OK, 40*time.Millisecond, "200")
	call := span(id, tracev1.Status_STATUS_CODE_OK, 30*time.Millisecond)
	call.Kind = tracev1.Span_SPAN_KIND_CLIENT
	call.SpanId = []byte{2, 2, 2, 2, 2, 2, 2, 2}
	call.ParentSpanId = front.SpanId
	back := serverSpan(id, tracev1.Status_STATUS_CODE_OK, 25*time.Millisecond, "200")
	back.SpanId = []byte{3, 3, 3, 3, 3, 3, 3, 3}
	back.ParentSpanId = call.SpanId
	// Called by a browser the agent does not see: still the edge.
	front.ParentSpanId = []byte{7, 7, 7, 7, 7, 7, 7, 7}
	e.IngestTraces(fromService("web", nil, front, call), t0)
	e.IngestTraces(fromService("payments", nil, back), t0)
	e.Tick(t0.Add(time.Minute))
	e.FlushMetrics(t0.Add(time.Minute))
	if !e.waitExports(time.Second) {
		t.Fatal("metrics not sent")
	}
	if n, _ := out.sum(metricRequests, "checkout", nil); n != 2 {
		t.Fatalf("requests over services %v, want 2", n)
	}
	n, p := out.sum(metricRequests, "checkout", map[string]string{"edge": "true"})
	if n != 1 || p.Labels["service"] != "web" {
		t.Fatalf("edge requests %v %+v", n, p)
	}
	if n, _ := out.sum(metricDuration, "checkout", map[string]string{"edge": "true"}); n != 1 {
		t.Fatalf("edge durations %v", n)
	}
}

// A backend without SendMetrics: the agent stops counting after the first
// refusal instead of sending every interval.
func TestREDStopsWhenTheBackendTakesNoMetrics(t *testing.T) {
	e, out := newFullEngine(t, Config{Policy: Policy{Rules: []Rule{{Name: "all", Type: RuleSample, Rate: 1}}}})
	out.metricsErr = status.Error(codes.Unimplemented, "unknown method SendMetrics")
	for i, at := range []time.Time{t0, t0.Add(time.Minute)} {
		id := "c000000000000000000000000000000" + string(rune('1'+i))
		e.IngestTraces(fromService("web", nil, serverSpan(id, tracev1.Status_STATUS_CODE_OK, 10*time.Millisecond, "200")), at)
		e.Tick(at.Add(time.Minute))
		e.FlushMetrics(at.Add(time.Minute))
		e.waitExports(time.Second)
	}
	out.mmu.Lock()
	defer out.mmu.Unlock()
	if out.sends != 1 || e.redOn() {
		t.Fatalf("sends %d, counting %v", out.sends, e.redOn())
	}
}

func TestREDFoldsRoutesPastTheCap(t *testing.T) {
	a := newRedAggregator(t0, 3)
	for _, route := range []string{"/a", "/b", "/c", "/d", "/e"} {
		a.observeRequest(request{feature: "f", service: "s", route: route, statusClass: "2xx", durationMs: 1})
	}
	points := a.flush(t0.Add(15 * time.Second))
	other := 0.0
	for _, p := range points {
		if p.Metric == metricRequests && p.Labels["route"] == otherRoute {
			other += p.Value
		}
		if p.IntervalS != 15 {
			t.Fatalf("interval %d", p.IntervalS)
		}
	}
	if other == 0 || a.folded == 0 {
		t.Fatalf("nothing folded: %+v", points)
	}
}

func TestRouteAndStatus(t *testing.T) {
	for name, want := range map[string]string{
		"GET /orders/12345": "GET /orders/{id}",
		"GET /users/3f2a9c1e-0b7d-4c55-9e0e-0a1b2c3d4e5f/x": "GET /users/{id}/x",
		"GET /a/1/b/2":  "GET /a/{id}/b/{id}",
		"process order": "process order",
	} {
		if got := routeOf(name, map[string]string{}); got != want {
			t.Errorf("routeOf(%q) = %q, want %q", name, got, want)
		}
	}
	if got := routeOf("GET /orders/1", map[string]string{"http.route": "/orders/:id"}); got != "/orders/:id" {
		t.Errorf("http.route wins: %q", got)
	}
	s := &tracev1.Span{Status: &tracev1.Status{Code: tracev1.Status_STATUS_CODE_UNSET}}
	if class, failed := statusOf(s, map[string]string{"http.status_code": "503"}); class != "5xx" || !failed {
		t.Errorf("503: %s %v", class, failed)
	}
	if class, failed := statusOf(s, map[string]string{"http.response.status_code": "404"}); class != "4xx" || failed {
		t.Errorf("404: %s %v", class, failed)
	}
	s.Status.Code = tracev1.Status_STATUS_CODE_ERROR
	if class, failed := statusOf(s, nil); class != "error" || !failed {
		t.Errorf("error status: %s %v", class, failed)
	}
}

func TestPolicyPullSwapsCachesAndFallsBack(t *testing.T) {
	cache := filepath.Join(t.TempDir(), "policy.json")
	file := Policy{Rules: []Rule{{Name: "errors", Type: RuleError}}}
	e, out := newFullEngine(t, Config{Policy: file, FeatureTrace: FeatureTraceConfig{PolicyCache: cache}, Labels: map[string]string{"env": "test"}})
	e.policies = out
	id := "b0000000000000000000000000000001"

	// No policy in the backend: the file's runs, and a healthy trace is dropped.
	out.policy = &pb.GetPolicyResponse{Version: 0, Changed: false, PollIntervalS: 30}
	if _, err := e.pullOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.PolicySource() != PolicySourceFile || out.requests[0].GetAgent().GetLabels()["env"] != "test" || out.requests[0].GetKnownVersion() != 0 {
		t.Fatalf("source %s, request %+v", e.PolicySource(), out.requests[0])
	}

	// Version 3 keeps everything: it applies to the next decision.
	out.policy = &pb.GetPolicyResponse{Version: 3, Changed: true, Rules: []*pb.PolicyRule{{Name: "all", Type: "sample", Rate: 1}}}
	if _, err := e.pullOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.PolicySource() != PolicySourceBackend || e.PolicyVersion() != 3 {
		t.Fatalf("after pull: %s %d", e.PolicySource(), e.PolicyVersion())
	}
	e.IngestTraces(traceReq(span(id, tracev1.Status_STATUS_CODE_OK, time.Millisecond)), t0)
	e.Tick(t0.Add(time.Minute))
	if len(out.sentSpans()) != 1 || out.sentSpans()[0].KeepRule != "all" {
		t.Fatalf("the new policy did not decide: %+v", out.sentSpans())
	}
	if _, err := os.Stat(cache); err != nil {
		t.Fatalf("no cache: %v", err)
	}
	// The next pull sends the version it runs.
	out.policy = &pb.GetPolicyResponse{Version: 3, Changed: false}
	_, _ = e.pullOnce(context.Background())
	if got := out.requests[len(out.requests)-1]; got.GetKnownVersion() != 3 || got.GetAgent().GetPolicySource() != PolicySourceBackend {
		t.Fatalf("second request %+v", got)
	}

	// An invalid policy is refused; the running one stays.
	out.policy = &pb.GetPolicyResponse{Version: 4, Changed: true, Rules: []*pb.PolicyRule{{Name: "x", Type: "latency"}}}
	_, _ = e.pullOnce(context.Background())
	if e.PolicyVersion() != 3 {
		t.Fatalf("invalid policy applied: %d", e.PolicyVersion())
	}

	// A restart while the backend is down starts from the cache.
	e2, _ := newFullEngine(t, Config{Policy: file, FeatureTrace: FeatureTraceConfig{PolicyCache: cache}})
	e2.loadPolicyCache()
	if e2.PolicySource() != PolicySourceCache || e2.PolicyVersion() != 3 {
		t.Fatalf("from cache: %s %d", e2.PolicySource(), e2.PolicyVersion())
	}

	// The tenant's policy is removed: back to the file, cache gone.
	out.policy = &pb.GetPolicyResponse{Version: 0, Changed: true}
	_, _ = e.pullOnce(context.Background())
	if e.PolicySource() != PolicySourceFile || e.PolicyVersion() != 0 || len(e.Snapshot().KeptByReason) == 0 {
		t.Fatalf("after removal: %s %d", e.PolicySource(), e.PolicyVersion())
	}
	if _, err := os.Stat(cache); !os.IsNotExist(err) {
		t.Fatal("cache kept after the policy was removed")
	}
}

func TestPolicyValidate(t *testing.T) {
	bad := []Policy{
		{},
		{Rules: []Rule{{Type: "latency"}}},
		{Rules: []Rule{{Type: "attribute"}}},
		{Rules: []Rule{{Type: "sample", Rate: 2}}},
		{Rules: []Rule{{Type: "rate_limit"}}},
	}
	for _, p := range bad {
		if p.Validate() == nil {
			t.Errorf("%+v accepted", p)
		}
	}
	if err := DefaultPolicy().Validate(); err != nil {
		t.Fatal(err)
	}
}

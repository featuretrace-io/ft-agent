package agent

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	dto "github.com/prometheus/client_model/go"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"

	pb "featuretrace.io/agent/internals/ingestpb"
	"featuretrace.io/agent/internals/model"
)

// appSink is a FeatureTrace backend that keeps the application metrics.
type appSink struct {
	mu      sync.Mutex
	metrics []*pb.AppMetric
}

func (s *appSink) Send(context.Context, []model.Record, []model.Span) error { return nil }
func (s *appSink) SendAppMetrics(_ context.Context, m []*pb.AppMetric) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.metrics = append(s.metrics, m...)
	return nil
}

// appClock is an engine with a hand-moved clock and its backend.
type appClock struct {
	t    *testing.T
	e    *Engine
	sink *appSink
	now  time.Time
}

func newAppClock(t *testing.T, change func(*Config)) *appClock {
	t.Helper()
	cfg := DefaultConfig()
	if change != nil {
		change(&cfg)
	}
	e, err := NewEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c := &appClock{t: t, e: e, sink: &appSink{}, now: time.Now()}
	e.now = func() time.Time { return c.now }
	e.setFeatureTrace(c.sink)
	c.now = time.Now() // not before the engine's own start
	t.Cleanup(e.featuretraceQueue.close)
	return c
}

// flush moves the clock by d and returns what the interval sent, one line
// per point: name{labels} value.
func (c *appClock) flush(d time.Duration) map[string]*pb.AppMetricPoint {
	c.t.Helper()
	c.now = c.now.Add(d)
	c.e.FlushMetrics(c.now)
	if !c.e.waitExports(time.Second) {
		c.t.Fatal("not sent")
	}
	c.sink.mu.Lock()
	defer c.sink.mu.Unlock()
	out := map[string]*pb.AppMetricPoint{}
	for _, m := range c.sink.metrics {
		for _, p := range m.Points {
			key := m.Name
			for _, k := range sortedLabels(p.Labels) {
				key += " " + k + "=" + p.Labels[k]
			}
			if p.Feature != "" {
				key += " feature=" + p.Feature
			}
			if out[key] != nil {
				c.t.Errorf("%s was sent twice", key)
			}
			out[key] = p
		}
	}
	c.sink.metrics = nil
	return out
}

func (c *appClock) export(resource map[string]string, metrics ...*metricsv1.Metric) {
	c.e.IngestMetrics(otlpMetrics(resource, metrics...), c.now)
}

func otlpMetrics(resource map[string]string, metrics ...*metricsv1.Metric) *colmetricspb.ExportMetricsServiceRequest {
	return &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricsv1.ResourceMetrics{{
		Resource:     &resourcev1.Resource{Attributes: kvs(resource)},
		ScopeMetrics: []*metricsv1.ScopeMetrics{{Metrics: metrics}},
	}}}
}

func kvs(m map[string]string) []*commonv1.KeyValue {
	var out []*commonv1.KeyValue
	for _, k := range sortedLabels(m) {
		out = append(out, strAttr(k, m[k]))
	}
	return out
}

func (c *appClock) counter(name string, start time.Time, v float64, labels map[string]string) *metricsv1.Metric {
	pt := &metricsv1.NumberDataPoint{Attributes: kvs(labels), TimeUnixNano: uint64(c.now.UnixNano()), Value: &metricsv1.NumberDataPoint_AsDouble{AsDouble: v}}
	if !start.IsZero() {
		pt.StartTimeUnixNano = uint64(start.UnixNano())
	}
	return &metricsv1.Metric{Name: name, Data: &metricsv1.Metric_Sum{Sum: &metricsv1.Sum{IsMonotonic: true,
		AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE, DataPoints: []*metricsv1.NumberDataPoint{pt}}}}
}

func wantValues(t *testing.T, got map[string]*pb.AppMetricPoint, want map[string]float64) {
	t.Helper()
	values := map[string]float64{}
	for k, p := range got {
		values[k] = p.Value
	}
	if !reflect.DeepEqual(values, want) {
		t.Errorf("got %v\nwant %v", values, want)
	}
}

func pod(service, instance string) map[string]string {
	return map[string]string{"service.name": service, "service.instance.id": instance}
}

const tick = 15 * time.Second

// A service that started after the agent: its first total is all new, and
// each later one counts only what it grew by. A restart is not a drop.
func TestAppCounterTotalsBecomeIncreases(t *testing.T) {
	c := newAppClock(t, nil)
	started := c.now.Add(time.Second)
	c.now = started
	orders := func(start time.Time, v float64) {
		c.export(pod("orders", "a"), c.counter("orders.placed", start, v, map[string]string{"plan": "pro"}))
	}
	const series = "orders.placed plan=pro service=orders"

	orders(started, 7)
	wantValues(t, c.flush(tick), map[string]float64{series: 7})
	orders(started, 10)
	wantValues(t, c.flush(tick), map[string]float64{series: 3})
	orders(started, 10)
	wantValues(t, c.flush(tick), map[string]float64{}) // nothing new, nothing sent

	restarted := c.now
	orders(restarted, 4)
	wantValues(t, c.flush(tick), map[string]float64{series: 4})
}

// A service already running when the agent starts: how much of its total is
// new is unknown, so it must not land in the first interval.
func TestAppCounterFromBeforeTheAgentIsABaseOnly(t *testing.T) {
	c := newAppClock(t, nil)
	long := c.now.Add(-24 * time.Hour)
	c.export(pod("orders", "a"), c.counter("orders.placed", long, 1_000_000, nil))
	wantValues(t, c.flush(tick), map[string]float64{})

	// A series of a process the agent already follows is new to both.
	c.export(pod("orders", "a"), c.counter("orders.placed", long, 1_000_002, nil), c.counter("orders.refused", long, 1, nil))
	wantValues(t, c.flush(tick), map[string]float64{"orders.placed service=orders": 2, "orders.refused service=orders": 1})
}

// Replicas add up. Two that do not name their instance are told apart by
// their start, and neither looks like a restart of the other.
func TestAppCounterReplicas(t *testing.T) {
	c := newAppClock(t, nil)
	unnamed := map[string]string{"service.name": "orders"}
	s1, s2 := c.now.Add(-time.Hour), c.now.Add(-time.Minute)
	export := func(a, b float64) {
		c.export(unnamed, c.counter("orders.placed", s1, a, nil))
		c.now = c.now.Add(7 * time.Second)
		c.export(unnamed, c.counter("orders.placed", s2, b, nil))
	}
	export(500, 20)
	wantValues(t, c.flush(tick), map[string]float64{})
	export(503, 21)
	wantValues(t, c.flush(tick), map[string]float64{"orders.placed service=orders": 4})

	born := c.now
	for _, i := range []string{"a", "b"} {
		c.export(pod("catalog", i), c.counter("reads", born, 5, nil))
	}
	wantValues(t, c.flush(tick), map[string]float64{"reads service=catalog": 10})
}

// An export the application repeats, because the answer was lost, counts
// once.
func TestAppCounterSentAgain(t *testing.T) {
	c := newAppClock(t, nil)
	m := c.counter("orders.placed", c.now, 7, nil)
	c.export(pod("orders", "a"), m)
	c.export(pod("orders", "a"), m)
	wantValues(t, c.flush(tick), map[string]float64{"orders.placed service=orders": 7})
}

func gauge(name string, v float64, labels map[string]string) *metricsv1.Metric {
	return &metricsv1.Metric{Name: name, Unit: "By", Data: &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: []*metricsv1.NumberDataPoint{
		{Attributes: kvs(labels), Value: &metricsv1.NumberDataPoint_AsInt{AsInt: int64(v)}}}}}}
}

// Gauges keep their instance and the last value; an up-down counter is one.
func TestAppGauges(t *testing.T) {
	c := newAppClock(t, nil)
	upDown := c.counter("queue.depth", time.Time{}, 3, nil)
	upDown.GetSum().IsMonotonic = false
	c.export(pod("orders", "a"), gauge("memory.used", 100, nil))
	c.export(pod("orders", "a"), gauge("memory.used", 80, nil), upDown)
	c.export(pod("orders", "b"), gauge("memory.used", 50, nil))
	wantValues(t, c.flush(tick), map[string]float64{
		"memory.used instance=a service=orders": 80,
		"memory.used instance=b service=orders": 50,
		"queue.depth instance=a service=orders": 3,
	})
}

func (c *appClock) histogram(start time.Time, bounds []float64, buckets []uint64, sum float64, examples ...string) *metricsv1.Metric {
	var count uint64
	for _, b := range buckets {
		count += b
	}
	pt := &metricsv1.HistogramDataPoint{StartTimeUnixNano: uint64(start.UnixNano()), TimeUnixNano: uint64(c.now.UnixNano()),
		Attributes: kvs(map[string]string{AttrFeature: "checkout", "http.route": "/orders"}),
		Count:      count, Sum: &sum, ExplicitBounds: bounds, BucketCounts: buckets}
	for i, id := range examples {
		pt.Exemplars = append(pt.Exemplars, &metricsv1.Exemplar{TraceId: []byte(id), Value: &metricsv1.Exemplar_AsDouble{AsDouble: float64(i)}})
	}
	return &metricsv1.Metric{Name: "http.server.request.duration", Unit: "s", Data: &metricsv1.Metric_Histogram{Histogram: &metricsv1.Histogram{
		AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE, DataPoints: []*metricsv1.HistogramDataPoint{pt}}}}
}

// Histograms keep the application's bounds, count what is new per bucket,
// carry the feature as a field, and link only traces that were kept.
func TestAppHistogram(t *testing.T) {
	c := newAppClock(t, nil)
	start := c.now
	bounds := []float64{0.1, 1}
	c.export(pod("orders", "a"), c.histogram(start, bounds, []uint64{5, 1, 0}, 1.5))
	c.flush(tick)

	kept, dropped := "kept-trace-id-16", "lost-trace-id-16"
	c.e.mu.Lock()
	c.e.noteKept(hexID([]byte(kept)))
	c.e.mu.Unlock()
	c.export(pod("orders", "a"), c.histogram(start, bounds, []uint64{7, 1, 1}, 6, kept, dropped))
	got := c.flush(tick)
	p := got["http.server.request.duration http.route=/orders service=orders feature=checkout"]
	if p == nil {
		t.Fatalf("got %v", got)
	}
	if p.Value != 3 || p.Sum != 4.5 || !reflect.DeepEqual(p.BucketCounts, []uint64{2, 0, 1}) || !reflect.DeepEqual(p.Bounds, bounds) {
		t.Errorf("point %v", p)
	}
	if !reflect.DeepEqual(p.ExemplarTraceIds, []string{hexID([]byte(kept))}) {
		t.Errorf("examples %v, want only the kept trace", p.ExemplarTraceIds)
	}
}

// The scale of an exponential histogram changes with its values; stored
// buckets do not, and nothing is lost.
func TestExponentialHistogramKeepsItsCount(t *testing.T) {
	for _, scale := range []int32{-1, 0, 1, 3, 8} {
		h := &metricsv1.ExponentialHistogramDataPoint{Scale: scale, ZeroCount: 2,
			Positive: &metricsv1.ExponentialHistogramDataPoint_Buckets{Offset: -3, BucketCounts: []uint64{1, 0, 4, 2}}}
		var total uint64
		for _, n := range rebucket(h) {
			total += n
		}
		if total != 9 {
			t.Errorf("scale %d: %d observations, want 9", scale, total)
		}
	}
	// 100 observations in (2^3, 2^3.5] at scale 1 land under the bound 2^3.5.
	out := rebucket(&metricsv1.ExponentialHistogramDataPoint{Scale: 1, Positive: &metricsv1.ExponentialHistogramDataPoint_Buckets{Offset: 6, BucketCounts: []uint64{100}}})
	for i, n := range out {
		if n > 0 && (exponentialBounds[i-1] > 8.01 || exponentialBounds[i] < 11.3) {
			t.Errorf("stored in (%g, %g]", exponentialBounds[i-1], exponentialBounds[i])
		}
	}
}

// Past the cap a counter's total stays right, in one series; a gauge has no
// total and is left out.
func TestAppSeriesCap(t *testing.T) {
	c := newAppClock(t, func(cfg *Config) { cfg.Metrics.AppMaxSeries = 3 })
	var metrics []*metricsv1.Metric
	for i := range 10 {
		metrics = append(metrics, c.counter("logins", c.now, 1, map[string]string{"user": fmt.Sprint(i)}))
	}
	for i := range 5 {
		metrics = append(metrics, gauge("depth", 1, map[string]string{"queue": fmt.Sprint(i)}))
	}
	c.export(pod("auth", "a"), metrics...)
	got := c.flush(tick)
	total := 0.0
	for k, p := range got {
		if !strings.HasPrefix(k, "logins") {
			t.Errorf("%s sent past the cap", k)
		}
		total += p.Value
	}
	if total != 10 || got["logins __other__=true service=auth"].GetValue() != 7 || len(got) != 4 {
		t.Errorf("total %v in %v", total, got)
	}
	if s := c.e.Snapshot(); s.MetricPointsFolded != 12 || s.MetricPointsReceived != 15 {
		t.Errorf("stats %+v", s)
	}
}

// An application that exports every minute says so on its points, so a
// chart does not draw a gap for the flushes in between.
func TestAppIntervalFollowsTheSource(t *testing.T) {
	c := newAppClock(t, nil)
	c.export(pod("orders", "a"), gauge("depth", 1, nil))
	if p := c.flush(tick)["depth instance=a service=orders"]; p.GetIntervalS() != 15 {
		t.Errorf("first interval %d", p.GetIntervalS())
	}
	c.now = c.now.Add(45 * time.Second)
	c.export(pod("orders", "a"), gauge("depth", 1, nil))
	c.e.app.start = c.now.Add(-5 * time.Second)
	if p := c.flush(10 * time.Second)["depth instance=a service=orders"]; p.GetIntervalS() != 60 {
		t.Errorf("interval %d, want the source's 60", p.GetIntervalS())
	}
}

// An application and the agent on the same beat: exports a moment before and
// after each flush still count once per interval. What arrived early is not
// lost, and more frequent exports stay where they are.
func TestAppExportsOnTheBeat(t *testing.T) {
	c := newAppClock(t, nil)
	began, start, total := c.now, c.now, 0.0
	export := func(at time.Duration) {
		c.now = start.Add(at)
		total += 10
		c.export(pod("orders", "a"), c.counter("placed", began.Add(time.Millisecond), total, nil))
	}
	var got []float64
	flush := func(n int) {
		c.now = start.Add(time.Duration(n) * tick)
		got = append(got, c.flush(0)["placed service=orders"].GetValue())
	}
	late, early := 5*time.Millisecond, -5*time.Millisecond
	for n, jitter := range []time.Duration{late, early, early, late, late, early, late} {
		// The export of beat n, then the flush of beat n, or the other way.
		if n > 0 && jitter > 0 {
			flush(n)
		}
		export(time.Duration(n)*tick + jitter)
		if n > 0 && jitter < 0 {
			flush(n)
		}
	}
	flush(7)
	flush(8)
	if want := []float64{10, 10, 10, 10, 10, 10, 10, 0}; !reflect.DeepEqual(got, want) {
		t.Errorf("per interval %v, want %v", got, want)
	}

	c = newAppClock(t, nil)
	began, start, total, got = c.now, c.now, 0, nil
	for at := 5 * time.Second; at <= 25*time.Second; at += 5 * time.Second {
		if at == 15*time.Second {
			flush(1)
		}
		export(at + time.Millisecond)
	}
	flush(2)
	if want := []float64{20, 30}; !reflect.DeepEqual(got, want) {
		t.Errorf("every 5 seconds: per interval %v, want %v", got, want)
	}
}

func TestAppLabelsAreBounded(t *testing.T) {
	labels := map[string]string{"long": strings.Repeat("x", 1000), "bad": "a\xffb"}
	for i := range 30 {
		labels[fmt.Sprintf("l%02d", i)] = "v"
	}
	m := measurement{labels: labels, kind: pb.MetricKind_METRIC_KIND_GAUGE}
	out := outputLabels(m, pod("orders", "a"))
	if len(out) != maxAppLabels || out[labelService] != "orders" || out[labelInstance] != "a" || out["bad"] != "ab" {
		t.Errorf("labels %v", out)
	}
	for k, v := range out {
		if len(v) > maxLabelValue {
			t.Errorf("%s has %d bytes", k, len(v))
		}
	}
}

func TestSplitAppMetrics(t *testing.T) {
	var metrics []*pb.AppMetric
	for m := range 3 {
		am := &pb.AppMetric{Name: fmt.Sprint("m", m)}
		for range 100 {
			am.Points = append(am.Points, &pb.AppMetricPoint{Value: 1, Labels: map[string]string{"k": strings.Repeat("v", 50)}})
		}
		metrics = append(metrics, am)
	}
	points := 0
	parts := splitAppMetrics(metrics, 5000)
	for _, part := range parts {
		size := 0
		for _, m := range part {
			size += proto.Size(m)
			points += len(m.Points)
			if m.Name == "" || len(m.Points) == 0 {
				t.Errorf("empty metric in a part: %v", m)
			}
		}
		if size > 5500 {
			t.Errorf("part of %d bytes", size)
		}
	}
	if points != 300 || len(parts) < 4 {
		t.Errorf("%d points in %d parts", points, len(parts))
	}
}

const exposition = `# HELP http_requests_total Requests served.
# TYPE http_requests_total counter
http_requests_total{code="200"} %d
# TYPE queue_depth gauge
queue_depth 4
# TYPE rpc_seconds histogram
rpc_seconds_bucket{le="0.1"} %d
rpc_seconds_bucket{le="1"} %d
rpc_seconds_bucket{le="+Inf"} %d
rpc_seconds_sum 12.5
rpc_seconds_count %[4]d
# TYPE gc_seconds summary
gc_seconds{quantile="0.5"} 0.01
gc_seconds{quantile="0.99"} NaN
gc_seconds_sum 3
gc_seconds_count 9
`

// A Prometheus endpoint, read twice: the first read is the base, the second
// counts; buckets are no longer cumulative; up says whether it answers.
func TestScrape(t *testing.T) {
	body := fmt.Sprintf(exposition, 100, 10, 15, 16)
	failing := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failing || r.URL.Path != "/internal/metrics" {
			http.Error(w, "no", http.StatusInternalServerError)
			return
		}
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()

	c := newAppClock(t, nil)
	job := ScrapeConfig{Job: "legacy", Targets: []string{strings.TrimPrefix(srv.URL, "http://")}, Path: "/internal/metrics", Labels: map[string]string{AttrFeature: "billing"}}
	job.applyDefaults()
	if err := job.validate(); err != nil {
		t.Fatal(err)
	}
	u, _ := job.targetURL(job.Targets[0])
	read := func() map[string]*pb.AppMetricPoint {
		families, err := scrape(context.Background(), srv.Client(), u, time.Second)
		if (err != nil) != failing {
			t.Fatal(err)
		}
		c.e.IngestMetrics(scrapedMetrics(job, u.Host, families, err == nil, c.now), c.now)
		return c.flush(tick)
	}
	tail := " instance=" + u.Host + " service=legacy feature=billing"
	up, depth, median := "up"+tail, "queue_depth"+tail, "gc_seconds instance="+u.Host+" quantile=0.5 service=legacy feature=billing"
	wantValues(t, read(), map[string]float64{up: 1, depth: 4, median: 0.01})

	body = fmt.Sprintf(exposition, 130, 12, 20, 22)
	got := read()
	wantValues(t, got, map[string]float64{up: 1, depth: 4, median: 0.01,
		"http_requests_total code=200 service=legacy feature=billing": 30,
		"rpc_seconds service=legacy feature=billing":                  6,
	})
	if h := got["rpc_seconds service=legacy feature=billing"]; !reflect.DeepEqual(h.GetBucketCounts(), []uint64{2, 3, 1}) || !reflect.DeepEqual(h.GetBounds(), []float64{0.1, 1}) {
		t.Errorf("histogram %v", h)
	}

	failing = true
	wantValues(t, read(), map[string]float64{up: 0})
}

func TestScrapedUnits(t *testing.T) {
	for _, c := range []struct {
		name, declared string
		kind           dto.MetricType
		want           string
	}{
		{"http_request_duration_seconds", "", dto.MetricType_HISTOGRAM, "s"},
		{"node_cpu_seconds_total", "", dto.MetricType_COUNTER, "s"},
		{"node_memory_free_bytes", "", dto.MetricType_GAUGE, "By"},
		{"process_start_time_seconds", "", dto.MetricType_GAUGE, ""},
		{"http_requests_total", "", dto.MetricType_COUNTER, ""},
		{"up", "", dto.MetricType_GAUGE, ""},
		{"lag", "seconds", dto.MetricType_GAUGE, "s"},
		{"power", "watts", dto.MetricType_GAUGE, "watts"},
	} {
		f := &dto.MetricFamily{Name: &c.name, Type: &c.kind, Unit: &c.declared}
		if got := scrapedUnit(f); got != c.want {
			t.Errorf("%s: unit %q, want %q", c.name, got, c.want)
		}
	}
}

func TestScrapeConfig(t *testing.T) {
	t.Setenv("FEATURETRACE_AGENT_SCRAPE", "api=api:9090, api=https://api2/custom, db=db:9187")
	cfg, err := Load("no-such-file.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Metrics.Scrape) != 2 || len(cfg.Metrics.Scrape[0].Targets) != 2 || cfg.Metrics.Scrape[1].Interval != defaultScrapeEvery {
		t.Errorf("jobs %+v", cfg.Metrics.Scrape)
	}
	for target, want := range map[string]string{"api:9090": "http://api:9090/metrics", "https://api2/custom": "https://api2/custom"} {
		if u, err := cfg.Metrics.Scrape[0].targetURL(target); err != nil || u.String() != want {
			t.Errorf("%s is read at %v, want %s (%v)", target, u, want, err)
		}
	}
	for _, bad := range []string{"api", "=x:1", "api=ftp://x"} {
		t.Setenv("FEATURETRACE_AGENT_SCRAPE", bad)
		if _, err := Load("no-such-file.yaml"); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

// What an SDK posts to /v1/metrics, in OTLP/JSON with hex trace ids.
func TestOTLPMetricsOverHTTP(t *testing.T) {
	c := newAppClock(t, nil)
	body := fmt.Sprintf(`{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"web"}}]},
		"scopeMetrics":[{"metrics":[{"name":"orders.placed","unit":"{order}","sum":{"aggregationTemporality":2,"isMonotonic":true,
		"dataPoints":[{"asInt":"3","startTimeUnixNano":"%d","timeUnixNano":"%d","exemplars":[{"traceId":"4bf92f3577b34da6a3ce929d0e0e4736","spanId":"00f067aa0ba902b7","asInt":"1","timeUnixNano":"1"}]}]}}]}]}]}`,
		c.now.UnixNano(), c.now.UnixNano()+1)
	c.e.noteKept("4bf92f3577b34da6a3ce929d0e0e4736")
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/metrics", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	c.e.handleOTLPMetrics(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	p := c.flush(tick)["orders.placed service=web"]
	if p.GetValue() != 3 || !reflect.DeepEqual(p.GetExemplarTraceIds(), []string{"4bf92f3577b34da6a3ce929d0e0e4736"}) {
		t.Errorf("point %v", p)
	}
}

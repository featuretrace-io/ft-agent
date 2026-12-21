package agent

import (
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"

	pb "featuretrace.io/agent/internals/ingestpb"
)

// RED metrics measured before sampling (FeatureTrace roadmap 06).
//
// Every entry span (server and consumer spans, and root spans) counts once,
// when its trace is decided, kept or not:
//
//	requests     {feature, service, version, route, status_class, edge}
//	errors       {feature, service, version, route, edge}
//	duration_ms  {feature, service, version, route, edge}  histogram over durationBoundsMs
//
// version is the resource's service.version, when the application sets it
// (OTEL_RESOURCE_ATTRIBUTES=service.version=2.4.1): FeatureTrace takes the
// first time it sees a version as a deploy, and compares before and after.
//
// edge="true" marks an entry span whose parent is not in the trace as the
// agent sees it: where the request came in. A request that crosses four
// services is four entry spans and one edge, so a feature's request count
// is its edge spans, and each service's is all of them.
//
// error_signatures counts failures by signature (signatures.go).
//
// and every decided trace counts once by its primary feature:
//
//	traces_kept     {rule}
//	traces_dropped  {rule: ""}
//
// The engine flushes the counts as deltas every metrics.interval. Health in
// FeatureTrace is read from these, not from kept rows, so it stays right
// whatever the policy drops.
const (
	metricRequests      = "requests"
	metricErrors        = "errors"
	metricDuration      = "duration_ms"
	metricTracesKept    = "traces_kept"
	metricTracesDropped = "traces_dropped"

	// otherRoute takes the routes past metrics.max_series.
	otherRoute = "__other__"
	maxRoute   = 128
	maxVersion = 64
	exemplars  = 5
)

// durationBoundsMs are the histogram's upper bounds in milliseconds; the
// last bucket is everything above. FeatureTrace stores the same list
// (model.DurationBoundsMs): change both together.
var durationBoundsMs = []float64{
	5, 10, 15, 25, 35, 50, 75, 100, 150, 250, 350, 500, 750,
	1000, 1500, 2500, 5000, 10000, 30000, 60000,
}

type seriesKey struct {
	metric, feature, service, version, route, statusClass, rule string
	edge                                                        bool
	// Of error_signatures only.
	signature, typ, message, frame, kind string
}

type exemplar struct {
	traceID string
	score   float64 // errors first, then the slowest
}

type accumulator struct {
	value     float64
	buckets   []uint64
	sum       float64
	exemplars []exemplar
}

// redAggregator holds one interval's counts. The engine calls it under its
// lock.
type redAggregator struct {
	start     time.Time
	maxSeries int
	series    map[seriesKey]*accumulator
	folded    int64 // series folded into __other__ since the start
	// signatures are those the interval counts; foldedSignatures counted
	// under otherSignature since the start.
	signatures       map[string]bool
	foldedSignatures int64
}

func newRedAggregator(now time.Time, maxSeries int) *redAggregator {
	return &redAggregator{start: now, maxSeries: maxSeries, series: map[seriesKey]*accumulator{}, signatures: map[string]bool{}}
}

func (a *redAggregator) get(k seriesKey) *accumulator {
	if acc, ok := a.series[k]; ok {
		return acc
	}
	if len(a.series) >= a.maxSeries && k.route != "" && k.route != otherRoute {
		a.folded++
		k.route = otherRoute
		if acc, ok := a.series[k]; ok {
			return acc
		}
	}
	acc := &accumulator{}
	a.series[k] = acc
	return acc
}

func (acc *accumulator) addExemplar(traceID string, score float64) {
	if traceID == "" {
		return
	}
	for _, e := range acc.exemplars {
		if e.traceID == traceID {
			return
		}
	}
	if len(acc.exemplars) < exemplars {
		acc.exemplars = append(acc.exemplars, exemplar{traceID, score})
		return
	}
	low := 0
	for i, e := range acc.exemplars {
		if e.score < acc.exemplars[low].score {
			low = i
		}
	}
	if score > acc.exemplars[low].score {
		acc.exemplars[low] = exemplar{traceID, score}
	}
}

// request is what one entry span contributes.
type request struct {
	feature, service, version, route, statusClass string
	failed                                        bool
	edge                                          bool
	durationMs                                    float64
	traceID                                       string // set when the trace is kept
}

func (a *redAggregator) observeRequest(r request) {
	score := r.durationMs
	if r.failed {
		score += 1e9
	}
	req := a.get(seriesKey{metric: metricRequests, feature: r.feature, service: r.service, version: r.version, route: r.route, statusClass: r.statusClass, edge: r.edge})
	req.value++
	if r.failed {
		e := a.get(seriesKey{metric: metricErrors, feature: r.feature, service: r.service, version: r.version, route: r.route, edge: r.edge})
		e.value++
		e.addExemplar(r.traceID, score)
	}
	d := a.get(seriesKey{metric: metricDuration, feature: r.feature, service: r.service, version: r.version, route: r.route, edge: r.edge})
	if d.buckets == nil {
		d.buckets = make([]uint64, len(durationBoundsMs)+1)
	}
	d.buckets[bucketOf(r.durationMs)]++
	d.value++
	d.sum += r.durationMs
	d.addExemplar(r.traceID, score)
}

func (a *redAggregator) observeTrace(feature string, kept bool, rule, traceID string, failed bool) {
	metric := metricTracesDropped
	if kept {
		metric = metricTracesKept
	} else {
		rule = ""
	}
	acc := a.get(seriesKey{metric: metric, feature: feature, rule: rule})
	acc.value++
	if kept {
		score := 0.0
		if failed {
			score = 1
		}
		acc.addExemplar(traceID, score)
	}
}

// observeFailure counts one failure of a trace under its signature.
// traceID is set when the trace is kept.
func (a *redAggregator) observeFailure(f failure, traceID string) {
	k := seriesKey{metric: metricErrorSignatures, feature: f.feature, service: f.service, version: f.version,
		signature: f.id(), typ: f.typ, message: f.message, frame: f.frame, kind: f.kind}
	if !a.signatures[k.signature] && len(a.signatures) >= maxSignatures {
		a.foldedSignatures++
		k = seriesKey{metric: metricErrorSignatures, feature: f.feature, service: f.service, version: f.version,
			signature: otherSignature, message: "more signatures in one interval than the agent counts"}
	}
	a.signatures[k.signature] = true
	acc := a.get(k)
	acc.value++
	acc.addExemplar(traceID, 0)
}

func bucketOf(ms float64) int {
	return sort.SearchFloat64s(durationBoundsMs, ms)
}

// flush returns the interval's points and starts the next interval.
func (a *redAggregator) flush(now time.Time) []*pb.MetricPoint {
	if len(a.series) == 0 {
		a.start = now
		a.signatures = map[string]bool{}
		return nil
	}
	interval := uint32(now.Sub(a.start).Round(time.Second) / time.Second)
	if interval == 0 {
		interval = 1
	}
	points := make([]*pb.MetricPoint, 0, len(a.series))
	for k, acc := range a.series {
		labels := map[string]string{}
		if k.service != "" {
			labels["service"] = k.service
		}
		if k.version != "" {
			labels["version"] = k.version
		}
		if k.route != "" {
			labels["route"] = k.route
		}
		if k.statusClass != "" {
			labels["status_class"] = k.statusClass
		}
		if k.metric == metricTracesKept || k.metric == metricTracesDropped {
			labels["rule"] = k.rule
		}
		if k.edge {
			labels["edge"] = "true"
		}
		for name, v := range map[string]string{"signature": k.signature, "type": k.typ, "message": k.message, "frame": k.frame, "kind": k.kind} {
			if v != "" {
				labels[name] = v
			}
		}
		p := &pb.MetricPoint{
			Metric:      k.metric,
			StartTimeNs: a.start.UnixNano(),
			IntervalS:   interval,
			Feature:     k.feature,
			Labels:      labels,
			Value:       acc.value,
			Sum:         acc.sum,
		}
		if acc.buckets != nil {
			p.BucketCounts = acc.buckets
		}
		sort.Slice(acc.exemplars, func(i, j int) bool { return acc.exemplars[i].score > acc.exemplars[j].score })
		for _, e := range acc.exemplars {
			p.ExemplarTraceIds = append(p.ExemplarTraceIds, e.traceID)
		}
		points = append(points, p)
	}
	sort.Slice(points, func(i, j int) bool {
		if points[i].Metric != points[j].Metric {
			return points[i].Metric < points[j].Metric
		}
		return points[i].Feature < points[j].Feature
	})
	a.series = map[seriesKey]*accumulator{}
	a.signatures = map[string]bool{}
	a.start = now
	return points
}

// ── What a span says ────────────────────────────────────────────────

// isEntry reports whether a span is a request into a service: a server or
// consumer span, or a root span that is not an outgoing call.
// spanIDs are the ids of the spans the agent holds for one trace.
func spanIDs(spans []heldSpan) map[string]bool {
	ids := make(map[string]bool, len(spans))
	for i := range spans {
		ids[string(spans[i].span.GetSpanId())] = true
	}
	return ids
}

// isEdge: an entry span whose parent the agent does not hold for this
// trace (a root, or called from outside what this agent sees). With held
// nil (a late span, its trace already gone) only a root is an edge.
func isEdge(span *tracev1.Span, held map[string]bool) bool {
	parent := span.GetParentSpanId()
	if len(parent) == 0 {
		return true
	}
	return held != nil && !held[string(parent)]
}

func isEntry(span *tracev1.Span) bool {
	switch span.GetKind() {
	case tracev1.Span_SPAN_KIND_SERVER, tracev1.Span_SPAN_KIND_CONSUMER:
		return true
	case tracev1.Span_SPAN_KIND_CLIENT, tracev1.Span_SPAN_KIND_PRODUCER:
		return false
	}
	return len(span.GetParentSpanId()) == 0
}

var (
	idSegment = regexp.MustCompile(`/(?:[0-9]+|[0-9a-fA-F]{8,}|[0-9a-fA-F-]{36})(?:/|$)`)
)

// routeOf is the span's route, low in cardinality: http.route when the
// instrumentation sets it, else the span name with ids in paths folded.
func routeOf(name string, attrs map[string]string) string {
	route := attrs["http.route"]
	if route == "" {
		route = attrs["messaging.destination.name"]
	}
	if route == "" {
		route = name
		for idSegment.MatchString(route) {
			route = idSegment.ReplaceAllStringFunc(route, func(m string) string {
				if strings.HasSuffix(m, "/") {
					return "/{id}/"
				}
				return "/{id}"
			})
		}
	}
	if len(route) > maxRoute {
		route = route[:maxRoute]
	}
	return route
}

// versionOf is the service's version, cut to maxVersion.
func versionOf(res, attrs map[string]string) string {
	v := strings.TrimSpace(first(res["service.version"], attrs["service.version"]))
	if len(v) > maxVersion {
		v = v[:maxVersion]
	}
	return v
}

// statusOf is the span's status class (2xx to 5xx for HTTP, else ok or
// error) and whether it failed: an error status, or HTTP 5xx.
func statusOf(span *tracev1.Span, attrs map[string]string) (string, bool) {
	failed := span.GetStatus().GetCode() == tracev1.Status_STATUS_CODE_ERROR
	code := attrs["http.response.status_code"]
	if code == "" {
		code = attrs["http.status_code"]
	}
	if n, err := strconv.Atoi(code); err == nil && n >= 100 && n < 600 {
		if n >= 500 {
			failed = true
		}
		return strconv.Itoa(n/100) + "xx", failed
	}
	if failed {
		return "error", true
	}
	return "ok", false
}

func spanDurationMs(span *tracev1.Span) float64 {
	start, end := span.GetStartTimeUnixNano(), span.GetEndTimeUnixNano()
	if end <= start {
		return 0
	}
	return float64(end-start) / 1e6
}

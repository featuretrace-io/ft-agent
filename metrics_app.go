package agent

import (
	"context"
	"log"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"

	pb "featuretrace.io/agent/internals/ingestpb"
	"featuretrace.io/agent/internals/output"
)

// Application metrics (FeatureTrace roadmap 06): what services measure
// themselves, sent over OTLP or scraped from a Prometheus endpoint.
//
// They are never sampled. Each flush sends one point per series:
//
//	counter    the increase over the interval. Running totals (OTLP's default,
//	           and all Prometheus has) become increases here, so a restart is
//	           not a drop and the backend only ever sums.
//	gauge      the last value, with the instance it came from
//	histogram  the observations per bucket, over the application's own bounds
//
// Counters and histograms of a service's instances are added up: their
// instance is not a label. A gauge of two instances cannot be added without
// being asked to, so it keeps its instance.
const (
	labelService  = "service"
	labelInstance = "instance"
	// overflowLabel marks the series that takes a metric's counts past
	// metrics.app_max_series.
	overflowLabel = "__other__"

	maxAppLabels    = 16
	maxLabelValue   = 256
	maxMetricName   = 255
	maxDescription  = 1024
	maxBounds       = 200
	maxAppInterval  = time.Hour
	appPayloadBytes = 1 << 20

	// totalsPerSeries: a series sent may add up the totals of this many
	// instances. It bounds the totals kept in memory.
	totalsPerSeries = 10
	// forgetAfter is how long a silent series or source is remembered.
	forgetAfter = time.Hour
	// settledAfter is how long a source must have been sending before a
	// series new to the agent is taken as new to the application too. One
	// export may arrive as several requests.
	settledAfter = 5 * time.Second
	// keptFor is how long the id of a kept trace can still be an example:
	// longer than OpenTelemetry SDKs' default export interval (60 s).
	keptFor = 2 * time.Minute
	maxKept = 50_000
	// exampleCandidates are trace ids held per series until the flush, when
	// those of dropped traces are left out.
	exampleCandidates = 20
)

// appMetricsExporter sends the application metrics of one interval.
type appMetricsExporter interface {
	SendAppMetrics(ctx context.Context, metrics []*pb.AppMetric) error
}

// measurement is one OTLP data point, whatever its type.
type measurement struct {
	name, unit, description string
	kind                    pb.MetricKind
	labels                  map[string]string
	feature                 string

	source   string // the resource that measured it
	instance bool   // the resource names its instance, so source is one process
	id       string // the series as the application sees it

	// running: value is a total since start, not an increase.
	running bool
	start   uint64
	at      uint64

	value    float64
	bounds   []float64
	buckets  []uint64
	sum      float64
	examples []exemplar
}

// runningTotal is the last total a series reported.
type runningTotal struct {
	at      uint64
	value   float64
	sum     float64
	buckets []uint64
	seen    time.Time
}

type appSource struct {
	first, last time.Time
	period      time.Duration // between its last two exports

	// slot is the interval its last export counts in, and since the time of
	// the first export that did.
	slot  int64
	since time.Time
}

// appSeries is one series of the interval, as it is sent.
type appSeries struct {
	name, unit, description string
	kind                    pb.MetricKind
	feature                 string
	labels                  map[string]string
	period                  time.Duration

	value    float64
	at       uint64
	bounds   []float64
	buckets  []uint64
	sum      float64
	examples []exemplar
}

// appAggregator holds the application metrics of one interval, and the
// running totals needed to turn the next ones into increases.
type appAggregator struct {
	mu        sync.Mutex
	born      time.Time
	start     time.Time
	every     time.Duration // between flushes
	slot      int64         // the number of this interval
	maxSeries int
	sources   map[string]*appSource
	totals    map[string]*runningTotal
	series    map[string]*appSeries
	// next is what already arrived for the interval after this one.
	next map[string]*appSeries

	received int64 // data points, since the start
	active   int   // series of the last flush
	folded   int64 // points over the cap, since the last flush
	foldedAl int64 // the same, since the start
	refused  int64 // points that cannot be sent, since the last flush
}

func newAppAggregator(now time.Time, maxSeries int, every time.Duration) *appAggregator {
	return &appAggregator{
		born: now, start: now, every: every, maxSeries: maxSeries,
		sources: map[string]*appSource{},
		totals:  map[string]*runningTotal{},
		series:  map[string]*appSeries{},
		next:    map[string]*appSeries{},
	}
}

// IngestMetrics takes the metrics of one OTLP export, or of one scrape.
func (p *Engine) IngestMetrics(req *colmetricspb.ExportMetricsServiceRequest, now time.Time) {
	if len(req.GetResourceMetrics()) == 0 {
		return
	}
	if p.otlpQueue != nil {
		p.queueOTLP(signalURL(p.cfg.Upstream, "v1/metrics"), req)
	}
	if !p.appOn() {
		return
	}
	p.app.mu.Lock()
	defer p.app.mu.Unlock()
	for _, rm := range req.GetResourceMetrics() {
		resource := map[string]string{}
		collectAttrs(resource, rm.GetResource().GetAttributes())
		source := labelKey(resource)
		_, named := resource["service.instance.id"]
		p.app.arrived(source, now)
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				for _, d := range measurementsOf(m) {
					p.app.received++
					attrs := map[string]string{}
					for k, v := range resource {
						attrs[k] = v
					}
					collectAttrs(attrs, d.attributes)
					d.feature = p.ownFeature(d.attributes, rm.GetResource().GetAttributes(), attrs).name
					d.source, d.instance = source, named
					d.id = strings.Join([]string{source, sm.GetScope().GetName(), d.name, labelKey(d.labels)}, "\x00")
					p.app.add(d.measurement, resource, now)
				}
			}
		}
	}
}

// arrived notes an export of a source, how long after the one before, and
// the interval it counts in.
//
// An application usually exports as often as the agent flushes. When both
// happen at about the same moment, one interval would get two exports and
// another none, and a steady rate would look like a saw. So an export a whole
// interval after one that is already counted here is the next interval's.
func (a *appAggregator) arrived(source string, now time.Time) {
	s := a.sources[source]
	if s == nil {
		a.sources[source] = &appSource{first: now, last: now, slot: a.slot, since: now}
		return
	}
	since := now.Sub(s.last)
	if since < time.Second {
		return // the rest of the same export
	}
	s.period, s.last = since, now
	switch {
	case s.slot < a.slot:
		s.slot, s.since = a.slot, now
	case s.slot == a.slot && now.Sub(s.since) >= a.every*9/10:
		s.slot, s.since = a.slot+1, now
	}
}

// add counts one measurement in its series of this interval.
func (a *appAggregator) add(m measurement, resource map[string]string, now time.Time) {
	if m.name == "" || len(m.name) > maxMetricName || !finite(m.value) || !finite(m.sum) ||
		len(m.bounds) > maxBounds || (m.kind == pb.MetricKind_METRIC_KIND_HISTOGRAM && len(m.buckets) != len(m.bounds)+1) {
		a.refused++
		return
	}
	if m.running && !a.increase(&m, now) {
		return
	}
	if m.kind != pb.MetricKind_METRIC_KIND_GAUGE && (m.value <= 0) {
		return // nothing happened, or a counter that went down
	}

	src, into := a.sources[m.source], a.series
	if src != nil && src.slot > a.slot {
		into = a.next
	}
	labels := outputLabels(m, resource)
	key := seriesKeyOf(m, labels)
	s := into[key]
	if s == nil && len(into) >= a.maxSeries {
		a.folded++
		a.foldedAl++
		if m.kind == pb.MetricKind_METRIC_KIND_GAUGE {
			return // values of different things do not add up
		}
		m.feature, m.examples = "", nil
		labels = map[string]string{overflowLabel: "true"}
		if service := resource["service.name"]; service != "" {
			labels[labelService] = clip(service, maxLabelValue)
		}
		key = seriesKeyOf(m, labels)
		s = into[key]
	}
	if s == nil {
		s = &appSeries{name: m.name, unit: clip(m.unit, 64), description: clip(m.description, maxDescription),
			kind: m.kind, feature: clip(m.feature, maxLabelValue), labels: labels, bounds: m.bounds}
		into[key] = s
	}
	if src != nil && src.period > s.period {
		s.period = src.period
	}
	switch m.kind {
	case pb.MetricKind_METRIC_KIND_GAUGE:
		if m.at >= s.at {
			s.value, s.at = m.value, m.at
		}
	case pb.MetricKind_METRIC_KIND_HISTOGRAM:
		if s.buckets == nil {
			s.buckets = make([]uint64, len(m.buckets))
		}
		for i, c := range m.buckets {
			s.buckets[i] += c
		}
		s.value += m.value
		s.sum += m.sum
	default:
		s.value += m.value
	}
	for _, e := range m.examples {
		s.example(e)
	}
}

// example holds a trace id until the flush. Past the limit the ones with
// the largest values stay.
func (s *appSeries) example(e exemplar) {
	low := 0
	for i, have := range s.examples {
		if have.traceID == e.traceID {
			s.examples[i].score = max(have.score, e.score)
			return
		}
		if have.score < s.examples[low].score {
			low = i
		}
	}
	if len(s.examples) < exampleCandidates {
		s.examples = append(s.examples, e)
	} else if e.score > s.examples[low].score {
		s.examples[low] = e
	}
}

// increase turns a running total into the increase since the last one the
// series reported. It answers false when there is nothing to count yet.
//
// The first total of a series counts in full when all of it is new: it
// started after the agent did, or its process was already reporting without
// it. Otherwise part of it was counted by an earlier agent, or happened long
// ago, and it is only the base of the next increase.
func (a *appAggregator) increase(m *measurement, now time.Time) bool {
	// A process that restarts, and a replica that does not name its
	// instance, have another start: their totals are kept apart.
	id := m.id + "\x00" + strconv.FormatUint(m.start, 10)
	last := a.totals[id]
	if last == nil {
		if len(a.totals) >= a.maxSeries*totalsPerSeries {
			a.folded++
			a.foldedAl++
			return false
		}
		a.totals[id] = totalOf(m, now)
		if m.start > 0 && m.start >= uint64(a.born.UnixNano()) {
			return true
		}
		src := a.sources[m.source]
		return m.instance && src != nil && now.Sub(src.first) >= settledAfter
	}
	if m.at > 0 && m.at <= last.at {
		return false // sent again, or late: already counted
	}
	before := *last
	*last = *totalOf(m, now)
	if m.value < before.value || len(m.buckets) != len(before.buckets) {
		return true // started again from zero
	}
	m.value -= before.value
	m.sum -= before.sum
	if len(m.buckets) > 0 {
		grown := make([]uint64, len(m.buckets))
		for i, c := range m.buckets {
			if c > before.buckets[i] {
				grown[i] = c - before.buckets[i]
			}
		}
		m.buckets = grown
	}
	return true
}

func totalOf(m *measurement, now time.Time) *runningTotal {
	return &runningTotal{at: m.at, value: m.value, sum: m.sum, buckets: m.buckets, seen: now}
}

// flush returns the interval's series and starts the next interval. kept
// says whether a trace is stored, so an example always opens.
func (a *appAggregator) flush(now time.Time, kept func(traceID string) bool) []*pb.AppMetric {
	a.mu.Lock()
	defer a.mu.Unlock()
	for id, t := range a.totals {
		if now.Sub(t.seen) > forgetAfter {
			delete(a.totals, id)
		}
	}
	for id, s := range a.sources {
		if now.Sub(s.last) > forgetAfter {
			delete(a.sources, id)
		}
	}
	start, interval, series := a.start, now.Sub(a.start), a.series
	a.start, a.slot = now, a.slot+1
	a.series, a.next = a.next, map[string]*appSeries{}
	a.active = len(series)
	if len(series) == 0 {
		return nil
	}

	keys := make([]string, 0, len(series))
	for k := range series {
		keys = append(keys, k)
	}
	sort.Strings(keys) // by name first, so a metric's series are together
	var out []*pb.AppMetric
	for _, k := range keys {
		s := series[k]
		last := len(out) - 1
		if last < 0 || out[last].Name != s.name || out[last].Kind != s.kind || out[last].Unit != s.unit {
			out = append(out, &pb.AppMetric{Name: s.name, Kind: s.kind, Unit: s.unit, Description: s.description})
			last++
		}
		pt := &pb.AppMetricPoint{
			StartTimeNs: start.UnixNano(),
			// A source that exports less often than the agent flushes has a
			// point only in some intervals. The interval says how often, so
			// charts do not draw the gaps.
			IntervalS: seconds(max(interval, s.period)),
			Feature:   s.feature, Labels: s.labels,
			Value: s.value, Bounds: s.bounds, BucketCounts: s.buckets, Sum: s.sum,
		}
		sort.Slice(s.examples, func(i, j int) bool { return s.examples[i].score > s.examples[j].score })
		for _, e := range s.examples {
			if len(pt.ExemplarTraceIds) < exemplars && kept(e.traceID) {
				pt.ExemplarTraceIds = append(pt.ExemplarTraceIds, e.traceID)
			}
		}
		out[last].Points = append(out[last].Points, pt)
	}
	return out
}

func seconds(d time.Duration) uint32 {
	s := min(d, maxAppInterval).Round(time.Second) / time.Second
	return uint32(max(s, 1))
}

// appOn: application metrics are taken (a FeatureTrace destination that
// takes them).
func (p *Engine) appOn() bool {
	return p.app != nil && !p.appOff.Load()
}

// flushAppMetrics sends the application metrics of the interval.
func (p *Engine) flushAppMetrics(now time.Time) {
	if !p.appOn() {
		return
	}
	p.mu.Lock()
	kept := make(map[string]bool, len(p.keptTraces))
	for id, at := range p.keptTraces {
		if now.Sub(at) > keptFor {
			delete(p.keptTraces, id)
			continue
		}
		kept[id] = true
	}
	p.mu.Unlock()
	metrics := p.app.flush(now, func(id string) bool { return kept[id] })

	p.app.mu.Lock()
	folded, refused := p.app.folded, p.app.refused
	p.app.folded, p.app.refused = 0, 0
	p.app.mu.Unlock()
	if folded > 0 {
		log.Printf("featuretrace-agent metrics: %d points over metrics.app_max_series (%d): counters and histograms are added up under %s, gauges are dropped", folded, p.cfg.Metrics.AppMaxSeries, overflowLabel)
	}
	if refused > 0 {
		log.Printf("featuretrace-agent metrics: %d points left out (not a number, no name, or more than %d buckets)", refused, maxBounds)
	}
	for _, part := range splitAppMetrics(metrics, appPayloadBytes) {
		size := 0
		for _, m := range part {
			size += proto.Size(m)
		}
		exporter := p.appMetrics
		p.featuretraceQueue.push(exportJob{size: size, send: func(ctx context.Context) error {
			err := exporter.SendAppMetrics(ctx, part)
			if status.Code(err) == codes.Unimplemented && p.appOff.CompareAndSwap(false, true) {
				log.Printf("featuretrace-agent: this FeatureTrace backend does not take application metrics; no longer collecting them")
			}
			if err != nil && output.Permanent(err) {
				return permanentError{err}
			}
			return err
		}})
	}
}

// splitAppMetrics parts metrics into calls of about limit bytes.
func splitAppMetrics(metrics []*pb.AppMetric, limit int) [][]*pb.AppMetric {
	var parts [][]*pb.AppMetric
	var part []*pb.AppMetric
	size := 0
	for _, m := range metrics {
		head := func() *pb.AppMetric {
			return &pb.AppMetric{Name: m.Name, Kind: m.Kind, Unit: m.Unit, Description: m.Description}
		}
		cur := head()
		for _, pt := range m.Points {
			n := proto.Size(pt)
			if size+n > limit && size > 0 {
				if len(cur.Points) > 0 {
					part = append(part, cur)
				}
				parts = append(parts, part)
				part, size, cur = nil, 0, head()
			}
			cur.Points = append(cur.Points, pt)
			size += n
		}
		if len(cur.Points) > 0 {
			part = append(part, cur)
		}
	}
	if len(part) > 0 {
		parts = append(parts, part)
	}
	return parts
}

// noteKept remembers a stored trace for the examples of the metrics that
// were measured on it. Called under the engine's lock.
func (p *Engine) noteKept(traceID string) {
	if traceID != "" && p.appOn() && len(p.keptTraces) < maxKept {
		p.keptTraces[traceID] = p.now()
	}
}

// ── Labels ──────────────────────────────────────────────────────────

// outputLabels are the labels a series is sent with: the application's own,
// its service and, for a gauge, its instance.
func outputLabels(m measurement, resource map[string]string) map[string]string {
	fixed := map[string]string{}
	if service := resource["service.name"]; service != "" {
		fixed[labelService] = service
	}
	if m.kind == pb.MetricKind_METRIC_KIND_GAUGE {
		if i := first(resource["service.instance.id"], resource["k8s.pod.name"], resource["host.name"], resource["container.id"]); i != "" {
			fixed[labelInstance] = i
		}
	}
	names := make([]string, 0, len(m.labels))
	for k := range m.labels {
		if _, taken := fixed[k]; !taken && k != "" && len(k) <= maxLabelValue {
			names = append(names, k)
		}
	}
	// Past the limit labels are left out by name, always the same ones, so
	// counts still add up.
	sort.Strings(names)
	names = names[:min(len(names), maxAppLabels-len(fixed))]
	out := make(map[string]string, len(names)+len(fixed))
	for _, k := range names {
		out[strings.ToValidUTF8(k, "?")] = clip(m.labels[k], maxLabelValue)
	}
	for k, v := range fixed {
		out[k] = clip(v, maxLabelValue)
	}
	return out
}

func labelKey(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte(1)
		b.WriteString(labels[k])
		b.WriteByte(2)
	}
	return b.String()
}

func seriesKeyOf(m measurement, labels map[string]string) string {
	var b strings.Builder
	for _, s := range []string{m.name, strconv.Itoa(int(m.kind)), m.unit, m.feature, labelKey(labels)} {
		b.WriteString(s)
		b.WriteByte(0)
	}
	for _, v := range m.bounds {
		b.WriteString(strconv.FormatFloat(v, 'g', -1, 64))
		b.WriteByte(3)
	}
	return b.String()
}

// clip makes s valid text of at most n bytes.
func clip(s string, n int) string {
	if len(s) > n {
		s = s[:n]
	}
	return strings.ToValidUTF8(s, "")
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

// ── OTLP data points ────────────────────────────────────────────────

type dataPoint struct {
	measurement
	attributes []*commonv1.KeyValue
}

const noValue = uint32(metricsv1.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK)

// measurementsOf reads the data points of one OTLP metric. A counter that
// can go down (an up-down counter) is a gauge here: its total is what is
// read, not how it changed.
func measurementsOf(m *metricsv1.Metric) []dataPoint {
	base := measurement{name: strings.ToValidUTF8(strings.TrimSpace(m.GetName()), "?"), unit: m.GetUnit(), description: m.GetDescription()}
	var out []dataPoint
	point := func(name string, kind pb.MetricKind, attrs []*commonv1.KeyValue, start, at uint64, running bool) *dataPoint {
		d := dataPoint{measurement: base, attributes: attrs}
		d.name, d.kind, d.start, d.at, d.running = name, kind, start, at, running
		d.labels = map[string]string{}
		collectAttrs(d.labels, attrs)
		// The feature is a field of its own.
		delete(d.labels, AttrFeature)
		delete(d.labels, attrFeatureShort)
		out = append(out, d)
		return &out[len(out)-1]
	}
	switch data := m.GetData().(type) {
	case *metricsv1.Metric_Gauge:
		for _, n := range data.Gauge.GetDataPoints() {
			if n.GetFlags()&noValue == 0 {
				point(base.name, pb.MetricKind_METRIC_KIND_GAUGE, n.GetAttributes(), 0, n.GetTimeUnixNano(), false).value = numberOf(n)
			}
		}
	case *metricsv1.Metric_Sum:
		running := data.Sum.GetAggregationTemporality() != metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA
		for _, n := range data.Sum.GetDataPoints() {
			if n.GetFlags()&noValue != 0 {
				continue
			}
			if !data.Sum.GetIsMonotonic() {
				if running { // the changes of an up-down counter alone say nothing about its level
					point(base.name, pb.MetricKind_METRIC_KIND_GAUGE, n.GetAttributes(), 0, n.GetTimeUnixNano(), false).value = numberOf(n)
				}
				continue
			}
			d := point(base.name, pb.MetricKind_METRIC_KIND_COUNTER, n.GetAttributes(), n.GetStartTimeUnixNano(), n.GetTimeUnixNano(), running)
			d.value, d.examples = numberOf(n), examplesOf(n.GetExemplars())
		}
	case *metricsv1.Metric_Histogram:
		running := data.Histogram.GetAggregationTemporality() != metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA
		for _, h := range data.Histogram.GetDataPoints() {
			if h.GetFlags()&noValue != 0 {
				continue
			}
			d := point(base.name, pb.MetricKind_METRIC_KIND_HISTOGRAM, h.GetAttributes(), h.GetStartTimeUnixNano(), h.GetTimeUnixNano(), running)
			d.value, d.sum, d.examples = float64(h.GetCount()), h.GetSum(), examplesOf(h.GetExemplars())
			d.bounds, d.buckets = h.GetExplicitBounds(), h.GetBucketCounts()
			if len(d.buckets) == 0 {
				d.bounds, d.buckets = nil, []uint64{h.GetCount()}
			}
		}
	case *metricsv1.Metric_ExponentialHistogram:
		running := data.ExponentialHistogram.GetAggregationTemporality() != metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA
		for _, h := range data.ExponentialHistogram.GetDataPoints() {
			if h.GetFlags()&noValue != 0 {
				continue
			}
			d := point(base.name, pb.MetricKind_METRIC_KIND_HISTOGRAM, h.GetAttributes(), h.GetStartTimeUnixNano(), h.GetTimeUnixNano(), running)
			d.value, d.sum, d.examples = float64(h.GetCount()), h.GetSum(), examplesOf(h.GetExemplars())
			d.bounds, d.buckets = exponentialBounds, rebucket(h)
		}
	case *metricsv1.Metric_Summary:
		// Quantiles of different instances or intervals cannot be combined:
		// they are gauges. The count and the sum are counters.
		for _, s := range data.Summary.GetDataPoints() {
			if s.GetFlags()&noValue != 0 {
				continue
			}
			attrs, start, at := s.GetAttributes(), s.GetStartTimeUnixNano(), s.GetTimeUnixNano()
			count := point(base.name+"_count", pb.MetricKind_METRIC_KIND_COUNTER, attrs, start, at, true)
			count.value, count.unit = float64(s.GetCount()), ""
			point(base.name+"_sum", pb.MetricKind_METRIC_KIND_COUNTER, attrs, start, at, true).value = s.GetSum()
			for _, q := range s.GetQuantileValues() {
				if finite(q.GetValue()) { // Prometheus says NaN when nothing was observed lately
					d := point(base.name, pb.MetricKind_METRIC_KIND_GAUGE, attrs, 0, at, false)
					d.value = q.GetValue()
					d.labels["quantile"] = strconv.FormatFloat(q.GetQuantile(), 'g', -1, 64)
				}
			}
		}
	}
	return out
}

func numberOf(n *metricsv1.NumberDataPoint) float64 {
	if v, ok := n.GetValue().(*metricsv1.NumberDataPoint_AsInt); ok {
		return float64(v.AsInt)
	}
	return n.GetAsDouble()
}

func examplesOf(list []*metricsv1.Exemplar) []exemplar {
	var out []exemplar
	for _, e := range list {
		id := hexID(e.GetTraceId())
		if id == "" {
			continue
		}
		v := e.GetAsDouble()
		if i, ok := e.GetValue().(*metricsv1.Exemplar_AsInt); ok {
			v = float64(i.AsInt)
		}
		if finite(v) {
			out = append(out, exemplar{traceID: id, score: v})
		}
	}
	return out
}

// exponentialBounds are the bounds exponential histograms are stored with:
// powers of √2 from about 1e-6 to 1e12. Their own buckets change with the
// values seen, so two intervals could not be added up.
var exponentialBounds = func() []float64 {
	var out []float64
	for k := -40; k <= 80; k++ {
		out = append(out, math.Pow(2, float64(k)/2))
	}
	return out
}()

func rebucket(h *metricsv1.ExponentialHistogramDataPoint) []uint64 {
	out := make([]uint64, len(exponentialBounds)+1)
	out[0] = h.GetZeroCount()
	for _, c := range h.GetNegative().GetBucketCounts() {
		out[0] += c
	}
	width := math.Pow(2, -float64(h.GetScale())) // of a bucket, in powers of 2
	for i, c := range h.GetPositive().GetBucketCounts() {
		if c == 0 {
			continue
		}
		middle := math.Pow(2, (float64(h.GetPositive().GetOffset())+float64(i)+0.5)*width)
		out[sort.SearchFloat64s(exponentialBounds, middle)] += c
	}
	return out
}

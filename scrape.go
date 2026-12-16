package agent

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	prommodel "github.com/prometheus/common/model"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
)

// Prometheus endpoints, read by the agent as a Prometheus server would. What
// a scrape returns becomes OTLP metrics and takes the same way as those sent
// to /v1/metrics: the job is the service, the target its instance.

// ScrapeConfig is one job: the targets that expose the same metrics.
type ScrapeConfig struct {
	// Job names the service the metrics are of.
	Job string `yaml:"job"`
	// Targets are host:port, or whole URLs for https or another path.
	Targets []string `yaml:"targets"`
	// Path is /metrics unless set.
	Path string `yaml:"path"`
	// Interval between scrapes; 15 s unless set.
	Interval time.Duration `yaml:"interval"`
	// Labels are added to every series of the job. featuretrace.feature
	// names the feature they belong to.
	Labels map[string]string `yaml:"labels"`
}

const (
	defaultScrapeEvery = 15 * time.Second
	maxScrapeTimeout   = 10 * time.Second
	// metricUp is 1 when the last scrape of a target worked and 0 when it
	// did not, as in Prometheus.
	metricUp = "up"
)

func (c *ScrapeConfig) applyDefaults() {
	if c.Path == "" {
		c.Path = "/metrics"
	}
	if c.Interval <= 0 {
		c.Interval = defaultScrapeEvery
	}
	c.Interval = max(c.Interval, time.Second)
}

func (c ScrapeConfig) validate() error {
	if strings.TrimSpace(c.Job) == "" {
		return fmt.Errorf("metrics.scrape: a job has no name (job: payments-api)")
	}
	if len(c.Targets) == 0 {
		return fmt.Errorf("metrics.scrape: job %s has no targets", c.Job)
	}
	for _, t := range c.Targets {
		if _, err := c.targetURL(t); err != nil {
			return fmt.Errorf("metrics.scrape: job %s: %w", c.Job, err)
		}
	}
	return nil
}

// targetURL is the address to read and the target's host:port.
func (c ScrapeConfig) targetURL(target string) (*url.URL, error) {
	raw := strings.TrimSpace(target)
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("target %q is not host:port or an http(s) URL", target)
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = "/" + strings.TrimPrefix(c.Path, "/")
	}
	return u, nil
}

// parseScrapeList reads FEATURETRACE_AGENT_SCRAPE: job=target,job=target.
func parseScrapeList(v string) ([]ScrapeConfig, error) {
	var jobs []ScrapeConfig
	index := map[string]int{}
	for _, pair := range strings.Split(v, ",") {
		job, target, ok := strings.Cut(pair, "=")
		job, target = strings.TrimSpace(job), strings.TrimSpace(target)
		if !ok || job == "" || target == "" {
			return nil, fmt.Errorf("FEATURETRACE_AGENT_SCRAPE: %q is not job=host:port", pair)
		}
		i, known := index[job]
		if !known {
			i = len(jobs)
			index[job] = i
			jobs = append(jobs, ScrapeConfig{Job: job})
		}
		jobs[i].Targets = append(jobs[i].Targets, target)
	}
	return jobs, nil
}

// runScrapes reads every target on its interval until ctx is cancelled.
func (p *Engine) runScrapes(ctx context.Context) {
	client := &http.Client{}
	var wg sync.WaitGroup
	n := 0
	for _, job := range p.cfg.Metrics.Scrape {
		for _, target := range job.Targets {
			u, err := job.targetURL(target)
			if err != nil {
				log.Printf("featuretrace-agent scrape: %v", err) // Load validates; for an engine built by hand
				continue
			}
			// Targets start apart, so they are not all read at once.
			delay := time.Duration(n%10) * job.Interval / 10
			n++
			wg.Add(1)
			go func() {
				defer wg.Done()
				p.scrapeLoop(ctx, client, job, u, delay)
			}()
		}
	}
	wg.Wait()
}

func (p *Engine) scrapeLoop(ctx context.Context, client *http.Client, job ScrapeConfig, u *url.URL, delay time.Duration) {
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return
	}
	ticker := time.NewTicker(job.Interval)
	defer ticker.Stop()
	up := true
	for {
		families, err := scrape(ctx, client, u, min(job.Interval, maxScrapeTimeout))
		if ctx.Err() != nil {
			return
		}
		if (err == nil) != up { // said once when it changes, not at every scrape
			if up = err == nil; up {
				log.Printf("featuretrace-agent scrape %s %s: up again", job.Job, u.Redacted())
			} else {
				log.Printf("featuretrace-agent scrape %s %s: %v", job.Job, u.Redacted(), err)
			}
		}
		now := p.now()
		p.IngestMetrics(scrapedMetrics(job, u.Host, families, up, now), now)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

func scrape(ctx context.Context, client *http.Client, u *url.URL, timeout time.Duration) (map[string]*dto.MetricFamily, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/plain;version=0.0.4")
	req.Header.Set("User-Agent", "featuretrace-agent")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("answered %s", resp.Status)
	}
	body := &io.LimitedReader{R: resp.Body, N: maxBody + 1}
	parser := expfmt.NewTextParser(prommodel.UTF8Validation)
	families, err := parser.TextToMetricFamilies(body)
	if body.N <= 0 {
		return nil, fmt.Errorf("answered more than %d bytes", maxBody)
	}
	if err != nil {
		return nil, fmt.Errorf("not Prometheus text: %w", err)
	}
	return families, nil
}

// scrapedMetrics is one scrape as OTLP. Prometheus says no start time, so
// counters have none: the first scrape of a target is the base of the next.
func scrapedMetrics(job ScrapeConfig, instance string, families map[string]*dto.MetricFamily, up bool, now time.Time) *colmetricspb.ExportMetricsServiceRequest {
	resource := []*commonv1.KeyValue{strAttr("service.name", job.Job), strAttr("service.instance.id", instance)}
	var extra []*commonv1.KeyValue
	for _, k := range sortedLabels(job.Labels) {
		extra = append(extra, strAttr(k, job.Labels[k]))
	}
	scraped := uint64(now.UnixNano())
	attrs := func(m *dto.Metric) []*commonv1.KeyValue {
		out := append([]*commonv1.KeyValue{}, extra...)
		for _, l := range m.GetLabel() {
			out = append(out, strAttr(l.GetName(), l.GetValue()))
		}
		return out
	}
	at := func(m *dto.Metric) uint64 {
		if ms := m.GetTimestampMs(); ms > 0 {
			return uint64(ms) * 1e6
		}
		return scraped
	}
	number := func(m *dto.Metric, v float64) *metricsv1.NumberDataPoint {
		return &metricsv1.NumberDataPoint{Attributes: attrs(m), TimeUnixNano: at(m), Value: &metricsv1.NumberDataPoint_AsDouble{AsDouble: v}}
	}

	upValue := 0.0
	if up {
		upValue = 1
	}
	metrics := []*metricsv1.Metric{{
		Name: metricUp, Description: "1 when the last scrape of the target worked, 0 when it did not.",
		Data: &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: []*metricsv1.NumberDataPoint{number(&dto.Metric{}, upValue)}}},
	}}
	names := make([]string, 0, len(families))
	for name := range families {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		f := families[name]
		m := &metricsv1.Metric{Name: name, Description: f.GetHelp(), Unit: scrapedUnit(f)}
		switch f.GetType() {
		case dto.MetricType_COUNTER:
			sum := &metricsv1.Sum{IsMonotonic: true, AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE}
			for _, s := range f.GetMetric() {
				sum.DataPoints = append(sum.DataPoints, number(s, s.GetCounter().GetValue()))
			}
			m.Data = &metricsv1.Metric_Sum{Sum: sum}
		case dto.MetricType_HISTOGRAM:
			h := &metricsv1.Histogram{AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE}
			for _, s := range f.GetMetric() {
				h.DataPoints = append(h.DataPoints, histogramPoint(s.GetHistogram(), attrs(s), at(s)))
			}
			m.Data = &metricsv1.Metric_Histogram{Histogram: h}
		case dto.MetricType_SUMMARY:
			sum := &metricsv1.Summary{}
			for _, s := range f.GetMetric() {
				pt := &metricsv1.SummaryDataPoint{Attributes: attrs(s), TimeUnixNano: at(s),
					Count: s.GetSummary().GetSampleCount(), Sum: s.GetSummary().GetSampleSum()}
				for _, q := range s.GetSummary().GetQuantile() {
					pt.QuantileValues = append(pt.QuantileValues, &metricsv1.SummaryDataPoint_ValueAtQuantile{Quantile: q.GetQuantile(), Value: q.GetValue()})
				}
				sum.DataPoints = append(sum.DataPoints, pt)
			}
			m.Data = &metricsv1.Metric_Summary{Summary: sum}
		default: // gauges, and metrics that do not say what they are
			g := &metricsv1.Gauge{}
			for _, s := range f.GetMetric() {
				v := s.GetGauge().GetValue()
				if s.GetUntyped() != nil {
					v = s.GetUntyped().GetValue()
				}
				g.DataPoints = append(g.DataPoints, number(s, v))
			}
			m.Data = &metricsv1.Metric_Gauge{Gauge: g}
		}
		metrics = append(metrics, m)
	}
	return &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricsv1.ResourceMetrics{{
		Resource:     &resourcev1.Resource{Attributes: resource},
		ScopeMetrics: []*metricsv1.ScopeMetrics{{Scope: &commonv1.InstrumentationScope{Name: "prometheus"}, Metrics: metrics}},
	}}}
}

// prometheusUnits are the units Prometheus writes out at the end of a name,
// as OpenTelemetry abbreviates them.
var prometheusUnits = map[string]string{
	"seconds": "s", "milliseconds": "ms", "bytes": "By", "ratio": "1", "percent": "%", "celsius": "Cel",
}

// scrapedUnit is the unit a metric declares, or else the one in its name:
// Prometheus's text format has no other place for it.
func scrapedUnit(f *dto.MetricFamily) string {
	name := strings.TrimSuffix(f.GetName(), "_total")
	unit := f.GetUnit()
	if unit == "" {
		unit = name[strings.LastIndex(name, "_")+1:]
		if _, known := prometheusUnits[unit]; !known {
			return ""
		}
		// A moment, such as process_start_time_seconds, is not a duration.
		if f.GetType() == dto.MetricType_GAUGE && (strings.HasSuffix(name, "_time_seconds") || strings.HasSuffix(name, "_timestamp_seconds")) {
			return ""
		}
	}
	if short, ok := prometheusUnits[unit]; ok {
		return short
	}
	return unit
}

// histogramPoint undoes Prometheus's cumulative buckets: each of its
// buckets counts everything at or under its bound.
func histogramPoint(h *dto.Histogram, attrs []*commonv1.KeyValue, at uint64) *metricsv1.HistogramDataPoint {
	pt := &metricsv1.HistogramDataPoint{Attributes: attrs, TimeUnixNano: at, Count: h.GetSampleCount(), Sum: new(float64)}
	*pt.Sum = h.GetSampleSum()
	var below uint64
	for _, b := range h.GetBucket() {
		if !finite(b.GetUpperBound()) {
			continue // +Inf is the count
		}
		pt.ExplicitBounds = append(pt.ExplicitBounds, b.GetUpperBound())
		pt.BucketCounts = append(pt.BucketCounts, b.GetCumulativeCount()-min(below, b.GetCumulativeCount()))
		below = b.GetCumulativeCount()
	}
	pt.BucketCounts = append(pt.BucketCounts, pt.Count-min(below, pt.Count))
	return pt
}

func sortedLabels(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

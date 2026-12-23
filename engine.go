package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"

	pb "featuretrace.io/agent/internals/ingestpb"
	"featuretrace.io/agent/internals/input"
	"featuretrace.io/agent/internals/model"
	"featuretrace.io/agent/internals/output"
)

// Stats is the running count of what the engine received, kept, and dropped.
// With DryRun set, "dropped" means "would have been dropped".
//
// Bytes are the encoded size of each span and log record as it arrived.
// BytesSavedRatio is dropped over decided: the share of volume that does not
// reach the destination. ExportErrors counts batches given up, either refused
// by the destination or pushed out of a full queue.
type Stats struct {
	TracesReceived     int64            `json:"traces_received"`
	TracesKept         int64            `json:"traces_kept"`
	TracesDropped      int64            `json:"traces_dropped"`
	TracesDecidedEarly int64            `json:"traces_decided_early"`
	TracesBuffered     int              `json:"traces_buffered"`
	SpansKept          int64            `json:"spans_kept"`
	SpansDropped       int64            `json:"spans_dropped"`
	LogsReceived       int64            `json:"logs_received"`
	LogsKept           int64            `json:"logs_kept"`
	LogsDropped        int64            `json:"logs_dropped"`
	BytesReceived      int64            `json:"bytes_received"`
	BytesKept          int64            `json:"bytes_kept"`
	BytesDropped       int64            `json:"bytes_dropped"`
	BytesSavedRatio    float64          `json:"bytes_saved_ratio"`
	ExportQueueBatches int              `json:"export_queue_batches"`
	ExportQueueBytes   int              `json:"export_queue_bytes"`
	ExportRetries      int64            `json:"export_retries"`
	ExportErrors       int64            `json:"export_errors"`
	DryRun             bool             `json:"dry_run"`
	KeptByReason       map[string]int64 `json:"kept_by_reason"`
	DroppedByReason    map[string]int64 `json:"dropped_by_reason"`
	// RecordsByFeatureSource counts every decided span and log record, kept
	// or not, by the layer that named its feature: explicit, propagated,
	// rule, or none.
	RecordsByFeatureSource map[string]int64 `json:"records_by_feature_source"`
	// The running policy: where it came from (file, backend, cache) and
	// its FeatureTrace version (0 for the file's).
	PolicySource string `json:"policy_source"`
	// Application metrics: data points received (OTLP and scrapes), series
	// of the last flush, and points over metrics.app_max_series.
	MetricPointsReceived int64  `json:"metric_points_received"`
	MetricSeries         int    `json:"metric_series"`
	MetricPointsFolded   int64  `json:"metric_points_folded"`
	PolicyVersion        uint64 `json:"policy_version"`
	AgentID              string `json:"agent_id"`
}

type verdict struct {
	keep     bool
	result   Result
	until    time.Time
	features featureAssignment
	// failed holds the error signatures the trace counted, so a late record
	// does not count one again.
	failed map[string]bool
	// spans places the requests that arrive after the decision.
	spans lineage
}

type pending struct {
	spans    []heldSpan
	logs     []heldLog
	first    time.Time
	last     time.Time
	hasError bool
	duration time.Duration // longest single span
	start    time.Time     // earliest record time
	end      time.Time     // latest record time
	attrs    map[string]string
	outcome  string
	long     bool
	features traceFeatures
}

// observation is what one span or log record contributes to its trace.
type observation struct {
	Input
	outcome string
	long    bool
	start   time.Time
	end     time.Time
	feature featureMatch // what the record names by itself
	root    bool         // a span with no parent
}

// recordExporter is the FeatureTrace destination. One call carries the
// spans and logs of one decision, so a trace's records travel together.
type recordExporter interface {
	Send(ctx context.Context, logs []model.Record, spans []model.Span) error
}

// metricsExporter sends the pre-sampling metrics of one interval.
type metricsExporter interface {
	SendMetrics(ctx context.Context, points []*pb.MetricPoint) error
}

// Engine takes OTLP traces and logs, and container log records, holds each
// trace until it can be judged, and exports what the policy keeps.
//
// A trace is decided at the first of:
//   - a long-process mark: kept at once, and the rest is streamed;
//   - a finish mark, once the trace has been quiet for FinishGrace;
//   - DecisionWait since its first record.
type Engine struct {
	cfg    Config
	client *http.Client

	// One queue per destination. Nil when the destination is off.
	otlpQueue         *exportQueue
	featuretraceQueue *exportQueue
	featuretrace      recordExporter
	metrics           metricsExporter
	policies          policyClient

	// red counts entry spans and decided traces before sampling; nil when
	// metrics are off or there is no FeatureTrace destination.
	red *redAggregator
	// metricsOff: the backend does not take metrics (Unimplemented).
	metricsOff atomic.Bool
	// app holds the application metrics of the interval, under its own
	// lock; nil when metrics are off or there is no FeatureTrace
	// destination. appOff: the backend does not take them.
	app        *appAggregator
	appMetrics appMetricsExporter
	appOff     atomic.Bool
	// The policy running now and where it came from (file, backend, cache).
	filePolicy    Policy
	policySource  string
	policyVersion uint64
	agentID       string
	startedAt     time.Time

	mu       sync.Mutex
	traces   map[string]*pending
	verdicts map[string]verdict
	// keptTraces are the traces stored lately, for the examples of
	// application metrics.
	keptTraces map[string]time.Time
	resources  map[string]*resourcev1.Resource
	untraced   uint64
	stats      Stats
	now        func() time.Time
}

// NewEngine builds an engine and starts the export worker of each
// destination. The decision clock is time.Now.
func NewEngine(cfg Config) (*Engine, error) {
	cfg.applyDefaults()
	if len(cfg.Policy.Rules) == 0 {
		cfg.Policy = DefaultPolicy()
	}
	if err := cfg.Features.validate(); err != nil {
		return nil, err
	}
	e := &Engine{
		cfg:        cfg,
		client:     &http.Client{Timeout: 10 * time.Second},
		traces:     map[string]*pending{},
		verdicts:   map[string]verdict{},
		keptTraces: map[string]time.Time{},
		resources:  map[string]*resourcev1.Resource{},
		stats: Stats{
			DryRun:                 cfg.DryRun,
			KeptByReason:           map[string]int64{},
			DroppedByReason:        map[string]int64{},
			RecordsByFeatureSource: map[string]int64{},
		},
		now:          time.Now,
		filePolicy:   cfg.Policy,
		policySource: PolicySourceFile,
		agentID:      newAgentID(),
		startedAt:    time.Now(),
	}
	if cfg.Upstream != "" {
		e.otlpQueue = newExportQueue("otlp", cfg.ExportQueueMB<<20, e.client.Timeout, exportBackoffMin)
	}
	if cfg.FeatureTrace.Endpoint != "" {
		exporter, err := output.NewGrpcExporter(cfg.FeatureTrace.Endpoint, output.GrpcOptions{
			APIKey:   cfg.FeatureTrace.APIKey,
			Insecure: cfg.FeatureTrace.Insecure,
		})
		if cfg.FeatureTrace.APIKey == "" {
			log.Printf("[featuretrace] no api_key: FeatureTrace refuses the batches unless its ingest runs without keys (INGEST_AUTH=off)")
		}
		if err != nil {
			return nil, fmt.Errorf("featuretrace destination %q: %w", cfg.FeatureTrace.Endpoint, err)
		}
		e.setFeatureTrace(exporter)
	}
	return e, nil
}

func (p *Engine) setFeatureTrace(exporter recordExporter) {
	p.featuretrace = exporter
	p.featuretraceQueue = newExportQueue("featuretrace", p.cfg.ExportQueueMB<<20, p.cfg.FeatureTrace.Timeout, exportBackoffMin)
	if m, ok := exporter.(metricsExporter); ok && p.cfg.Metrics.On() {
		p.metrics = m
		p.red = newRedAggregator(time.Now(), p.cfg.Metrics.MaxSeries)
	}
	if m, ok := exporter.(appMetricsExporter); ok && p.cfg.Metrics.On() {
		p.appMetrics = m
		p.app = newAppAggregator(time.Now(), p.cfg.Metrics.AppMaxSeries, p.cfg.Metrics.Interval)
	}
	if c, ok := exporter.(policyClient); ok && p.cfg.FeatureTrace.Pulls() {
		p.policies = c
	}
}

// Run starts the OTLP servers, the decision loop, and the container log
// sources that are enabled. It returns when ctx is cancelled, after deciding
// everything still held and giving the export queues time to empty, or when
// a server cannot listen.
func (p *Engine) Run(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/traces", p.handleTraces)
	mux.HandleFunc("POST /v1/logs", p.handleLogs)
	mux.HandleFunc("POST /v1/metrics", p.handleOTLPMetrics)
	mux.HandleFunc("GET /stats", p.handleStats)
	mux.HandleFunc("GET /v1/stats", p.handleStats)
	mux.HandleFunc("GET /metrics", p.handleMetrics)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	grpcServer, grpcListener, err := p.listenGRPC()
	if err != nil {
		return err
	}

	p.logStart()

	server := &http.Server{
		Addr:              p.cfg.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	serveErr := make(chan error, 2)
	go func() { serveErr <- server.ListenAndServe() }()
	if grpcServer != nil {
		go func() { serveErr <- grpcServer.Serve(grpcListener) }()
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(p.tickInterval())
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				p.Tick(p.now())
			case <-ctx.Done():
				return
			}
		}
	}()
	if len(p.cfg.Metrics.Scrape) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.runScrapes(ctx)
		}()
	}
	if p.red != nil || p.app != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(p.cfg.Metrics.Interval)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					p.FlushMetrics(p.now())
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	if p.policies != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.pullPolicies(ctx)
		}()
	}
	for name, source := range p.logSources() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.runLogSource(ctx, name, source)
		}()
	}

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
	stopGRPC(grpcServer, shutdownCtx)
	wg.Wait()
	p.Flush(p.now())
	p.FlushMetrics(p.now())
	p.flushAppMetrics(p.now()) // what had arrived for the next interval
	if !p.waitExports(shutdownDrain) {
		s := p.Snapshot()
		log.Printf("featuretrace-agent stopped with %d batches (%d bytes) still queued for export", s.ExportQueueBatches, s.ExportQueueBytes)
	}
	p.otlpQueue.close()
	p.featuretraceQueue.close()
	return nil
}

// shutdownDrain is how long Run waits for the export queues on shutdown.
const shutdownDrain = 10 * time.Second

func stopGRPC(server *grpc.Server, ctx context.Context) {
	if server == nil {
		return
	}
	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-ctx.Done():
		server.Stop()
	}
}

// logSources are the container log sources that are switched on.
func (p *Engine) logSources() map[string]input.Input {
	sources := map[string]input.Input{}
	if p.cfg.Docker.Enabled {
		sources["docker"] = &input.DockerInput{
			LogRoot:      p.cfg.Docker.LogRoot,
			ScanInterval: p.cfg.Docker.ScanInterval,
		}
	}
	if k := p.cfg.Kubernetes; k.Enabled {
		sources["kubernetes"] = &input.KubernetesInput{
			LogRoot:           k.LogRoot,
			ScanInterval:      k.ScanInterval,
			All:               k.Select == "all",
			Namespaces:        k.Namespaces,
			ExcludeNamespaces: k.ExcludeNamespaces,
		}
	}
	return sources
}

// waitExports blocks until every export queue is empty, or the timeout.
func (p *Engine) waitExports(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for !p.otlpQueue.idle() || !p.featuretraceQueue.idle() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(2 * time.Millisecond)
	}
	return true
}

func (p *Engine) tickInterval() time.Duration {
	tick := p.cfg.DecisionWait / 5
	if p.cfg.FinishGrace/2 < tick {
		tick = p.cfg.FinishGrace / 2
	}
	if tick < 50*time.Millisecond {
		tick = 50 * time.Millisecond
	}
	if tick > time.Second {
		tick = time.Second
	}
	return tick
}

func (p *Engine) logStart() {
	names := make([]string, len(p.cfg.Policy.Rules))
	for i, rule := range p.cfg.Policy.Rules {
		names[i] = rule.Name + ":" + rule.Type
	}
	sources := []string{"otlp http " + p.cfg.Listen}
	if !grpcOff(p.cfg.GRPCListen) {
		sources = append(sources, "otlp grpc "+p.cfg.GRPCListen)
	}
	if p.cfg.Docker.Enabled {
		sources = append(sources, "docker logs")
	}
	if p.cfg.Kubernetes.Enabled {
		sources = append(sources, "kubernetes pod logs ("+p.cfg.Kubernetes.Select+")")
	}
	for _, job := range p.cfg.Metrics.Scrape {
		sources = append(sources, fmt.Sprintf("prometheus %s (%d targets)", job.Job, len(job.Targets)))
	}
	var destinations []string
	if p.cfg.Upstream != "" {
		destinations = append(destinations, "otlp "+p.cfg.Upstream)
	}
	if p.cfg.FeatureTrace.Endpoint != "" {
		destinations = append(destinations, "featuretrace "+p.cfg.FeatureTrace.Endpoint)
	}
	log.Printf("featuretrace-agent sources [%s], destinations [%s], wait %s, policies [%s]",
		strings.Join(sources, ", "), strings.Join(destinations, ", "), p.cfg.DecisionWait, strings.Join(names, ", "))
	if len(destinations) == 0 {
		log.Printf("featuretrace-agent has no destination; decisions are counted and nothing is exported")
	}
	if p.cfg.DryRun {
		log.Printf("featuretrace-agent dry run: everything is exported, drops are only counted")
	}
}

func (p *Engine) handleTraces(w http.ResponseWriter, r *http.Request) {
	req := &coltracepb.ExportTraceServiceRequest{}
	if err := readExport(r, req); err != nil {
		http.Error(w, `{"error":"bad trace payload"}`, http.StatusBadRequest)
		return
	}
	p.IngestTraces(req, p.now())
	writeExport(w, r, &coltracepb.ExportTraceServiceResponse{})
}

func (p *Engine) handleLogs(w http.ResponseWriter, r *http.Request) {
	req := &collogspb.ExportLogsServiceRequest{}
	if err := readExport(r, req); err != nil {
		http.Error(w, `{"error":"bad log payload"}`, http.StatusBadRequest)
		return
	}
	p.IngestLogs(req, p.now())
	writeExport(w, r, &collogspb.ExportLogsServiceResponse{})
}

func (p *Engine) handleOTLPMetrics(w http.ResponseWriter, r *http.Request) {
	req := &colmetricspb.ExportMetricsServiceRequest{}
	if err := readExport(r, req); err != nil {
		http.Error(w, `{"error":"bad metric payload"}`, http.StatusBadRequest)
		return
	}
	p.IngestMetrics(req, p.now())
	writeExport(w, r, &colmetricspb.ExportMetricsServiceResponse{})
}

func (p *Engine) handleStats(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(p.Snapshot())
}

// IngestTraces buffers the spans in the request. Spans with no trace id are
// decided immediately.
func (p *Engine) IngestTraces(req *coltracepb.ExportTraceServiceRequest, now time.Time) {
	spans, logs := p.ingest(now, func(exportSpans *[]heldSpan, exportLogs *[]heldLog) {
		for _, h := range spansOf(req) {
			id := traceIDOfSpan(h.span)
			p.stats.BytesReceived += int64(h.size)
			if id == "" {
				p.stats.TracesReceived++
			}
			obs := observeSpan(h, id)
			h.own = p.ownFeature(h.span.GetAttributes(), h.resource.GetAttributes(), obs.Attributes)
			obs.feature = h.own
			p.accept(id, obs, []heldSpan{h}, nil, now, exportSpans, exportLogs)
		}
	})
	p.send(spans, logs)
}

// IngestLogs buffers log records with their trace. Records with no trace id
// are decided immediately.
func (p *Engine) IngestLogs(req *collogspb.ExportLogsServiceRequest, now time.Time) {
	p.ingestLogs(logsOf(req), now)
}

// IngestRecords takes parsed container log lines. They join the same traces
// as OTLP records with the same trace id.
func (p *Engine) IngestRecords(recs []model.Record, now time.Time) {
	held := make([]heldLog, 0, len(recs))
	p.mu.Lock()
	for _, rec := range recs {
		rec.Canonicalize() // fills resource service.name before the resource is shared
		held = append(held, logFromRecord(rec, p.resourceLocked(rec.Resource)))
	}
	p.mu.Unlock()
	p.ingestLogs(held, now)
}

func (p *Engine) ingestLogs(held []heldLog, now time.Time) {
	spans, logs := p.ingest(now, func(exportSpans *[]heldSpan, exportLogs *[]heldLog) {
		for _, h := range held {
			p.stats.LogsReceived++
			p.stats.BytesReceived += int64(h.size)
			id := traceIDOfLog(h.record)
			obs := observeLog(h, id)
			h.own = p.ownFeature(h.record.GetAttributes(), h.resource.GetAttributes(), obs.Attributes)
			obs.feature = h.own
			p.accept(id, obs, nil, []heldLog{h}, now, exportSpans, exportLogs)
		}
	})
	p.send(spans, logs)
}

// accept routes one record: decided at once when it has no trace, follows
// the verdict when its trace was already decided, and is held otherwise.
func (p *Engine) accept(id string, obs observation, spans []heldSpan, logs []heldLog, now time.Time, exportSpans *[]heldSpan, exportLogs *[]heldLog) {
	if id == "" {
		p.untraced++
		obs.SampleKey = untracedKey(p.untraced)
		// A record with no trace has only its own feature to go on.
		features := featureAssignment{primary: obs.feature}
		obs.Attributes = features.policyAttrs(obs.Attributes)
		v := verdict{result: p.cfg.Policy.Decide(obs.Input), features: features}
		v.keep = v.result.Keep
		p.applyVerdict(v, spans, logs, len(spans) > 0, exportSpans, exportLogs)
		return
	}
	if v, ok := p.verdicts[id]; ok && now.Before(v.until) {
		// A trace decided before any record named a feature takes the
		// first late record that does, for the records still to come.
		if v.features.adopt(obs.feature) {
			p.verdicts[id] = v
		}
		p.applyVerdict(p.lateVerdict(id, v, obs, now), spans, logs, false, exportSpans, exportLogs)
		return
	}
	p.stage(id, obs, spans, logs, now)
}

// lateVerdict is the verdict a record gets when its trace was already
// decided. A kept trace stays kept for as long as records keep arriving, so
// a long process is not decided twice. A dropped trace that then reports an
// error is kept from that record on, when the policy keeps errors.
func (p *Engine) lateVerdict(id string, v verdict, obs observation, now time.Time) verdict {
	switch {
	case v.keep:
		v.until = now.Add(p.cfg.DecisionWait)
	case obs.HasError:
		result := p.cfg.Policy.Decide(Input{ID: id, HasError: true})
		if !result.Keep || result.Reason != ReasonError {
			return v
		}
		v = verdict{keep: true, result: result, until: now.Add(p.cfg.DecisionWait), features: v.features, failed: v.failed, spans: v.spans}
	default:
		return v
	}
	p.verdicts[id] = v
	return v
}

// Tick decides every trace that is due.
func (p *Engine) Tick(now time.Time) {
	p.mu.Lock()
	spans, logs := p.decideDueLocked(now)
	p.mu.Unlock()
	p.send(spans, logs)
}

// Flush decides everything still held, without waiting. Run calls it on
// shutdown so a restart does not lose a failure that was still in memory.
func (p *Engine) Flush(now time.Time) {
	p.mu.Lock()
	var spans []heldSpan
	var logs []heldLog
	for id, t := range p.traces {
		p.decideTraceLocked(id, t, now, &spans, &logs)
	}
	p.mu.Unlock()
	p.send(spans, logs)
}

// Snapshot copies the counters, including how many traces are still held.
func (p *Engine) Snapshot() Stats {
	var points, folded int64
	var series int
	if p.app != nil {
		p.app.mu.Lock()
		points, series, folded = p.app.received, p.app.active, p.app.foldedAl
		p.app.mu.Unlock()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	out := p.stats
	out.MetricPointsReceived, out.MetricSeries, out.MetricPointsFolded = points, series, folded
	out.TracesBuffered = len(p.traces)
	out.PolicySource, out.PolicyVersion, out.AgentID = p.policySource, p.policyVersion, p.agentID
	if decided := out.BytesKept + out.BytesDropped; decided > 0 {
		out.BytesSavedRatio = float64(out.BytesDropped) / float64(decided)
	}
	for _, q := range []queueStats{p.otlpQueue.snapshot(), p.featuretraceQueue.snapshot()} {
		out.ExportQueueBatches += q.batches
		out.ExportQueueBytes += q.bytes
		out.ExportRetries += q.retries
		out.ExportErrors += q.lost
	}
	out.KeptByReason = copyCounts(p.stats.KeptByReason)
	out.DroppedByReason = copyCounts(p.stats.DroppedByReason)
	out.RecordsByFeatureSource = copyCounts(p.stats.RecordsByFeatureSource)
	return out
}

func (p *Engine) countFeatureSource(m featureMatch) {
	source := m.source
	if m.name == "" {
		source = FeatureSourceNone
	}
	p.stats.RecordsByFeatureSource[source]++
}

func (p *Engine) ingest(now time.Time, fn func(spans *[]heldSpan, logs *[]heldLog)) ([]heldSpan, []heldLog) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var spans []heldSpan
	var logs []heldLog
	fn(&spans, &logs)
	p.evictOldestLocked(now, &spans, &logs)
	return spans, logs
}

// maxClockSkew bounds how far a record's own timestamp may be from the
// engine clock and still count toward the trace duration. A log line with a
// wrong or missing date must not make its trace look slow.
const maxClockSkew = time.Hour

func (p *Engine) stage(id string, obs observation, spans []heldSpan, logs []heldLog, now time.Time) {
	t := p.traces[id]
	if t == nil {
		t = &pending{first: now, attrs: map[string]string{}}
		p.traces[id] = t
		p.stats.TracesReceived++
	}
	t.last = now
	if obs.HasError {
		t.hasError = true
	}
	if obs.Duration > t.duration {
		t.duration = obs.Duration
	}
	if plausible(obs.start, now) && (t.start.IsZero() || obs.start.Before(t.start)) {
		t.start = obs.start
	}
	if plausible(obs.end, now) && obs.end.After(t.end) {
		t.end = obs.end
	}
	if obs.long {
		t.long = true
	}
	if obs.outcome == OutcomeFailure || (obs.outcome == OutcomeSuccess && t.outcome == "") {
		t.outcome = obs.outcome
	}
	for k, v := range obs.Attributes {
		t.attrs[k] = v
	}
	at := obs.start
	if !plausible(at, now) {
		at = now
	}
	t.features.observe(obs.feature, obs.root, at)
	t.spans = append(t.spans, spans...)
	t.logs = append(t.logs, logs...)
}

func plausible(at, now time.Time) bool {
	if at.IsZero() {
		return false
	}
	d := now.Sub(at)
	return d > -maxClockSkew && d < maxClockSkew
}

func (p *Engine) decideDueLocked(now time.Time) (spans []heldSpan, logs []heldLog) {
	for id, v := range p.verdicts {
		if !now.Before(v.until) {
			delete(p.verdicts, id)
		}
	}
	for id, t := range p.traces {
		early := t.long || (t.outcome != "" && now.Sub(t.last) >= p.cfg.FinishGrace)
		if !early && now.Sub(t.first) < p.cfg.DecisionWait {
			continue
		}
		if early && now.Sub(t.first) < p.cfg.DecisionWait {
			p.stats.TracesDecidedEarly++
		}
		p.decideTraceLocked(id, t, now, &spans, &logs)
	}
	return spans, logs
}

func (p *Engine) evictOldestLocked(now time.Time, spans *[]heldSpan, logs *[]heldLog) {
	for len(p.traces) > p.cfg.MaxTraces {
		var oldestID string
		var oldest time.Time
		for id, t := range p.traces {
			if oldestID == "" || t.first.Before(oldest) {
				oldestID = id
				oldest = t.first
			}
		}
		p.decideTraceLocked(oldestID, p.traces[oldestID], now, spans, logs)
	}
}

func (p *Engine) decideTraceLocked(id string, t *pending, now time.Time, spans *[]heldSpan, logs *[]heldLog) {
	features := t.features.assignment(p.cfg.Features.propagate())
	var result Result
	if t.long {
		result = Result{Keep: true, Reason: ReasonLongProcess, Rule: ReasonLongProcess}
	} else {
		duration := t.duration
		if extent := t.end.Sub(t.start); !t.start.IsZero() && extent > duration {
			duration = extent
		}
		result = p.cfg.Policy.Decide(Input{
			ID:         id,
			HasError:   t.hasError,
			Duration:   duration,
			Attributes: features.policyAttrs(t.attrs),
		})
	}
	v := verdict{keep: result.Keep, result: result, until: now.Add(p.cfg.DecisionWait), features: features, failed: map[string]bool{}, spans: lineage{}}
	p.verdicts[id] = v
	p.applyVerdict(v, t.spans, t.logs, true, spans, logs)
	delete(p.traces, id)
}

// countTrace is false for a late record of a trace that was already decided,
// and for a log with no trace, so traces are not counted twice.
func (p *Engine) applyVerdict(v verdict, spans []heldSpan, logs []heldLog, countTrace bool, exportSpans *[]heldSpan, exportLogs *[]heldLog) {
	var size int64
	for i := range spans {
		size += int64(spans[i].size)
	}
	for i := range logs {
		size += int64(logs[i].size)
	}
	exported := v.keep || p.cfg.DryRun
	traceID := ""
	if len(spans) > 0 {
		traceID = traceIDOfSpan(spans[0].span)
	} else if len(logs) > 0 {
		traceID = traceIDOfLog(logs[0].record)
	}
	if p.redOn() && countTrace {
		exemplar := ""
		if exported {
			exemplar = traceID
		}
		p.red.observeTrace(v.features.primary.name, v.keep, v.result.Rule, exemplar, v.result.Reason == ReasonError)
	}
	held := v.spans
	if held == nil { // spans with no trace id
		held = lineage{}
	}
	if p.redOn() {
		held.add(spans, v.features)
	}
	for i := range spans {
		m := v.features.forRecord(spans[i].own)
		p.countFeatureSource(m)
		if p.redOn() && isEntry(spans[i].span) {
			p.observeRequest(spans[i], m.name, traceID, exported, held.placeOf(spans[i].span, m.name, !countTrace))
		}
		if exported {
			span := spans[i].span
			span.Attributes = stampFeature(span.Attributes, m, v.features.all)
			stampSpan(span, v.result)
		}
	}
	if p.redOn() {
		p.countFailures(v, spans, logs, traceID, exported)
	}
	for i := range logs {
		m := v.features.forRecord(logs[i].own)
		p.countFeatureSource(m)
		if exported {
			rec := logs[i].record
			rec.Attributes = stampFeature(rec.Attributes, m, v.features.all)
			stampLog(rec, v.result)
		}
	}
	if exported {
		p.noteKept(traceID)
		*exportSpans = append(*exportSpans, spans...)
		*exportLogs = append(*exportLogs, logs...)
	}
	if v.keep {
		if countTrace {
			p.stats.TracesKept++
			log.Printf("featuretrace-agent keep reason=%s rule=%s spans=%d logs=%d", v.result.Reason, v.result.Rule, len(spans), len(logs))
		}
		p.stats.SpansKept += int64(len(spans))
		p.stats.LogsKept += int64(len(logs))
		p.stats.BytesKept += size
		p.stats.KeptByReason[v.result.Reason]++
		return
	}
	if countTrace {
		p.stats.TracesDropped++
		log.Printf("featuretrace-agent drop trace spans=%d logs=%d", len(spans), len(logs))
	}
	p.stats.SpansDropped += int64(len(spans))
	p.stats.LogsDropped += int64(len(logs))
	p.stats.BytesDropped += size
	p.stats.DroppedByReason[v.result.Reason]++
}

// countFailures counts the failures of a trace's records by signature,
// each once per trace: the same message from a span and a log line is one
// failure, read from the record that says the most about it.
func (p *Engine) countFailures(v verdict, spans []heldSpan, logs []heldLog, traceID string, exported bool) {
	var found []failure
	add := func(f failure) {
		for i, g := range found {
			if g.service == f.service && g.message == f.message {
				if f.richness() > g.richness() {
					f.feature = g.feature
					found[i] = f
				}
				return
			}
		}
		found = append(found, f)
	}
	for i := range spans {
		for _, f := range failuresOfSpan(spans[i]) {
			f.feature = v.features.forRecord(spans[i].own).name
			add(f)
		}
	}
	for i := range logs {
		if f, ok := failureOfLog(logs[i]); ok {
			f.feature = v.features.forRecord(logs[i].own).name
			add(f)
		}
	}
	if !exported {
		traceID = ""
	}
	for _, f := range found {
		key := f.service + "\x00" + f.message
		if v.failed != nil {
			if v.failed[key] {
				continue
			}
			v.failed[key] = true
		}
		p.red.observeFailure(f, traceID)
	}
}

// observeRequest counts one entry span in the RED metrics.
func (p *Engine) observeRequest(h heldSpan, feature, traceID string, exported bool, at place) {
	attrs := map[string]string{}
	collectAttrs(attrs, h.span.GetAttributes())
	res := map[string]string{}
	collectAttrs(res, h.resource.GetAttributes())
	class, failed := statusOf(h.span, attrs)
	r := request{
		feature:     feature,
		service:     first(res["service.name"], attrs["service.name"]),
		version:     versionOf(res, attrs),
		route:       routeOf(h.span.GetName(), attrs),
		statusClass: class,
		failed:      failed,
		place:       at,
		durationMs:  spanDurationMs(h.span),
	}
	if exported {
		r.traceID = traceID
	}
	p.red.observeRequest(r)
}

// redOn: health metrics are counted (a FeatureTrace destination that
// takes them).
func (p *Engine) redOn() bool {
	return p.red != nil && !p.metricsOff.Load()
}

// FlushMetrics sends the metrics counted since the last flush, as deltas:
// the health metrics, and the applications' own.
func (p *Engine) FlushMetrics(now time.Time) {
	p.flushRed(now)
	p.flushAppMetrics(now)
}

func (p *Engine) flushRed(now time.Time) {
	if !p.redOn() {
		return
	}
	p.mu.Lock()
	points := p.red.flush(now)
	folded, foldedSignatures := p.red.folded, p.red.foldedSignatures
	p.red.folded, p.red.foldedSignatures = 0, 0
	p.mu.Unlock()
	if folded > 0 {
		log.Printf("featuretrace-agent metrics: %d series folded into route %s (metrics.max_series %d)", folded, otherRoute, p.cfg.Metrics.MaxSeries)
	}
	if foldedSignatures > 0 {
		log.Printf("featuretrace-agent metrics: %d failures counted under signature %q (more than %d signatures in one interval)", foldedSignatures, otherSignature, maxSignatures)
	}
	if len(points) == 0 {
		return
	}
	size := 0
	for _, pt := range points {
		size += proto.Size(pt)
	}
	exporter := p.metrics
	p.featuretraceQueue.push(exportJob{size: size, send: func(ctx context.Context) error {
		err := exporter.SendMetrics(ctx, points)
		if status.Code(err) == codes.Unimplemented && p.metricsOff.CompareAndSwap(false, true) {
			log.Printf("featuretrace-agent: this FeatureTrace backend does not take metrics; no longer counting them")
		}
		if err != nil && output.Permanent(err) {
			return permanentError{err}
		}
		return err
	}})
}

// send hands what was kept to the queue of each destination. It does not
// wait for the network.
func (p *Engine) send(spans []heldSpan, logs []heldLog) {
	if p.otlpQueue != nil {
		if req := rebuildTraces(spans); req != nil {
			p.queueOTLP(signalURL(p.cfg.Upstream, "v1/traces"), req)
		}
		if req := rebuildLogs(logs); req != nil {
			p.queueOTLP(signalURL(p.cfg.Upstream, "v1/logs"), req)
		}
	}
	if p.featuretraceQueue != nil && (len(logs) > 0 || len(spans) > 0) {
		recs := make([]model.Record, len(logs))
		size := 0
		for i, h := range logs {
			recs[i] = recordFromLog(h)
			size += h.size
		}
		kept := make([]model.Span, len(spans))
		for i, h := range spans {
			kept[i] = spanFromHeld(h)
			size += h.size
		}
		exporter := p.featuretrace
		p.featuretraceQueue.push(exportJob{size: size, send: func(ctx context.Context) error {
			err := exporter.Send(ctx, recs, kept)
			if err != nil && output.Permanent(err) {
				return permanentError{err}
			}
			return err
		}})
	}
}

func (p *Engine) queueOTLP(url string, msg proto.Message) {
	payload, err := proto.Marshal(msg)
	if err != nil {
		log.Printf("featuretrace-agent encode %s: %v", url, err)
		return
	}
	p.otlpQueue.push(exportJob{size: len(payload), send: func(ctx context.Context) error {
		return postOTLP(ctx, p.client, url, p.cfg.Headers, payload)
	}})
}

func untracedKey(n uint64) string {
	return "untraced-" + strconv.FormatUint(n, 10)
}

func signalURL(base, path string) string {
	return strings.TrimRight(base, "/") + "/" + path
}

func copyCounts(in map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

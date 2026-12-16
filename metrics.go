package agent

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
)

// handleMetrics serves the counters of /stats in the Prometheus text format,
// so the cut can be graphed and alerted on next to everything else.
func (p *Engine) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	s := p.Snapshot()
	var b strings.Builder

	metric := func(name, kind, help string) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
	}
	value := func(name, labels string, v float64) {
		if labels != "" {
			labels = "{" + labels + "}"
		}
		fmt.Fprintf(&b, "%s%s %g\n", name, labels, v)
	}
	decided := func(name, help string, kept, dropped int64) {
		metric(name, "counter", help)
		value(name, `decision="kept"`, float64(kept))
		value(name, `decision="dropped"`, float64(dropped))
	}

	metric("featuretrace_agent_traces_received_total", "counter", "Traces seen.")
	value("featuretrace_agent_traces_received_total", "", float64(s.TracesReceived))
	decided("featuretrace_agent_traces_total", "Traces decided, by decision.", s.TracesKept, s.TracesDropped)
	metric("featuretrace_agent_traces_decided_early_total", "counter", "Traces decided by a mark before decision_wait ran out.")
	value("featuretrace_agent_traces_decided_early_total", "", float64(s.TracesDecidedEarly))
	metric("featuretrace_agent_traces_buffered", "gauge", "Traces held in memory, waiting for a decision.")
	value("featuretrace_agent_traces_buffered", "", float64(s.TracesBuffered))

	decided("featuretrace_agent_spans_total", "Spans decided, by decision.", s.SpansKept, s.SpansDropped)
	metric("featuretrace_agent_logs_received_total", "counter", "Log records seen.")
	value("featuretrace_agent_logs_received_total", "", float64(s.LogsReceived))
	decided("featuretrace_agent_logs_total", "Log records decided, by decision.", s.LogsKept, s.LogsDropped)
	decided("featuretrace_agent_bytes_total", "Encoded size of spans and log records decided, by decision.", s.BytesKept, s.BytesDropped)

	metric("featuretrace_agent_decisions_total", "counter", "Decisions, by decision and reason.")
	for _, reason := range sortedKeys(s.KeptByReason) {
		value("featuretrace_agent_decisions_total", fmt.Sprintf(`decision="kept",reason=%q`, reason), float64(s.KeptByReason[reason]))
	}
	for _, reason := range sortedKeys(s.DroppedByReason) {
		value("featuretrace_agent_decisions_total", fmt.Sprintf(`decision="dropped",reason=%q`, reason), float64(s.DroppedByReason[reason]))
	}

	metric("featuretrace_agent_records_by_feature_source_total", "counter", "Spans and log records decided, kept or not, by the layer that named their feature.")
	for _, source := range sortedKeys(s.RecordsByFeatureSource) {
		value("featuretrace_agent_records_by_feature_source_total", fmt.Sprintf(`source=%q`, source), float64(s.RecordsByFeatureSource[source]))
	}

	metric("featuretrace_agent_metric_points_received_total", "counter", "Application metric data points seen, over OTLP and from scrapes.")
	value("featuretrace_agent_metric_points_received_total", "", float64(s.MetricPointsReceived))
	metric("featuretrace_agent_metric_series", "gauge", "Application metric series sent in the last interval.")
	value("featuretrace_agent_metric_series", "", float64(s.MetricSeries))
	metric("featuretrace_agent_metric_points_folded_total", "counter", "Application metric data points over metrics.app_max_series.")
	value("featuretrace_agent_metric_points_folded_total", "", float64(s.MetricPointsFolded))

	metric("featuretrace_agent_export_queue_batches", "gauge", "Batches waiting to be exported.")
	value("featuretrace_agent_export_queue_batches", "", float64(s.ExportQueueBatches))
	metric("featuretrace_agent_export_queue_bytes", "gauge", "Size of the batches waiting to be exported.")
	value("featuretrace_agent_export_queue_bytes", "", float64(s.ExportQueueBytes))
	metric("featuretrace_agent_export_retries_total", "counter", "Export attempts that failed and were retried.")
	value("featuretrace_agent_export_retries_total", "", float64(s.ExportRetries))
	metric("featuretrace_agent_export_errors_total", "counter", "Batches given up: refused by the destination, or pushed out of a full queue.")
	value("featuretrace_agent_export_errors_total", "", float64(s.ExportErrors))

	metric("featuretrace_agent_policy_version", "gauge", "FeatureTrace version of the running policy; 0 when it is the config file's.")
	value("featuretrace_agent_policy_version", fmt.Sprintf(`source=%q`, s.PolicySource), float64(s.PolicyVersion))

	dryRun := 0.0
	if s.DryRun {
		dryRun = 1
	}
	metric("featuretrace_agent_dry_run", "gauge", "1 when nothing is really dropped and the dropped counters are what would be.")
	value("featuretrace_agent_dry_run", "", dryRun)

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(b.String()))
}

func sortedKeys(m map[string]int64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

package enrich

import (
	"os"
	"strings"

	"featuretrace.io/agent/internals/model"
)

// Enricher attaches resource attributes to every record. Trace, span, feature,
// and service values already parsed from the log line are preserved; missing
// ones are filled from resource attributes, then from the container name.
type Enricher struct {
	hostname string
	labels   map[string]string
}

// New creates an Enricher, caching the host name once.
func New(labels map[string]string) *Enricher {
	host, _ := os.Hostname()
	if labels == nil {
		labels = map[string]string{}
	}
	return &Enricher{
		hostname: host,
		labels:   labels,
	}
}

// Enrich mutates a record in place, adding the resource described by the
// OpenTelemetry logs data model.
func (e *Enricher) Enrich(rec *model.Record) {
	rec.Canonicalize()

	if rec.ObservedTimestamp.IsZero() {
		rec.ObservedTimestamp = rec.Timestamp
	}
	if rec.Resource["host.name"] == "" && e.hostname != "" {
		rec.Resource["host.name"] = e.hostname
	}
	for k, v := range e.labels {
		if _, exists := rec.Resource[k]; !exists {
			rec.Resource[k] = v
		}
	}

	if rec.Service == "" {
		rec.Service = e.detectService(rec)
	}
	if rec.Service != "" && rec.Resource["service.name"] == "" {
		rec.Resource["service.name"] = rec.Service
	}

	if rec.Feature != "" {
		rec.Attributes["featuretrace.feature"] = rec.Feature
	}
	rec.Canonicalize()
}

func (e *Enricher) detectService(rec *model.Record) string {
	if v := rec.Attributes["container.name"]; v != "" {
		return sanitizeServiceName(v)
	}
	if rec.Container != "" {
		return sanitizeServiceName(rec.Container)
	}
	if v := os.Getenv("FEATURETRACE_SERVICE"); v != "" {
		return v
	}
	if v := e.labels["service.name"]; v != "" {
		return v
	}
	if v := e.labels["service"]; v != "" {
		return v
	}
	return "unknown"
}

func sanitizeServiceName(name string) string {
	name = strings.TrimPrefix(name, "/")
	return strings.TrimSpace(name)
}

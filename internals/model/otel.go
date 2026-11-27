package model

import "strings"

// Marks are how instrumentation tells counterNoise a trace is over, or that
// it will run for a long time. They are optional. Without them a trace is
// decided when decision_wait elapses.
//
//	counternoise.trace.outcome      success | failure
//	counternoise.trace.disposition  long_process
//	event name                      counternoise.trace.finished
//	                                counternoise.trace.long_process
//
// A finished event may carry the OTel span status attribute
// otel.status_code = OK | ERROR instead of the outcome attribute.
//
// The featuretrace.* spellings below are what the FeatureTrace SDKs write.
// They mean the same thing.
const (
	AttrTraceOutcome     = "featuretrace.trace.outcome"
	AttrTraceDisposition = "featuretrace.trace.disposition"

	EventTraceFinished    = "featuretrace.trace.finished"
	EventTraceLongProcess = "featuretrace.trace.long_process"

	OutcomeSuccess         = "success"
	OutcomeFailure         = "failure"
	DispositionLongProcess = "long_process"
)

var markPrefixes = []string{"counternoise.trace.", "featuretrace.trace."}

// TraceSignal reports the explicit mark on a log record.
// outcome is OutcomeSuccess, OutcomeFailure, or empty.
// long is true when the trace is marked as a long process.
func TraceSignal(rec Record) (outcome string, long bool) {
	return Mark(rec.Attributes, rec.EventName)
}

// Mark is TraceSignal for a record that is not a Record: a span's attributes
// with no event name, or an OTLP log record.
func Mark(attrs map[string]string, event string) (outcome string, long bool) {
	finished := false
	for _, prefix := range markPrefixes {
		if strings.EqualFold(attrs[prefix+"disposition"], DispositionLongProcess) || event == prefix+"long_process" {
			long = true
		}
		if outcome == "" {
			outcome = normalizeOutcome(attrs[prefix+"outcome"])
		}
		if event == prefix+"finished" || strings.EqualFold(attrs[prefix+"finished"], "true") {
			finished = true
		}
	}
	if outcome == "" && finished {
		outcome = outcomeFromStatus(attrs["otel.status_code"])
	}
	return outcome, long
}

func normalizeOutcome(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "success", "ok", "succeeded":
		return OutcomeSuccess
	case "failure", "error", "failed":
		return OutcomeFailure
	default:
		return ""
	}
}

func outcomeFromStatus(v string) string {
	switch strings.ToUpper(strings.TrimSpace(v)) {
	case "OK", "STATUS_CODE_OK":
		return OutcomeSuccess
	case "ERROR", "STATUS_CODE_ERROR":
		return OutcomeFailure
	default:
		return ""
	}
}

// SeverityNumber maps a severity string onto the OTel logs data model.
// A single source level uses the smallest value of its range (TRACE=1,
// DEBUG=5, INFO=9, WARN=13, ERROR=17, FATAL=21). Unknown text returns 0.
func SeverityNumber(text string) int32 {
	switch strings.ToUpper(strings.TrimSpace(text)) {
	case "TRACE":
		return 1
	case "DEBUG", "DBG":
		return 5
	case "INFO", "INF", "INFORMATION":
		return 9
	case "WARN", "WARNING", "WRN":
		return 13
	case "ERROR", "ERR":
		return 17
	case "FATAL", "FTL", "CRITICAL", "CRIT", "EMERGENCY":
		return 21
	default:
		return 0
	}
}

// SeverityText is the short range name for a SeverityNumber, used when the
// original text was not on the log line.
func SeverityText(n int32) string {
	switch {
	case n >= 1 && n <= 4:
		return "TRACE"
	case n >= 5 && n <= 8:
		return "DEBUG"
	case n >= 9 && n <= 12:
		return "INFO"
	case n >= 13 && n <= 16:
		return "WARN"
	case n >= 17 && n <= 20:
		return "ERROR"
	case n >= 21 && n <= 24:
		return "FATAL"
	default:
		return ""
	}
}

// ExportLevel is the severity range name the FeatureTrace ingest API accepts.
// TRACE is reported as debug because the API has no trace level.
func ExportLevel(n int32, text string) string {
	if n == 0 {
		n = SeverityNumber(text)
	}
	switch {
	case n >= 1 && n <= 8:
		return "debug"
	case n >= 9 && n <= 12:
		return "info"
	case n >= 13 && n <= 16:
		return "warn"
	case n >= 17 && n <= 20:
		return "error"
	case n >= 21 && n <= 24:
		return "fatal"
	default:
		return "info"
	}
}

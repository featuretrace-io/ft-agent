// Package counternoise is the OpenTelemetry agent, with tail-based filtering.
//
// One engine collects OTLP over HTTP and gRPC and, when enabled, Docker and
// Kubernetes logs. It holds each trace until it can be judged whole, applies
// Policy, and sends what it kept to a vendor backend, to FeatureTrace, or both.
package counternoise

import (
	"hash/fnv"
	"strings"
	"time"
)

const (
	RuleError     = "error"
	RuleLatency   = "latency"
	RuleAttribute = "attribute"
	RuleSample    = "sample"

	ReasonError     = "error"
	ReasonLatency   = "latency"
	ReasonAttribute = "attribute"
	ReasonSample    = "sample"
	ReasonDrop      = "drop"

	// ReasonLongProcess is not a policy rule. A trace that carries the
	// long-process mark is kept and streamed without waiting.
	ReasonLongProcess = "long_process"
)

// Rule is one tail policy. Rules are tried in order. The first match wins.
// A sample rule matches with probability Rate and, when it does not match,
// later rules still run. Anything left over is dropped.
type Rule struct {
	Name      string        `yaml:"name"`
	Type      string        `yaml:"type"`
	Threshold time.Duration `yaml:"threshold"`
	Key       string        `yaml:"key"`
	Values    []string      `yaml:"values"`
	Rate      float64       `yaml:"rate"`
}

// Policy is the ordered list of rules.
type Policy struct {
	Rules []Rule `yaml:"policies"`
}

// Input is what a decision needs from a trace, or from a log with no trace.
type Input struct {
	ID         string
	HasError   bool
	Duration   time.Duration
	Attributes map[string]string

	// SampleKey replaces ID as the sampling key. The engine sets it for
	// records with no trace id, which would otherwise all hash to one value.
	SampleKey string
}

// Result is the decision for one trace.
type Result struct {
	Keep   bool
	Reason string
	Rule   string
}

// DefaultPolicy keeps errors, keeps traces of a second or more, and keeps
// about five percent of everything else.
func DefaultPolicy() Policy {
	return Policy{Rules: []Rule{
		{Name: "errors", Type: RuleError},
		{Name: "slow", Type: RuleLatency, Threshold: time.Second},
		{Name: "rest", Type: RuleSample, Rate: 0.05},
	}}
}

// Decide applies the rules. unit is in [0, 1) and must be stable for a trace
// id so the same trace is not kept on one call and dropped on the next.
func (p Policy) Decide(in Input) Result {
	key := in.SampleKey
	if key == "" {
		key = in.ID
	}
	unit := sampleUnit(key)
	for _, rule := range p.Rules {
		switch strings.ToLower(strings.TrimSpace(rule.Type)) {
		case RuleError:
			if in.HasError {
				return keep(rule, ReasonError)
			}
		case RuleLatency:
			if rule.Threshold > 0 && in.Duration >= rule.Threshold {
				return keep(rule, ReasonLatency)
			}
		case RuleAttribute:
			if attributeMatch(in.Attributes, rule) {
				return keep(rule, ReasonAttribute)
			}
		case RuleSample:
			if rule.Rate >= 1 || (rule.Rate > 0 && unit < rule.Rate) {
				return keep(rule, ReasonSample)
			}
		}
	}
	return Result{Keep: false, Reason: ReasonDrop}
}

func keep(rule Rule, reason string) Result {
	name := rule.Name
	if name == "" {
		name = reason
	}
	return Result{Keep: true, Reason: reason, Rule: name}
}

func attributeMatch(attrs map[string]string, rule Rule) bool {
	if rule.Key == "" || attrs == nil {
		return false
	}
	got, ok := attrs[rule.Key]
	if !ok {
		return false
	}
	if len(rule.Values) == 0 {
		return true
	}
	for _, want := range rule.Values {
		if got == want {
			return true
		}
	}
	return false
}

func sampleUnit(id string) float64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	return float64(h.Sum64()%10_000) / 10_000
}

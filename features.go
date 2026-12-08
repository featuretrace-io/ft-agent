package agent

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
)

// Feature assignment.
//
// Every span and log record the agent exports carries featuretrace.feature.
// Its value comes from the first of these layers that has one:
//
//  1. explicit:   featuretrace.feature (or feature) on the record itself, or
//     featuretrace.feature on its resource;
//  2. propagated: the trace's primary feature, copied to every record of the
//     trace that does not name one, across services;
//  3. rule:       a rule from features.rules in the config.
//
// The primary feature of a trace is, in order: the explicit feature of its
// root span, the explicit feature of its earliest record that names one, the
// rule that matches its root span, the rule that matches its earliest record.
// So a rule only names traces that no record named.
//
// Each exported record is also stamped featuretrace.feature.source (explicit,
// propagated or rule) and, for a rule, featuretrace.feature.rule. When the
// records of a trace name more than one feature, featuretrace.features lists
// them all, comma separated, the primary first.
//
// Feature names are lowercase and use dots for levels (checkout,
// checkout.payment), so the backend can roll children up into their parent.
// Rule features must follow that convention. Names set by applications are
// passed through as they are.
const (
	AttrFeature       = "featuretrace.feature"
	AttrFeatures      = "featuretrace.features"
	AttrFeatureSource = "featuretrace.feature.source"
	AttrFeatureRule   = "featuretrace.feature.rule"

	// attrFeatureShort is the short key an application may set instead.
	attrFeatureShort = "feature"

	FeatureSourceExplicit   = "explicit"
	FeatureSourcePropagated = "propagated"
	FeatureSourceRule       = "rule"
	// FeatureSourceNone counts records no layer could name.
	FeatureSourceNone = "none"
)

// FeatureConfig controls how records get their feature.
type FeatureConfig struct {
	// Propagate copies a trace's primary feature to every record of the
	// trace that does not name one. Default true.
	Propagate *bool `yaml:"propagate"`
	// Rules name a feature for traffic that does not name one. The first
	// matching rule wins.
	Rules []FeatureRule `yaml:"rules"`
}

// FeatureRule names a feature for a record whose attributes match. Every key
// of Match must be on the record or its resource, and its value must match
// the pattern. In a pattern, * matches any run of characters, including /.
type FeatureRule struct {
	// Name is stamped as featuretrace.feature.rule. Default: the feature.
	Name    string            `yaml:"name"`
	Feature string            `yaml:"feature"`
	Match   map[string]string `yaml:"match"`
}

func (f FeatureConfig) propagate() bool {
	return f.Propagate == nil || *f.Propagate
}

// maxFeatureName bounds a feature name, in bytes.
const maxFeatureName = 128

var featureNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*(\.[a-z0-9][a-z0-9_-]*)*$`)

// ValidFeatureName reports whether name follows the naming convention:
// lowercase letters, digits, - and _, with dots between levels.
func ValidFeatureName(name string) bool {
	return len(name) <= maxFeatureName && featureNamePattern.MatchString(name)
}

func (f FeatureConfig) validate() error {
	for i, rule := range f.Rules {
		where := fmt.Sprintf("features.rules[%d]", i)
		if rule.Name != "" {
			where += " (" + rule.Name + ")"
		}
		if !ValidFeatureName(rule.Feature) {
			return fmt.Errorf("%s: feature %q is not a feature name: use lowercase letters, digits, - and _, with dots between levels (checkout.payment)", where, rule.Feature)
		}
		if len(rule.Match) == 0 {
			return fmt.Errorf("%s: match is empty, so the rule would claim every record", where)
		}
		for key := range rule.Match {
			if strings.TrimSpace(key) == "" {
				return fmt.Errorf("%s: match has an empty attribute name", where)
			}
		}
	}
	return nil
}

func (r FeatureRule) name() string {
	if r.Name != "" {
		return r.Name
	}
	return r.Feature
}

func (r FeatureRule) matches(attrs map[string]string) bool {
	for key, pattern := range r.Match {
		got, ok := attrs[key]
		if !ok || !globMatch(pattern, got) {
			return false
		}
	}
	return true
}

// match is the first rule that matches attrs, or the zero featureMatch.
func (f FeatureConfig) match(attrs map[string]string) featureMatch {
	for _, rule := range f.Rules {
		if rule.matches(attrs) {
			return featureMatch{name: rule.Feature, source: FeatureSourceRule, rule: rule.name()}
		}
	}
	return featureMatch{}
}

// globMatch matches s against a pattern where * is any run of characters.
// Every other byte matches itself.
func globMatch(pattern, s string) bool {
	p, i := 0, 0
	star, mark := -1, 0
	for i < len(s) {
		switch {
		case p < len(pattern) && pattern[p] == '*':
			star, mark = p, i
			p++
		case p < len(pattern) && pattern[p] == s[i]:
			p++
			i++
		case star >= 0:
			p = star + 1
			mark++
			i = mark
		default:
			return false
		}
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}

// featureMatch is a feature name and the layer that gave it.
type featureMatch struct {
	name   string
	source string
	rule   string
}

// ownFeature is what a record says by itself: its explicit feature, or else
// the first rule its own attributes match. attrs is the record's attributes
// merged over its resource's.
func (p *Engine) ownFeature(record, resource []*commonv1.KeyValue, attrs map[string]string) featureMatch {
	if name := explicitFeature(record, resource); name != "" {
		return featureMatch{name: name, source: FeatureSourceExplicit}
	}
	return p.cfg.Features.match(attrs)
}

// explicitFeature reads the feature a record names. Record attributes come
// before resource attributes, so one span can override its service's default.
func explicitFeature(record, resource []*commonv1.KeyValue) string {
	if v := attrValue(record, AttrFeature); v != "" {
		return v
	}
	if v := attrValue(record, attrFeatureShort); v != "" {
		return v
	}
	return attrValue(resource, AttrFeature)
}

func attrValue(kvs []*commonv1.KeyValue, key string) string {
	for _, kv := range kvs {
		if kv == nil || kv.Key != key || kv.Value == nil {
			continue
		}
		s, _ := anyToString(kv.Value)
		return strings.TrimSpace(s)
	}
	return ""
}

// traceFeatures is what the records of one held trace say about its feature.
type traceFeatures struct {
	root     string       // explicit feature of the root span
	first    string       // explicit feature of the earliest record that has one
	firstAt  time.Time    //
	named    []string     // distinct explicit features, in arrival order
	rootRule featureMatch // rule that matched the root span
	rule     featureMatch // rule that matched the earliest record
	ruleAt   time.Time    //
}

// observe records one record's own feature. root is true for a span with no
// parent. at orders records; ties keep the first to arrive.
func (f *traceFeatures) observe(own featureMatch, root bool, at time.Time) {
	switch own.source {
	case FeatureSourceExplicit:
		if !containsString(f.named, own.name) {
			f.named = append(f.named, own.name)
		}
		if root && f.root == "" {
			f.root = own.name
		}
		if f.first == "" || at.Before(f.firstAt) {
			f.first, f.firstAt = own.name, at
		}
	case FeatureSourceRule:
		if root && f.rootRule.name == "" {
			f.rootRule = own
		}
		if f.rule.name == "" || at.Before(f.ruleAt) {
			f.rule, f.ruleAt = own, at
		}
	}
}

// assignment resolves the trace's primary feature and the list of every
// feature its records named.
func (f *traceFeatures) assignment(propagate bool) featureAssignment {
	a := featureAssignment{propagate: propagate}
	switch {
	case f.root != "":
		a.primary = featureMatch{name: f.root, source: FeatureSourceExplicit}
	case f.first != "":
		a.primary = featureMatch{name: f.first, source: FeatureSourceExplicit}
	case f.rootRule.name != "":
		a.primary = f.rootRule
	default:
		a.primary = f.rule
	}
	a.all = featureList(a.primary.name, f.named)
	return a
}

// featureList is the primary first, then the other names sorted. It is nil
// when there is only one feature, since then featuretrace.feature says it
// all. A name with a comma cannot be listed in the joined attribute and is
// left out.
func featureList(primary string, named []string) []string {
	if primary == "" || strings.Contains(primary, ",") {
		return nil
	}
	others := make([]string, 0, len(named))
	for _, name := range named {
		if name != primary && !strings.Contains(name, ",") {
			others = append(others, name)
		}
	}
	if len(others) == 0 {
		return nil
	}
	sort.Strings(others)
	return append([]string{primary}, others...)
}

// featureAssignment is what one decided trace stamps on its records.
type featureAssignment struct {
	primary   featureMatch
	all       []string
	propagate bool
}

// forRecord is the feature one record of the trace gets: its own explicit
// feature, else the trace's primary (when propagating), else its own rule.
func (a featureAssignment) forRecord(own featureMatch) featureMatch {
	if own.source == FeatureSourceExplicit {
		return own
	}
	if a.propagate && a.primary.name != "" {
		m := a.primary
		if m.source == FeatureSourceExplicit {
			m.source = FeatureSourcePropagated
		}
		return m
	}
	return own
}

// adopt names the trace from a record that arrived after it was decided,
// when nothing before named it. It reports whether the assignment changed.
func (a *featureAssignment) adopt(own featureMatch) bool {
	if a.primary.name != "" || own.name == "" {
		return false
	}
	a.primary = own
	return true
}

// policyAttrs puts the trace's primary feature where an attribute rule looks
// for it, under both the full and the short key.
func (a featureAssignment) policyAttrs(attrs map[string]string) map[string]string {
	if a.primary.name == "" {
		return attrs
	}
	if attrs == nil {
		attrs = map[string]string{}
	}
	attrs[AttrFeature] = a.primary.name
	attrs[attrFeatureShort] = a.primary.name
	return attrs
}

// stampFeature writes a record's feature onto its attributes, replacing any
// value already there.
func stampFeature(attrs []*commonv1.KeyValue, m featureMatch, all []string) []*commonv1.KeyValue {
	if m.name == "" {
		return attrs
	}
	attrs = setAttr(attrs, AttrFeature, m.name)
	attrs = setAttr(attrs, AttrFeatureSource, m.source)
	if m.rule != "" {
		attrs = setAttr(attrs, AttrFeatureRule, m.rule)
	}
	if len(all) > 1 {
		attrs = setAttr(attrs, AttrFeatures, strings.Join(all, ","))
	}
	return attrs
}

func setAttr(attrs []*commonv1.KeyValue, key, value string) []*commonv1.KeyValue {
	for _, kv := range attrs {
		if kv != nil && kv.Key == key {
			kv.Value = &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: value}}
			return attrs
		}
	}
	return append(attrs, strAttr(key, value))
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

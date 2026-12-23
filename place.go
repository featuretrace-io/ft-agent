package agent

import (
	"strings"

	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

// What a request is to its feature.
//
// An entry span is a request into a service. Whether it is also a request
// to its feature depends on what called it: a checkout that crosses four
// services is four entry spans and one checkout, while recommendations
// called by the home page is a request to recommendations. The agent holds
// the whole trace when it counts, so it says which, on every request:
//
//	edge="true"        came from outside what this agent sees: a root, or a
//	                   span whose parent the trace does not hold
//	edge="feature"     called by a feature with no level in common
//	within="checkout"  the request was already in checkout. On a span of
//	                   checkout.payment it is a request to checkout.payment,
//	                   and not one more to checkout and its parts
//	within="f"         on a span of f: one more hop inside f, not a request
//	                   to it
//	within="f.*"       on a span of f: called by a part of f. A request to f,
//	                   not one more to f and its parts
//
// A request with neither label is one the agent cannot place: it came after
// its trace was decided and its caller is not known, or the spans between it
// and its caller are missing. Agents before 0.4 marked edge="true" alone, so
// all their other requests read the same way.
type place struct {
	edge, within string
}

const (
	edgeOutside = "true"
	edgeFeature = "feature"
	// withinParts ends a within that names the parts of a feature.
	withinParts = ".*"
)

// maxLineage bounds the spans remembered of one trace, which a long process
// may add to for hours. A request below a span past it is not placed.
const maxLineage = 4096

// lineage is what the agent remembers of a trace's spans to place its
// requests, by span id. It outlives the held spans, for those that arrive
// after the trace was decided.
type lineage map[string]ancestor

type ancestor struct {
	parent  string
	feature string // of an entry span
	entry   bool
}

// add remembers spans under the features they were given.
func (l lineage) add(spans []heldSpan, features featureAssignment) {
	for i := range spans {
		if len(l) >= maxLineage {
			return
		}
		span := spans[i].span
		a := ancestor{parent: string(span.GetParentSpanId())}
		if isEntry(span) {
			a.entry, a.feature = true, features.forRecord(spans[i].own).name
		}
		l[string(span.GetSpanId())] = a
	}
}

// placeOf places one entry span of a feature. late: its trace was decided
// before it arrived.
func (l lineage) placeOf(span *tracev1.Span, feature string, late bool) place {
	id := string(span.GetParentSpanId())
	if id == "" {
		return place{edge: edgeOutside}
	}
	if _, held := l[id]; !held {
		if late {
			return place{}
		}
		return place{edge: edgeOutside}
	}
	within, entry := "", false
	// A trace that loops ends the walk after as many steps as it has spans.
	for range l {
		a, held := l[id]
		if !held {
			if entry { // that request came from outside: nothing is missing
				break
			}
			// The request the caller was serving is missing, and may be of
			// any feature.
			return place{}
		}
		entry = a.entry
		if a.entry {
			if a.feature == feature {
				return place{within: feature}
			}
			if level := sharedLevel(feature, a.feature); len(level) > len(within) {
				within = level
			}
		}
		if id = a.parent; id == "" {
			break
		}
	}
	if within == "" {
		return place{edge: edgeFeature}
	}
	return place{within: within}
}

// sharedLevel is the deepest level two different features have in common:
// "checkout" for checkout.payment and checkout.stock, "checkout.*" for
// checkout and its part checkout.payment, "" for checkout and cart.
func sharedLevel(feature, caller string) string {
	if strings.HasPrefix(caller, feature+".") {
		return feature + withinParts
	}
	level := ""
	for i := range feature {
		if feature[i] != '.' {
			continue
		}
		if up := feature[:i]; caller == up || strings.HasPrefix(caller, up+".") {
			level = up
		}
	}
	return level
}

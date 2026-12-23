package agent

import (
	"fmt"
	"testing"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

const placeTrace = "d0000000000000000000000000000001"

// hop is a span of trace id, under parent (0: a root), of the feature.
func hop(trace string, id, parent byte, kind tracev1.Span_SpanKind, feature string) *tracev1.Span {
	s := span(trace, tracev1.Status_STATUS_CODE_OK, 20*time.Millisecond)
	s.Kind = kind
	s.SpanId = []byte{0, 0, 0, 0, 0, 0, 0, id}
	s.ParentSpanId = nil
	if parent != 0 {
		s.ParentSpanId = []byte{0, 0, 0, 0, 0, 0, 0, parent}
	}
	if feature != "" {
		s.Attributes = append(s.Attributes, strAttr("featuretrace.feature", feature))
	}
	return s
}

func served(id, parent byte, feature string) *tracev1.Span {
	return hop(placeTrace, id, parent, tracev1.Span_SPAN_KIND_SERVER, feature)
}

func called(id, parent byte, feature string) *tracev1.Span {
	return hop(placeTrace, id, parent, tracev1.Span_SPAN_KIND_CLIENT, feature)
}

// placed counts the requests of a feature by their labels.
func placed(t *testing.T, batches ...[]*coltracepb.ExportTraceServiceRequest) func(feature string) map[string]float64 {
	t.Helper()
	e, out := newFullEngine(t, Config{Policy: Policy{Rules: []Rule{{Name: "all", Type: RuleSample, Rate: 1}}}})
	at := t0
	for _, batch := range batches { // each is decided before the next arrives
		for _, req := range batch {
			e.IngestTraces(req, at)
		}
		e.decideNow(at)
		at = at.Add(time.Second)
	}
	e.FlushMetrics(at)
	if !e.waitExports(time.Second) {
		t.Fatal("metrics not sent")
	}
	return func(feature string) map[string]float64 {
		got := map[string]float64{}
		for _, p := range out.points {
			if p.Metric == metricRequests && p.Feature == feature {
				got[fmt.Sprintf("edge=%s within=%s", p.Labels["edge"], p.Labels["within"])] += p.Value
			}
		}
		return got
	}
}

func (p *Engine) decideNow(now time.Time) {
	p.mu.Lock()
	var spans []heldSpan
	var logs []heldLog
	for id, t := range p.traces {
		p.decideTraceLocked(id, t, now, &spans, &logs)
	}
	p.mu.Unlock()
	p.send(spans, logs)
}

func batch(reqs ...*coltracepb.ExportTraceServiceRequest) []*coltracepb.ExportTraceServiceRequest {
	return reqs
}

func want(t *testing.T, got map[string]float64, place string, n float64) {
	t.Helper()
	if len(got) != 1 || got[place] != n {
		t.Errorf("got %v, want %v of %q", got, n, place)
	}
}

// The home page calls recommendations twice: two requests to it, though no
// request came in at recommendations.
func TestPlaceCountsAFeatureCalledByAnother(t *testing.T) {
	of := placed(t, batch(
		fromService("web", nil, served(1, 0, "home"), called(2, 1, "home"), called(3, 1, "home")),
		fromService("recs", nil, served(4, 2, "recommendations"), served(5, 3, "recommendations"), called(6, 5, "recommendations")),
		fromService("catalog", nil, served(7, 6, "recommendations")),
	))
	want(t, of("home"), "edge=true within=", 1)
	got := of("recommendations")
	if got["edge=feature within="] != 2 || got["edge= within=recommendations"] != 1 || len(got) != 2 {
		t.Errorf("recommendations %v", got)
	}
}

// A part of checkout called by checkout is a request to the part, and none
// more to checkout.*; a request back into checkout from its part neither.
func TestPlaceKnowsThePartsOfAFeature(t *testing.T) {
	of := placed(t, batch(
		// The browser's span is not in the trace.
		fromService("orders", nil, served(1, 99, "checkout"), called(2, 1, "checkout.payment")),
		fromService("payments", nil, served(3, 2, "checkout.payment"), called(4, 3, "checkout.payment")),
		fromService("fraud", nil, served(5, 4, "checkout.fraud"), called(6, 5, "checkout.fraud")),
		fromService("orders", nil, served(7, 6, "checkout")),
	))
	want(t, of("checkout.payment"), "edge= within=checkout", 1)
	want(t, of("checkout.fraud"), "edge= within=checkout", 1)
	got := of("checkout")
	if got["edge=true within="] != 1 || got["edge= within=checkout"] != 1 || len(got) != 2 {
		t.Errorf("checkout %v", got)
	}
}

func TestPlaceOfAFeatureCalledByItsPart(t *testing.T) {
	of := placed(t, batch(
		fromService("payments", nil, served(1, 0, "checkout.payment"), called(2, 1, "")),
		fromService("orders", nil, served(3, 2, "checkout")),
	))
	want(t, of("checkout"), "edge= within=checkout.*", 1)
}

// Spans that arrive after their trace was decided are placed as well, from
// what the agent remembers of it.
func TestPlaceOfLateSpans(t *testing.T) {
	of := placed(t,
		batch(fromService("web", nil, served(1, 0, "home"), called(2, 1, "home"))),
		batch(fromService("recs", nil, served(3, 2, "recommendations"), called(4, 3, "recommendations"))),
		batch(
			fromService("catalog", nil, served(5, 4, "recommendations")),
			fromService("stock", nil, served(6, 98, "recommendations")), // its caller never came
		),
	)
	got := of("recommendations")
	if got["edge=feature within="] != 1 || got["edge= within=recommendations"] != 1 || got["edge= within="] != 1 || len(got) != 3 {
		t.Errorf("recommendations %v", got)
	}
}

// The caller is there but not the request it was serving: which feature
// that was is not known.
func TestPlaceSaysNothingOfAMissingCaller(t *testing.T) {
	of := placed(t, batch(
		fromService("web", nil, called(2, 97, "home")),
		fromService("recs", nil, served(3, 2, "recommendations")),
	))
	want(t, of("recommendations"), "edge= within=", 1)
}

func TestSharedLevel(t *testing.T) {
	for _, c := range []struct{ feature, caller, want string }{
		{"checkout.payment", "checkout", "checkout"},
		{"checkout.payment", "checkout.stock", "checkout"},
		{"checkout.payment.card", "checkout.payment.fraud", "checkout.payment"},
		{"checkout", "checkout.payment", "checkout.*"},
		{"checkout.payment", "checkouts", ""},
		{"checkout", "cart", ""},
		{"checkout", "", ""},
		{"", "checkout", ""},
	} {
		if got := sharedLevel(c.feature, c.caller); got != c.want {
			t.Errorf("sharedLevel(%q, %q) = %q, want %q", c.feature, c.caller, got, c.want)
		}
	}
}

// A trace whose spans call each other in a circle still ends.
func TestPlaceEndsOnALoop(t *testing.T) {
	of := placed(t, batch(fromService("web", nil, called(1, 2, "a"), called(2, 1, "a"), served(3, 1, "b"))))
	want(t, of("b"), "edge=feature within=", 1)
}

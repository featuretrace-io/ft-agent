package agent

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"

	"featuretrace.io/agent/internals/model"
)

var keepAll = Policy{Rules: []Rule{{Name: "all", Type: RuleSample, Rate: 1}}}

// fspan is a span of trace traceHex. parent 0 makes it a root span.
func fspan(traceHex string, id, parent byte, at time.Time, attrs map[string]string) *tracev1.Span {
	s := span(traceHex, tracev1.Status_STATUS_CODE_OK, 10*time.Millisecond)
	s.SpanId = []byte{0, 0, 0, 0, 0, 0, 0, id}
	if parent != 0 {
		s.ParentSpanId = []byte{0, 0, 0, 0, 0, 0, 0, parent}
	}
	s.StartTimeUnixNano = uint64(at.UnixNano())
	s.EndTimeUnixNano = uint64(at.Add(10 * time.Millisecond).UnixNano())
	s.Attributes = sortedAttrs(attrs)
	return s
}

// fromService wraps spans in one request whose resource is service, plus
// any extra resource attributes.
func fromService(service string, resource map[string]string, spans ...*tracev1.Span) *coltracepb.ExportTraceServiceRequest {
	attrs := map[string]string{"service.name": service}
	for k, v := range resource {
		attrs[k] = v
	}
	return &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource:   &resourcev1.Resource{Attributes: sortedAttrs(attrs)},
			ScopeSpans: []*tracev1.ScopeSpans{{Spans: spans}},
		}},
	}
}

func spanAttr(s *tracev1.Span, key string) string {
	return attrValue(s.GetAttributes(), key)
}

func unnamed(traceID, body string, at time.Time) model.Record {
	rec := line(traceID, body, at)
	rec.Feature = ""
	return rec
}

func wantFeature(t *testing.T, what string, got map[string]string, feature, source string) {
	t.Helper()
	if got[AttrFeature] != feature || got[AttrFeatureSource] != source {
		t.Errorf("%s: feature %q source %q, want %q %q", what, got[AttrFeature], got[AttrFeatureSource], feature, source)
	}
}

func spanAttrs(s *tracev1.Span) map[string]string {
	out := map[string]string{}
	collectAttrs(out, s.GetAttributes())
	return out
}

func TestRootFeaturePropagatesAcrossServices(t *testing.T) {
	e, out := newTestEngine(Config{Policy: keepAll})
	id := "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"

	// The downstream span and the log line arrive before the root span, as
	// they do when the root ends last.
	payment := fspan(id, 2, 1, t0.Add(5*time.Millisecond), map[string]string{"http.route": "/charge"})
	e.IngestTraces(fromService("payments-api", nil, payment), t0)
	stock := unnamed(id, "reserved stock", t0.Add(6*time.Millisecond))
	stock.Service = "inventory-api"
	e.IngestRecords([]model.Record{stock}, t0)
	root := fspan(id, 1, 0, t0, map[string]string{AttrFeature: "checkout"})
	e.IngestTraces(fromService("web", nil, root), t0)
	e.Tick(t0.Add(time.Minute))

	wantFeature(t, "root span", spanAttrs(root), "checkout", FeatureSourceExplicit)
	wantFeature(t, "payments span", spanAttrs(payment), "checkout", FeatureSourcePropagated)
	if spanAttr(payment, AttrFeatures) != "" {
		t.Errorf("one feature needs no list: %q", spanAttr(payment, AttrFeatures))
	}

	recs := out.records()
	if len(recs) != 1 {
		t.Fatalf("records %d", len(recs))
	}
	if recs[0].Feature != "checkout" || recs[0].Service != "inventory-api" {
		t.Fatalf("log record %+v", recs[0])
	}
	wantFeature(t, "log line", recs[0].Attributes, "checkout", FeatureSourcePropagated)

	s := e.Snapshot()
	if s.RecordsByFeatureSource[FeatureSourceExplicit] != 1 || s.RecordsByFeatureSource[FeatureSourcePropagated] != 2 {
		t.Fatalf("by source %+v", s.RecordsByFeatureSource)
	}
}

func TestRootBeatsEarlierRecordsAndOthersAreListed(t *testing.T) {
	e, _ := newTestEngine(Config{Policy: keepAll})
	id := "a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2"

	recs := fspan(id, 2, 1, t0.Add(-time.Second), map[string]string{"feature": "recommendations"})
	plain := fspan(id, 3, 1, t0, nil)
	root := fspan(id, 1, 0, t0, map[string]string{AttrFeature: "checkout"})
	e.IngestTraces(fromService("web", nil, recs, plain, root), t0)
	e.Tick(t0.Add(time.Minute))

	wantFeature(t, "recommendations span", spanAttrs(recs), "recommendations", FeatureSourceExplicit)
	wantFeature(t, "plain span", spanAttrs(plain), "checkout", FeatureSourcePropagated)
	for _, s := range []*tracev1.Span{recs, plain, root} {
		if got := spanAttr(s, AttrFeatures); got != "checkout,recommendations" {
			t.Errorf("span %d features %q", s.SpanId[7], got)
		}
	}
}

func TestEarliestNamedRecordWinsWithoutARoot(t *testing.T) {
	e, out := newTestEngine(Config{Policy: keepAll})
	id := "a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3"

	// Arrival order is not record order: the earliest line names search.
	late := line(id, "late", t0.Add(2*time.Second))
	late.Feature = "billing"
	early := line(id, "early", t0)
	early.Feature = "search"
	e.IngestRecords([]model.Record{late, unnamed(id, "middle", t0.Add(time.Second)), early}, t0)
	e.Tick(t0.Add(time.Minute))

	byBody := map[string]model.Record{}
	for _, rec := range out.records() {
		byBody[rec.Body] = rec
	}
	if byBody["middle"].Feature != "search" || byBody["middle"].Attributes[AttrFeatureSource] != FeatureSourcePropagated {
		t.Fatalf("middle %+v", byBody["middle"].Attributes)
	}
	if byBody["late"].Feature != "billing" {
		t.Fatalf("an explicit feature was overwritten: %+v", byBody["late"])
	}
	if got := byBody["middle"].Attributes[AttrFeatures]; got != "search,billing" {
		t.Fatalf("features %q", got)
	}
}

func TestRuleNamesATraceThatNamesNothing(t *testing.T) {
	e, _ := newTestEngine(Config{Policy: keepAll, Features: FeatureConfig{Rules: []FeatureRule{
		{Name: "payments-service", Feature: "payments", Match: map[string]string{"service.name": "payments-api"}},
		{Feature: "cart", Match: map[string]string{"http.route": "/api/cart/*"}},
	}}})
	id := "a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4"

	payment := fspan(id, 2, 1, t0.Add(-time.Second), nil)
	e.IngestTraces(fromService("payments-api", nil, payment), t0)
	root := fspan(id, 1, 0, t0, map[string]string{"http.route": "/api/cart/items/42"})
	e.IngestTraces(fromService("web", nil, root), t0)
	e.Tick(t0.Add(time.Minute))

	// The root span's rule wins over an earlier record's rule, and is
	// carried down the trace.
	for name, s := range map[string]*tracev1.Span{"root": root, "payment": payment} {
		got := spanAttrs(s)
		wantFeature(t, name, got, "cart", FeatureSourceRule)
		if got[AttrFeatureRule] != "cart" {
			t.Errorf("%s rule %q", name, got[AttrFeatureRule])
		}
	}
}

func TestRuleNeverBeatsAnExplicitFeature(t *testing.T) {
	e, _ := newTestEngine(Config{Policy: keepAll, Features: FeatureConfig{Rules: []FeatureRule{
		{Feature: "payments", Match: map[string]string{"service.name": "payments-api"}},
	}}})
	id := "a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5"

	payment := fspan(id, 2, 1, t0, nil)
	e.IngestTraces(fromService("payments-api", nil, payment), t0)
	e.IngestTraces(fromService("web", nil, fspan(id, 1, 0, t0, map[string]string{AttrFeature: "checkout"})), t0)
	e.Tick(t0.Add(time.Minute))

	wantFeature(t, "payment", spanAttrs(payment), "checkout", FeatureSourcePropagated)
}

func TestWithoutPropagationEachRecordStandsAlone(t *testing.T) {
	off := false
	e, _ := newTestEngine(Config{Policy: keepAll, Features: FeatureConfig{
		Propagate: &off,
		Rules:     []FeatureRule{{Feature: "payments", Match: map[string]string{"service.name": "payments-api"}}},
	}})
	id := "a6a6a6a6a6a6a6a6a6a6a6a6a6a6a6a6"

	payment := fspan(id, 2, 1, t0, nil)
	inventory := fspan(id, 3, 1, t0, nil)
	e.IngestTraces(fromService("payments-api", nil, payment), t0)
	e.IngestTraces(fromService("inventory-api", nil, inventory), t0)
	e.IngestTraces(fromService("web", nil, fspan(id, 1, 0, t0, map[string]string{AttrFeature: "checkout"})), t0)
	e.Tick(t0.Add(time.Minute))

	wantFeature(t, "payment", spanAttrs(payment), "payments", FeatureSourceRule)
	if got := spanAttr(inventory, AttrFeature); got != "" {
		t.Fatalf("inventory got %q with propagation off", got)
	}
	if n := e.Snapshot().RecordsByFeatureSource[FeatureSourceNone]; n != 1 {
		t.Fatalf("unnamed records %d", n)
	}
}

func TestResourceFeatureCountsAsExplicit(t *testing.T) {
	e, _ := newTestEngine(Config{Policy: keepAll})
	id := "a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7"

	s := fspan(id, 1, 0, t0, nil)
	e.IngestTraces(fromService("search-api", map[string]string{AttrFeature: "search"}, s), t0)
	e.Tick(t0.Add(time.Minute))

	wantFeature(t, "span", spanAttrs(s), "search", FeatureSourceExplicit)
}

func TestPolicySeesThePropagatedFeature(t *testing.T) {
	for _, key := range []string{AttrFeature, "feature"} {
		t.Run(key, func(t *testing.T) {
			e, out := newTestEngine(Config{Policy: Policy{Rules: []Rule{
				{Name: "checkout", Type: RuleAttribute, Key: key, Values: []string{"checkout"}},
			}}})
			id := "a8a8a8a8a8a8a8a8a8a8a8a8a8a8a8a8"

			named := line(id, "named", t0)
			named.Feature = "checkout"
			// The last record to arrive names nothing, so only the
			// resolved feature can match.
			e.IngestRecords([]model.Record{named, unnamed(id, "after", t0.Add(time.Millisecond))}, t0)
			e.Tick(t0.Add(time.Minute))

			recs := out.records()
			if len(recs) != 2 || recs[0].Attributes["featuretrace.rule"] != "checkout" {
				t.Fatalf("records %+v", recs)
			}
		})
	}
}

func TestLateRecordsTakeTheTraceFeature(t *testing.T) {
	e, out := newTestEngine(Config{Policy: keepAll, DecisionWait: time.Second})
	id := "a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9"

	named := line(id, "named", t0)
	named.Feature = "checkout"
	e.IngestRecords([]model.Record{named}, t0)
	e.Tick(t0.Add(time.Second))
	e.IngestRecords([]model.Record{unnamed(id, "late", t0.Add(1500*time.Millisecond))}, t0.Add(1500*time.Millisecond))

	recs := out.records()
	if len(recs) != 2 || recs[1].Body != "late" || recs[1].Feature != "checkout" {
		t.Fatalf("records %+v", recs)
	}
	wantFeature(t, "late", recs[1].Attributes, "checkout", FeatureSourcePropagated)
}

func TestTraceNamedOnlyAfterItWasDecided(t *testing.T) {
	e, out := newTestEngine(Config{Policy: keepAll, DecisionWait: time.Second})
	id := "b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1"

	e.IngestRecords([]model.Record{unnamed(id, "first", t0)}, t0)
	e.Tick(t0.Add(time.Second))
	named := line(id, "named", t0)
	named.Feature = "checkout"
	e.IngestRecords([]model.Record{named}, t0.Add(1100*time.Millisecond))
	e.IngestRecords([]model.Record{unnamed(id, "last", t0)}, t0.Add(1200*time.Millisecond))

	byBody := map[string]model.Record{}
	for _, rec := range out.records() {
		byBody[rec.Body] = rec
	}
	if byBody["first"].Feature != "" {
		t.Fatalf("first was exported before any feature was known: %+v", byBody["first"])
	}
	if byBody["last"].Feature != "checkout" {
		t.Fatalf("last %+v", byBody["last"])
	}
}

func TestRecordWithoutTraceUsesItsOwnRule(t *testing.T) {
	e, out := newTestEngine(Config{Policy: keepAll, Features: FeatureConfig{Rules: []FeatureRule{
		{Feature: "cron.cleanup", Match: map[string]string{"job": "cleanup-*"}},
	}}})

	rec := unnamed("", "swept", t0)
	rec.Attributes["job"] = "cleanup-sessions"
	e.IngestRecords([]model.Record{rec}, t0)

	recs := out.records()
	if len(recs) != 1 || recs[0].Feature != "cron.cleanup" || recs[0].Attributes[AttrFeatureSource] != FeatureSourceRule {
		t.Fatalf("records %+v", recs)
	}
}

func TestDroppedRecordsAreCountedButNotStamped(t *testing.T) {
	e, out := newTestEngine(Config{}) // errors only
	id := "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2"

	e.IngestRecords([]model.Record{line(id, "fine", t0), unnamed(id, "also fine", t0)}, t0)
	e.Tick(t0.Add(time.Minute))

	if len(out.records()) != 0 {
		t.Fatal("a successful trace was kept")
	}
	s := e.Snapshot()
	if s.RecordsByFeatureSource[FeatureSourceExplicit] != 1 || s.RecordsByFeatureSource[FeatureSourcePropagated] != 1 {
		t.Fatalf("counts are taken before sampling: %+v", s.RecordsByFeatureSource)
	}
}

func TestGlobMatch(t *testing.T) {
	cases := []struct {
		pattern, s string
		want       bool
	}{
		{"/api/cart/*", "/api/cart/items/42", true},
		{"/api/cart/*", "/api/cart/", true},
		{"/api/cart/*", "/api/cart", false},
		{"/api/*/items", "/api/cart/items", true},
		{"/api/*/items", "/api/cart/items/1", false},
		{"payments-api", "payments-api", true},
		{"payments-api", "payments-api-2", false},
		{"*", "", true},
		{"*-api", "orders-api", true},
		{"a*b*c", "aXbYbZc", true},
		{"a*b*c", "aXbYbZ", false},
		{"", "", true},
		{"", "x", false},
	}
	for _, c := range cases {
		if got := globMatch(c.pattern, c.s); got != c.want {
			t.Errorf("globMatch(%q, %q) = %t", c.pattern, c.s, got)
		}
	}
}

func TestFeatureNames(t *testing.T) {
	for _, name := range []string{"checkout", "checkout.payment", "create-user", "search_v2", "a.b.c", "3ds"} {
		if !ValidFeatureName(name) {
			t.Errorf("%q should be valid", name)
		}
	}
	for _, name := range []string{"", "Checkout", "checkout.", ".checkout", "check out", "checkout..payment", "-checkout", "checkout.*", strings.Repeat("a", 129)} {
		if ValidFeatureName(name) {
			t.Errorf("%q should be invalid", name)
		}
	}
}

func TestFeatureRulesAreValidated(t *testing.T) {
	bad := []FeatureRule{
		{Feature: "Cart", Match: map[string]string{"http.route": "/cart*"}},
		{Feature: "cart"},
		{Feature: "cart", Match: map[string]string{" ": "x"}},
	}
	for _, rule := range bad {
		if _, err := NewEngine(Config{Features: FeatureConfig{Rules: []FeatureRule{rule}}}); err == nil {
			t.Errorf("accepted %+v", rule)
		}
	}
}

func TestLoadReadsFeatureRules(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.yaml")
	yaml := `
features:
  propagate: false
  rules:
    - name: cart-routes
      feature: cart
      match:
        http.route: "/api/cart/*"
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Features.propagate() || len(cfg.Features.Rules) != 1 || cfg.Features.Rules[0].Match["http.route"] != "/api/cart/*" {
		t.Fatalf("features %+v", cfg.Features)
	}

	if err := os.WriteFile(path, []byte("features:\n  rules:\n    - feature: Cart\n      match: {a: b}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "features.rules[0]") {
		t.Fatalf("err %v", err)
	}
	if DefaultConfig().Features.propagate() != true {
		t.Fatal("propagation is on by default")
	}
}

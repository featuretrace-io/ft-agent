package counternoise

import (
	"testing"
	"time"
)

func TestDefaultPolicyKeepsErrorsAndSlowTraces(t *testing.T) {
	p := DefaultPolicy()

	errTrace := p.Decide(Input{ID: "abc", HasError: true, Duration: 10 * time.Millisecond})
	if !errTrace.Keep || errTrace.Reason != ReasonError {
		t.Fatalf("error trace: %+v", errTrace)
	}

	slow := p.Decide(Input{ID: "abc", Duration: 2 * time.Second})
	if !slow.Keep || slow.Reason != ReasonLatency {
		t.Fatalf("slow trace: %+v", slow)
	}
}

func TestAttributeRuleMatchesBeforeSample(t *testing.T) {
	p := Policy{Rules: []Rule{
		{Name: "checkout", Type: RuleAttribute, Key: "feature", Values: []string{"checkout"}},
		{Name: "rest", Type: RuleSample, Rate: 0},
	}}
	got := p.Decide(Input{ID: "t", Attributes: map[string]string{"feature": "checkout"}})
	if !got.Keep || got.Reason != ReasonAttribute || got.Rule != "checkout" {
		t.Fatalf("%+v", got)
	}
	other := p.Decide(Input{ID: "t", Attributes: map[string]string{"feature": "search"}})
	if other.Keep {
		t.Fatalf("unmatched attribute was kept: %+v", other)
	}
}

func TestSampleIsStableForATrace(t *testing.T) {
	p := Policy{Rules: []Rule{{Name: "rest", Type: RuleSample, Rate: 0.5}}}
	in := Input{ID: "trace-1"}
	first := p.Decide(in)
	second := p.Decide(in)
	if first != second {
		t.Fatalf("unstable sample: %+v vs %+v", first, second)
	}
}

func TestSampleKeyReplacesAnEmptyID(t *testing.T) {
	p := Policy{Rules: []Rule{{Name: "rest", Type: RuleSample, Rate: 0.5}}}
	kept := 0
	for i := 0; i < 400; i++ {
		if p.Decide(Input{SampleKey: untracedKey(uint64(i))}).Keep {
			kept++
		}
	}
	if kept < 120 || kept > 280 {
		t.Fatalf("kept %d of 400 at rate 0.5", kept)
	}
}

package agent

import (
	"context"
	"sync"
	"testing"
	"time"

	"featuretrace.io/agent/internals/model"
)

// captureExporter stands in for the FeatureTrace destination. The export
// queue calls it from its worker, so reads wait for the queue to empty.
type captureExporter struct {
	engine *Engine
	mu     sync.Mutex
	got    []model.Record
	spans  []model.Span
	calls  int
	fail   func() error // when set and non-nil, the attempt fails
}

func (c *captureExporter) Send(_ context.Context, logs []model.Record, spans []model.Span) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fail != nil {
		if err := c.fail(); err != nil {
			return err
		}
	}
	c.got = append(c.got, logs...)
	c.spans = append(c.spans, spans...)
	c.calls++
	return nil
}

func (c *captureExporter) sentSpans() []model.Span {
	c.engine.waitExports(5 * time.Second)
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]model.Span(nil), c.spans...)
}

func (c *captureExporter) records() []model.Record {
	c.engine.waitExports(5 * time.Second)
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]model.Record(nil), c.got...)
}

func mustEngine(cfg Config) *Engine {
	e, err := NewEngine(cfg)
	if err != nil {
		panic(err)
	}
	return e
}

var t0 = time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)

func newTestEngine(cfg Config) (*Engine, *captureExporter) {
	if cfg.DecisionWait == 0 {
		cfg.DecisionWait = 30 * time.Second
	}
	if len(cfg.Policy.Rules) == 0 {
		cfg.Policy = Policy{Rules: []Rule{{Name: "errors", Type: RuleError}}}
	}
	e := mustEngine(cfg)
	out := &captureExporter{engine: e}
	e.setFeatureTrace(out)
	return e, out
}

func line(traceID, body string, at time.Time) model.Record {
	rec := model.NewRecord()
	rec.Timestamp = at
	rec.TraceID = traceID
	rec.Body = body
	rec.SeverityText = "INFO"
	rec.Service = "user-api"
	rec.Feature = "create-user"
	rec.Source = "stdout"
	rec.Container = "demo-user-api-1"
	rec.Attributes["container.name"] = "demo-user-api-1"
	return rec
}

func finished(traceID, outcome string, at time.Time) model.Record {
	rec := line(traceID, "finished", at)
	rec.EventName = "featuretrace.trace.finished"
	rec.Attributes["featuretrace.trace.outcome"] = outcome
	return rec
}

func TestFinishedSuccessIsDroppedBeforeTheWait(t *testing.T) {
	e, out := newTestEngine(Config{})
	id := "11111111111111111111111111111111"

	e.IngestRecords([]model.Record{line(id, "started", t0), finished(id, "success", t0)}, t0)
	e.Tick(t0.Add(500 * time.Millisecond))
	if s := e.Snapshot(); s.TracesBuffered != 1 {
		t.Fatalf("decided inside the finish grace: %+v", s)
	}
	e.Tick(t0.Add(2 * time.Second))

	s := e.Snapshot()
	if s.TracesDropped != 1 || s.TracesDecidedEarly != 1 || s.TracesBuffered != 0 {
		t.Fatalf("stats %+v", s)
	}
	e.IngestRecords([]model.Record{line(id, "late", t0)}, t0.Add(3*time.Second))
	if len(out.records()) != 0 {
		t.Fatalf("a dropped success was exported: %+v", out.records())
	}
}

func TestFinishedFailureIsKeptAndRoundTrips(t *testing.T) {
	e, out := newTestEngine(Config{})
	id := "22222222222222222222222222222222"

	e.IngestRecords([]model.Record{line(id, "started", t0), finished(id, "failure", t0.Add(40*time.Millisecond))}, t0)
	e.Tick(t0.Add(2 * time.Second))

	if len(out.records()) != 2 {
		t.Fatalf("got %d records, want 2", len(out.records()))
	}
	got := out.records()[0]
	if got.TraceID != id || got.Body != "started" || got.Level != "info" {
		t.Fatalf("record %+v", got)
	}
	if got.Service != "user-api" || got.Feature != "create-user" || got.Source != "stdout" || got.Container != "demo-user-api-1" {
		t.Fatalf("projections %+v", got)
	}
	if !got.Timestamp.Equal(t0) {
		t.Fatalf("timestamp %s", got.Timestamp)
	}
	if got.Attributes["featuretrace.reason"] != ReasonError || got.Attributes["featuretrace.rule"] != "errors" {
		t.Fatalf("stamp %+v", got.Attributes)
	}
}

func TestFailureAfterSuccessMarkWinsInsideTheGrace(t *testing.T) {
	e, out := newTestEngine(Config{})
	id := "33333333333333333333333333333333"

	e.IngestRecords([]model.Record{finished(id, "success", t0)}, t0)
	e.IngestRecords([]model.Record{finished(id, "failure", t0)}, t0.Add(600*time.Millisecond))
	e.Tick(t0.Add(time.Second)) // quiet for 400ms only
	if len(out.records()) != 0 {
		t.Fatal("decided while records were still arriving")
	}
	e.Tick(t0.Add(2 * time.Second))
	if len(out.records()) != 2 {
		t.Fatalf("got %d records, want 2", len(out.records()))
	}
}

func TestLateErrorOfADroppedTraceIsKept(t *testing.T) {
	e, out := newTestEngine(Config{})
	id := "44444444444444444444444444444444"

	e.IngestRecords([]model.Record{finished(id, "success", t0)}, t0)
	e.Tick(t0.Add(2 * time.Second))

	failed := line(id, "payment failed", t0)
	failed.SeverityText = "ERROR"
	e.IngestRecords([]model.Record{failed}, t0.Add(3*time.Second))
	e.IngestRecords([]model.Record{line(id, "cleanup", t0)}, t0.Add(4*time.Second))

	if len(out.records()) != 2 {
		t.Fatalf("got %d records, want the error and what followed it", len(out.records()))
	}
}

func TestLongProcessIsKeptAndStreamed(t *testing.T) {
	e, out := newTestEngine(Config{})
	id := "55555555555555555555555555555555"

	long := line(id, "import running", t0)
	long.EventName = "featuretrace.trace.long_process"
	e.IngestRecords([]model.Record{line(id, "started", t0), long}, t0)
	e.Tick(t0.Add(time.Second))
	if len(out.records()) != 2 || out.records()[0].Attributes["featuretrace.reason"] != ReasonLongProcess {
		t.Fatalf("got %+v", out.records())
	}

	// Well past decision_wait, a kept trace is still streamed, not re-decided.
	at := t0
	for i := 0; i < 5; i++ {
		at = at.Add(20 * time.Second)
		e.IngestRecords([]model.Record{line(id, "still going", at)}, at)
		e.Tick(at)
	}
	if len(out.records()) != 7 {
		t.Fatalf("got %d records, want 7", len(out.records()))
	}
	if s := e.Snapshot(); s.TracesKept != 1 || s.TracesBuffered != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestUnmarkedTraceWaitsAndLogSpanCountsAsLatency(t *testing.T) {
	e, out := newTestEngine(Config{Policy: Policy{Rules: []Rule{
		{Name: "slow", Type: RuleLatency, Threshold: time.Second},
	}}})
	slow, fast := "66666666666666666666666666666666", "77777777777777777777777777777777"

	e.IngestRecords([]model.Record{
		line(slow, "start", t0), line(slow, "end", t0.Add(3*time.Second)),
		line(fast, "start", t0), line(fast, "end", t0.Add(20*time.Millisecond)),
	}, t0.Add(3*time.Second))
	e.Tick(t0.Add(10 * time.Second))
	if len(out.records()) != 0 {
		t.Fatal("decided before decision_wait with no finish mark")
	}
	e.Tick(t0.Add(40 * time.Second))
	if len(out.records()) != 2 || out.records()[0].TraceID != slow || out.records()[0].Attributes["featuretrace.reason"] != ReasonLatency {
		t.Fatalf("got %+v", out.records())
	}
}

func TestDryRunExportsEverythingAndStillCounts(t *testing.T) {
	e, out := newTestEngine(Config{DryRun: true})
	id := "88888888888888888888888888888888"

	e.IngestRecords([]model.Record{finished(id, "success", t0)}, t0)
	e.Tick(t0.Add(2 * time.Second))

	if len(out.records()) != 1 || out.records()[0].Attributes["featuretrace.reason"] != ReasonDrop {
		t.Fatalf("got %+v", out.records())
	}
	if _, ok := out.records()[0].Attributes["featuretrace.rule"]; ok {
		t.Fatal("a would-be drop names no rule")
	}
	if s := e.Snapshot(); s.TracesDropped != 1 || s.TracesKept != 0 || !s.DryRun {
		t.Fatalf("stats %+v", s)
	}
}

func TestUntracedLogsAreSampledPerRecord(t *testing.T) {
	e, out := newTestEngine(Config{Policy: Policy{Rules: []Rule{
		{Name: "errors", Type: RuleError},
		{Name: "rest", Type: RuleSample, Rate: 0.5},
	}}})
	recs := make([]model.Record, 400)
	for i := range recs {
		recs[i] = line("", "checkpoint complete", t0)
	}
	failed := line("", "could not connect", t0)
	failed.SeverityText = "ERROR"
	e.IngestRecords(append(recs, failed), t0)

	if n := len(out.records()); n < 120 || n > 280 {
		t.Fatalf("kept %d of 400 untraced logs at rate 0.5", n)
	}
	if last := out.records()[len(out.records())-1]; last.Body != "could not connect" {
		t.Fatalf("the untraced error was not kept: %+v", last)
	}
}

func TestNonHexTraceIDSurvivesTheRoundTrip(t *testing.T) {
	e, out := newTestEngine(Config{})
	e.IngestRecords([]model.Record{finished("req-42", "failure", t0)}, t0)
	e.Tick(t0.Add(2 * time.Second))
	if len(out.records()) != 1 || out.records()[0].TraceID != "req-42" {
		t.Fatalf("got %+v", out.records())
	}
	if _, ok := out.records()[0].Attributes[attrOriginalTraceID]; ok {
		t.Fatal("the carrier attribute leaked into the stored record")
	}
}

func TestFlushDecidesWhatIsStillHeld(t *testing.T) {
	e, out := newTestEngine(Config{})
	failed := line("99999999999999999999999999999999", "boom", t0)
	failed.SeverityText = "ERROR"
	e.IngestRecords([]model.Record{failed, line("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "fine", t0)}, t0)
	e.Flush(t0.Add(time.Second))
	if len(out.records()) != 1 || out.records()[0].Body != "boom" {
		t.Fatalf("got %+v", out.records())
	}
}

func (c *captureExporter) callCount() int {
	c.engine.waitExports(5 * time.Second)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

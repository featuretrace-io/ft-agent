package counternoise

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"counternoise.io/internals/model"
)

func waitIdle(t *testing.T, q *exportQueue) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !q.idle() {
		if time.Now().After(deadline) {
			t.Fatalf("queue did not empty: %+v", q.snapshot())
		}
		time.Sleep(time.Millisecond)
	}
}

func TestQueueRetriesInOrderUntilTheDestinationIsBack(t *testing.T) {
	q := newExportQueue("test", 1<<20, time.Second, time.Millisecond)
	defer q.close()

	var mu sync.Mutex
	var delivered []int
	failures := 3
	job := func(n int) exportJob {
		return exportJob{size: 10, send: func(context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			if failures > 0 {
				failures--
				return errors.New("connection refused")
			}
			delivered = append(delivered, n)
			return nil
		}}
	}
	for n := 1; n <= 3; n++ {
		q.push(job(n))
	}
	waitIdle(t, q)

	mu.Lock()
	defer mu.Unlock()
	if len(delivered) != 3 || delivered[0] != 1 || delivered[1] != 2 || delivered[2] != 3 {
		t.Fatalf("delivered %v, want 1 2 3", delivered)
	}
	if s := q.snapshot(); s.retries != 3 || s.lost != 0 || s.bytes != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestQueueGivesUpARefusedBatchAndMovesOn(t *testing.T) {
	q := newExportQueue("test", 1<<20, time.Second, time.Hour)
	defer q.close()

	delivered := make(chan struct{}, 1)
	q.push(exportJob{size: 10, send: func(context.Context) error {
		return permanentError{errors.New("401 Unauthorized")}
	}})
	q.push(exportJob{size: 10, send: func(context.Context) error {
		delivered <- struct{}{}
		return nil
	}})
	waitIdle(t, q) // a refused batch must not wait out the one-hour backoff

	if len(delivered) != 1 {
		t.Fatal("the batch behind a refused one was not sent")
	}
	if s := q.snapshot(); s.lost != 1 || s.retries != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestFullQueueGivesUpTheOldestWaitingBatch(t *testing.T) {
	q := newExportQueue("test", 30, time.Second, time.Hour)
	defer q.close()

	var mu sync.Mutex
	up := false
	var delivered []int
	started := make(chan struct{}, 8)
	job := func(n int) exportJob {
		return exportJob{size: 10, send: func(context.Context) error {
			started <- struct{}{}
			mu.Lock()
			defer mu.Unlock()
			if !up {
				return errors.New("down")
			}
			delivered = append(delivered, n)
			return nil
		}}
	}

	q.push(job(1))
	<-started // batch 1 failed once and now waits out the backoff
	for q.snapshot().retries == 0 {
		time.Sleep(time.Millisecond)
	}
	for n := 2; n <= 5; n++ {
		q.push(job(n))
	}
	// 30 bytes hold three batches of 10. Five were pushed: 1 and 2 are gone.
	if s := q.snapshot(); s.batches != 3 || s.bytes != 30 || s.lost != 2 {
		t.Fatalf("stats %+v", s)
	}
}

func TestEngineQueuesWhileFeatureTraceIsDown(t *testing.T) {
	e, out := newTestEngine(Config{})
	e.featuretraceQueue.close()
	e.featuretraceQueue = newExportQueue("featuretrace", 1<<20, time.Second, time.Millisecond)

	var mu sync.Mutex
	down := true
	out.fail = func() error {
		mu.Lock()
		defer mu.Unlock()
		if down {
			return errors.New("ingest api unavailable")
		}
		return nil
	}

	e.IngestRecords([]model.Record{finished("abababababababababababababababab", "failure", t0)}, t0)
	e.Tick(t0.Add(2 * time.Second))
	for e.Snapshot().ExportRetries == 0 {
		time.Sleep(time.Millisecond)
	}
	if s := e.Snapshot(); s.ExportQueueBatches != 1 || s.ExportQueueBytes == 0 || s.ExportErrors != 0 {
		t.Fatalf("while down: %+v", s)
	}

	mu.Lock()
	down = false
	mu.Unlock()
	if got := out.records(); len(got) != 1 {
		t.Fatalf("got %d records after the destination came back, want 1", len(got))
	}
	if s := e.Snapshot(); s.ExportQueueBatches != 0 || s.ExportErrors != 0 {
		t.Fatalf("after recovery: %+v", s)
	}
}

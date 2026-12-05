package agent

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"
)

// An export that fails is not lost. Each destination has a queue and one
// worker that delivers batches in order. When the destination is down the
// worker retries the oldest batch with backoff while new batches wait behind
// it. The queue is memory, bounded by bytes: when it is full the oldest
// waiting batch is given up, so the newest data survives a long outage.

const (
	exportBackoffMin = time.Second
	exportBackoffMax = 30 * time.Second
)

// permanentError marks a failure that a retry cannot fix, such as a rejected
// API key. The batch is given up at once so it does not block the queue.
type permanentError struct{ error }

func isPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

type exportJob struct {
	size int
	send func(ctx context.Context) error
}

type queueStats struct {
	batches int
	bytes   int
	retries int64
	lost    int64
}

type exportQueue struct {
	name     string
	maxBytes int
	timeout  time.Duration
	backoff  time.Duration // doubles after each failure, up to exportBackoffMax

	mu       sync.Mutex
	jobs     []exportJob
	bytes    int
	inflight bool
	retries  int64
	lost     int64

	wake chan struct{}
	stop chan struct{}
}

// newExportQueue starts the worker. backoff is the delay before the first
// retry of a failed batch.
func newExportQueue(name string, maxBytes int, timeout, backoff time.Duration) *exportQueue {
	q := &exportQueue{
		name:     name,
		maxBytes: maxBytes,
		timeout:  timeout,
		backoff:  backoff,
		wake:     make(chan struct{}, 1),
		stop:     make(chan struct{}),
	}
	go q.run()
	return q
}

// push adds a batch. It never blocks: ingest must not wait on a destination.
func (q *exportQueue) push(job exportJob) {
	q.mu.Lock()
	q.jobs = append(q.jobs, job)
	q.bytes += job.size
	evicted := 0
	for q.bytes > q.maxBytes {
		oldest := 0
		if q.inflight {
			oldest = 1 // the batch being sent right now is not ours to drop
		}
		if oldest >= len(q.jobs) {
			break
		}
		q.bytes -= q.jobs[oldest].size
		q.jobs = append(q.jobs[:oldest], q.jobs[oldest+1:]...)
		evicted++
	}
	q.lost += int64(evicted)
	q.mu.Unlock()

	if evicted > 0 {
		log.Printf("featuretrace-agent %s queue is full, gave up %d oldest batches", q.name, evicted)
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *exportQueue) run() {
	delay := q.backoff
	for {
		job, ok := q.head()
		if !ok {
			select {
			case <-q.wake:
				continue
			case <-q.stop:
				return
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), q.timeout)
		err := job.send(ctx)
		cancel()

		switch {
		case err == nil:
			q.done(false)
			delay = q.backoff
		case isPermanent(err):
			log.Printf("featuretrace-agent %s export refused, batch given up: %v", q.name, err)
			q.done(true)
			delay = q.backoff
		default:
			log.Printf("featuretrace-agent %s export failed, retrying in %s: %v", q.name, delay, err)
			q.retry()
			select {
			case <-time.After(delay):
			case <-q.stop:
				return
			}
			if delay *= 2; delay > exportBackoffMax {
				delay = exportBackoffMax
			}
		}
	}
}

func (q *exportQueue) head() (exportJob, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.jobs) == 0 {
		return exportJob{}, false
	}
	q.inflight = true
	return q.jobs[0], true
}

// done removes the batch that was just sent, or given up.
func (q *exportQueue) done(lost bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.bytes -= q.jobs[0].size
	q.jobs = q.jobs[1:]
	q.inflight = false
	if lost {
		q.lost++
	}
}

func (q *exportQueue) retry() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.inflight = false
	q.retries++
}

func (q *exportQueue) snapshot() queueStats {
	if q == nil {
		return queueStats{}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return queueStats{batches: len(q.jobs), bytes: q.bytes, retries: q.retries, lost: q.lost}
}

func (q *exportQueue) idle() bool {
	if q == nil {
		return true
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.jobs) == 0 && !q.inflight
}

func (q *exportQueue) close() {
	if q != nil {
		close(q.stop)
	}
}

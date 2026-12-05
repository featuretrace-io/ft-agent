package agent

import (
	"context"
	"log"
	"time"

	"featuretrace.io/agent/internals/enrich"
	"featuretrace.io/agent/internals/input"
	"featuretrace.io/agent/internals/model"
	"featuretrace.io/agent/internals/parser"
)

const (
	logBatchSize  = 500
	logBatchEvery = 500 * time.Millisecond
)

// runLogSource reads one container log source, parses each line into a log
// record, and hands batches to the engine. It returns when ctx is cancelled
// and every line already read has been ingested.
func (p *Engine) runLogSource(ctx context.Context, name string, source input.Input) {
	raw := make(chan input.RawLog, 4096)
	done := make(chan struct{})

	go func() {
		defer close(done)
		enricher := enrich.New(nil)
		batch := make([]model.Record, 0, logBatchSize)
		flush := func() {
			if len(batch) == 0 {
				return
			}
			p.IngestRecords(batch, p.now())
			batch = batch[:0]
		}
		ticker := time.NewTicker(logBatchEvery)
		defer ticker.Stop()
		for {
			select {
			case line, ok := <-raw:
				if !ok {
					flush()
					return
				}
				rec := parser.Parse(line)
				// A blank line carries no trace and no body.
				if rec.Body == "" && rec.EventName == "" && rec.TraceID == "" {
					continue
				}
				enricher.Enrich(&rec)
				batch = append(batch, rec)
				if len(batch) >= logBatchSize {
					flush()
				}
			case <-ticker.C:
				flush()
			}
		}
	}()

	if err := source.Start(ctx, raw); err != nil && ctx.Err() == nil {
		log.Printf("featuretrace-agent %s source stopped: %v", name, err)
	}
	close(raw)
	<-done
}

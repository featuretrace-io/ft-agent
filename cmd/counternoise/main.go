// Command counternoise is the OpenTelemetry agent, with tail-based filtering.
//
// It collects OTLP traces and logs over HTTP and gRPC and, when enabled, the
// logs of labelled Docker containers or of Kubernetes pods. It holds each trace until it can be judged,
// then sends what the policy keeps to a vendor backend (Datadog, New Relic,
// Grafana Cloud), to FeatureTrace, or to both.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"counternoise.io"
)

func main() {
	path := ""
	if len(os.Args) > 1 {
		path = os.Args[1]
	}
	cfg, err := counternoise.Load(path)
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	engine, err := counternoise.NewEngine(cfg)
	if err != nil {
		log.Fatal(err)
	}
	if err := engine.Run(ctx); err != nil {
		log.Fatal(err)
	}
}

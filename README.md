# counterNoise

counterNoise is the OpenTelemetry agent for traces and logs, with tail-based filtering. It collects the instrumentation itself and, once a request is over, decides whether those spans and logs are worth keeping.

Errors, slow requests, and the attributes you name are kept. The rest is sampled. What is kept goes to Datadog, New Relic, Grafana Cloud, or any other OTLP backend, unchanged except for a stamp saying why it was kept.

| | |
| --- | --- |
| Sources | OTLP over HTTP (4318) and gRPC (4317). Logs of Docker containers. Logs of Kubernetes pods. |
| Destinations | Any OTLP backend. [FeatureTrace](#featuretrace). Both at once. |
| Licence | Apache 2.0 |

## Try it without losing anything

```bash
docker build -t counternoise .

docker run --rm -p 4317:4317 -p 4318:4318 \
  -e COUNTERNOISE_UPSTREAM=https://otlp.datadoghq.com \
  -e COUNTERNOISE_HEADERS=dd-api-key=YOUR_KEY \
  -e COUNTERNOISE_DRY_RUN=true \
  counternoise
```

Point your OpenTelemetry SDK at it. In dry run everything is still exported. Records the policy would drop are stamped `counternoise.reason=drop`, and the counters show the cut:

```bash
curl -s localhost:4318/stats
# "bytes_saved_ratio": 0.82  → 82% less volume would reach the backend
```

Remove `COUNTERNOISE_DRY_RUN` when the number looks right.

## How it collects

| Source | Do this |
| --- | --- |
| Apps with an OpenTelemetry SDK | `OTEL_EXPORTER_OTLP_ENDPOINT=http://counternoise:4317` (gRPC) or `:4318` (HTTP) |
| Containers that log to stdout | Label the container `counternoise.enabled=true` and mount Docker's log directory, or install the Helm chart on Kubernetes. |

```bash
# Docker: tail labelled containers
docker run --rm -p 4317:4317 -p 4318:4318 \
  -v /var/lib/docker/containers:/var/lib/docker/containers:ro \
  -e COUNTERNOISE_DOCKER=true \
  -e COUNTERNOISE_UPSTREAM=https://otlp.datadoghq.com \
  -e COUNTERNOISE_HEADERS=dd-api-key=YOUR_KEY \
  counternoise

# Kubernetes: a DaemonSet that reads annotated pods
helm install counternoise ./charts/counternoise \
  --set image.repository=<your-registry>/counternoise \
  --set upstream=https://otlp.datadoghq.com \
  --set headersSecret=counternoise
```

## What it keeps

| Rule | Keeps the trace when |
| --- | --- |
| `error` | a span status is ERROR, an HTTP status is 5xx, a log severity is ERROR or higher, or the trace carries a failure finish mark |
| `latency` | the trace took at least `threshold` |
| `attribute` | an attribute of the trace matches `key` and one of `values` |
| `sample` | the trace falls inside `rate` (stable per trace id) |

Rules run in order. The first match is kept. Anything left is dropped. The default policy keeps errors, keeps traces of one second or longer, and keeps 5% of the rest.

```yaml
policies:
  - name: errors
    type: error
  - name: slow
    type: latency
    threshold: 1s
  - name: checkout
    type: attribute
    key: feature
    values: ["checkout"]
  - name: rest
    type: sample
    rate: 0.05
```

Kept spans and logs are stamped `counternoise.reason` and `counternoise.rule`, so the backend can show which rule accounts for the volume that remains.

## When it decides

A trace is held in memory and decided at the first of:

1. a long-process mark (`counternoise.trace.disposition=long_process`): kept at once, the rest is streamed;
2. a finish mark (`counternoise.trace.outcome=success|failure`), once the trace has been quiet for `finish_grace` (1s);
3. `decision_wait` (10s) since its first record.

Marks are optional. Without them this is ordinary tail sampling. With them a trace leaves memory about a second after the request ends. A mark is one attribute on a span, or one field on a JSON log line, so a service with no tracing at all can still say "this request is over".

A late error on a trace that was already dropped is kept from that record on.

## When the backend is down

Kept batches wait in a queue, per destination, and are retried with backoff (1s up to 30s) until the backend answers. Ingest never blocks on the network. The queue is bounded by `export_queue_mb` (64 MB): past it the oldest waiting batch is given up and counted. A batch the backend refuses outright, such as a wrong API key, is given up at once so it cannot block the queue.

The queue is memory. It rides out a backend outage, not a crash of counterNoise itself.

## Observing it

| Endpoint | |
| --- | --- |
| `GET /stats` | JSON: traces, spans, logs and bytes kept and dropped, by reason; `bytes_saved_ratio`; the export queue |
| `GET /metrics` | The same counters for Prometheus |
| `GET /health` | `{"status":"ok"}` |

## Configuration

`config.yaml` documents every key. Environment variables override the file:

| Variable | Sets |
| --- | --- |
| `COUNTERNOISE_CONFIG` | path of the YAML file |
| `COUNTERNOISE_LISTEN` | OTLP/HTTP address, default `:4318` |
| `COUNTERNOISE_GRPC_LISTEN` | OTLP/gRPC address, default `:4317`, or `off` |
| `COUNTERNOISE_UPSTREAM` | OTLP destination |
| `COUNTERNOISE_HEADERS` | `name=value,name=value` sent to the upstream |
| `COUNTERNOISE_FEATURETRACE` | FeatureTrace ingest `host:port` |
| `COUNTERNOISE_DOCKER` | `true` to tail labelled containers |
| `COUNTERNOISE_KUBERNETES` | `true` to tail pod logs of this node |
| `COUNTERNOISE_DRY_RUN` | `true` to export everything and only count drops |

| Backend | `upstream` | Header |
| --- | --- | --- |
| Datadog | `https://otlp.datadoghq.com` | `dd-api-key` |
| New Relic | `https://otlp.nr-data.net` | `api-key` |
| Grafana Cloud (Tempo and Loki via the OTLP gateway) | `https://otlp-gateway-<region>.grafana.net/otlp` | `Authorization: Basic …` |
| Any other OTLP receiver | that receiver's base URL | whatever it requires |

## Examples

| File | Setup |
| --- | --- |
| `examples/dry-run.yaml` | Measure the cut before making it |
| `examples/datadog.yaml`, `newrelic.yaml`, `grafana-cloud.yaml` | Collects OTLP, exports what it keeps to the vendor |
| `examples/docker-logs-to-datadog.yaml` | Container logs in, Datadog out |
| `examples/kubernetes.yaml` | Pod logs in, vendor out (what the Helm chart generates) |
| `examples/featuretrace.yaml` | Container logs in, FeatureTrace out |

## Limits

- **One instance sees one stream.** A trace is held in the process that received it. There is no routing by trace id, so two instances behind a load balancer each judge part of a trace. On Kubernetes the DaemonSet decides per node. `charts/counternoise/README.md` says when to use a single Deployment instead.
- **Memory only.** The trace buffer and the export queues do not survive a crash.
- **Four rule types.** No rate limiting and no expression language.
- **OTLP/HTTP out.** The OTLP destination does not export over gRPC.

## FeatureTrace

FeatureTrace is a storage backend and log viewer that groups logs by product feature. counterNoise is its agent: set `featuretrace.endpoint: host:50051` and kept logs are stored there. It can be set together with `upstream`, so the same kept records go to your vendor and to FeatureTrace. Spans go to the OTLP upstream only.

`internals/ingestpb` is a copy of FeatureTrace's ingest contract. Change it together with FeatureTrace's `proto/v1/ingest.proto`.

## Development

```bash
go test -race ./...
go run ./cmd/counternoise config.yaml
```

| Path | What |
| --- | --- |
| `policy.go` | Rules and the decision |
| `engine.go` | Buffer by trace, decision timing, verdicts, stats |
| `queue.go` | Per-destination export queue and retry |
| `otlp.go`, `grpc.go`, `convert.go` | OTLP over HTTP and gRPC, and container log record to and from OTLP |
| `logsource.go`, `internals/input`, `internals/parser`, `internals/enrich` | The Docker and Kubernetes log sources |
| `internals/output`, `internals/ingestpb` | The FeatureTrace destination |
| `metrics.go` | `/metrics` |
| `charts/counternoise` | Helm chart |

Releases: pushing a tag `v*` builds the image for amd64 and arm64 and publishes it to `ghcr.io/<owner>/<repo>` (`.github/workflows/release.yml`).

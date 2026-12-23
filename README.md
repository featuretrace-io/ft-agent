# FeatureTrace Agent

FeatureTrace Agent is the collector for the FeatureTrace platform. It collects OpenTelemetry traces, logs and metrics, reads Prometheus endpoints, and tails the logs of Docker containers and Kubernetes pods. Once a request is over, it decides whether those spans and logs are worth keeping, and sends what it keeps to the FeatureTrace backend.

Errors, slow requests, and the attributes you name are kept. The rest is sampled. Metrics are never sampled. A kept record is stamped with the reason and the rule that kept it.

| | |
| --- | --- |
| Sources | OTLP over HTTP (4318; protobuf, or JSON with hex or base64 ids) and gRPC (4317). Prometheus endpoints. Logs of Docker containers. Logs of Kubernetes pods. |
| Destination | The FeatureTrace ingest API (`featuretrace.endpoint`). |
| Licence | Apache 2.0 |

## Try it without losing anything

```bash
docker run --rm -p 4317:4317 -p 4318:4318 \
  -e FEATURETRACE_AGENT_ENDPOINT=acme.ingest.featuretrace.io:443 \
  -e FEATURETRACE_AGENT_API_KEY=ftk_... \
  -e FEATURETRACE_AGENT_DRY_RUN=true \
  ghcr.io/featuretrace-io/ft-agent:0.4
```

The image is public, for amd64 and arm64. `docker build -t featuretrace-agent .` builds the same thing from this repository.

The endpoint and the API key are on your tenant's page in FeatureTrace; the key is shown once, when it is created.

Point your OpenTelemetry SDK at it. In dry run everything is still exported. Records the policy would drop are stamped `featuretrace.reason=drop`, and the counters show the cut:

```bash
curl -s localhost:4318/stats
# "bytes_saved_ratio": 0.82  → 82% less volume would reach the backend
```

Remove `FEATURETRACE_AGENT_DRY_RUN` when the number looks right.

## How it collects

| Source | Do this |
| --- | --- |
| Apps with an OpenTelemetry SDK | `OTEL_EXPORTER_OTLP_ENDPOINT=http://featuretrace-agent:4317` (gRPC) or `:4318` (HTTP) |
| Anything with a Prometheus endpoint | `FEATURETRACE_AGENT_SCRAPE=postgres=db-exporter:9187`, or `metrics.scrape` in the config |
| Containers that log to stdout | Label the container `featuretrace.io/enabled=true` and mount Docker's log directory, or install the Helm chart on Kubernetes. |

```bash
# Docker: tail labelled containers
docker run --rm -p 4317:4317 -p 4318:4318 \
  -v /var/lib/docker/containers:/var/lib/docker/containers:ro \
  -e FEATURETRACE_AGENT_DOCKER=true \
  -e FEATURETRACE_AGENT_ENDPOINT=acme.ingest.featuretrace.io:443 \
  -e FEATURETRACE_AGENT_API_KEY=ftk_... \
  ghcr.io/featuretrace-io/ft-agent:0.4

# Kubernetes: a DaemonSet that reads annotated pods
kubectl create secret generic featuretrace-api-key --from-literal=api-key=ftk_...
helm install featuretrace-agent ./charts/featuretrace-agent \
  --set featuretrace.endpoint=acme.ingest.featuretrace.io:443 \
  --set featuretrace.apiKeySecret=featuretrace-api-key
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
    key: featuretrace.feature
    values: ["checkout"]
  - name: rest
    type: sample
    rate: 0.05
```

Kept spans and logs are stamped `featuretrace.reason` and `featuretrace.rule`, so the backend can show which rule accounts for the volume that remains.

An `attribute` rule on `featuretrace.feature` (or `feature`) sees the trace's feature after propagation, so it keeps the whole trace, including services that never set the feature themselves.

## Health before sampling

With a FeatureTrace destination, the agent also counts every request before the policy decides, kept or dropped, and sends the counts every `metrics.interval` (15s):

| Metric | Labels |
| --- | --- |
| `requests` | feature, service, version, route, status class, edge, within |
| `errors` | feature, service, version, route, edge, within |
| `duration_ms` | the same, as a histogram (5 ms to 60 s), with up to five example trace ids |
| `traces_kept`, `traces_dropped` | feature, rule |
| `error_signatures` | feature, service, version, signature, type, message, frame, kind |

A request is a server or consumer span (or a root span). A checkout that crosses four services is four requests, one per service, and one checkout, so each request also says what it is to its feature:

| Label | The request |
| --- | --- |
| `edge="true"` | came from outside what this agent sees |
| `edge="feature"` | was made by another feature: `recommendations` called by `home` |
| `within="checkout"` | was already in `checkout`. For `checkout.payment` it is a request to it; for `checkout` it is one more hop, and is not counted again |
| neither | cannot be placed: its caller is missing from the trace |

Error rate and latency in FeatureTrace come from these, so they do not move when the policy drops more. Routes come from `http.route`, else the span name with ids folded to `{id}`; past `metrics.max_series` series per interval, new routes are folded into `__other__`. `metrics.enabled: false` stops it.

`error_signatures` counts failures by what went wrong, so FeatureTrace can list errors with exact counts while it keeps 5% of the traffic. A failure is an `exception` event on a span, a span with an error status and a message (or an entry span that failed with an HTTP 5xx), or an error or fatal log line. Its signature is the service, the exception type, the message with quoted values, ids, addresses and numbers folded (`card {n} declined for order {s}`), and the first frame of the stack in your own code, without the line number (`PaymentsService.pay (payments/payments.service.js)`). A failure counts once per trace: a span and a log line that say the same thing are one. Past 200 signatures in one interval, new ones count under the signature `other`.

## Application metrics

What your services measure themselves: orders placed, queue length, pool size, heap. They arrive as OTLP metrics (the FeatureTrace SDKs, or any OpenTelemetry SDK), or the agent reads them from Prometheus endpoints:

```yaml
metrics:
  scrape:
    - job: postgres                  # the service the metrics are of
      targets: ["db-exporter:9187"]  # host:port, or a whole URL
      path: /metrics                 # default
      interval: 15s                  # default
      labels: { env: prod }          # added to every series of the job
```

None of it is sampled. Every `metrics.interval` the agent sends one point per series:

| Type | What is sent | Over a service's instances |
| --- | --- | --- |
| Counter | the increase since the last point; a restart is not a drop | added up |
| Histogram | the same, per bucket, over the application's own buckets | added up |
| Gauge | the last value | kept apart, by `instance` |

| It arrives as | It is stored as |
| --- | --- |
| Up-down counter | a gauge |
| Exponential histogram | a histogram with fixed buckets, each √2 wider than the one before |
| Summary | counters `_count` and `_sum`, and a gauge with a `quantile` label |

Labels are the point's own attributes, with `service`. `featuretrace.feature`, on the point or its resource, names the feature; the FeatureTrace SDKs set it from the request. Example traces travel with counters and histograms, only those the policy kept, so the link from a chart always opens.

Each scrape also writes `up`: 1 when the target answered, 0 when it did not.

Every distinct label set is a series. Past `metrics.app_max_series` (5000) in an interval, what is new is counted in one series per metric labelled `__other__="true"`, and `/stats` shows `metric_points_folded`.

List a scrape target in one agent only. An agent on every node (the Kubernetes DaemonSet) would read it once per node, and count everything that often. Targets are listed by hand: the agent does not find them in Kubernetes yet.

## Policy from FeatureTrace

With a FeatureTrace destination, the agent asks for its workspace's policy every 30 seconds (`featuretrace.policy_pull`, on by default). When the workspace has one, it replaces the file's `policies` at once, without a restart; when the workspace removes it, the file's policies come back. A policy the agent cannot run is refused and the current one kept. The last policy from FeatureTrace is written to `featuretrace.policy_cache`, so a restart while FeatureTrace is unreachable starts with it.

Each pull also reports the agent (id, version, host, `labels`, the policy version it runs, dry run) for FeatureTrace's fleet view. `/stats` shows `policy_source` (`file`, `backend` or `cache`) and `policy_version`.

## Features

FeatureTrace groups everything by product feature: checkout, search, login. Every span and log record the agent exports carries `featuretrace.feature`. It comes from the first of these layers that has a value:

| Layer | Where the feature comes from | `featuretrace.feature.source` |
| --- | --- | --- |
| Explicit | `featuretrace.feature` (or `feature`) on the span or log record, or `featuretrace.feature` on its resource. The FeatureTrace SDKs set it, and pass it to the next service in the `x-feature` header. | `explicit` |
| Propagated | The trace's **primary feature**, copied to every record of the trace that does not name one, in every service. `payments-api` inherits `checkout` without a code change. | `propagated` |
| Rule | `features.rules` in the config, for traces that no record names. The root span is tried first, and the result is carried to the whole trace. | `rule`, with the rule's name in `featuretrace.feature.rule` |

The primary feature of a trace is the explicit feature of its root span. If the root span names none, it is the feature on the earliest record that names one. If no record names one, it is the first rule that matches the root span, then the first rule that matches any record.

A record that names its own feature keeps it. When the records of a trace name more than one feature, each record is also stamped `featuretrace.features`: all of them, comma separated, the primary first (`checkout,recommendations`).

```yaml
features:
  propagate: true            # default
  rules:
    - name: cart-routes      # stamped as featuretrace.feature.rule; default: the feature
      feature: cart
      match:                 # every key must match; * is any run of characters, / included
        http.route: "/api/cart/*"
    - feature: payments
      match:
        service.name: payments-api
```

`match` reads span and log attributes and resource attributes, such as `service.name`, `http.route` or `k8s.namespace.name`.

### Naming features

Feature names are lowercase letters, digits, `-` and `_`, with a dot between levels:

| Name | Means |
| --- | --- |
| `checkout` | a feature |
| `checkout.payment` | a part of `checkout` |
| `checkout.payment.3ds` | a part of `checkout.payment` |

A dot only ever means "part of", so a parent can include its children without a schema of its own: the FeatureTrace query API reads `feature=checkout.*` as `checkout` plus everything under it. Rule features must follow this convention, or the config does not load. Names that applications set are passed through as they are, so keep them to the same form.

`/stats` and `/metrics` count every decided record, kept or not, by layer (`records_by_feature_source`). The `none` count is the traffic no layer could name: it says where a rule is missing.

## When it decides

A trace is held in memory and decided at the first of:

1. a long-process mark (`featuretrace.trace.disposition=long_process`): kept at once, the rest is streamed;
2. a finish mark (`featuretrace.trace.outcome=success|failure`), once the trace has been quiet for `finish_grace` (1s);
3. `decision_wait` (10s) since its first record.

Marks are optional. Without them this is ordinary tail sampling. With them a trace leaves memory about a second after the request ends. A mark is one attribute on a span, or one field on a JSON log line, so a service with no tracing at all can still say "this request is over".

A late error on a trace that was already dropped is kept from that record on.

## When the backend is down

Kept batches wait in a queue, per destination, and are retried with backoff (1s up to 30s) until the backend answers. Ingest never blocks on the network. The queue is bounded by `export_queue_mb` (64 MB): past it the oldest waiting batch is given up and counted. A batch the backend refuses outright, such as a wrong API key, is given up at once so it cannot block the queue.

The queue is memory. It rides out a backend outage, not a crash of FeatureTrace Agent itself.

## Observing it

| Endpoint | |
| --- | --- |
| `GET /stats` | JSON: traces, spans, logs and bytes kept and dropped, by reason; `bytes_saved_ratio`; the export queue; the policy running (`policy_source`, `policy_version`) and `agent_id` |
| `GET /metrics` | The same counters for Prometheus |
| `GET /health` | `{"status":"ok"}` |

## Configuration

`config.yaml` documents every key. Environment variables override the file:

| Variable | Sets |
| --- | --- |
| `FEATURETRACE_AGENT_CONFIG` | path of the YAML file |
| `FEATURETRACE_AGENT_LISTEN` | OTLP/HTTP address, default `:4318` |
| `FEATURETRACE_AGENT_GRPC_LISTEN` | OTLP/gRPC address, default `:4317`, or `off` |
| `FEATURETRACE_AGENT_UPSTREAM` | OTLP destination |
| `FEATURETRACE_AGENT_HEADERS` | `name=value,name=value` sent to the upstream |
| `FEATURETRACE_AGENT_ENDPOINT` | FeatureTrace ingest `host:port` |
| `FEATURETRACE_AGENT_API_KEY` | FeatureTrace ingest API key (`ftk_...`) |
| `FEATURETRACE_AGENT_INSECURE` | `true` to send to FeatureTrace without TLS (a local stack) |
| `FEATURETRACE_AGENT_DOCKER` | `true` to tail labelled containers |
| `FEATURETRACE_AGENT_KUBERNETES` | `true` to tail pod logs of this node |
| `FEATURETRACE_AGENT_DRY_RUN` | `true` to export everything and only count drops |
| `FEATURETRACE_AGENT_METRICS` | `false` to stop sending metrics to FeatureTrace |
| `FEATURETRACE_AGENT_SCRAPE` | `job=host:port,job=host:port`: Prometheus endpoints to read |
| `FEATURETRACE_AGENT_POLICY_PULL` | `false` to run only the file's policies |
| `FEATURETRACE_AGENT_POLICY_CACHE` | file for the last policy from FeatureTrace |
| `FEATURETRACE_AGENT_LABELS` | `name=value,name=value` shown in FeatureTrace's fleet view |

`FEATURETRACE_AGENT_UPSTREAM` is the comparison sidecar: the same kept records, beside a backend you already run. It is off unless you set it.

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
| `examples/featuretrace.yaml` | Container logs in, FeatureTrace out |
| `examples/kubernetes.yaml` | Pod logs in, FeatureTrace out (what the Helm chart generates) |
| `examples/datadog.yaml`, `newrelic.yaml`, `grafana-cloud.yaml` | Comparison sidecar: the same kept records, beside that vendor |
| `examples/docker-logs-to-datadog.yaml` | Comparison sidecar for container logs |

## Limits

- **One instance sees one stream.** A trace is held in the process that received it. There is no routing by trace id, so two instances behind a load balancer each judge part of a trace. On Kubernetes the DaemonSet decides per node. `charts/featuretrace-agent/README.md` says when to use a single Deployment instead.
- **Memory only.** The trace buffer and the export queues do not survive a crash.
- **Four rule types.** No rate limiting and no expression language.
- **OTLP/HTTP out.** The OTLP destination does not export over gRPC.

## FeatureTrace

Set `featuretrace.endpoint` to your tenant's ingest address, `<slug>.ingest.featuretrace.io:443`, and `featuretrace.api_key` (or `FEATURETRACE_AGENT_API_KEY`) to one of its API keys. The key goes with every call as gRPC metadata `authorization: Bearer ftk_...`. It works only at its own tenant's address: the same key sent to another tenant's host is refused. TLS is used for port 443 (or no port); `featuretrace.insecure: true` turns it off for a local stack. A connection without TLS to any other port works as before, with a warning when it carries a key to a host other than this machine. A refused key (`Unauthenticated`) or a suspended tenant (`PermissionDenied`) gives the batch up at once, like any refusal.

Kept spans and logs are stored by the FeatureTrace platform and shown in its dashboard, grouped by product feature. The records of one decision go in one call, so a trace is stored together. The decision (`featuretrace.reason`, `featuretrace.rule`) and the feature list (`featuretrace.features`) are sent as fields of the contract, not as attributes. `upstream` is optional: the same kept records can also be exported to an OTLP backend you already run, so the two can be compared.

`internals/ingestpb` is a copy of FeatureTrace's ingest contract, v2. Change it together with FeatureTrace's `proto/v2/ingest.proto`. A backend that only serves v1 refuses the call (`Unimplemented`), and the batch is given up: upgrade the backend first. A backend without `GetPolicy`, `SendMetrics` or `SendAppMetrics` answers `Unimplemented` too: the agent then runs its file's policies and stops sending those metrics.

## Development

```bash
go test -race ./...
go run ./cmd/featuretrace-agent config.yaml
```

| Path | What |
| --- | --- |
| `policy.go` | Rules and the decision |
| `features.go` | Feature assignment: explicit, propagated, rules |
| `engine.go` | Buffer by trace, decision timing, verdicts, stats |
| `queue.go` | Per-destination export queue and retry |
| `otlp.go`, `grpc.go`, `convert.go` | OTLP over HTTP and gRPC, and container log record to and from OTLP |
| `logsource.go`, `internals/input`, `internals/parser`, `internals/enrich` | The Docker and Kubernetes log sources |
| `internals/output`, `internals/ingestpb` | The FeatureTrace destination |
| `metrics.go` | `/metrics` |
| `metrics_red.go` | Health metrics before sampling |
| `metrics_app.go` | Application metrics: increases, buckets, series |
| `scrape.go` | Prometheus endpoints |
| `policy_pull.go` | Policy from FeatureTrace, its cache, and the agent's report |
| `charts/featuretrace-agent` | Helm chart |

The version (`Version`, reported to FeatureTrace) is set at build time: `docker build --build-arg VERSION=0.4.0 .`

Releases: pushing a tag `v*` builds the image for amd64 and arm64 and publishes it to `ghcr.io/featuretrace-io/ft-agent` (`.github/workflows/release.yml`).

# counterNoise Helm chart

Runs counterNoise on a cluster. It reads the logs of the pods you choose, takes OTLP from your apps on 4317 and 4318, and sends what the policy keeps to your backend.

```bash
kubectl create secret generic counternoise \
  --from-literal=headers='dd-api-key=YOUR_KEY'

helm install counternoise ./charts/counternoise \
  --set image.repository=<your-registry>/counternoise \
  --set upstream=https://otlp.datadoghq.com \
  --set headersSecret=counternoise \
  --set dryRun=true
```

Start with `dryRun=true`: everything is still exported, and `/stats` shows what the policy would remove.

Opt a pod in with an annotation on its template:

```yaml
metadata:
  annotations:
    counternoise.enabled: "true"
```

Or read everything with `--set kubernetes.select=all` and opt pods out with `counternoise.enabled: "false"`.

## Which kind

| `kind` | Sees | Use it when |
| --- | --- | --- |
| `DaemonSet` (default) | Per node: the pod logs of the node, and OTLP from the apps on it | You want pod logs, or requests mostly stay on one node |
| `Deployment` | One instance for the cluster, OTLP only | A request crosses nodes and its trace must be kept or dropped as a whole |

A trace is judged by the instance that holds it. With a DaemonSet, a request that crosses two nodes is judged by each node on the part it saw. Sampling stays consistent because it hashes the trace id, but an error on one node keeps only that node's part. The Deployment is a single replica for the same reason.

## What it needs

- `/var/log/pods` from the node, mounted read-only (DaemonSet).
- Permission to list pods, to read their annotations and labels (DaemonSet). Nothing else.
- Root, with every capability dropped and a read-only root filesystem, because pod log files are root-only. The Deployment runs as a non-root user.

On nodes that still use the Docker runtime, `/var/log/pods` holds symlinks. Mount `/var/lib/docker/containers` as well through `extraVolumes` and `extraVolumeMounts`.

Every value is documented in `values.yaml`.

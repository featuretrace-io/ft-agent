# FeatureTrace Agent.
#
#   docker build -t featuretrace-agent .
#
# OTLP in (HTTP 4318, gRPC 4317), kept logs out to FeatureTrace:
#   docker run --rm -p 4317:4317 -p 4318:4318 \
#     -e FEATURETRACE_AGENT_ENDPOINT=featuretrace-ingest:50051 \
#     featuretrace-agent
#
# Tailing labelled containers as well:
#   docker run --rm -p 4317:4317 -p 4318:4318 \
#     -v /var/lib/docker/containers:/var/lib/docker/containers:ro \
#     -e FEATURETRACE_AGENT_DOCKER=true \
#     -e FEATURETRACE_AGENT_ENDPOINT=featuretrace-ingest:50051 \
#     featuretrace-agent

FROM golang:1.26-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
# Shown in FeatureTrace's fleet view. The release workflow passes the tag.
ARG VERSION=0.2.0-dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X featuretrace.io/agent.Version=${VERSION}" -o /out/featuretrace-agent ./cmd/featuretrace-agent

FROM alpine:3.22
# Vendor OTLP intakes are HTTPS.
RUN apk add --no-cache ca-certificates
COPY --from=build /out/featuretrace-agent /usr/local/bin/featuretrace-agent
COPY config.yaml /etc/featuretrace-agent/config.yaml
ENV FEATURETRACE_AGENT_CONFIG=/etc/featuretrace-agent/config.yaml
EXPOSE 4317 4318

# Runs as root: container log files on the host are root-only.
ENTRYPOINT ["featuretrace-agent"]

# counterNoise.
#
#   docker build -t counternoise .
#
# In front of a backend, OTLP in (HTTP 4318, gRPC 4317) and OTLP out:
#   docker run --rm -p 4317:4317 -p 4318:4318 \
#     -e COUNTERNOISE_UPSTREAM=https://otlp.datadoghq.com \
#     -e COUNTERNOISE_HEADERS=dd-api-key=YOUR_KEY \
#     counternoise
#
# Tailing labelled containers as well:
#   docker run --rm -p 4317:4317 -p 4318:4318 \
#     -v /var/lib/docker/containers:/var/lib/docker/containers:ro \
#     -e COUNTERNOISE_DOCKER=true \
#     -e COUNTERNOISE_UPSTREAM=https://otlp.datadoghq.com \
#     -e COUNTERNOISE_HEADERS=dd-api-key=YOUR_KEY \
#     counternoise

FROM golang:1.26-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/counternoise ./cmd/counternoise

FROM alpine:3.22
# Vendor OTLP intakes are HTTPS.
RUN apk add --no-cache ca-certificates
COPY --from=build /out/counternoise /usr/local/bin/counternoise
COPY config.yaml /etc/counternoise/config.yaml
ENV COUNTERNOISE_CONFIG=/etc/counternoise/config.yaml
EXPOSE 4317 4318

# Runs as root: container log files on the host are root-only.
ENTRYPOINT ["counternoise"]

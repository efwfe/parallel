FROM --platform=$BUILDPLATFORM golang:1.24-alpine AS builder

WORKDIR /src

COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/

ARG TARGETARCH
RUN set -eu; \
    ARCH="${TARGETARCH:-$(go env GOARCH)}"; \
    go mod tidy; \
    CGO_ENABLED=0 GOOS=linux GOARCH="${ARCH}" go build -ldflags="-s -w" -o /out/parallel ./cmd/parallel

FROM alpine:3.21

ARG TARGETARCH
ARG MIHOMO_VERSION=v1.19.2

RUN apk add --no-cache ca-certificates tzdata curl gzip

RUN set -eu; \
    ARCH="${TARGETARCH:-}"; \
    if [ -z "${ARCH}" ]; then \
      case "$(uname -m)" in \
        x86_64) ARCH="amd64" ;; \
        aarch64|arm64) ARCH="arm64" ;; \
        *) echo "Unsupported arch: $(uname -m)" >&2; exit 1 ;; \
      esac; \
    fi; \
    curl -fsSL "https://github.com/MetaCubeX/mihomo/releases/download/${MIHOMO_VERSION}/mihomo-linux-${ARCH}-${MIHOMO_VERSION}.gz" -o /tmp/mihomo.gz; \
    gzip -d /tmp/mihomo.gz; \
    mv /tmp/mihomo /usr/local/bin/mihomo; \
    chmod 0755 /usr/local/bin/mihomo; \
    mkdir -p /usr/share/mihomo; \
    curl -fsSL "https://github.com/MetaCubeX/meta-rules-dat/releases/latest/download/geoip.metadb" -o /usr/share/mihomo/geoip.metadb; \
    curl -fsSL "https://github.com/MetaCubeX/meta-rules-dat/releases/latest/download/geosite.dat" -o /usr/share/mihomo/geosite.dat; \
    curl -fsSL "https://github.com/MetaCubeX/meta-rules-dat/releases/latest/download/geoip.dat" -o /usr/share/mihomo/geoip.dat

RUN addgroup -S parallel && adduser -S -G parallel -h /data parallel \
    && mkdir -p /data \
    && chown -R parallel:parallel /data /usr/share/mihomo

COPY --from=builder /out/parallel /usr/local/bin/parallel

USER parallel

ENV DATA_DIR=/data \
    PROXY_PORT=7890 \
    WEB_PORT=9090 \
    BIND_ADDR=0.0.0.0 \
    MIHOMO_BIN=/usr/local/bin/mihomo \
    GEO_DIR=/usr/share/mihomo

VOLUME ["/data"]
EXPOSE 7890 9090

ENTRYPOINT ["/usr/local/bin/parallel"]

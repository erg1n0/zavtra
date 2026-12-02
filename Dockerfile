# syntax=docker/dockerfile:1

# ---- build -----------------------------------------------------------------
# The database driver (turso.tech/database/tursogo) is pure Go: it loads an
# embedded glibc shared library through purego, so the build itself needs no
# CGO toolchain and the runtime image must be glibc-based (not Alpine/musl).
FROM golang:1.27-bookworm AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -buildvcs=false \
        -ldflags="-s -w -X main.version=${VERSION}" \
        -o /out/bot ./cmd/bot \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -buildvcs=false \
        -ldflags="-s -w -X main.version=${VERSION}" \
        -o /out/adminctl ./cmd/adminctl

# ---- runtime ---------------------------------------------------------------
FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates curl tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 energymk \
    && useradd --system --uid 10001 --gid energymk --home-dir /home/energymk --create-home --shell /usr/sbin/nologin energymk \
    && install -d -o energymk -g energymk /data /home/energymk/.cache/turso

COPY --from=build /out/bot /usr/local/bin/bot
COPY --from=build /out/adminctl /usr/local/bin/adminctl

# The driver extracts its embedded shared library into this cache directory, so
# it must stay writable for the unprivileged user.
ENV TURSO_GO_CACHE_DIR=/home/energymk/.cache/turso \
    ENERGYMK_DB_PATH=/data/energy.db

VOLUME ["/data"]
EXPOSE 8080

USER 10001:10001
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["curl", "--fail", "--silent", "--show-error", "http://127.0.0.1:8080/healthz"]

ENTRYPOINT ["/usr/local/bin/bot"]

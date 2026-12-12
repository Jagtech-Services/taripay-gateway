# syntax=docker/dockerfile:1
#
# Multi-stage build for cmd/gateway, TariPay Gateway's single binary.
#
# The layout follows this organisation's other Go services (go-crypto-pool's
# docker/backend/Dockerfile): a golang Debian builder, a static CGO_ENABLED=0
# build, and a distroless static runtime image that runs as a non-root user.
#
# The builder's Go version is pinned to the exact version go.mod asks for: its
# "go" directive, 1.25.14 (a "toolchain" directive, if one is ever added, takes
# precedence). The CI workflows install that same version from go.mod to run the
# tests, so the binary in the image is built by the toolchain the tests ran on.
# The Docker Build workflow fails if this line and go.mod disagree, so update
# both together.
FROM golang:1.25.14-bookworm AS builder

WORKDIR /src

# Download modules in their own layer, so that a change to the source alone does
# not download every dependency again.
COPY go.mod go.sum ./
RUN go mod download

# The whole source tree has to be present before the build: internal/admin embeds
# its HTML templates with //go:embed, which reads them from disk at compile time.
COPY . .

# The version stamped into the gateway binary. A plain "docker build" gets "dev".
# The Docker Build workflow passes the release's version number (for example
# 0.1.0) when it builds a release, and the short commit SHA for every other build.
# It is compiled in with -ldflags rather than read from the environment at run
# time, because it describes what was built, not how the gateway is configured.
ARG APP_VERSION=dev

# CGO_ENABLED=0 and GOOS=linux give a fully static binary with no libc
# dependency, which runs unmodified on the distroless static image below.
# -trimpath removes local build paths from the binary, -s -w strip the symbol
# table and debug information to make the image smaller, and
# -X main.version=... sets the version that the gateway logs at startup, reports
# from GET /health and prints for "gateway -version".
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w -X main.version=${APP_VERSION}" -o /out/gateway ./cmd/gateway

# cmd/healthcheck is a small helper for the HEALTHCHECK instruction below: the
# distroless image has no shell, curl or wget to call /health with. It carries no
# version stamp because it is never run by hand.
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/healthcheck ./cmd/healthcheck

# Runtime image: distroless static, running as the non-root user. The gateway
# makes outbound HTTPS calls to deliver webhooks, and can use TLS for the Ootle
# wallet daemon's JSON-RPC (an https:// URL) and for Postgres (the DSN's
# sslmode). Verifying those certificates needs the system CA bundle, which the
# distroless static image includes and "scratch" does not.
#
# The layer-1 wallet's gRPC connection is never encrypted. The gateway opens it
# with github.com/Jagtech-Services/go-tari-lib/v3's walletGRPC.New and no dial
# options, and that package then uses plaintext (insecure) transport
# credentials. Keep the console wallet on the same host as the gateway or on a
# private network, never across the internet.
FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/gateway /usr/local/bin/gateway
COPY --from=builder /out/healthcheck /usr/local/bin/healthcheck

USER nonroot:nonroot

# The image sets no configuration of its own. The listen address is the gateway's
# built-in default (config.DefaultHTTPListenAddr in internal/config/config.go,
# ":8090") unless a flag, environment variable or config file changes it; EXPOSE
# only documents that default.
#
# TARIPAY_ADMIN_AUTH_TOKEN has no default. Without it the gateway logs a warning
# at startup and does not register the admin UI's routes at all (/admin,
# /admin/invoices, /admin/webhooks/*/retry). The invoice API does not depend on
# it.
EXPOSE 8090

# Runs cmd/healthcheck, which calls the gateway's GET /health. It uses
# http://127.0.0.1:8090/health, matching the default listen address. If
# TARIPAY_HTTP_LISTEN_ADDR moves the gateway to another port, set
# TARIPAY_HEALTHCHECK_URL to match, or the container will be reported unhealthy.
#
# The interval, timeout, start period and retry count are provisional values that
# the project owner has not yet confirmed. They are a generous but bounded guess
# for a small self-hosted service and have not been load-tested.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/healthcheck"]

ENTRYPOINT ["/usr/local/bin/gateway"]

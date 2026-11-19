# syntax=docker/dockerfile:1
# Multi-stage build: the binary is compiled against trixie (glibc 2.39) and runs
# on the same base, so the image carries no toolchain and no build cache.
FROM rust:1-slim-trixie AS build

WORKDIR /src
RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config \
    && rm -rf /var/lib/apt/lists/*

# Dependencies first: this layer is reused until Cargo.toml/Cargo.lock change.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src \
    && echo 'fn main() {}' > src/main.rs \
    && cargo build --release --locked \
    && rm -rf src

COPY src ./src
# Touch so cargo rebuilds the crate itself rather than reusing the stub.
RUN touch src/main.rs && cargo build --release --locked \
    && strip target/release/inference-balancer

FROM debian:trixie-slim

# curl is only for HEALTHCHECK: the runtime image stays otherwise bare.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /var/lib/inference-balancer \
        --create-home --shell /usr/sbin/nologin balancer

COPY --from=build /src/target/release/inference-balancer /usr/local/bin/inference-balancer

USER balancer
WORKDIR /var/lib/inference-balancer
EXPOSE 20129

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:20129/healthz >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/inference-balancer", "--config", "/etc/inference-balancer/config.json"]

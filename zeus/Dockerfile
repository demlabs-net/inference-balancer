FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY inference-balancer /usr/local/bin/inference-balancer
ENTRYPOINT ["/usr/local/bin/inference-balancer", "--config", "/etc/inference-balancer/config.json"]

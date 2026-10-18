# Dockerfile for ForgeQueue Enterprise Broker Daemon
# Multi-stage build for minimal image footprint and hardened attack surface

# Stage 1: Build binary using official Rust toolchain
FROM rust:1.85-slim-bookworm AS builder

WORKDIR /usr/src/forgequeue

# Copy manifests for layer caching
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY src/ src/
COPY tests/ tests/

# Compile production release binary
RUN cargo build --release -p forgequeue-server

# Stage 2: Minimal Distroless / Debian runtime
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create unprivileged service user
RUN useradd -m -u 10001 -U -s /bin/sh forgequeue

# Create persistent storage directories
RUN mkdir -p /var/data/forgequeue && chown -R forgequeue:forgequeue /var/data/forgequeue

# Copy compiled binaries from builder stage
COPY --from=builder /usr/src/forgequeue/target/release/forgequeue /usr/local/bin/forgequeue
COPY --from=builder /usr/src/forgequeue/target/release/forgequeue-bench /usr/local/bin/forgequeue-bench

USER forgequeue

# Expose HTTP Control Plane (3000) and TCP Data Plane (9092)
EXPOSE 3000 9092

# Default configuration environment variables
ENV FORGEQUEUE_HOST=0.0.0.0
ENV FORGEQUEUE_PORT=3000
ENV FORGEQUEUE_TCP_PORT=9092
ENV FORGEQUEUE_DATA_DIR=/var/data/forgequeue
ENV FORGEQUEUE_DEFAULT_PARTITIONS=3
ENV RUST_LOG=info,forgequeue=info

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD curl -f http://127.0.0.1:3000/health || exit 1

ENTRYPOINT ["/usr/local/bin/forgequeue"]

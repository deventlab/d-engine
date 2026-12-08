# ------------------------
# Builder Stage (Optimized for ARM64)
# ------------------------
FROM rust:slim-bookworm AS builder

# Install build dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    pkg-config \
    libzstd-dev \
    protobuf-compiler \
    build-essential \
    ca-certificates \
    curl \
    clang \
    libclang-dev \
    cmake \
    && rm -rf /var/lib/apt/lists/*

# Build context is the d-engine workspace root.
# Built by jepsen/docker-compose.yml (`make build` in jepsen/).
WORKDIR /build

# Disable sccache: .cargo/config.toml sets rustc-wrapper=sccache for local dev,
# but sccache is not available in CI/Docker.
ENV RUSTC_WRAPPER=""

# Install the pinned toolchain in its own layer, before the source is copied: it is
# then downloaded once and cached, instead of on every source change.
COPY rust-toolchain.toml .
RUN rustup toolchain install && rustc --version

# Copy workspace source (.dockerignore excludes **/target/)
COPY . .

# Build the three-nodes-standalone demo binary.
# Cache mounts persist the cargo registry and compiled artifacts across builds:
# - First build: ~10 min (RocksDB compiles from source)
# - Subsequent builds: ~30s (only changed Rust code recompiles)
# Log store the node runs: raft-engine (default) or rocksdb (d-engine's stock RocksDB WAL).
ARG ENGINE=raft-engine
WORKDIR /build/examples/three-nodes-standalone
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/examples/three-nodes-standalone/target \
    case "$ENGINE" in \
      raft-engine) FEATURES="--features raft-engine" ;; \
      rocksdb) FEATURES="" ;; \
      *) echo "ENGINE must be raft-engine or rocksdb, got '$ENGINE'" >&2; exit 1 ;; \
    esac && \
    cargo build --release $FEATURES && \
    # Installed as /usr/local/bin/demo on purpose: the Jepsen harness starts, kills and looks for
    # the node by that name.
    cp target/release/three-nodes-standalone /usr/local/bin/demo

# The broken Raft log sync used to check that Jepsen can catch lost writes (see no-fsync.c).
# The jepsen/ directory is its own build context: the repo's .dockerignore leaves it out.
COPY --from=jepsen docker/node/no-fsync.c /build/no-fsync.c
RUN gcc -shared -fPIC -O2 -o /usr/local/lib/no-fsync.so /build/no-fsync.c -ldl
# Keeps direct reads working under lazyfs (see no-direct-io.c).
COPY --from=jepsen docker/node/no-direct-io.c /build/no-direct-io.c
RUN gcc -shared -fPIC -O2 -o /usr/local/lib/no-direct-io.so /build/no-direct-io.c -ldl

# ------------------------
# Runtime Stage (ARM64 Optimized)
# ------------------------
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    openssh-server \
    ca-certificates \
    curl \
    wget \
    unzip \
    sudo \
    iptables \
    iproute2 \
    libc6 \
    libfuse3-3 \
    fuse3 \
    tzdata && \
    rm -rf /var/lib/apt/lists/* && \
    mkdir -p /var/run/sshd && \
    ssh-keygen -A

# Configure system
RUN echo 'root:root' | chpasswd && \
    sed -i 's/#PermitRootLogin prohibit-password/PermitRootLogin yes/' /etc/ssh/sshd_config

# Trust the controller's test key (make build generates it). Copied, not mounted: sshd
# refuses an authorized_keys that root does not own, and a bind mount keeps the host
# owner, which on a Linux host is the user who ran make.
COPY --from=jepsen --chown=root:root --chmod=600 sshkeys/id_rsa.pub /root/.ssh/authorized_keys

# Node configs. Changing one needs `make build`; the image then records the exact config.
COPY --from=jepsen config /app/config

# Set timezone
ENV TZ=Asia/Shanghai
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

COPY --from=builder /usr/local/bin/demo /usr/local/bin/demo
COPY --from=builder /usr/local/lib/no-fsync.so /usr/local/lib/no-fsync.so
COPY --from=builder /usr/local/lib/no-direct-io.so /usr/local/lib/no-direct-io.so

# Create directories
# Listed one by one: /bin/sh here is dash, which does not expand {a,b}.
RUN mkdir -p /app/logs /app/db /app/snapshots

# Which source this binary was built from; read by the Jepsen log scan.
ARG GIT_SHA=unknown
RUN echo "$GIT_SHA" > /etc/d-engine-commit


WORKDIR /app

# The container only runs sshd, like a machine that has booted with no service
# started. Jepsen starts, kills and restarts demo over ssh (see db.clj), so every
# demo process has its pidfile and writes to the shared log.
CMD ["/usr/sbin/sshd", "-D"]

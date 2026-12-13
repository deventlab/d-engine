# Makefile for DEngine cluster operations

.PHONY: build start-cluster clean help \
        start-node1 start-node2 start-node3
.DEFAULT_GOAL := help


# ============================================================================
# CONFIGURATION SECTION
# ============================================================================

# Cargo executable
CARGO ?= cargo

# ===============================
# Global Variables
# ===============================
LOG_LEVEL ?= warn
BIN := ./target/release/three-nodes-embedded
# ===============================
# Build Targets
# ===============================
build:
	@echo "Building release binary..."
	$(CARGO) build --release --jobs 4

# ===============================
# Cluster Management (Normal Mode)
# ===============================
start-node1:
	@echo "Starting Node 1..."
	@trap 'echo "[Node1] Received shutdown signal"; kill -INT $$PID 2>/dev/null; wait $$PID' INT TERM; \
	RUST_LOG=three-nodes-embedded=$(LOG_LEVEL),d_engine=$(LOG_LEVEL),timing=$(LOG_LEVEL) \
	RUST_BACKTRACE=1 \
	$(BIN)  \
		--port 8081 \
		--health-port 10001 \
		--config-path "config/n1.toml" \
		--data-dir "db/1" \
		2>&1 | sed 's/^/[Node1] /' & \
	PID=$$!; \
	wait $$PID; \
	EXIT_CODE=$$?; \
	exit $$EXIT_CODE

start-node2:
	@echo "Starting Node 2..."
	@trap 'echo "[Node2] Received shutdown signal"; kill -INT $$PID 2>/dev/null; wait $$PID' INT TERM; \
	RUST_LOG=three-nodes-embedded=$(LOG_LEVEL),d_engine=$(LOG_LEVEL),timing=$(LOG_LEVEL) \
	RUST_BACKTRACE=1 \
	$(BIN) \
		--port 8082 \
		--health-port 10002 \
		--config-path "config/n2.toml" \
		--data-dir "db/2" \
		2>&1 | sed 's/^/[Node2] /' & \
	PID=$$!; \
	wait $$PID; \
	EXIT_CODE=$$?; \
	exit $$EXIT_CODE

start-node3:
	@echo "Starting Node 3..."
	@trap 'echo "[Node3] Received shutdown signal"; kill -INT $$PID 2>/dev/null; wait $$PID' INT TERM; \
	RUST_LOG=three-nodes-embedded=$(LOG_LEVEL),d_engine=$(LOG_LEVEL),timing=$(LOG_LEVEL) \
	RUST_BACKTRACE=1 \
	$(BIN) \
		--port 8083 \
		--health-port 10003 \
		--config-path "config/n3.toml" \
		--data-dir "db/3" \
		2>&1 | sed 's/^/[Node3] /' & \
	PID=$$!; \
	wait $$PID; \
	EXIT_CODE=$$?; \
	exit $$EXIT_CODE


start-cluster: 	 build
	@echo "Starting 3-node cluster in parallel..."
	$(MAKE) -j3 start-node1 start-node2 start-node3


# ===============================
# Utilities
# ===============================
clean:
	@echo "Cleaning build artifacts..."
	$(CARGO) clean
	rm -rf logs/*
	rm -rf db/*
	rm -rf snapshots/*
	rm -rf samply_reports/*


help:
	@echo "DEngine Cluster Management Commands:"
	@echo "  build                           - Build release binary"
	@echo "  start-node1..3                  - Start individual cluster nodes"
	@echo "  start-cluster                   - Start all 3 nodes in parallel"
	@echo "  clean                           - Remove build artifacts, logs, and profiles"
	@echo "  help                            - Show this help message"

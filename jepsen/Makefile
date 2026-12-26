# docker/jepsen/Makefile
.PHONY: build test test-five-voters test-summary verdict expect-caught run-workload test-scan-watch test-membership test-membership-readonly test-membership-single test-durability view report clean restart-stack ssh-setup proto-gen

# Configurable parameters
TIME_LIMIT       ?= 60
WORKLOAD         ?= register
FAULTS           ?= partition
RATE             ?= 10
NEMESIS_INTERVAL ?= 10
LAZYFS           ?=
NO_FSYNC         ?=
# ALL_NODES=1 makes every power loss hit all nodes at once. With test-durability it also
# fails the run when a write takes longer than 10 election timeouts after a restart (C-6);
# with run-workload LAZYFS=1 FAULTS=kill the reads after the restart are checked.
ALL_NODES        ?=
LIVENESS_CONTROL ?=
# Node log level, e.g. LOG=debug. Takes effect when the stack starts.
LOG              ?= info
export D_ENGINE_LOG := $(LOG)
NODE1            ?= node1
NODE2            ?= node2
NODE3            ?= node3
JEPSEN_CONTAINER ?= d-engine-jepsen-jepsen-1
ENDPOINTS        ?= http://node1:9081,http://node2:9082,http://node3:9083
COMPOSE_FILE     ?= ./docker-compose.yml

# Five-voter runs: FIVE=1 starts node1..node5 as voters from the start (see config/five/).
# Without FIVE every command line below is unchanged.
FIVE             ?=
# Membership runs use it too: node4 or node5 can become the leader once promoted, and a
# client that knows only node1..node3 then gets NOT_LEADER from every node it can reach.
ENDPOINTS_FIVE   ?= http://node1:9081,http://node2:9082,http://node3:9083,http://node4:9085,http://node5:9086
# register uses 3 threads per key, so the worker count must be a multiple of 3.
FIVE_ARGS        = $(if $(FIVE),--node node4 --node node5 --five-voters --concurrency 6,)
RUN_ENDPOINTS    = $(if $(FIVE),$(ENDPOINTS_FIVE),$(ENDPOINTS))

# Generate the Java gRPC code the client uses from d-engine-proto. Runs in a
# container with protoc and the grpc-java plugin pinned to the versions in
# project.clj (protobuf-java 3.25.3, grpc 1.63.0), so nothing is installed on the
# host. Run it after any change to the client protocol, and commit the result.
PROTOC_VERSION    := 3.25.3
GRPC_JAVA_VERSION := 1.63.0
proto-gen:
	docker run --rm -v "$(CURDIR)/..:/src" -w /src/jepsen \
	  -e HOST_UID=$$(id -u) -e HOST_GID=$$(id -g) debian:bookworm-slim sh -euc '\
	  apt-get update -qq && apt-get install -y -qq curl ca-certificates > /dev/null; \
	  case $$(uname -m) in aarch64) arch=aarch_64 ;; x86_64) arch=x86_64 ;; *) echo "unsupported arch"; exit 1 ;; esac; \
	  maven=https://repo1.maven.org/maven2; \
	  curl -fsSL -o /opt/protoc $$maven/com/google/protobuf/protoc/$(PROTOC_VERSION)/protoc-$(PROTOC_VERSION)-linux-$$arch.exe; \
	  curl -fsSL -o /opt/grpc-java $$maven/io/grpc/protoc-gen-grpc-java/$(GRPC_JAVA_VERSION)/protoc-gen-grpc-java-$(GRPC_JAVA_VERSION)-linux-$$arch.exe; \
	  chmod +x /opt/protoc /opt/grpc-java; \
	  rm -rf java-src && mkdir java-src; \
	  /opt/protoc --proto_path=../d-engine-proto --plugin=protoc-gen-grpc-java=/opt/grpc-java \
	    --java_out=java-src --grpc-java_out=java-src \
	    proto/error.proto proto/common.proto proto/client/client_api.proto; \
	  chown -R $$HOST_UID:$$HOST_GID java-src'

# Commit the node images are built from. "-dirty" marks uncommitted changes. Jepsen records it
# with every result, so a result always says which code ran.
GIT_SHA ?= $(shell git -C .. rev-parse --short=12 HEAD 2>/dev/null || echo unknown)$(if $(shell git -C .. status --porcelain 2>/dev/null),-dirty,)

# Test-only SSH key pair: the controller holds the private key, the nodes trust
# the public key. Generated once per checkout, never committed.
sshkeys/id_rsa:
	mkdir -p sshkeys
	ssh-keygen -q -t rsa -b 4096 -N '' -f sshkeys/id_rsa
	cp sshkeys/id_rsa.pub sshkeys/authorized_keys

# Log store the nodes run. ENGINE=rocksdb builds d-engine's stock RocksDB WAL instead.
ENGINE ?= raft-engine
$(if $(filter raft-engine rocksdb,$(ENGINE)),,$(error ENGINE must be raft-engine or rocksdb, got '$(ENGINE)'))

# Build Docker images from the d-engine repo this directory sits in
build: sshkeys/id_rsa
	docker compose build --build-arg GIT_SHA=$(GIT_SHA) --build-arg ENGINE=$(ENGINE)

# Restart Docker Compose stack
restart-stack: sshkeys/id_rsa
	@echo "Restarting Docker Compose stack..."
	@docker compose -f $(COMPOSE_FILE) down
	@docker compose -f $(COMPOSE_FILE) $(if $(LAZYFS),--profile lazyfs,) up -d
	@echo "Waiting for cluster to initialize (10 seconds)..."
	@sleep 10

# Print the verdict of the latest stored run: PASS, FAIL or INCONCLUSIVE
# (the checker could not decide, :valid? is :unknown).
verdict:
	@docker exec $(JEPSEN_CONTAINER) bash -c '\
		lein trampoline run -m clojure.main -e "\
			(require '\''[knossos.model :as model])\
			(println \
				(case (-> (clojure.edn/read-string \
					{:readers {\
						'\''knossos.model.Register model/->Register\
						'\''knossos.model.CASRegister model/->CASRegister\
						'\''knossos.model.Inconsistent model/->Inconsistent}\
					 :default (fn [_ v] v)}\
					(slurp \"/app/store/latest/results.edn\"))\
					:valid?)\
				true \"PASS\" false \"FAIL\" \"INCONCLUSIVE\"))"'

# Verdict of a negative control in the latest stored run: exits 0 only when the
# checker CHECKER (its path in results.edn, e.g. workload.final-reads or liveness)
# returned invalid. Another checker failing does not count. With KNOWN_ERROR, exits 0
# only when CHECKER failed for exactly that reason and every other checker passed: a
# known failure tracked by an issue.
#   make expect-caught CHECKER=liveness
#   make expect-caught CHECKER=workload KNOWN_ERROR=node4-not-removed
expect-caught:
	@test -n "$(CHECKER)" || { echo "CHECKER is required, e.g. CHECKER=liveness"; exit 1; }
	docker exec $(JEPSEN_CONTAINER) lein trampoline run -m jepsen.d_engine.expect \
		/app/store/latest/results.edn $(CHECKER) $(KNOWN_ERROR)

# Full suite: every scenario CI runs, whatever the earlier ones did. Each ends as
#   PASS          the checker accepted the history; for a negative control, the checker
#                 it names caught the broken build
#   KNOWN         a known failure, failing for exactly its known reason (its issue)
#   FAIL          the checker found a violation, or a control or known failure did not
#                 behave as expected
#   INCONCLUSIVE  the checker could not decide
#   ERROR         the run left no new verdict (harness, docker or ssh failure)
# A table with one line per scenario is printed at the end and the exit status is
# non-zero unless every scenario passed or failed only as known. The table is kept in $(SUMMARY) and the
# output of each scenario in $(LOG_DIR)/NAME.log.
SUMMARY ?= ./output/test-summary.tsv
LOG_DIR ?= ./output/test-logs
STORE_LATEST = docker exec $(JEPSEN_CONTAINER) readlink /app/store/latest 2>/dev/null
# $(call) splits its arguments on commas, so a comma inside one is written $(comma).
comma := ,

# scenario NAME NODES TARGET [EXPECT]: runs one make target, appends one line to the summary.
# EXPECT is empty for a scenario that must pass, caught=CHECKER for a negative control, and
# known=CHECKER:ERROR for a known failure (see expect-caught). The verdict is only read when
# the run produced a new store entry, so a crashed run can not inherit the verdict of the
# previous scenario.
define scenario
@mkdir -p $(LOG_DIR); echo "=== test: $(1) ($(2) nodes) ==="; \
before=$$($(STORE_LATEST)); start=$$(date +%s); \
$(MAKE) --no-print-directory $(3) 2>&1 | tee $(LOG_DIR)/$(1).log; \
after=$$($(STORE_LATEST)); elapsed=$$(( $$(date +%s) - start )); \
expect="$(4)"; \
if [ -z "$$after" ] || [ "$$after" = "$$before" ]; then verdict=ERROR; \
elif [ -z "$$expect" ]; then verdict=$$($(MAKE) -s --no-print-directory verdict 2>/dev/null | tail -1); \
elif [ "$${expect%%=*}" = caught ]; then \
  if $(MAKE) -s --no-print-directory expect-caught CHECKER=$${expect#caught=} >/dev/null 2>&1; then verdict=PASS; else verdict=FAIL; fi; \
else k=$${expect#known=}; \
  if $(MAKE) -s --no-print-directory expect-caught CHECKER=$${k%%:*} KNOWN_ERROR=$${k#*:} >/dev/null 2>&1; then verdict=KNOWN; else verdict=FAIL; fi; \
fi; \
case "$$verdict" in PASS|KNOWN|FAIL|INCONCLUSIVE) ;; *) verdict=ERROR;; esac; \
printf '%s\t%s\t%s\t%ss\n' "$(1)" "$(2)" "$$verdict" "$$elapsed" >> $(SUMMARY); \
echo "=== $(1): $$verdict ($${elapsed}s) ==="
endef

define three-voter-scenarios
$(call scenario,register-kill,3,run-workload WORKLOAD=register FAULTS=kill)
$(call scenario,set,3,run-workload WORKLOAD=set)
$(call scenario,append,3,run-workload WORKLOAD=append)
$(call scenario,watch,3,run-workload WORKLOAD=watch)
$(call scenario,scan-watch,3,test-scan-watch)
$(call scenario,membership-promotable,3,test-membership)
$(call scenario,membership-readonly,3,test-membership-readonly)
$(call scenario,membership-single-learner,3,test-membership-single TIME_LIMIT=420)
$(call scenario,membership-single-learner-partition,3,test-membership-single SINGLE_FAULTS=partition TIME_LIMIT=420,known=workload:node4-not-removed)
$(call scenario,register-all-nodes,3,run-workload WORKLOAD=register LAZYFS=1 FAULTS=kill ALL_NODES=1 NEMESIS_INTERVAL=5 TIME_LIMIT=180)
$(call scenario,register-lease-all-nodes,3,run-workload WORKLOAD=register-lease LAZYFS=1 FAULTS=kill ALL_NODES=1 NEMESIS_INTERVAL=5 TIME_LIMIT=180)
$(call scenario,durability,3,test-durability)
$(call scenario,durability-all-nodes,3,test-durability ALL_NODES=1)
$(call scenario,durability-no-fsync,3,test-durability NO_FSYNC=1,caught=workload.rpo)
$(call scenario,liveness-control,3,run-workload WORKLOAD=register FAULTS=partition LIVENESS_CONTROL=1 TIME_LIMIT=60,caught=liveness)
endef

# Five voters, from the start: the faults whose effect depends on the quorum size
# (a partition can leave the leader with one follower, a kill can take two nodes).
# leader-partition cuts the leader plus one follower away from the other three, and the
# run is only valid if that really happened. leader-pause freezes only the leader, so the
# others elect a new one. register-lease reads under the read lease: the reads that must
# not return a value the new leader has already overwritten.
define five-voter-scenarios
$(call scenario,register-partition-pause-5v,5,run-workload FIVE=1 WORKLOAD=register FAULTS=partition$(comma)pause)
$(call scenario,register-kill-5v,5,run-workload FIVE=1 WORKLOAD=register FAULTS=kill)
$(call scenario,append-5v,5,run-workload FIVE=1 WORKLOAD=append)
$(call scenario,register-leader-partition-5v,5,run-workload FIVE=1 WORKLOAD=register FAULTS=leader-partition)
$(call scenario,register-lease-leader-partition-5v,5,run-workload FIVE=1 WORKLOAD=register-lease FAULTS=leader-partition)
$(call scenario,register-lease-leader-pause-5v,5,run-workload FIVE=1 WORKLOAD=register-lease FAULTS=leader-pause)
endef

# Run all scenarios sequentially, three voters first, then five.
#   make test
#   make test FAULTS=kill,partition TIME_LIMIT=120
test:
	@rm -f $(SUMMARY)
	$(three-voter-scenarios)
	$(five-voter-scenarios)
	@$(MAKE) --no-print-directory test-summary

# Only the five-voter scenarios.
#   make test-five-voters
test-five-voters:
	@rm -f $(SUMMARY)
	$(five-voter-scenarios)
	@$(MAKE) --no-print-directory test-summary

# Print the summary table; fail unless every scenario passed.
test-summary:
	@echo ""; echo "=== Summary ($(SUMMARY)) ==="; \
	awk -F'\t' 'BEGIN { printf "%-34s %-6s %-13s %s\n", "SCENARIO", "NODES", "VERDICT", "TIME" } \
	  { printf "%-34s %-6s %-13s %s\n", $$1, $$2, $$3, $$4; if ($$3 != "PASS" && $$3 != "KNOWN") bad++ } \
	  END { if (bad > 0) { printf "\n%d of %d scenarios did not pass\n", bad, NR; exit 1 } \
	        printf "\nAll %d scenarios passed or failed only as known\n", NR }' $(SUMMARY)

# Run a single workload (internal helper).
# Override any parameter on the command line, e.g.:
#   make run-workload WORKLOAD=append FAULTS=kill,partition RATE=20 TIME_LIMIT=120
run-workload: restart-stack
	@echo "Starting Jepsen test: workload=$(WORKLOAD) faults=$(FAULTS) rate=$(RATE) time=$(TIME_LIMIT)s"
	docker exec -e SSH_AUTH_SOCK=/ssh-agent $(JEPSEN_CONTAINER) bash -c '\
		  eval "$$(ssh-agent -s)" && \
		  ssh-add /root/.ssh/id_rsa && \
		  lein run test \
		    --node '"${NODE1}"' \
		    --node '"${NODE2}"' \
		    --node '"${NODE3}"' $(FIVE_ARGS) \
		    --endpoints '"${RUN_ENDPOINTS}"' \
		    --time-limit '"${TIME_LIMIT}"' \
		    --workload '"${WORKLOAD}"' \
		    --faults '"${FAULTS}"' \
		    --rate '"${RATE}"' \
		    --nemesis-interval '"${NEMESIS_INTERVAL}"' \
		    '"$(if $(LAZYFS),--lazyfs,)"' \
		    '"$(if $(NO_FSYNC),--no-fsync,)"' \
		    '"$(if $(ALL_NODES),--kill-all-nodes,)"' \
		    '"$(if $(LIVENESS_CONTROL),--liveness-control,)"''
	@echo "Jepsen test finished, checking result..."
	docker exec $(JEPSEN_CONTAINER) bash -c '\
		lein trampoline run -m clojure.main -e "\
			(require '\''[knossos.model :as model])\
			(println \
				(if (-> (clojure.edn/read-string \
					{:readers {\
						'\''knossos.model.Register model/->Register\
						'\''knossos.model.CASRegister model/->CASRegister\
						'\''knossos.model.Inconsistent model/->Inconsistent}\
					 :default (fn [_ v] v)}\
					(slurp \"/app/store/latest/results.edn\"))\
				:valid?)\
				\"✅ PASS\" \"❌ FAIL\"))"'

# Durability campaign: append/Elle workload + lazyfs + leader-plus-one kill
# (kills the current leader + one other node each cycle, leaves a third node
# alive so the workload keeps producing observable history).
#
# This is NOT part of `make test` and is not a pass/fail CI gate: catching a
# quorum-before-durable-persist violation needs sustained high write pressure
# so an unflushed backlog exists when the kill lands, and a single run has
# no statistical weight either way. Treat it as a campaign — run it
# repeatedly / for longer before trusting any result. See
# 444-445-jepsen-lazyfs-methodology-gap.md for the full rationale.
#   make test-durability
#   make test-durability RATE=500 TIME_LIMIT=600
test-durability: LAZYFS := 1
test-durability: RATE := 200
test-durability: TIME_LIMIT := 300
test-durability: NEMESIS_INTERVAL := 5
test-durability: restart-stack
	@echo "Starting durability campaign: rate=$(RATE) time=$(TIME_LIMIT)s (leader+1 kill, lazyfs)"
	docker exec -e SSH_AUTH_SOCK=/ssh-agent $(JEPSEN_CONTAINER) bash -c '\
		  eval "$$(ssh-agent -s)" && \
		  ssh-add /root/.ssh/id_rsa && \
		  lein run test \
		    --node '"${NODE1}"' \
		    --node '"${NODE2}"' \
		    --node '"${NODE3}"' \
		    --endpoints '"${ENDPOINTS}"' \
		    --time-limit '"${TIME_LIMIT}"' \
		    --workload append \
		    --faults kill \
		    --rate '"${RATE}"' \
		    --nemesis-interval '"${NEMESIS_INTERVAL}"' \
		    --lazyfs '"$(if $(NO_FSYNC),--no-fsync,)"' \
		    '"$(if $(ALL_NODES),--kill-all-nodes --recovery-bound-ms 20000,)"''
	@echo "Durability campaign finished, checking result..."
	docker exec $(JEPSEN_CONTAINER) bash -c '\
		lein trampoline run -m clojure.main -e "\
			(require '\''[knossos.model :as model])\
			(println \
				(case (-> (clojure.edn/read-string \
					{:readers {\
						'\''knossos.model.Register model/->Register\
						'\''knossos.model.CASRegister model/->CASRegister\
						'\''knossos.model.Inconsistent model/->Inconsistent}\
					 :default (fn [_ v] v)}\
					(slurp \"/app/store/latest/results.edn\"))\
					:valid?)\
				true \"✅ PASS\"\
				false \"❌ FAIL\"\
				\"⚠️  INCONCLUSIVE (not a pass, check :anomaly-types)\"))"'

# Scan-then-watch reconnection workload.
# Verifies no-gap, no-phantom, and revision-monotonicity under fault injection.
# Typical usage:
#   make test-scan-watch                              # partition faults, 60s
#   make test-scan-watch FAULTS=kill,partition TIME_LIMIT=300
#   make test-scan-watch RATE=200 FAULTS=none TIME_LIMIT=120  # trigger CANCELED via buffer overflow
# More operations than the default rate, so that keys change often enough within a
# reader's watch window for the gap check to have changes to compare.
test-scan-watch: RATE := 50
test-scan-watch: restart-stack
	@echo "Starting scan-watch test: faults=$(FAULTS) rate=$(RATE) time=$(TIME_LIMIT)s"
	docker exec -e SSH_AUTH_SOCK=/ssh-agent $(JEPSEN_CONTAINER) bash -c '\
		  eval "$$(ssh-agent -s)" && \
		  ssh-add /root/.ssh/id_rsa && \
		  lein run test \
		    --node '"${NODE1}"' \
		    --node '"${NODE2}"' \
		    --node '"${NODE3}"' \
		    --endpoints '"${ENDPOINTS}"' \
		    --time-limit '"${TIME_LIMIT}"' \
		    --workload scan-watch \
		    --faults '"${FAULTS}"' \
		    --rate '"${RATE}"' \
		    --nemesis-interval '"${NEMESIS_INTERVAL}"''
	@echo "scan-watch test finished, checking result..."
	docker exec $(JEPSEN_CONTAINER) bash -c '\
		lein trampoline run -m clojure.main -e "\
			(require '\''[knossos.model :as model])\
			(println \
				(if (-> (clojure.edn/read-string \
					{:readers {\
						'\''knossos.model.Register model/->Register\
						'\''knossos.model.CASRegister model/->CASRegister\
						'\''knossos.model.Inconsistent model/->Inconsistent}\
					 :default (fn [_ v] v)}\
					(slurp \"/app/store/latest/results.edn\"))\
				:valid?)\
				\"✅ PASS\" \"❌ FAIL\"))"'

# Membership workload: starts node4 and node5 as learners and verifies join/promote.
# Uses a 5-node cluster (node4/5 begin sshd-only and are started by the membership nemesis).
#   make test-membership
#   make test-membership FAULTS=kill,partition TIME_LIMIT=300
test-membership: restart-stack
	@echo "Starting membership test: faults=$(FAULTS) time=$(TIME_LIMIT)s"
	docker exec -e SSH_AUTH_SOCK=/ssh-agent $(JEPSEN_CONTAINER) bash -c '\
		  eval "$$(ssh-agent -s)" && \
		  ssh-add /root/.ssh/id_rsa && \
		  lein run test \
		    --node '"${NODE1}"' \
		    --node '"${NODE2}"' \
		    --node '"${NODE3}"' \
		    --node node4 \
		    --node node5 \
		    --endpoints '"${ENDPOINTS_FIVE}"' \
		    --time-limit '"${TIME_LIMIT}"' \
		    --workload membership \
		    --faults '"${FAULTS}"' \
		    --rate '"${RATE}"' \
		    --nemesis-interval '"${NEMESIS_INTERVAL}"''
	@echo "Membership test finished, checking result..."
	docker exec $(JEPSEN_CONTAINER) bash -c '\
		lein trampoline run -m clojure.main -e "\
			(require '\''[knossos.model :as model])\
			(println \
				(if (-> (clojure.edn/read-string \
					{:readers {\
						'\''knossos.model.Register model/->Register\
						'\''knossos.model.CASRegister model/->CASRegister\
						'\''knossos.model.Inconsistent model/->Inconsistent}\
					 :default (fn [_ v] v)}\
					(slurp \"/app/store/latest/results.edn\"))\
				:valid?)\
				\"✅ PASS\" \"❌ FAIL\"))"'

# ReadOnly membership: node4/5 join with status=ReadOnly, must never be promoted.
#   make test-membership-readonly
#   make test-membership-readonly FAULTS=kill,partition TIME_LIMIT=300
test-membership-readonly: restart-stack
	@echo "Starting readonly-membership test: faults=$(FAULTS) time=$(TIME_LIMIT)s"
	docker exec -e SSH_AUTH_SOCK=/ssh-agent $(JEPSEN_CONTAINER) bash -c '\
		  eval "$$(ssh-agent -s)" && \
		  ssh-add /root/.ssh/id_rsa && \
		  lein run test \
		    --node '"${NODE1}"' \
		    --node '"${NODE2}"' \
		    --node '"${NODE3}"' \
		    --node node4 \
		    --node node5 \
		    --endpoints '"${ENDPOINTS_FIVE}"' \
		    --time-limit '"${TIME_LIMIT}"' \
		    --workload membership \
		    --membership-mode readonly \
		    --faults '"${FAULTS}"' \
		    --rate '"${RATE}"' \
		    --nemesis-interval '"${NEMESIS_INTERVAL}"''
	@echo "Readonly-membership test finished, checking result..."
	docker exec $(JEPSEN_CONTAINER) bash -c '\
		lein trampoline run -m clojure.main -e "\
			(require '\''[knossos.model :as model])\
			(println \
				(if (-> (clojure.edn/read-string \
					{:readers {\
						'\''knossos.model.Register model/->Register\
						'\''knossos.model.CASRegister model/->CASRegister\
						'\''knossos.model.Inconsistent model/->Inconsistent}\
					 :default (fn [_ v] v)}\
					(slurp \"/app/store/latest/results.edn\"))\
				:valid?)\
				\"✅ PASS\" \"❌ FAIL\"))"'

# Single-learner membership: only node4 joins a 3-node cluster (3+1=4, even).
# node4 cannot be promoted; after 5-min stale_learner_threshold it is BatchRemoved.
# Runs with FAULTS=none by default: stale_learner_threshold is hardcoded at 300s and
# cannot be configured; frequent leader elections under partition faults extend the
# effective wait to 600-900s. Use FAULTS=none TIME_LIMIT=420 (default) for a clean
# deterministic test, or SINGLE_FAULTS=partition TIME_LIMIT=900 for fault-injection coverage.
#   make test-membership-single
#   make test-membership-single SINGLE_FAULTS=partition TIME_LIMIT=900
SINGLE_FAULTS ?= none
test-membership-single: restart-stack
	@echo "Starting single-learner membership test: faults=$(SINGLE_FAULTS) time=$(TIME_LIMIT)s"
	docker exec -e SSH_AUTH_SOCK=/ssh-agent $(JEPSEN_CONTAINER) bash -c '\
		  eval "$$(ssh-agent -s)" && \
		  ssh-add /root/.ssh/id_rsa && \
		  lein run test \
		    --node '"${NODE1}"' \
		    --node '"${NODE2}"' \
		    --node '"${NODE3}"' \
		    --node node4 \
		    --node node5 \
		    --endpoints '"${ENDPOINTS_FIVE}"' \
		    --time-limit '"${TIME_LIMIT}"' \
		    --workload membership \
		    --membership-mode single-learner \
		    --faults '"${SINGLE_FAULTS}"' \
		    --rate '"${RATE}"' \
		    --nemesis-interval '"${NEMESIS_INTERVAL}"''
	@echo "Single-learner membership test finished, checking result..."
	docker exec $(JEPSEN_CONTAINER) bash -c '\
		lein trampoline run -m clojure.main -e "\
			(require '\''[knossos.model :as model])\
			(println \
				(if (-> (clojure.edn/read-string \
					{:readers {\
						'\''knossos.model.Register model/->Register\
						'\''knossos.model.CASRegister model/->CASRegister\
						'\''knossos.model.Inconsistent model/->Inconsistent}\
					 :default (fn [_ v] v)}\
					(slurp \"/app/store/latest/results.edn\"))\
				:valid?)\
				\"✅ PASS\" \"❌ FAIL\"))"'

# High-concurrency stress test (RATE=200, 10 min).
# Surfaces low-probability linearizability violations that 60s/rate=10 cannot.
#   make test-stress
#   make test-stress WORKLOAD=append
test-stress:
	$(MAKE) run-workload WORKLOAD=$(WORKLOAD) FAULTS=kill,partition RATE=200 TIME_LIMIT=600

# Combined fault test (kill+partition, 5 min, moderate rate).
# Validates client failover under simultaneous process kill and network partition.
#   make test-combined
#   make test-combined WORKLOAD=append
test-combined:
	$(MAKE) run-workload WORKLOAD=$(WORKLOAD) FAULTS=kill,partition RATE=50 TIME_LIMIT=300

# Set up SSH agent inside container
ssh-setup:
	@echo "Configuring SSH keys..."
	@docker exec $(JEPSEN_CONTAINER) bash -c "\
		eval \$$(ssh-agent -s) && \
		ssh-add /root/.ssh/id_rsa"

# View latest test results
# Results live in ./jepsen/store, the controller's mounted store directory.
STORE ?= ./jepsen/store
# Absolute, whether STORE was given as a relative or an absolute path.
STORE_DIR = $(abspath $(STORE))

view:
	@latest=$$(readlink $(STORE)/latest); \
	if [ -z "$$latest" ]; then \
		echo "No test results found"; \
		exit 1; \
	fi; \
	open "$(STORE_DIR)/$$latest/index.html" 2>/dev/null || \
	echo "Open manually: file://$(STORE_DIR)/$$latest/index.html"

# Show path to latest report
report:
	@latest=$$(readlink $(STORE)/latest); \
	if [ -z "$$latest" ]; then \
		echo "No test results available"; \
		exit 1; \
	fi; \
	echo "Latest report: $(STORE_DIR)/$$latest"

# Clean test artifacts
# The controller writes results as root; deleting them from inside a container works
# on a Linux host too, where the files are not the user's.
clean:
	docker run --rm -v "$(CURDIR)/jepsen/store:/store" --entrypoint sh d-engine-jepsen-controller:local -c 'rm -rf /store/*'

(ns jepsen.d_engine.db
  "Database lifecycle for d-engine Docker nodes.
  Node containers only run sshd; Jepsen owns every demo process. setup! starts
  the initial members on an empty data dir, teardown! stops them.
  kill!/start!/pause!/resume! operate via SSH on the running demo process."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [control :as c]
                    [db :as db]
                    [lazyfs :as lazyfs]
                    [util :as util]]
            [jepsen.control.util :as cu]
            [jepsen.d_engine.client :as grpc]
            [slingshot.slingshot :refer [try+]]))

(def binary  "demo")
(def logfile "/app/logs/d-engine-jepsen.log")

(defn node-id [node]
  (case node
    "node1" 1 "node2" 2 "node3" 3
    "node4" 4 "node5" 5
    (throw (ex-info "Unknown node" {:node node}))))

(defn data-dir
  "Absolute path to a node's raft log/state directory, passed to the demo as
  DB_PATH by start!; the data dir is not a config key."
  [node]
  (str "/app/db/" (node-id node)))

(defn config-path
  "Config file a node starts with, without the .toml suffix. A five-voter run
  keeps its configs in their own directory, where every node lists all five
  nodes as voters; every other run uses /app/config/nN. In a read-only
  membership run node4 and node5 use their -readonly configs on every start,
  the same ones they joined with: a restart must not turn them into promotable
  learners."
  [test node]
  (let [id (node-id node)]
    (cond
      (:five-voters test) (str "/app/config/five/n" id)
      (and (= "readonly" (:membership-mode test)) (#{4 5} id))
      (str "/app/config/n" id "-readonly")
      :else (str "/app/config/n" id))))

(defn initial-member?
  "True when a node is a voter from the start of a test: all five nodes in a
  five-voter run, otherwise node1-3. node4 and node5 of a membership run join
  later, started by the membership nemesis."
  [test node]
  (or (:five-voters test) (<= (node-id node) 3)))

(defn await-rpc!
  "Blocks until a node's client RPC port accepts TCP connections, so the workload
  does not start against a demo that is still opening its ports. Probes from the
  controller: the node image has no nc, and node4/node5 listen on their own IP,
  not localhost."
  [test node]
  (let [[host port] (str/split (grpc/find-endpoint (:endpoints test) node) #":")]
    (util/await-fn
      (fn []
        (with-open [s (java.net.Socket.)]
          (.connect s (java.net.InetSocketAddress. ^String host (Integer/parseInt port)) 1000)))
      {:log-message (str "Waiting for " node " RPC port " port " ...")
       :timeout     60000})))

(defn await-serving!
  "Blocks until the cluster answers a linearizable read, which needs an elected
  leader that has committed an entry in its term. Throws after 60 s."
  [test]
  (let [channels (grpc/open-all-channels (:endpoints test))]
    (try
      (util/await-fn
        (fn []
          (let [res (grpc/lget channels 0)]
            (when-not (= :ok (:type res))
              (throw (ex-info "cluster not serving yet" res)))
            res))
        {:log-message "Waiting for the cluster to serve a linearizable read ..."
         :timeout     60000})
      (finally (grpc/close-all-channels channels)))))

(defn lazyfs-for
  "Builds a jepsen.lazyfs map for a node's data directory. The lazyfs binary
  is pre-built into the lazyfs_bin volume (see docker-compose.yml) — node
  containers have no apt/internet access at runtime, so we skip
  jepsen.lazyfs/install! and call mount!/umount! directly."
  [node]
  (lazyfs/lazyfs {:dir (data-dir node) :cache-size "0.5GB"}))

(defn running?
  "True when a live demo process is on the current node. Run inside c/on. A
  zombie (STAT Z) is a killed process nobody has reaped yet: it holds no port or
  file, so it does not count. Only ps's own \"no match\" exit status means not
  running; any other failure (ssh, permissions) propagates, so it can not be
  mistaken for a stopped node."
  []
  (try+ (->> (c/exec :ps :-C binary :-o "stat=")
             str/split-lines
             (map str/trim)
             (remove str/blank?)
             (some #(not (str/starts-with? % "Z")))
             boolean)
        (catch [:type :jepsen.control/nonzero-exit :exit 1] _ false)))

(defn process-state
  "The ps line of every demo process on the current node: STAT D means it is
  stuck in a call that SIGKILL can not interrupt (such as a disk request lazyfs
  never answers), Z that it exited but was not reaped; WCHAN is the kernel
  function it waits in. Never throws: it only adds evidence to another error."
  []
  (try+ (c/exec :ps :-o "pid,stat,wchan:32,etime" :-C binary)
        (catch Object e (str "ps failed: " e))))

(defn await-stopped!
  "Blocks until no demo process is left on the current node. SIGKILL is
  asynchronous: a start right after kill! could still see the dying process
  and wrongly skip the start. When the process outlives the timeout, the error
  carries its ps line (see process-state)."
  ([] (await-stopped! 5000))
  ([timeout-ms]
   (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
     (loop []
       (cond
         (not (running?)) :stopped
         (> (System/currentTimeMillis) deadline)
         (let [ps (process-state)]
           (throw (ex-info (str "demo still running after SIGKILL:\n" ps)
                           {:timeout-ms timeout-ms :ps ps})))
         :else (do (Thread/sleep 100) (recur)))))))

(defn signal!
  "Sends a signal to the demo process on the current node. Matches the process name
  exactly (pkill -x), like running?. A full command line match (pgrep -f, used by
  cu/grepkill!) can catch the pipeline's own forked shell, whose command line holds
  the pattern too, and kill or stop the very command sending the signal. Only
  pkill's \"no process matched\" exit status is ignored."
  [signal]
  (try+ (c/su (c/exec :pkill (str "-" (name signal)) :-x binary))
        (catch [:type :jepsen.control/nonzero-exit :exit 1] _ nil)))

(defn kill!
  "Kills the demo process on the current node via SIGKILL and waits until it is gone."
  []
  (signal! :KILL)
  (await-stopped!))

(defn preload
  "Libraries to load into demo for this test. A lazyfs run clears O_DIRECT, which
  lazyfs cannot serve after a simulated power loss (see no-direct-io.c); a
  --no-fsync run also breaks the Raft log's fsync on purpose (see no-fsync.c)."
  [test]
  (cond-> []
    (:lazyfs test)   (conj "/usr/local/lib/no-direct-io.so")
    (:no-fsync test) (conj "/usr/local/lib/no-fsync.so")))

(defn- cleared-count
  "How many times lazyfs has logged that it cleared its cache. grep -c prints 0
  and exits 1 when nothing matches."
  [lazyfs]
  (try+ (parse-long (str/trim (c/su (c/exec :grep :-c "cache is cleared" (:log-file lazyfs)))))
        (catch [:type :jepsen.control/nonzero-exit :exit 1] _ 0)))

(defn lose-unfsynced-writes!
  "Simulated power loss of the current node's data dir. Jepsen only writes the
  clear-cache command to lazyfs's fifo; lazyfs clears on its own worker thread.
  A node restarted before that finishes can still read writes the power loss was
  meant to drop, so wait until lazyfs logs that the cache is cleared, and fail
  the fault if it does not within timeout-ms."
  ([lazyfs] (lose-unfsynced-writes! lazyfs 5000))
  ([lazyfs timeout-ms]
   (let [before   (cleared-count lazyfs)
         deadline (+ (System/currentTimeMillis) timeout-ms)]
     (lazyfs/lose-unfsynced-writes! lazyfs)
     (loop []
       (cond
         (> (cleared-count lazyfs) before) :cleared
         (> (System/currentTimeMillis) deadline)
         (throw (ex-info "lazyfs did not confirm that it cleared its cache"
                         {:timeout-ms timeout-ms :log-file (:log-file lazyfs)}))
         :else (do (Thread/sleep 100) (recur)))))))

(defn wipe-data!
  "Deletes a node's data directory. Run on the node, inside c/on."
  [node]
  (c/su (c/exec :rm :-rf (data-dir node))))

(defn- rust-log
  "The node log filter: D_ENGINE_LOG, info by default."
  []
  (let [level (or (not-empty (System/getenv "D_ENGINE_LOG")) "info")]
    ; The node log checker reads info lines. Without them it finds nothing and passes.
    (when-not (#{"info" "debug" "trace"} level)
      (throw (ex-info "LOG must be info, debug or trace" {:level level})))
    (str "three_nodes_standalone=" level ",d_engine=" level ",hyper=warn,sled=warn")))

(defn start!
  "Starts the demo binary. config-override optionally replaces the default
  /app/config/nN path (e.g. \"/app/config/n4-readonly\" for ReadOnly mode).
  preload lists the libraries to load into demo (see preload)."
  ([node] (start! node nil))
  ([node config-override] (start! node config-override []))
  ([node config-override preload]
   (let [id    (node-id node)
         conf  (or config-override (str "/app/config/n" id))
         log   (str "/app/logs/" id)
         mport (+ 8080 id)]
     ; The restart nemesis calls start! on every node, not only the killed ones.
     ; A second process would fail on the metrics and RPC ports and leave a
     ; panic in the shared log, so check for a running demo first.
     (if (running?)
       (info node "demo already running, not starting a second one")
       (c/su
         (cu/start-daemon!
           {:logfile logfile
            :pidfile "/app/demo.pid"
            :chdir   "/app"
            :env     (cond-> {"CONFIG_PATH"  conf
                              "LOG_DIR"      log
                              "METRICS_PORT" (str mport)
                              "DB_PATH"      (data-dir node)
                              "RUST_LOG"     (rust-log)}
                       (seq preload) (assoc "LD_PRELOAD" (str/join ":" preload)))}
           "/usr/local/bin/demo"))))))

(defrecord DB []
  db/DB
  (setup! [_ test node]
    ; Jepsen runs teardown! (which stops demo) right before setup!, so start from
    ; an empty data dir: no node carries another run's history. The same for its
    ; logs: the log scan reads them whole, and an earlier run's leader terms or
    ; panics would fail this one. Fault restarts do not come through here.
    (wipe-data! node)
    (c/su (c/exec :rm :-f logfile (str "/app/logs/" (node-id node) "/d.log")))
    (when (:lazyfs test)
      ; Mount before the first start, so every write goes through the FUSE layer
      ; and the kill nemesis can drop the ones never fsync'd.
      (info node "mounting lazyfs over" (data-dir node))
      (lazyfs/mount! (lazyfs-for node)))
    (if (initial-member? test node)
      (do (start! node (config-path test node) (preload test))
          (await-rpc! test node))
      (info node "not an initial member; the membership nemesis starts it")))

  (teardown! [_ test node]
    ; Leaves the data dir in place for inspection; the next setup! wipes it.
    (kill!)
    (when (:lazyfs test)
      (lazyfs/umount! (lazyfs-for node))))

  db/LogFiles
  (log-files [_ test node]
    ; Copied into the run's directory under store/, next to its results.
    (merge {logfile               "d-engine-jepsen.log"
            (str "/app/logs/" (node-id node) "/d.log") "d.log"}
           (when (:lazyfs test)
             {(:log-file (lazyfs-for node)) "lazyfs.log"})))

  db/Primary
  (setup-primary! [_ test node]
    ; Runs once, after setup! on every node. setup! only waits for each node's
    ; port; client setup (initial values) needs a leader that can commit, or its
    ; writes fail and every later operation runs against a key that was never
    ; created.
    (await-serving! test))
  (primaries [_ test]
    (let [eps (:endpoints test)]
      (->> (:nodes test)
           (pmap (fn [node]
                   (let [ep (grpc/find-endpoint eps node)
                         ch (try (grpc/open-channel ep)
                                 (catch Exception _ nil))]
                     (when ch
                       (try
                         (when (= :ok (:type (grpc/lget [ch] 1)))
                           node)
                         (finally (grpc/close-channel ch)))))))
           (remove nil?))))

  db/Process
  (start! [_ test node] (start! node (config-path test node) (preload test)))
  (kill!  [_ test node]
    (kill!)
    (when (:lazyfs test)
      (lose-unfsynced-writes! (lazyfs-for node))))

  db/Pause
  (pause!  [_ test node] (signal! :STOP))
  (resume! [_ test node] (signal! :CONT)))

(defn db [] (DB.))

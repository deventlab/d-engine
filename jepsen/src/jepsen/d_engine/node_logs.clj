(ns jepsen.d_engine.node-logs
  "Final scan of the node logs for fatal errors.

  The workload checkers only see what clients observed. A node that hit a fatal
  error (or panicked) while the rest of the cluster kept a quorum leaves every
  client operation looking normal, so the run would pass without anyone noticing.

  The scan runs as a nemesis operation at the end of a run and records what it
  found in the history; the checker reads it from there. The node logs are far too
  large to download (tens to hundreds of MB), so grep runs on the node and only the
  matching lines come back."
  (:require [clojure.string :as str]
            [slingshot.slingshot :refer [try+]]
            [jepsen [checker :as checker]
                    [control :as c]
                    [nemesis :as nemesis]]
            [jepsen.d_engine.db :as db]))

(def fatal-pattern
  "Messages d-engine logs when a node gives up: the raft loop shutting down on a
  fatal error, a failed hard-state or log flush, a poisoned log."
  "Fatal error from|Fatal error in [a-z_]+, shutting down|\\(fatal\\)|storage is poisoned")

(def shared-log
  "stdout/stderr of every demo process Jepsen started on a node. Each node has
  its own: Jepsen creates it with the node's first start, so a node without it
  never ran demo in this test."
  "/app/logs/d-engine-jepsen.log")

(defn node-log
  "The tracing log of one node."
  [node]
  (str "/app/logs/" (db/node-id node) "/d.log"))

(def commit-file
  "Written into the node image at build time (see the Dockerfile's GIT_SHA)."
  "/etc/d-engine-commit")

(def ^:private max-lines 20)

(defn strip-ansi
  "Removes terminal colour codes from a log line."
  [s]
  (str/replace s #"\u001b\[[0-9;]*m" ""))

(defn log-lines
  "Non-blank lines of grep output, without colour codes."
  [out]
  (->> (str/split-lines (or out ""))
       (map strip-ansi)
       (remove str/blank?)
       vec))

(defn panic-blocks
  "Groups the output of `grep -A1 'panicked at'` into one string per panic: the
  location line and the message line after it. Group separators are dropped."
  [lines]
  (loop [[l & more] lines
         acc        []]
    (cond
      (nil? l)                      acc
      (str/includes? l "panicked at") (recur (rest more)
                                             (conj acc (str/join " | " (remove nil? [l (first more)]))))
      :else                         (recur more acc))))

(def leader-pattern
  "The line a node logs when it becomes leader, with its id and term."
  "Node [0-9]+ term [0-9]+ transitioning to Leader")

(defn leader-terms
  "[node-id term] of every line that says a node became leader."
  [lines]
  (vec (for [l lines
             :let [[_ id term] (re-find #"Node ([0-9]+) term ([0-9]+) transitioning to Leader" l)]
             :when id]
         [(parse-long id) (parse-long term)])))

(defn two-leaders
  "Terms in which more than one node became leader, from every node's
  [node-id term] pairs. Raft allows at most one leader per term."
  [pairs]
  (->> pairs
       distinct
       (group-by second)
       (keep (fn [[term ps]] (when (< 1 (count ps)) {:term term :nodes (sort (map first ps))})))
       (sort-by :term)
       vec))

(defn- grep
  "Runs a command on the current node and returns its output lines. Exit status 1
  is grep's \"no match\" and yields no lines. Any other failure, such as a log that
  cannot be read, yields nil: the scan did not see that log."
  [command]
  (try+
    (log-lines (c/exec :sh :-c command))
    (catch [:type :jepsen.control/nonzero-exit :exit 1] _ [])
    (catch [:type :jepsen.control/nonzero-exit] _ nil)))

(defn node-commit
  "The commit the current node's binary was built from, or \"unknown\" for an image
  built without one. Run inside c/on."
  []
  (or (first (grep (str "cat " commit-file)))
      "unknown"))

(defn scan-node
  "What the logs of the current node say, and which commit it runs. Run inside
  c/on. A node where demo never started (node5 in a single-learner run) has no
  logs and nothing to scan. :inconclusive? is true when the node ran demo but a
  log could not be read, or when it could not be told whether demo ran."
  [node]
  (let [started (grep (str "if [ -e " shared-log " ]; then echo started; fi"))]
    (if (= [] started)
      {:fatal [] :panics [] :leaders [] :commit (node-commit) :started? false :inconclusive? false}
      (let [fatal   (grep (str "grep -aE -m " max-lines " '" fatal-pattern "' " (node-log node)))
            shared  (grep (str "grep -a -m " max-lines " -A1 'panicked at' " shared-log))
            leaders (grep (str "grep -aoE '" leader-pattern "' " (node-log node)))]
        {:fatal         (or fatal [])
         :panics        (panic-blocks (or shared []))
         :leaders       (leader-terms (or leaders []))
         :commit        (node-commit)
         :started?      (some? started)
         :inconclusive? (boolean (or (nil? started) (nil? fatal) (nil? shared) (nil? leaders)))}))))

(defn with-log-scan
  "Wraps a nemesis: an operation with :f :scan-logs scans every node and returns
  the findings as its :value; everything else goes to the wrapped nemesis."
  [inner]
  (reify nemesis/Nemesis
    (setup! [_ test]
      (with-log-scan (nemesis/setup! inner test)))
    (invoke! [_ test op]
      (if (= :scan-logs (:f op))
        (assoc op :value (c/on-nodes test (fn [_ node] (scan-node node))))
        (nemesis/invoke! inner test op)))
    (teardown! [_ test]
      (nemesis/teardown! inner test))))

(def scan-op
  "The operation that triggers the scan."
  {:type :info, :f :scan-logs, :value nil})

(defn findings
  "Flat list of problems in one scan result (a map of node to scan-node output)."
  [scan]
  (vec (for [[node {:keys [fatal panics]}] (sort-by key scan)
             [kind lines] [[:fatal fatal] [:panic panics]]
             line lines]
         {:node node :kind kind :text line})))

(defn commits
  "The distinct commits the scanned nodes report, \"unknown\" included."
  [scans]
  (->> scans (mapcat vals) (keep :commit) distinct vec))

(defn checker
  "Fails when a node logged a fatal error or panicked, when two nodes became
  leader in the same term (C-11, and Raft's election safety for every run), or
  when the nodes of one run do not run the same commit. Unknown when the run recorded no scan, for
  instance because the harness failed before the end, when a log that had to be
  scanned could not be read, and when a node did not report its commit (an image
  built without one): the run cannot show that all nodes run the same code. The commits the nodes
  run are part of the result either way."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [scans (->> history
                       (filter #(and (= :scan-logs (:f %))
                                     (= :info (:type %))
                                     (map? (:value %))))
                       (map :value))]
        (if (empty? scans)
          {:valid? :unknown
           :error  "no node log scan was recorded"}
          (let [problems (mapcat findings scans)
                doubled  (->> scans (mapcat vals) (mapcat :leaders) two-leaders)
                cs       (commits scans)]
            (cond
              (seq doubled)
              {:valid?      false
               :error       "two nodes became leader in the same term"
               :two-leaders doubled
               :commits     cs}

              (seq problems)
              {:valid?   false
               :count    (count problems)
               :findings (vec (take max-lines problems))
               :commits  cs}

              (> (count (remove #{"unknown"} cs)) 1)
              {:valid?  false
               :error   "nodes run different commits"
               :commits cs}

              ;; After the failures: a real finding must not be hidden by an
              ;; unreadable log elsewhere.
              (some #(some :inconclusive? (vals %)) scans)
              {:valid?  :unknown
               :error   "a node log could not be read, so it was not scanned"
               :commits cs}

              ;; The run cannot show that every node ran the same commit.
              (some #{"unknown"} cs)
              {:valid?  :unknown
               :error   "one or more nodes did not report a commit"
               :commits cs}

              :else
              {:valid?       true
               :nodes        (count (first scans))
               :leader-terms (->> scans (mapcat vals) (mapcat :leaders) distinct count)
               :commits      cs})))))))

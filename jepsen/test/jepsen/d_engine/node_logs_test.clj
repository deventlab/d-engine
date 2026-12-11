(ns jepsen.d-engine.node-logs-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [slingshot.slingshot :refer [throw+]]
            [jepsen.control :as c]
            [jepsen.d_engine.node-logs :as node-logs]
            [jepsen.nemesis :as nemesis]))

(def esc (str (char 27)))

(deftest strip-ansi-removes-colour-codes
  (is (= "ERROR d_engine_core: Fatal error from SM worker"
         (node-logs/strip-ansi
          (str esc "[31mERROR" esc "[0m d_engine_core: Fatal error from SM worker")))))

(deftest log-lines-drops-blank-lines-and-colours
  (is (= ["a" "b"] (node-logs/log-lines (str "a\n\n" esc "[2mb" esc "[0m\n"))))
  (is (= [] (node-logs/log-lines nil)))
  (is (= [] (node-logs/log-lines ""))))

(deftest panic-blocks-pairs-the-location-with-the-message
  (is (= ["thread 'x' panicked at src/a.rs:1:2: | boom"
          "thread 'y' panicked at src/b.rs:3:4: | bang"]
         (node-logs/panic-blocks
          ["thread 'x' panicked at src/a.rs:1:2:" "boom" "--"
           "thread 'y' panicked at src/b.rs:3:4:" "bang"]))))

(deftest panic-blocks-keeps-a-panic-whose-message-line-is-missing
  (is (= ["thread 'x' panicked at src/a.rs:1:2:"]
         (node-logs/panic-blocks ["thread 'x' panicked at src/a.rs:1:2:"]))))

(deftest panic-blocks-ignores-other-lines
  (is (= [] (node-logs/panic-blocks ["Follower -> Candidate (term 2)" "--" "note: run with RUST_BACKTRACE"]))))

(deftest findings-lists-fatal-lines-and-panics-per-node
  (is (= [{:node "node1" :kind :fatal :text "Fatal error from RaftLog"}
          {:node "node1" :kind :panic :text "p"}
          {:node "node2" :kind :fatal :text "(fatal)"}]
         (node-logs/findings {"node2" {:fatal ["(fatal)"] :panics []}
                              "node1" {:fatal ["Fatal error from RaftLog"] :panics ["p"]}})))
  (is (= [] (node-logs/findings {"node1" {:fatal [] :panics []}}))))

(defn- scan-history [value]
  [{:type :invoke :f :read :process 0}
   {:type :info :f :scan-logs :process :nemesis :value nil}
   {:type :info :f :scan-logs :process :nemesis :value value}])

(defn- check [history]
  (checker/check (node-logs/checker) {} history {}))

(deftest checker-passes-a-clean-scan
  (let [result (check (scan-history {"node1" {:fatal [] :panics []}
                                     "node2" {:fatal [] :panics []}}))]
    (is (true? (:valid? result)))
    (is (= 2 (:nodes result)))))

(deftest checker-fails-on-a-fatal-error
  (let [result (check (scan-history {"node1" {:fatal [] :panics []}
                                     "node2" {:fatal ["Fatal error from RaftLog"] :panics []}}))]
    (is (false? (:valid? result)))
    (is (= 1 (:count result)))
    (is (= "node2" (-> result :findings first :node)))))

(deftest checker-fails-on-a-panic
  (is (false? (:valid? (check (scan-history {"node1" {:fatal [] :panics ["thread 'x' panicked at a.rs:1:1: | boom"]}}))))))

(deftest checker-is-unknown-when-no-scan-was-recorded
  (testing "the run ended before the scan"
    (is (= :unknown (:valid? (check [{:type :invoke :f :read :process 0}])))))
  (testing "the scan failed: its completion carries no result map"
    (is (= :unknown (:valid? (check (scan-history nil)))))))

(defn- node [commit]
  {:fatal [] :panics [] :commit commit})

(deftest checker-reports-the-commit-the-nodes-run
  (let [result (check (scan-history {"node1" (node "ce65a10") "node2" (node "ce65a10")}))]
    (is (true? (:valid? result)))
    (is (= ["ce65a10"] (:commits result)))))

(deftest checker-fails-when-nodes-run-different-commits
  (let [result (check (scan-history {"node1" (node "ce65a10") "node2" (node "641110b")}))]
    (is (false? (:valid? result)))
    (is (= "nodes run different commits" (:error result)))
    (is (= #{"ce65a10" "641110b"} (set (:commits result))))))

(deftest checker-is-unknown-when-a-node-did-not-report-its-commit
  (testing "one known commit and one unknown: the run cannot show they match"
    (let [result (check (scan-history {"node1" (node "ce65a10") "node2" (node "unknown")}))]
      (is (= :unknown (:valid? result)))
      (is (= "one or more nodes did not report a commit" (:error result)))))
  (testing "only unknown commits"
    (is (= :unknown (:valid? (check (scan-history {"node1" (node "unknown")}))))))
  (testing "different known commits still fail, whatever else is unknown"
    (is (false? (:valid? (check (scan-history {"node1" (node "a") "node2" (node "b")
                                               "node3" (node "unknown")}))))))
  (testing "a scan without any commit field (older result format): valid"
    (is (true? (:valid? (check (scan-history {"node1" {:fatal [] :panics []}})))))))

(deftest checker-keeps-the-commits-when-a-fatal-error-fails-the-run
  (let [result (check (scan-history {"node1" {:fatal ["Fatal error from X"] :panics [] :commit "ce65a10"}}))]
    (is (false? (:valid? result)))
    (is (= ["ce65a10"] (:commits result)))))

(deftest checker-caps-the-findings-it-reports
  (let [many   (vec (repeat 50 "Fatal error from X"))
        result (check (scan-history {"node1" {:fatal many :panics []}}))]
    (is (= 50 (:count result)))
    (is (= 20 (count (:findings result))))))

(defn- recording-nemesis [calls]
  (reify nemesis/Nemesis
    (setup! [this _] this)
    (invoke! [_ _ op] (swap! calls conj (:f op)) (assoc op :value :inner))
    (teardown! [_ _])))

(deftest with-log-scan-passes-other-operations-to-the-wrapped-nemesis
  (let [calls (atom [])
        n     (node-logs/with-log-scan (recording-nemesis calls))
        op    (nemesis/invoke! n {:nodes ["node1"]} {:type :info :f :start-partition})]
    (is (= :inner (:value op)))
    (is (= [:start-partition] @calls))))

(deftest with-log-scan-scans-every-node
  ;; Each node has its own logs, so a panic on node3 is only in node3's logs.
  (let [calls (atom [])
        n     (node-logs/with-log-scan (recording-nemesis calls))
        test  {:nodes ["node1" "node2" "node3"]}]
    (with-redefs [c/on-nodes        (fn [t f] (into {} (map (fn [node] [node (f t node)]) (:nodes t))))
                  node-logs/scan-node (fn [node] {:node node})]
      (let [op (nemesis/invoke! n test node-logs/scan-op)]
        (is (= [] @calls) "the wrapped nemesis never sees the scan")
        (is (= {"node1" {:node "node1"}
                "node2" {:node "node2"}
                "node3" {:node "node3"}}
               (:value op)))))))

;; ---- unreadable logs ----

(defn- fake-exec
  "A c/exec that answers by the command it is given: (rule command) returns
  :no-match (grep exit 1), :error (exit 2) or the output text."
  [rule]
  (fn [& args]
    (let [command (last args)
          answer  (rule command)]
      (case answer
        :no-match (throw+ {:type :jepsen.control/nonzero-exit :exit 1})
        :error    (throw+ {:type :jepsen.control/nonzero-exit :exit 2})
        answer))))

(defn- started
  "Answers the started check with \"started\" and every other command with rule."
  [rule]
  (fn [command] (if (re-find #"then echo started" command) "started\n" (rule command))))

(deftest scan-node-treats-no-match-as-a-clean-log
  (with-redefs [c/exec (fake-exec (started (constantly :no-match)))]
    (let [r (node-logs/scan-node "node1")]
      (is (= [] (:fatal r)))
      (is (= [] (:panics r)))
      (is (= "unknown" (:commit r)))
      (is (false? (:inconclusive? r))))))

(deftest scan-node-keeps-what-grep-found
  (with-redefs [c/exec (fake-exec (started #(cond
                                              (re-find #"/d.log" %)  "Fatal error from RaftLog\n"
                                              (re-find #"panicked" %) "thread 'x' panicked at a.rs:1:1:\nboom\n"
                                              :else                   "v0.2.5\n")))]
    (let [r (node-logs/scan-node "node1")]
      (is (= ["Fatal error from RaftLog"] (:fatal r)))
      (is (= ["thread 'x' panicked at a.rs:1:1: | boom"] (:panics r)))
      (is (= "v0.2.5" (:commit r)))
      (is (false? (:inconclusive? r))))))

(deftest scan-node-flags-an-unreadable-node-log
  (with-redefs [c/exec (fake-exec (started #(if (re-find #"/d.log" %) :error :no-match)))]
    (let [r (node-logs/scan-node "node1")]
      (is (true? (:inconclusive? r)))
      (is (= [] (:fatal r))))))

(deftest scan-node-flags-an-unreadable-shared-log-on-every-node-that-ran-demo
  (with-redefs [c/exec (fake-exec (started #(if (re-find #"panicked" %) :error :no-match)))]
    (is (true? (:inconclusive? (node-logs/scan-node "node1"))))
    (is (true? (:inconclusive? (node-logs/scan-node "node2"))))))

(deftest scan-node-skips-a-node-that-never-ran-demo
  ;; node5 of a single-learner run: no shared log, so no logs at all. Its logs are
  ;; not even grepped, and the run is not made unknown by their absence.
  (let [commands (atom [])]
    (with-redefs [c/exec (fake-exec (fn [command]
                                      (swap! commands conj command)
                                      (if (re-find #"then echo started" command) "" :error)))]
      (let [r (node-logs/scan-node "node5")]
        (is (false? (:started? r)))
        (is (false? (:inconclusive? r)))
        (is (not-any? #(re-find #"grep" %) @commands))))))

(deftest scan-node-is-inconclusive-when-it-cannot-tell-whether-demo-ran
  (with-redefs [c/exec (fake-exec #(if (re-find #"then echo started" %) :error :no-match))]
    (is (true? (:inconclusive? (node-logs/scan-node "node1"))))))

(deftest checker-is-unknown-when-a-log-could-not-be-read
  (let [result (check (scan-history {"node1" {:fatal [] :panics [] :inconclusive? false}
                                     "node2" {:fatal [] :panics [] :inconclusive? true}}))]
    (is (= :unknown (:valid? result)))))

(deftest checker-reports-a-failure-even-when-another-log-is-unreadable
  (let [result (check (scan-history {"node1" {:fatal ["Fatal error from X"] :panics []}
                                     "node2" {:fatal [] :panics [] :inconclusive? true}}))]
    (is (false? (:valid? result)))))

;; ---- two leaders in one term (C-11, Raft election safety) ----

(deftest leader-terms-reads-the-node-and-term-of-each-election
  (is (= [[2 5] [3 7]]
         (node-logs/leader-terms ["Node 2 term 5 transitioning to Leader"
                                  "Node 3 term 7 transitioning to Leader"]))))

(deftest two-nodes-leading-one-term-is-found
  (is (= [{:term 5 :nodes [2 4]}]
         (node-logs/two-leaders [[2 5] [4 5] [3 6]])))
  ;; One node seen twice for the same term is still one leader.
  (is (= [] (node-logs/two-leaders [[2 5] [2 5] [3 6]]))))

(deftest checker-fails-when-two-nodes-led-the-same-term
  (let [result (check (scan-history {"node1" {:fatal [] :panics [] :leaders [[1 3]]}
                                     "node2" {:fatal [] :panics [] :leaders [[2 3] [2 4]]}}))]
    (is (false? (:valid? result)))
    (is (= [{:term 3 :nodes [1 2]}] (:two-leaders result)))))

(deftest checker-passes-one-leader-per-term
  (let [result (check (scan-history {"node1" {:fatal [] :panics [] :leaders [[1 3]]}
                                     "node2" {:fatal [] :panics [] :leaders [[2 4]]}}))]
    (is (true? (:valid? result)))
    (is (= 2 (:leader-terms result)))))

(ns jepsen.d_engine.membership
  "Membership workload: verifies dynamic cluster expansion under fault injection.

   Modes
   -----
   :promotable     (default) — node4 + node5 join as Promotable Learners (status=1).
                   3+2=5 voters → both auto-promote via BatchPromote ConfChange.
                   Checker: safety invariants + liveness (4 and 5 eventually in members).

   :readonly       — node4 + node5 join with ReadOnly status (status=2).
                   Never promoted to Voters regardless of how many join.
                   Checker: safety invariants + 4/5 never appear in members.

   :single-learner — only node4 joins a 3-node cluster (3+1=4, even → batch_size=0).
                   Cannot promote; after stale_learner_threshold (default 300s) the
                   leader submits BatchRemove and node4 is expelled.
                   Checker: safety invariants + node4 never in members + eventually
                   leaves learners. Requires TIME_LIMIT >= 420."
  (:require [clojure.set :as set]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker   :as checker]
                    [client    :as client]
                    [control   :as c]
                    [generator :as gen]
                    [nemesis   :as nemesis]]
            [jepsen.d_engine.client :as grpc]
            [jepsen.d_engine.db     :as db])
  (:import [d_engine.client ClientApi$WatchMembershipRequest
                             RaftClientServiceGrpc]
           [io.grpc Status$Code StatusRuntimeException]
           [java.util.concurrent TimeUnit]))

(def ^:private watch-window-ms 3000)
(def ^:private write-key 0)
(def next-write (atom 0))

;; ── Snapshot collection ───────────────────────────────────────────────────────

(defn- collect-snapshots
  "Opens a WatchMembership stream on ch. Drains snapshots until the
  watch-window-ms deadline fires (DEADLINE_EXCEEDED), then returns a vector
  of {:members [...] :learners [...] :committed-index n}.
  Returns [] on any other stream error."
  [ch]
  (try
    (let [req  (-> (ClientApi$WatchMembershipRequest/newBuilder)
                   (.setClientId 99)
                   (.build))
          stub (-> (RaftClientServiceGrpc/newBlockingStub ch)
                   (.withDeadlineAfter watch-window-ms TimeUnit/MILLISECONDS))
          iter (.watchMembership stub req)]
      (loop [snapshots []]
        (let [[more? snapshots']
              (try
                (if (.hasNext iter)
                  (let [snap (.next iter)]
                    [true (conj snapshots
                                {:members        (vec (.getMembersList snap))
                                 :learners        (vec (.getLearnersList snap))
                                 :committed-index (.getCommittedIndex snap)})])
                  [false snapshots])
                (catch StatusRuntimeException e
                  (when-not (= (.getCode (.getStatus e)) Status$Code/DEADLINE_EXCEEDED)
                    (warn "watch-membership stream error" (str (.getStatus e))))
                  [false snapshots]))]
          (if more?
            (recur snapshots')
            snapshots'))))
    (catch Exception e
      (warn "collect-snapshots error" (str e))
      [])))

;; ── Client ───────────────────────────────────────────────────────────────────

(defn- leader?
  "True when ch's node answers a linearizable read, which only the leader does;
  a follower replies NOT_LEADER."
  [ch]
  (= :ok (:type (grpc/lget [ch] write-key))))

(defn current-membership
  "The leader's current membership, {:members [...] :learners [...]}, or nil when
  no node answers as leader or its stream yields nothing."
  [channels]
  (when-let [ch (first (filter leader? channels))]
    (some-> (collect-snapshots ch) last (select-keys [:members :learners]))))

(defrecord MembershipClient [endpoints channels]
  client/Client

  (open! [this test node]
    (assoc this :channels (grpc/open-all-channels endpoints)))

  (setup! [this test])

  (invoke! [this test op]
    (case (:f op)
      :write
      (let [res (grpc/put! channels write-key (:value op))]
        (case (:type res)
          :ok   (assoc op :type :ok)
          :info (assoc op :type :info :error (:error res))
          :fail (assoc op :type :fail :error (:error res))))

      ;; Watches the leader when one answers: its membership is the cluster's
      ;; committed one, while a follower reports its own, possibly older, view.
      ;; :from-leader is true only when the node was leader before and after the
      ;; window; a checker that needs the cluster's answer uses only those windows.
      :watch-membership
      (let [leader (first (filter leader? channels))
            ch     (or leader (rand-nth channels))
            snaps  (collect-snapshots ch)]
        (assoc op :type :ok :value snaps
                  :from-leader (boolean (and leader (leader? ch)))))))

  (teardown! [this test])

  (close! [this test]
    (when channels (grpc/close-all-channels channels))))

;; ── Membership nemesis ───────────────────────────────────────────────────────

(defn membership-nemesis []
  "A nemesis that starts learner nodes via SSH, retrying if d-engine crashes
   on leader discovery (e.g. immediately after a partition heal)."
  (reify nemesis/Nemesis
    (setup! [this test] this)

    (invoke! [this test op]
      (case (:f op)
        :join-node
        (let [{:keys [node config]} (if (string? (:value op))
                                      {:node (:value op) :config nil}
                                      (:value op))]
          (try
            (loop [attempt 1]
              (info "membership-nemesis: starting" node
                    (if config (str "config=" config) "(default config)")
                    (when (> attempt 1) (str "attempt " attempt)))
              (c/on node (db/start! node config (db/preload test)))
              (Thread/sleep 3000)
              (if (c/on node (db/running?))
                (assoc op :type :info :value {:node node :result :started :attempt attempt})
                (if (< attempt 5)
                  (do (warn "membership-nemesis:" node "crashed (attempt" attempt "), retrying in 5s")
                      (Thread/sleep 5000)
                      (recur (inc attempt)))
                  (do (warn "membership-nemesis:" node "failed after 5 attempts")
                      (assoc op :type :info :value {:node node :result :failed})))))
            (catch Exception e
              (warn "membership-nemesis: error starting" node (str e))
              (assoc op :type :info :value {:node node :result :error :error (str e)}))))

        :kill-learner
        (let [node (:value op)]
          (c/on node (db/kill!))
          (assoc op :value {:node node :result :killed}))

        :start-learner
        (let [node (:value op)]
          (c/on node (db/start! node (db/config-path test node) (db/preload test)))
          (assoc op :value {:node node :result :started}))

        (assoc op :type :info :value :not-handled)))

    (teardown! [this test] this)))

;; ── Nemesis generators ────────────────────────────────────────────────────────

(defn- nemesis-gen [mode]
  ;; No trailing sleep: the generator completes after all joins fire,
  ;; allowing d_engine.clj to sequence fault injection afterwards.
  (case mode
    :promotable
    (gen/phases
      (gen/sleep 10)
      {:type :info :f :join-node :value {:node "node4"}}
      (gen/sleep 5)
      {:type :info :f :join-node :value {:node "node5"}})

    :readonly
    (gen/phases
      (gen/sleep 10)
      {:type :info :f :join-node :value {:node "node4" :config "/app/config/n4-readonly"}}
      (gen/sleep 10)
      {:type :info :f :join-node :value {:node "node5" :config "/app/config/n5-readonly"}}
      ;; C-8: a learner that is down must not affect writes. Before any other fault,
      ;; so that only the learner is missing while the checker looks at the writes.
      (gen/sleep 10)
      {:type :info :f :kill-learner :value "node4"}
      (gen/sleep 10)
      {:type :info :f :start-learner :value "node4"}
      (gen/sleep 10))

    :single-learner
    (gen/phases
      (gen/sleep 30)
      {:type :info :f :join-node :value {:node "node4"}})))

;; ── Client generators ─────────────────────────────────────────────────────────

(defn write-op [_ _]
  {:type :invoke :f :write :value (swap! next-write inc)})

(defn watch-membership-op [_ _]
  {:type :invoke :f :watch-membership :value nil})

;; ── Checker helpers ───────────────────────────────────────────────────────────

(defn- snaps-from
  "All watch-membership :ok snapshots flattened in history order."
  [history]
  (->> history
       (filter #(and (= :watch-membership (:f %)) (= :ok (:type %))))
       (mapcat :value)))

(defn- leader-snaps-from
  "Snapshots of the windows that watched a node confirmed as leader."
  [history]
  (->> history
       (filter #(and (= :watch-membership (:f %)) (= :ok (:type %)) (:from-leader %)))
       (mapcat :value)))

(defn- check-safety
  "Safety invariants shared across all modes."
  [history]
  (let [watch-ops (->> history
                       (filter #(and (= :watch-membership (:f %)) (= :ok (:type %))))
                       (group-by :process))
        bad-index
        (for [[proc ops] watch-ops
              op         ops
              :let       [snaps (:value op)]
              [a b]      (partition 2 1 snaps)
              :when      (> (:committed-index a) (:committed-index b))]
          {:process proc
           :prev-index (:committed-index a)
           :next-index (:committed-index b)})

        bad-overlap
        (for [[proc ops] watch-ops
              op         ops
              snap       (:value op)
              :let       [overlap (set/intersection
                                    (set (:members snap))
                                    (set (:learners snap)))]
              :when      (seq overlap)]
          {:process proc :snapshot snap :overlap (vec overlap)})

        bad-empty
        (for [[proc ops] watch-ops
              op         ops
              snap       (:value op)
              :when      (empty? (:members snap))]
          {:process proc :snapshot snap})]
    {:bad-index   (vec (take 10 bad-index))
     :bad-overlap (vec (take 10 bad-overlap))
     :bad-empty   (vec (take 10 bad-empty))}))

(defn- check-promotable
  "Liveness: node4 and node5 must eventually appear in members."
  [snaps]
  (let [node4? (some #(some #{4} (:members %)) snaps)
        node5? (some #(some #{5} (:members %)) snaps)]
    (cond-> {}
      (not node4?) (assoc :node4-not-promoted true)
      (not node5?) (assoc :node5-not-promoted true))))

(defn- failed-joins
  "Join operations the nemesis gave up on (:failed) or that threw (:error)."
  [history]
  (->> history
       (filter #(and (= :join-node (:f %))
                     (#{:failed :error} (get-in % [:value :result]))))
       (mapv :value)))

(defn learner-down-windows
  "[from to] times while a learner was down: from the completion of :kill-learner
  to the invocation of the :start-learner that follows it."
  [history]
  (:windows
   (reduce (fn [{:keys [down] :as acc} op]
             (cond
               (and (= :kill-learner (:f op)) (map? (:value op)))
               (assoc acc :down (:time op))

               (and (= :start-learner (:f op)) down (string? (:value op)))
               (-> acc (update :windows conj [down (:time op)]) (assoc :down nil))

               :else acc))
           {:down nil :windows []}
           history)))

(defn check-learner-down
  "C-8: writes keep succeeding while a learner is down. Each window must have a
  write tried in it and at least one that succeeded; no window at all means the
  run never took a learner down."
  [history]
  (let [windows (learner-down-windows history)
        writes  (filter #(= :write (:f %)) history)
        in?     (fn [[a b] t] (< a t b))]
    (cond
      (empty? windows) {:learner-never-down true}
      :else
      (let [bad (for [w windows
                      :let [tried (count (filter #(and (= :invoke (:type %)) (in? w (:time %))) writes))
                            ok    (count (filter #(and (= :ok (:type %)) (in? w (:time %))) writes))]
                      :when (or (zero? tried) (zero? ok))]
                  {:window w :writes-tried tried :writes-ok ok})]
        (when (seq bad) {:writes-failed-while-learner-down (vec bad)})))))

(defn- check-readonly
  "Safety: node4 and node5 must never appear in members.
   The run must also show both of them as learners: without that, no read-only
   learner ever existed, and \"never promoted\" proves nothing."
  [snaps history]
  (let [bad     (filter #(or (some #{4} (:members %))
                             (some #{5} (:members %)))
                        snaps)
        joined? (fn [id] (some #(some #{id} (:learners %)) snaps))
        failed  (failed-joins history)]
    (cond-> {}
      (seq bad)          (assoc :readonly-nodes-promoted (vec (take 5 bad)))
      (not (joined? 4))  (assoc :node4-never-a-learner true)
      (not (joined? 5))  (assoc :node5-never-a-learner true)
      (seq failed)       (assoc :joins-failed failed))))

(defn- check-single-learner
  "Safety: node4 never in members.
   Liveness: node4 appears in learners, then eventually disappears (BatchRemove).
   Removal is read only from the leader's windows (leader-snaps): a follower can
   report a view from before node4 joined, which looks the same as a removal. A
   snapshot counts as removal only when its committed index is past every leader
   snapshot that still showed node4, so a new leader that has not yet applied
   the latest membership can not pass for one either.
   Requires TIME_LIMIT >= 420s to observe BatchRemove."
  [snaps leader-snaps]
  (let [in-members?  #(some #{4} (:members %))
        in-learners? #(some #{4} (:learners %))
        promoted     (filter in-members? snaps)
        appeared?    (some in-learners? snaps)
        last-seen    (->> leader-snaps (filter in-learners?) (map :committed-index) (reduce max -1))
        removed?     (and (<= 0 last-seen)
                          (some #(and (> (:committed-index %) last-seen)
                                      (not (in-learners? %))
                                      (not (in-members? %)))
                                leader-snaps))]
    (cond-> {}
      (seq promoted)                  (assoc :node4-promoted           (vec (take 3 promoted)))
      (not appeared?)                 (assoc :node4-never-appeared     true)
      ;; node4 joined, but no leader window showed it: the run can not tell a
      ;; removal from a lagging view, which is not the known failure (#504).
      (and appeared? (neg? last-seen))
      (assoc :node4-join-not-seen-by-leader true)

      (and appeared? (<= 0 last-seen) (not removed?))
      (assoc :node4-not-removed true))))

;; ── Checker ───────────────────────────────────────────────────────────────────

(defn checker [mode]
  (reify checker/Checker
    (check [_ test history opts]
      (let [safety       (check-safety history)
            snaps        (snaps-from history)
            window-count (->> history
                              (filter #(and (= :watch-membership (:f %))
                                           (= :ok (:type %))))
                              count)
            mode-errors  (case mode
                           :promotable     (check-promotable snaps)
                           :readonly       (merge (check-readonly snaps history)
                                                  (check-learner-down history))
                           :single-learner (check-single-learner snaps (leader-snaps-from history)))
            valid?       (and (empty? (:bad-index safety))
                              (empty? (:bad-overlap safety))
                              (empty? (:bad-empty safety))
                              (empty? mode-errors))]
        (cond-> {:valid?       valid?
                 :mode         (name mode)
                 :window-count window-count}
          (seq (:bad-index safety))   (assoc :index-errors   (:bad-index safety))
          (seq (:bad-overlap safety)) (assoc :overlap-errors (:bad-overlap safety))
          (seq (:bad-empty safety))   (assoc :empty-errors   (:bad-empty safety))
          (seq mode-errors)           (merge mode-errors))))))

;; ── Workload ─────────────────────────────────────────────────────────────────

(defn workload [opts]
  (let [mode (keyword (get opts :membership-mode "promotable"))]
    (reset! next-write (quot (System/currentTimeMillis) 1000))
    {:client                    (MembershipClient. (:endpoints opts) nil)
     :checker                   (checker mode)
     :generator                 (gen/reserve 1 write-op watch-membership-op)
     :final-generator           (gen/once watch-membership-op)
     :membership-nemesis        (membership-nemesis)
     :membership-nem-generator  (nemesis-gen mode)}))

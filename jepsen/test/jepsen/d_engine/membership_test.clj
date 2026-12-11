(ns jepsen.d-engine.membership-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.client :as client]
            [jepsen [checker :as checker]
                    [control :as c]
                    [nemesis :as nemesis]]
            [jepsen.d_engine [client :as grpc]
                             [db :as db]
                             [membership :as membership]]))

(deftest a-joining-node-starts-with-the-same-preloads-as-a-restart
  ;; A node that joins mid-run must load the same libraries as any other start:
  ;; without no-direct-io.so a lazyfs run cannot read its data after a power loss,
  ;; and without no-fsync.so the no-fsync control does not break it.
  (let [started (atom nil)
        test    {:lazyfs true :no-fsync true}]
    (with-redefs [c/session    (fn [_] nil)
                  c/disconnect (fn [_] nil)
                  c/exec       (fn [& _] "1234")
                  db/start!    (fn [& args] (reset! started args))]
      (nemesis/invoke! (membership/membership-nemesis) test
                       {:type :info :f :join-node :value "node4"}))
    (is (= ["node4" nil (db/preload test)] @started))
    (is (= ["/usr/local/lib/no-direct-io.so" "/usr/local/lib/no-fsync.so"]
           (last @started)))))

(deftest a-joining-node-that-crashed-is-started-again
  ;; The process check must see the demo process itself. A command line match
  ;; (pgrep -f) also matched the shell running the check, so a node that crashed
  ;; right after starting was reported as started and never retried.
  (let [starts  (atom 0)
        answers (atom [false true])]
    (with-redefs [c/session    (fn [_] nil)
                  c/disconnect (fn [_] nil)
                  c/exec       (fn [& _] "1234")
                  db/start!    (fn [& _] (swap! starts inc))
                  db/running?  (fn [] (let [a (first @answers)] (swap! answers rest) a))]
      (let [op (nemesis/invoke! (membership/membership-nemesis) {}
                                {:type :info :f :join-node :value "node4"})]
        (is (= {:node "node4" :result :started :attempt 2} (:value op)))
        (is (= 2 @starts))))))

;; ---- read-only mode checker ----

(defn- watch [& snaps] {:type :ok :f :watch-membership :value (vec snaps)})
(defn- snap [members learners] {:members members :learners learners :committed-index 1})
(defn- join [node result] {:type :info :f :join-node :value {:node node :result result}})
(defn- learner-down
  "node4 down from 100 to 200, with writes tried and acknowledged meanwhile."
  [& [write-type]]
  [{:process :nemesis :type :info :f :kill-learner :value "node4" :time 90}
   {:process :nemesis :type :info :f :kill-learner :value {:node "node4" :result :killed} :time 100}
   {:process 0 :type :invoke :f :write :value 1 :time 150}
   {:process 0 :type (or write-type :ok) :f :write :value 1 :time 160}
   {:process :nemesis :type :info :f :start-learner :value "node4" :time 200}
   {:process :nemesis :type :info :f :start-learner :value {:node "node4" :result :started} :time 210}])
(defn- check-readonly [history]
  (checker/check (membership/checker :readonly) {} (into (vec history) (learner-down)) {}))

(deftest readonly-passes-when-both-learners-joined-and-never-voted
  (is (true? (:valid? (check-readonly [(join "node4" :started) (join "node5" :started)
                                       (watch (snap [1 2 3] [4 5]))])))))

(deftest readonly-fails-when-no-learner-ever-joined
  ;; Members [1 2 3] and no learner: "never promoted" holds only because no
  ;; read-only learner ever existed.
  (let [r (check-readonly [(watch (snap [1 2 3] []))])]
    (is (false? (:valid? r)))
    (is (:node4-never-a-learner r))
    (is (:node5-never-a-learner r))))

(deftest readonly-fails-when-a-join-failed
  (let [r (check-readonly [(join "node4" :started) (join "node5" :failed)
                           (watch (snap [1 2 3] [4 5]))])]
    (is (false? (:valid? r)))
    (is (= [{:node "node5" :result :failed}] (:joins-failed r)))))

(deftest readonly-fails-when-a-learner-was-promoted
  (is (false? (:valid? (check-readonly [(watch (snap [1 2 3] [4 5]) (snap [1 2 3 4] [5]))])))))

;; ---- single-learner mode: removal is read from the leader ----

(defn- lwatch [& snaps] (assoc (apply watch snaps) :from-leader true))
(defn- at [members learners index] {:members members :learners learners :committed-index index})
(defn- check-single [history]
  (checker/check (membership/checker :single-learner) {} history {}))

(deftest single-learner-removal-seen-by-the-leader-passes
  (let [r (check-single [(lwatch (at [1 2 3] [4] 10)) (lwatch (at [1 2 3] [] 15))])]
    (is (true? (:valid? r)))))

(deftest a-follower-view-from-before-the-join-is-not-a-removal
  ;; A lagging follower still reports the state before node4 joined.
  (let [r (check-single [(lwatch (at [1 2 3] [4] 10)) (watch (at [1 2 3] [] 0))])]
    (is (false? (:valid? r)))
    (is (:node4-not-removed r))))

(deftest a-leader-that-has-not-applied-the-latest-membership-is-not-a-removal
  ;; A new leader can report an older committed index than one already seen.
  (let [r (check-single [(lwatch (at [1 2 3] [4] 10)) (lwatch (at [1 2 3] [] 5))])]
    (is (false? (:valid? r)))
    (is (:node4-not-removed r))))

(deftest a-watch-goes-to-the-leader-and-says-so
  (let [leader (Object.) follower (Object.)
        client (membership/->MembershipClient nil [follower leader])]
    (with-redefs-fn {#'grpc/lget (fn [[ch] _] {:type (if (identical? ch leader) :ok :fail)})
                     #'membership/collect-snapshots (fn [ch] [{:from ch}])}
      #(let [op (client/invoke! client {} {:type :invoke :f :watch-membership})]
         (is (true? (:from-leader op)))
         (is (= [{:from leader}] (:value op)))))))

;; ---- C-8: a learner that is down does not affect writes ----

(deftest writes-that-succeed-while-a-learner-is-down-pass
  (is (nil? (membership/check-learner-down (learner-down)))))

(deftest writes-that-fail-while-a-learner-is-down-fail
  (let [r (membership/check-learner-down (learner-down :fail))]
    (is (= 0 (-> r :writes-failed-while-learner-down first :writes-ok)))))

(deftest a-run-that-never-took-a-learner-down-proves-nothing
  (is (:learner-never-down (membership/check-learner-down []))))

(deftest the-read-only-run-fails-without-its-learner-down-window
  (is (false? (:valid? (checker/check (membership/checker :readonly) {}
                                      [(join "node4" :started) (join "node5" :started)
                                       (watch (snap [1 2 3] [4 5]))] {})))))

(deftest no-leader-window-showing-the-learner-is-not-a-failed-removal
  ;; Only a follower saw node4 join: the run can not judge the removal, and must not
  ;; pass for the known failure of #504.
  (let [r (check-single [(watch (at [1 2 3] [4] 10)) (lwatch (at [1 2 3] [] 15))])]
    (is (false? (:valid? r)))
    (is (:node4-join-not-seen-by-leader r))
    (is (not (:node4-not-removed r)))))

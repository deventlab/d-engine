(ns jepsen.d-engine.faults-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [jepsen.generator.test :as gt]
            [jepsen.d_engine :as d-engine]
            [jepsen.d_engine.client :as grpc]
            [jepsen.d_engine.db :as db-module]
            [jepsen.d_engine.nemesis :as d-nemesis]))

(def five ["node1" "node2" "node3" "node4" "node5"])

(defn db-with-leader [leader]
  (reify
    db/DB
    (setup! [_ _ _])
    (teardown! [_ _ _])
    db/Primary
    (setup-primary! [_ _ _])
    (primaries [_ _] (if leader [leader] []))))

;; ---- leader partition ----

(deftest leader-minority-holds-the-leader-and-one-follower
  (dotimes [_ 50]
    (let [{:keys [minority majority]} (d-nemesis/leader-minority "node2" five)]
      (is (= 2 (count minority)))
      (is (some #{"node2"} minority))
      (is (= 3 (count majority)))
      (is (= (set five) (set (concat minority majority))))
      (is (empty? (filter (set minority) majority))))))

(deftest leader-minority-is-nil-without-a-leader
  (is (nil? (d-nemesis/leader-minority nil five))))

(deftest leader-partition-op-isolates-the-leader-with-a-follower
  (let [op (d-nemesis/leader-partition-op (db-with-leader "node3") {:nodes five})]
    (is (= :start-partition (:f op)))
    (is (= "node3" (:leader op)))
    (is (true? (:leader-in-minority op)))
    (is (some #{"node3"} (:minority op)))
    (is (= 2 (count (:minority op))))
    (let [grudge (:value op)]
      (doseq [m (:minority op)]
        (is (= (set (remove (set (:minority op)) five)) (set (get grudge m)))
            "a minority node refuses the three others"))
      (doseq [o (remove (set (:minority op)) five)]
        (is (= (set (:minority op)) (set (get grudge o)))
            "a majority node refuses the two minority nodes")))))

(deftest leader-partition-op-without-a-leader-does-not-count-as-coverage
  (let [op (d-nemesis/leader-partition-op (db-with-leader nil) {:nodes five})]
    (is (false? (:leader-in-minority op)))
    (is (nil? (:leader op)))
    (is (= 2 (count (:minority op))))))

(deftest leader-partition-generator-alternates-start-and-stop
  ;; Each operation shows up twice in a history (invocation and completion).
  (let [pkg (d-nemesis/leader-partition-package {:db (db-with-leader nil) :interval 0.01})
        ops (gt/perfect* (gt/n+nemesis-context 1)
                         (gen/nemesis (gen/limit 9 (:generator pkg))))
        fs  (->> ops (filter #(= :nemesis (:process %))) (map :f) (remove nil?) (dedupe))]
    (is (= [:start-partition :stop-partition :start-partition :stop-partition :start-partition]
           (take 5 fs)))))

;; ---- fault combinations ----

(defn- rejected? [opts]
  (try (d-engine/check-faults! opts) false
       (catch clojure.lang.ExceptionInfo _ true)))

(deftest check-faults-rejects-faults-that-install-the-same-operations
  (is (rejected? {:faults [:partition :leader-partition] :nodes five}))
  (is (rejected? {:faults [:pause :leader-pause] :nodes five})))

(deftest check-faults-leader-partition-needs-five-voters
  (is (rejected? {:faults [:leader-partition] :nodes ["node1" "node2" "node3"]}))
  ;; Five nodes with only node1-3 voting: the leader and one follower are a majority.
  (is (rejected? {:faults [:leader-partition] :nodes five}))
  (is (not (rejected? {:faults [:leader-partition] :nodes five :five-voters true}))))

(deftest check-faults-accepts-ordinary-combinations
  (is (not (rejected? {:faults [:partition :kill :pause] :nodes ["node1" "node2" "node3"]})))
  (is (not (rejected? {:faults [:leader-pause] :nodes ["node1" "node2" "node3"]})))
  (is (not (rejected? {:faults [:leader-partition :kill :leader-pause] :nodes five :five-voters true})))
  (is (not (rejected? {:faults [] :nodes five}))))

;; ---- read policy ----

(deftest register-lease-asks-for-lease-reads
  (is (= :lease (:read-policy (:client (d-engine/workload {:workload "register-lease" :endpoints "x"})))))
  (is (= :linearizable (:read-policy (:client (d-engine/workload {:workload "register" :endpoints "x"})))))
  (is (= :linearizable (:read-policy (:client (d-engine/workload {:endpoints "x"}))))))

(deftest read-policies-map-to-different-protocol-values
  (is (= #{:linearizable :lease} (set (keys grpc/read-policies))))
  (is (not= (:linearizable grpc/read-policies) (:lease grpc/read-policies))))

(deftest lget-rejects-an-unknown-policy-before-touching-the-network
  (is (thrown? clojure.lang.ExceptionInfo (grpc/lget [] 1 :bogus))))

;; ---- fault combinations ----

(defn package-for [faults & {:as extra}]
  (d-nemesis/nemesis-package
    (merge {:db        (db-module/db)
            :nodes     ["node1" "node2" "node3"]
            :faults    faults
            :interval  10
            :partition {:targets [:majority :primaries]}
            :pause     {:targets [:all]}
            :kill      {:targets [:minority]}}
           extra)))

(deftest kill-and-pause-can-run-together
  ;; Two db packages claim the same operations and compose-packages rejects them.
  (doseq [faults [#{:kill} #{:pause} #{:kill :pause} #{:partition :kill :pause}
                  #{:kill :leader-pause}]]
    (is (some? (:nemesis (package-for faults))) (str faults))))

(deftest lazyfs-kill-and-pause-can-run-together
  (is (some? (:nemesis (package-for #{:kill :pause} :lazyfs true)))))

(deftest every-fault-the-run-asks-for-has-its-operations
  (let [fs-of (fn [faults] (nemesis/fs (:nemesis (package-for faults))))]
    (is (every? (fs-of #{:kill :pause}) [:kill :pause :start :resume]))
    (is (every? (fs-of #{:partition :kill :pause})
                [:start-partition :stop-partition :kill :pause]))))

(deftest the-no-fsync-control-cuts-power-to-every-node
  ;; With one node left running, that node gives every acknowledged write back
  ;; to the others, and the control loses nothing for the RPO checker to find.
  (let [kill-op (fn [& extra]
                  (->> (gt/perfect* (gt/n+nemesis-context 1)
                                    (gen/nemesis
                                      (gen/limit 1 (:generator (apply package-for #{:kill}
                                                                      :lazyfs true extra)))))
                       (map :f)
                       (filter #{:kill-leader-plus-one :kill-every-node})
                       first))]
    (is (= :kill-leader-plus-one (kill-op)))
    (is (= :kill-every-node (kill-op :no-fsync true)))
    (is (contains? (nemesis/fs (:nemesis (package-for #{:kill} :lazyfs true :no-fsync true)))
                   :kill-every-node))))

(deftest the-all-nodes-durability-run-cuts-power-to-every-node
  ;; A normal run with --kill-all-nodes: the whole cluster loses power each time (C-6).
  (let [kill-op (->> (gt/perfect* (gt/n+nemesis-context 1)
                                  (gen/nemesis
                                    (gen/limit 1 (:generator (package-for #{:kill} :lazyfs true
                                                                          :kill-all-nodes true)))))
                     (map :f)
                     (filter #{:kill-leader-plus-one :kill-every-node})
                     first)]
    (is (= :kill-every-node kill-op))))

;; ---- register workload: operations for the whole run ----

(deftest the-register-workload-keeps-going-past-its-first-keys
  ;; Three keys of 40 operations ran out after about 50 s of a 120 s run, and the faults
  ;; after that were never checked. Keys now follow one another for the whole run.
  (let [gen (gen/limit 300 (:generator (d-engine/register-workload {:endpoints []})))
        ops (->> (gt/perfect* (gt/n+nemesis-context 3) (gen/clients gen))
                 (filter #(= :invoke (:type %))))]
    (is (= 300 (count ops)))
    (is (< 3 (count (distinct (map (comp first :value) ops)))))))

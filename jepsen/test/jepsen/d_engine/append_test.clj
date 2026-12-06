(ns jepsen.d-engine.append-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.d_engine.append :as append]))

(deftest a-list-survives-encoding-at-any-length
  ;; The old encoding packed a list into one 8-byte integer and held 7 values of
  ;; at most 255. A list now holds any number of 64-bit values.
  (let [xs (vec (range 1 200))]
    (is (= xs (append/decode-list (append/encode-list xs))))
    (is (= [Long/MAX_VALUE -1] (append/decode-list (append/encode-list [Long/MAX_VALUE -1]))))))

(deftest a-missing-key-reads-as-an-empty-list
  (is (= [] (append/decode-list nil))))

(defn- invoke [k & {:as extra}] (merge {:type :invoke :f :txn :value [[:append k 1]]} extra))
(defn- final-ok [k] {:type :ok :f :txn :value [[:r k [1]]] :final? true})
(defn- final-info [k] {:type :info :f :txn :value [[:r k nil]] :final? true})

(defn- check [history]
  (checker/check (append/final-reads-checker) {} history {}))

(deftest every-touched-key-read-back-passes
  (is (:valid? (check [(invoke 0) (invoke 1) (final-ok 0) (final-ok 1)]))))

(deftest a-key-never-read-back-fails
  ;; The cluster lost data and never served again: no final read of key 1 succeeded.
  (let [res (check [(invoke 0) (invoke 1) (final-ok 0) (final-info 1)])]
    (is (false? (:valid? res)))
    (is (= [1] (:keys-not-read res)))))

(deftest final-reads-do-not-count-as-touching-a-key
  ;; Only keys the workload wrote or read before the final phase must be read back.
  (is (:valid? (check [(invoke 0) (final-ok 0)
                       (merge (invoke 7) {:final? true})]))))

;; ---- RPO=0 ----

(defn- acked [k v] {:type :ok :f :txn :value [[:append k v]]})
(defn- unknown [k v] {:type :info :f :txn :value [[:append k v]]})
(defn- final-read [k xs] {:type :ok :f :txn :value [[:r k xs]] :final? true})

(defn- rpo [history]
  (checker/check (append/rpo-checker) {} history {}))

(deftest every-acknowledged-append-in-the-final-read-passes
  (let [r (rpo [(acked 0 1) (acked 0 2) (acked 1 3) (final-read 0 [1 2]) (final-read 1 [3])])]
    (is (:valid? r))
    (is (= 3 (:acknowledged r)))))

(deftest an-acknowledged-append-missing-from-the-final-read-fails
  ;; The client was told 2 was appended to key 0; after the faults it is gone.
  (let [r (rpo [(acked 0 1) (acked 0 2) (final-read 0 [1])])]
    (is (false? (:valid? r)))
    (is (= [[0 2]] (:lost r)))))

(deftest an-append-with-an-unknown-outcome-may-be-missing
  (is (:valid? (rpo [(acked 0 1) (unknown 0 2) (final-read 0 [1])]))))

(deftest a-key-without-a-final-read-is-left-to-the-final-reads-check
  (is (:valid? (rpo [(acked 0 1)]))))

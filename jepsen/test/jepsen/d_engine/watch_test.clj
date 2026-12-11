(ns jepsen.d-engine.watch-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.d_engine.watch :as watch]))

(defn- write [type v] {:process 0 :type type :f :write :value v})
(defn- window [end & revisions+values]
  {:process 1 :type :ok :f :watch
   :value {:events (mapv (fn [[r v]] {:revision r :value v}) (partition 2 revisions+values))
           :end    end}})
(defn- check [history] (checker/check (watch/checker) {} history {}))

(deftest a-window-with-every-acknowledged-write-passes
  (let [r (check [(write :ok 1) (write :ok 2) (write :ok 3)
                  (window :deadline 10 1, 11 2, 12 3)])]
    (is (true? (:valid? r)))
    (is (= {:deadline 1} (:window-ends r)))))

(deftest a-window-that-skips-an-acknowledged-write-fails
  ;; Write 2 was acknowledged and committed between 1 and 3; the stream dropped it.
  (let [r (check [(write :ok 1) (write :ok 2) (write :ok 3)
                  (window :deadline 10 1, 12 3)])]
    (is (false? (:valid? r)))
    (is (= [{:after 1 :before 3 :missing 2 :process 1}] (:gaps r)))))

(deftest a-write-with-an-unknown-outcome-may-be-missing
  ;; Write 2 timed out: it may never have committed, so its absence is no gap.
  (is (true? (:valid? (check [(write :ok 1) (write :info 2) (write :ok 3)
                              (window :deadline 10 1, 12 3)])))))

(deftest a-window-that-starts-or-ends-mid-run-is-no-gap
  ;; Writes before the first event or after the last one were outside the window.
  (is (true? (:valid? (check [(write :ok 1) (write :ok 2) (write :ok 3) (write :ok 4)
                              (window :deadline 11 2, 12 3)])))))

(deftest events-out-of-commit-order-fail
  (let [r (check [(write :ok 1) (write :ok 2) (window :deadline 11 2, 10 1)])]
    (is (false? (:valid? r)))
    (is (seq (:ordering-errors r)))))

(deftest a-cancelled-stream-is-allowed-and-counted
  ;; Cancelling tells the client to scan and watch again; it is not a dropped event.
  (let [r (check [(write :ok 1) (write :ok 2) (write :ok 3)
                  (window :cancelled 10 1)
                  (window :deadline 10 1, 11 2, 12 3)])]
    (is (true? (:valid? r)))
    (is (= {:cancelled 1 :deadline 1} (:window-ends r)))))

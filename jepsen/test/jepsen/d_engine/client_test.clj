(ns jepsen.d-engine.client-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.d_engine.client :refer [find-endpoint]]))

(deftest find-endpoint-normal
  (is (= "node2:9082"
         (find-endpoint "http://node1:9081,http://node2:9082,http://node3:9083" "node2"))))

(deftest find-endpoint-fallback-no-npe
  ;; Before fix: NPE. After fix: returns first endpoint.
  (is (= "node1:9081"
         (find-endpoint "http://node1:9081,http://node2:9082" "node99"))))

(deftest find-endpoint-strips-trailing-slash
  (is (= "node1:9081"
         (find-endpoint "http://node1:9081/" "node1"))))

;; ---- write retries ----
;; A write is sent to another node only when the first one surely did not apply
;; it. Sending it again after a timeout could apply it twice.

(def ^:private with-failover       @#'jepsen.d_engine.client/with-failover)
(def ^:private with-write-failover @#'jepsen.d_engine.client/with-write-failover)
(def ^:private read-retryable?     @#'jepsen.d_engine.client/read-retryable?)
(def ^:private write-error         @#'jepsen.d_engine.client/write-error)
(def ^:private write-exception     @#'jepsen.d_engine.client/write-exception)

(defn- answers
  "An op that returns the given results in turn and counts its calls."
  [calls & results]
  (let [left (atom results)]
    (fn [_ch] (swap! calls inc) (let [r (first @left)] (swap! left rest) r))))

(deftest a-write-that-timed-out-is-not-sent-again
  (let [calls (atom 0)
        res   (with-write-failover [:a :b :c]
                (answers calls {:type :info :error :deadline-exceeded} {:type :ok}))]
    (is (= 1 @calls))
    (is (= :info (:type res)))))

(deftest a-write-rejected-for-sure-moves-to-the-next-node
  (let [calls (atom 0)
        res   (with-write-failover [:a :b :c]
                (answers calls {:type :info :not-applied? true} {:type :ok}))]
    (is (= 2 @calls))
    (is (= :ok (:type res)))))

(deftest a-write-every-node-rejected-for-sure-failed
  (let [calls (atom 0)
        res   (with-write-failover [:a :b]
                (answers calls {:type :info :not-applied? true} {:type :info :not-applied? true}))]
    (is (= 2 @calls))
    (is (= :fail (:type res)))))

(deftest a-read-that-timed-out-moves-to-the-next-node
  (let [calls (atom 0)
        res   (with-failover [:a :b] read-retryable?
                (answers calls {:type :info :error :deadline-exceeded} {:type :ok}))]
    (is (= 2 @calls))
    (is (= :ok (:type res)))))

(defn- status-error
  ([code desc] (status-error code desc nil))
  ([code desc cause]
   (cond-> (.withDescription (io.grpc.Status/fromCode code) desc)
     cause (.withCause cause)
     true  (.asRuntimeException))))

(deftest only-sure-grpc-rejections-allow-a-retry
  (is (not (:not-applied? (write-exception (status-error io.grpc.Status$Code/DEADLINE_EXCEEDED nil)))))
  (is (:not-applied? (write-exception (status-error io.grpc.Status$Code/UNAVAILABLE "Service is not ready"))))
  (is (:not-applied? (write-exception (status-error io.grpc.Status$Code/FAILED_PRECONDITION "Not leader"))))
  (is (:not-applied? (write-exception (status-error io.grpc.Status$Code/UNAVAILABLE "io exception"
                                                    (java.net.ConnectException. "Connection refused")))))
  ;; A connection that broke after the request went out: the write may have landed.
  (is (not (:not-applied? (write-exception (status-error io.grpc.Status$Code/UNAVAILABLE "io exception"
                                                         (java.io.IOException. "Connection reset")))))))

(defn- response
  [code leader-address]
  (-> (d_engine.client.ClientApi$ClientResponse/newBuilder)
      (.setError code)
      (cond-> leader-address
        (.setMetadata (-> (d_engine.error.Error$ErrorMetadata/newBuilder)
                          (.setLeaderAddress leader-address)
                          (.build))))
      (.build)))

(deftest not-leader-is-a-sure-rejection-only-with-the-leader-address
  ;; With the address: a node that is not the leader turned the write away at once.
  ;; Without it: possibly a leader stepping down with the write already in its log.
  (let [code d_engine.error.Error$ErrorCode/NOT_LEADER]
    (is (:not-applied? (write-error (response code "http://node2:9082") code)))
    (is (not (:not-applied? (write-error (response code nil) code))))))

(deftest propose-failed-is-never-a-sure-rejection
  (let [code d_engine.error.Error$ErrorCode/PROPOSE_FAILED]
    (is (not (:not-applied? (write-error (response code nil) code))))))

(deftest term-outdated-write-has-an-unknown-outcome
  ;; A leader that steps down answers its pending writes with TERM_OUTDATED, yet
  ;; those writes are already in its log and the next leader may commit them
  ;; (#423). Recording :fail would tell the checker the write never happened.
  (let [code d_engine.error.Error$ErrorCode/TERM_OUTDATED
        res  (write-error (response code nil) code)]
    (is (= :info (:type res)))
    (is (not (:not-applied? res)))))

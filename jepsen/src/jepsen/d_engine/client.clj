(ns jepsen.d_engine.client
  "Native gRPC client for d-engine.
   Replaces shell/sh CLI invocation with direct JVM gRPC calls, enabling
   precise :ok/:info/:fail Jepsen semantics and Jepsen-controlled deadlines."
  (:require [clojure.string :as str]
            [jepsen.util :as util])
  (:import
   [d_engine.client ClientApi$ClientWriteRequest
                    ClientApi$ClientReadRequest
                    ClientApi$ScanRequest
                    ClientApi$WriteCommand
                    ClientApi$WriteCommand$Insert
                    ClientApi$WriteCommand$Delete
                    ClientApi$WriteCommand$CompareAndSwap
                    ClientApi$ReadConsistencyPolicy
                    ClientApi$ClientResponse
                    RaftClientServiceGrpc]
   [d_engine.error Error$ErrorCode]
   [io.grpc ManagedChannel ManagedChannelBuilder Status$Code StatusRuntimeException]
   [io.grpc.netty.shaded.io.grpc.netty NettyChannelBuilder]
   [java.nio ByteBuffer]
   [java.util.concurrent TimeUnit]
   [com.google.protobuf ByteString]))

;; ── Encoding ────────────────────────────────────────────────────────────────

(defn ^ByteString encode-u64 [^long n]
  (let [buf (ByteBuffer/allocate 8)]
    (.putLong buf n)
    (ByteString/copyFrom (.array buf))))

(defn decode-u64 [^ByteString bs]
  (when (and bs (= 8 (.size bs)))
    (.getLong (ByteBuffer/wrap (.toByteArray bs)))))

;; ── Endpoint helpers ─────────────────────────────────────────────────────────

(defn find-endpoint
  "From a comma-separated endpoints string, return the host:port matching node.
   Falls back to the first endpoint if no match found.
   Input:  'http://node1:9081,http://node2:9082'  node='node1'
   Output: 'node1:9081'"
  [endpoints-str node]
  (let [clean #(-> % (str/replace #"^https?://" "") (str/replace #"/$" ""))
        eps   (str/split endpoints-str #",")]
    (or (some-> (->> eps (filter #(str/includes? % (str node))) first) clean)
        (clean (first eps)))))

;; ── Channel management ───────────────────────────────────────────────────────

(defn open-channel
  "Opens a plaintext gRPC channel to a single endpoint (host:port).
   The endpoint string must be 'host:port' without scheme."
  ^ManagedChannel [endpoint]
  (let [[host port] (-> endpoint
                        (clojure.string/replace #"^https?://" "")
                        (clojure.string/split #":" 2))]
    (-> (ManagedChannelBuilder/forAddress host (Integer/parseInt port))
        (.usePlaintext)
        (.build))))

(defn open-all-channels
  "Opens one channel per endpoint. Returns a vector of ManagedChannels.
   On node kill, application-level failover (with-failover) routes around the dead node."
  [endpoints-str]
  (let [clean #(-> % str/trim
                   (str/replace #"^https?://" "")
                   (str/replace #"/$" ""))
        eps   (->> (str/split endpoints-str #",") (map clean))]
    (mapv open-channel eps)))

(defn close-channel [^ManagedChannel ch]
  (-> ch (.shutdown) (.awaitTermination 5 TimeUnit/SECONDS)))

(defn close-all-channels [channels]
  (doseq [^ManagedChannel ch channels]
    (close-channel ch)))

;; ── Error classification ─────────────────────────────────────────────────────

(def ^:private retryable-codes
  #{Error$ErrorCode/CLUSTER_UNAVAILABLE
    Error$ErrorCode/NOT_LEADER
    Error$ErrorCode/LEADER_CHANGED
    Error$ErrorCode/CONNECTION_TIMEOUT
    Error$ErrorCode/RETRY_REQUIRED
    Error$ErrorCode/PROPOSE_FAILED
    Error$ErrorCode/TERM_OUTDATED})

(defn- classify-error-code [^Error$ErrorCode code]
  (cond
    (= code Error$ErrorCode/SUCCESS)     :ok
    (contains? retryable-codes code)     :info
    :else                                :fail))

;; ── Stub helpers ─────────────────────────────────────────────────────────────

(def ^:private client-id 42)
(def ^:private deadline-secs 5)

(defn- blocking-stub [^ManagedChannel ch]
  (-> (RaftClientServiceGrpc/newBlockingStub ch)
      (.withDeadlineAfter deadline-secs TimeUnit/SECONDS)))

;; ── Failover ─────────────────────────────────────────────────────────────────

(defn- with-failover
  "Tries op (fn [ch]) on each channel in shuffled order, moving to the next node
   while (retry? result) holds. Shuffling spreads load across nodes."
  [channels retry? op]
  (loop [[ch & remaining] (shuffle (vec channels))]
    (let [result (op ch)]
      (if (and (retry? result) (seq remaining))
        (recur remaining)
        result))))

(defn- read-retryable?
  "A read changes nothing, so any unclear result can be tried on another node."
  [result]
  (= :info (:type result)))

(defn- write-retryable?
  "A write goes to another node only if this one surely did not apply it.
   Otherwise, a timeout included, it may have been applied, and sending it
   again could apply it twice."
  [result]
  (boolean (:not-applied? result)))

(defn- with-write-failover
  "with-failover for writes. A write that no node applied failed for sure."
  [channels op]
  (let [result (with-failover channels write-retryable? op)]
    (if (:not-applied? result) (assoc result :type :fail) result)))

(defn- root-cause [^Throwable e]
  (if-let [c (.getCause e)] (recur c) e))

(defn- write-error
  "The result of a write the server answered with an error code. NOT_LEADER with
   the leader's address comes from a node that is not the leader and rejected the
   write at once. NOT_LEADER without it can come from a leader stepping down with
   the write already in its log, so it is not taken as a sure rejection."
  [^ClientApi$ClientResponse resp code]
  (cond-> {:type (classify-error-code code) :error (str code)}
    (and (= code Error$ErrorCode/NOT_LEADER)
         (.hasMetadata resp)
         (.hasLeaderAddress (.getMetadata resp)))
    (assoc :type :info :not-applied? true)))

(defn- write-exception
  "The result of a write that failed with a gRPC error. Only these mean the write
   was not applied: no connection was made, the node was not ready to take
   requests, or the write was still waiting to enter the log of a node that just
   stopped leading."
  [^StatusRuntimeException e]
  (let [status (.getStatus e)
        code   (.getCode status)
        desc   (.getDescription status)]
    (cond
      (= code io.grpc.Status$Code/DEADLINE_EXCEEDED)
      {:type :info :error :deadline-exceeded}

      (or (instance? java.net.ConnectException (root-cause e))
          (and (= code io.grpc.Status$Code/UNAVAILABLE) (= desc "Service is not ready"))
          (and (= code io.grpc.Status$Code/FAILED_PRECONDITION) (= desc "Not leader")))
      {:type :info :error (str status) :not-applied? true}

      :else
      {:type :info :error (str status)})))

;; ── Public API ───────────────────────────────────────────────────────────────

(defn put!
  "Write key→value. Returns :ok on success, :info if outcome unknown, :fail on definite error."
  [channels key val]
  (with-write-failover channels
    (fn [^ManagedChannel ch]
      (try
        (let [insert  (-> (ClientApi$WriteCommand$Insert/newBuilder)
                          (.setKey (encode-u64 key))
                          (.setValue (encode-u64 val))
                          (.build))
              cmd     (-> (ClientApi$WriteCommand/newBuilder)
                          (.setInsert insert)
                          (.build))
              req     (-> (ClientApi$ClientWriteRequest/newBuilder)
                          (.setClientId client-id)
                          (.setCommand cmd)
                          (.build))
              resp    (.handleClientWrite (blocking-stub ch) req)
              code    (.getError resp)]
          (if (= code Error$ErrorCode/SUCCESS)
            {:type :ok}
            (write-error resp code)))
        (catch StatusRuntimeException e
          (write-exception e))
        (catch Exception e
          {:type :info :error (str e)})))))

(def read-policies
  "Read consistency policies a workload can ask for."
  {:linearizable ClientApi$ReadConsistencyPolicy/READ_CONSISTENCY_POLICY_LINEARIZABLE_READ
   :lease        ClientApi$ReadConsistencyPolicy/READ_CONSISTENCY_POLICY_LEASE_READ})

(defn- read-bytes-with-policy
  "Read of a raw ByteString key under a read consistency policy (a
   ReadConsistencyPolicy value). Returns {:type :ok :value bs}, with a nil value
   on KEY_NOT_EXIST, :info if outcome unknown, :fail on definite error."
  [channels ^ByteString key-bs ^ClientApi$ReadConsistencyPolicy policy]
  (with-failover channels read-retryable?
    (fn [^ManagedChannel ch]
      (try
        (let [req  (-> (ClientApi$ClientReadRequest/newBuilder)
                       (.setClientId client-id)
                       (.addKeys key-bs)
                       (.setConsistencyPolicy policy)
                       (.build))
              resp (.handleClientRead (blocking-stub ch) req)
              code (.getError resp)]
          (cond
            (= code Error$ErrorCode/SUCCESS)
            (let [results (-> resp .getReadData .getResultsList)]
              {:type :ok :value (when (seq results)
                                  (.getValue (first results)))})

            (= code Error$ErrorCode/KEY_NOT_EXIST)
            {:type :ok :value nil}

            :else
            {:type (classify-error-code code) :error (str code)}))
        (catch StatusRuntimeException e
          (if (= (.getCode (.getStatus e)) io.grpc.Status$Code/DEADLINE_EXCEEDED)
            {:type :info :error :deadline-exceeded}
            {:type :info :error (str (.getStatus e))}))
        (catch Exception e
          {:type :info :error (str e)})))))

(defn- read-with-policy
  "Read of a u64 key under a read consistency policy. Returns {:type :ok :value v},
   with a nil value on KEY_NOT_EXIST, :info if outcome unknown, :fail on definite error."
  [channels key policy]
  (let [res (read-bytes-with-policy channels (encode-u64 key) policy)]
    (cond-> res
      (and (= :ok (:type res)) (:value res)) (update :value decode-u64))))

(defn get-bytes
  "Linearizable read of a raw ByteString key. Returns {:type :ok :value bs}, with a
   nil value when the key does not exist, :info if the outcome is unknown, :fail on
   a definite error."
  [channels key-bs]
  (read-bytes-with-policy channels key-bs (:linearizable read-policies)))

(defn lget
  "Read of key. The policy is :linearizable (the default) or :lease. A lease read
   is answered by the leader from its own state while its lease is valid, without
   asking the followers. Returns {:type :ok :value v}, :info if the outcome is
   unknown, :fail on a definite error."
  ([channels key] (lget channels key :linearizable))
  ([channels key policy]
   (read-with-policy channels key
                     (or (get read-policies policy)
                         (throw (ex-info "unknown read policy"
                                         {:policy policy :known (keys read-policies)}))))))

(defn cas-bytes!
  "Atomic compare-and-swap on raw ByteStrings. A nil expected-bs means the key must
   not exist yet. Returns {:type :ok :swapped true/false}, :info if outcome unknown,
   :fail on definite error."
  [channels ^ByteString key-bs expected-bs ^ByteString new-bs]
  (with-write-failover channels
    (fn [^ManagedChannel ch]
      (try
        (let [cas  (-> (ClientApi$WriteCommand$CompareAndSwap/newBuilder)
                       (.setKey key-bs)
                       (cond-> expected-bs (.setExpectedValue ^ByteString expected-bs))
                       (.setNewValue new-bs)
                       (.build))
              cmd  (-> (ClientApi$WriteCommand/newBuilder)
                       (.setCompareAndSwap cas)
                       (.build))
              req  (-> (ClientApi$ClientWriteRequest/newBuilder)
                       (.setClientId client-id)
                       (.setCommand cmd)
                       (.build))
              resp (.handleClientWrite (blocking-stub ch) req)
              code (.getError resp)]
          (cond
            (= code Error$ErrorCode/SUCCESS)
            {:type :ok :swapped (-> resp .getWriteResult .getSucceeded)}

            ;; CAS failure (expected mismatch) is a definite :ok false
            (= code Error$ErrorCode/STALE_OPERATION)
            {:type :ok :swapped false}

            :else
            (write-error resp code)))
        (catch StatusRuntimeException e
          (write-exception e))
        (catch Exception e
          {:type :info :error (str e)})))))

(defn cas!
  "Atomic compare-and-swap on u64 keys and values. Returns {:type :ok :swapped
   true/false}, :info if outcome unknown, :fail on definite error."
  [channels key expected new-val]
  (cas-bytes! channels (encode-u64 key) (encode-u64 expected) (encode-u64 new-val)))

(defn put-initial!
  "Writes a key's starting value during client setup, retrying until a node
   confirms it, for up to 30 s. Retrying is safe only here: the value is fixed and
   nothing else writes yet, so a write that lands twice changes nothing. Right
   after an election a follower may not know the leader and answers NOT_LEADER
   without its address, which a workload write must treat as an unknown outcome."
  [channels key val]
  (util/await-fn
    (fn []
      (let [res (put! channels key val)]
        (when-not (= :ok (:type res))
          (throw (ex-info "initial value not confirmed yet" res)))
        res))
    {:log-message (str "Writing the initial value of key " key " ...")
     :timeout     30000}))

(defn put-bytes!
  "Write a raw ByteString key → ByteString value.
   Returns :ok on success, :info if outcome unknown, :fail on definite error."
  [channels ^com.google.protobuf.ByteString key-bs ^com.google.protobuf.ByteString val-bs]
  (with-write-failover channels
    (fn [^ManagedChannel ch]
      (try
        (let [insert (-> (ClientApi$WriteCommand$Insert/newBuilder)
                         (.setKey key-bs)
                         (.setValue val-bs)
                         (.build))
              cmd    (-> (ClientApi$WriteCommand/newBuilder)
                         (.setInsert insert)
                         (.build))
              req    (-> (ClientApi$ClientWriteRequest/newBuilder)
                         (.setClientId client-id)
                         (.setCommand cmd)
                         (.build))
              resp   (.handleClientWrite (blocking-stub ch) req)
              code   (.getError resp)]
          (if (= code Error$ErrorCode/SUCCESS)
            {:type :ok}
            (write-error resp code)))
        (catch StatusRuntimeException e
          (write-exception e))
        (catch Exception e
          {:type :info :error (str e)})))))

(defn delete-bytes!
  "Delete a raw ByteString key.
   Returns :ok on success, :info if outcome unknown, :fail on definite error."
  [channels ^com.google.protobuf.ByteString key-bs]
  (with-write-failover channels
    (fn [^ManagedChannel ch]
      (try
        (let [del  (-> (ClientApi$WriteCommand$Delete/newBuilder)
                       (.setKey key-bs)
                       (.build))
              cmd  (-> (ClientApi$WriteCommand/newBuilder)
                       (.setDelete del)
                       (.build))
              req  (-> (ClientApi$ClientWriteRequest/newBuilder)
                       (.setClientId client-id)
                       (.setCommand cmd)
                       (.build))
              resp (.handleClientWrite (blocking-stub ch) req)
              code (.getError resp)]
          (if (= code Error$ErrorCode/SUCCESS)
            {:type :ok}
            (write-error resp code)))
        (catch StatusRuntimeException e
          (write-exception e))
        (catch Exception e
          {:type :info :error (str e)})))))

(defn scan-prefix
  "Prefix scan. Returns {:type :ok :entries [{:key k :value v} ...] :revision r}
   or :info/:fail on error. Entry keys/values are ByteStrings. The server answers
   with a ClientResponse: the error code first, the entries and revision inside
   scan_data only when it succeeded."
  [channels ^com.google.protobuf.ByteString prefix-bs]
  (with-failover channels read-retryable?
    (fn [^ManagedChannel ch]
      (try
        (let [req  (-> (ClientApi$ScanRequest/newBuilder)
                       (.setClientId client-id)
                       (.setPrefix prefix-bs)
                       (.build))
              ^ClientApi$ClientResponse resp (.handleClientScan (blocking-stub ch) req)
              code (.getError resp)]
          (cond
            (not= code Error$ErrorCode/SUCCESS)
            {:type (classify-error-code code) :error (str code)}

            ;; A success must carry scan_data; without it the reply is not understood.
            (not (.hasScanData resp))
            {:type :info :error :no-scan-data}

            :else
            (let [data (.getScanData resp)]
              {:type     :ok
               :entries  (mapv (fn [e] {:key (.getKey e) :value (.getValue e)})
                               (.getEntriesList data))
               :revision (.getRevision data)})))
        (catch StatusRuntimeException e
          (if (= (.getCode (.getStatus e)) io.grpc.Status$Code/DEADLINE_EXCEEDED)
            {:type :info :error :deadline-exceeded}
            {:type :info :error (str (.getStatus e))}))
        (catch Exception e
          {:type :info :error (str e)})))))

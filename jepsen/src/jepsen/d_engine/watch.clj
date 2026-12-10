(ns jepsen.d_engine.watch
  "Watch workload: verifies key-change notifications are delivered in order.
   One writer writes monotonically increasing values to a single key; watcher
   threads subscribe via the Watch streaming RPC. The checker confirms, within
   each stream window:
   - events arrive in strictly increasing revision order (Raft commit order);
   - no acknowledged write is skipped: the writer waits for each write before
     sending the next, so acknowledged writes commit in value order, and one
     whose value lies between two events of a window must appear between them.
   A stream the server ends with a CANCELED event is allowed (the client then
   knows to scan and watch again); the checker counts those windows."
  (:require [clojure.tools.logging :refer [warn]]
            [jepsen [checker   :as checker]
                    [client    :as client]
                    [generator :as gen]]
            [jepsen.d_engine.client :as grpc])
  (:import [d_engine.client ClientApi$WatchRequest
                             ClientApi$WatchEventType
                             RaftClientServiceGrpc]
           [io.grpc Status$Code StatusRuntimeException]
           [java.util.concurrent TimeUnit]))

(def watch-key 0)
(def next-write (atom 0))

(def ^:private watch-window-ms 2000)

(defn- collect-events
  "Opens a Watch stream on ch for watch-key and drains it until the
  watch-window-ms deadline fires. Returns {:events [{:revision r :value v}] :end e}:
  the PUT events in arrival order, and how the stream ended: :deadline (the
  window closed), :cancelled (the server sent a CANCELED event), :closed (the
  server ended the stream) or :error."
  [ch]
  (try
    (let [req  (-> (ClientApi$WatchRequest/newBuilder)
                   (.setClientId 99)
                   (.setKey (grpc/encode-u64 watch-key))
                   (.build))
          stub (-> (RaftClientServiceGrpc/newBlockingStub ch)
                   (.withDeadlineAfter watch-window-ms TimeUnit/MILLISECONDS))
          iter (.watch stub req)]
      (loop [events []]
        (let [[end events']
              (try
                (if (.hasNext iter)
                  (let [resp (.next iter)
                        t    (.getEventType resp)]
                    (cond
                      (= t ClientApi$WatchEventType/WATCH_EVENT_TYPE_PUT)
                      [nil (conj events {:revision (.getRevision resp)
                                         :value    (grpc/decode-u64 (.getValue resp))})]
                      (= t ClientApi$WatchEventType/WATCH_EVENT_TYPE_CANCELED)
                      [:cancelled events]
                      :else [nil events]))
                  [:closed events])
                (catch StatusRuntimeException e
                  (if (= (.getCode (.getStatus e)) Status$Code/DEADLINE_EXCEEDED)
                    [:deadline events]
                    (do (warn "watch stream error" (str (.getStatus e)))
                        [:error events]))))]
          (if end
            {:events events' :end end}
            (recur events')))))
    (catch Exception e
      (warn "collect-events error" (str e))
      {:events [] :end :error})))

(defrecord WatchClient [endpoints channels]
  client/Client

  (open! [this test node]
    (assoc this :channels (grpc/open-all-channels endpoints)))

  (setup! [this test])

  (invoke! [this test op]
    (case (:f op)
      :write
      (let [res (grpc/put! channels watch-key (:value op))]
        (case (:type res)
          :ok   (assoc op :type :ok)
          :info (assoc op :type :info :error (:error res))
          :fail (assoc op :type :fail :error (:error res))))

      :watch
      (let [ch (rand-nth channels)]
        (assoc op :type :ok :value (collect-events ch)))))

  (teardown! [this test])

  (close! [this test]
    (when channels (grpc/close-all-channels channels))))

(defn write-op [_ _]
  {:type :invoke :f :write :value (swap! next-write inc)})

(defn watch-op [_ _]
  {:type :invoke :f :watch :value nil})

(defn- window-gaps
  "Acknowledged writes a window skipped. acked is a sorted set of acknowledged
  values. Between two consecutive acknowledged events x and y of the window,
  every acknowledged value strictly between them committed between them too,
  so the window must show it. Writes with an unknown outcome are not required:
  they may never have committed."
  [acked events]
  (let [seen (set (map :value events))
        xs   (filter acked (map :value events))]
    (for [[x y] (partition 2 1 xs)
          :when (< x y)
          v     (subseq acked > x < y)
          :when (not (seen v))]
      {:after x :before y :missing v})))

(defn checker []
  ; Cross-window ordering is not checked: windows overlap and may start anywhere.
  (reify checker/Checker
    (check [_ test history opts]
      (let [written-count (->> history
                               (filter #(and (= :write (:f %)) (#{:ok :info} (:type %))))
                               count)
            acked         (->> history
                               (filter #(and (= :write (:f %)) (= :ok (:type %))))
                               (map :value)
                               (into (sorted-set)))
            windows       (->> history
                               (filter #(and (= :watch (:f %)) (= :ok (:type %))))
                               (map (juxt :process :value)))
            bad-order     (for [[proc w] windows
                                [a b]    (partition 2 1 (map :revision (:events w)))
                                :when    (>= a b)]
                            {:process proc :prev-revision a :next-revision b})
            gaps          (for [[proc w] windows
                                g        (window-gaps acked (:events w))]
                            (assoc g :process proc))
            ends          (frequencies (map (comp :end second) windows))]
        (cond-> {:valid?        (and (empty? bad-order) (empty? gaps))
                 :written-count written-count
                 :window-ends   ends}
          (seq bad-order) (assoc :ordering-errors (vec (take 10 bad-order)))
          (seq gaps)      (assoc :gaps (vec (take 10 gaps))))))))

(defn workload [opts]
  (reset! next-write (quot (System/currentTimeMillis) 1000))
  {:client          (WatchClient. (:endpoints opts) nil)
   :checker         (checker)
   :generator       (gen/reserve 1 write-op watch-op)
   :final-generator (gen/once watch-op)})

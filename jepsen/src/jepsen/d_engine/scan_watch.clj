(ns jepsen.d_engine.scan-watch
  "Scan-then-watch reconnection workload.

   Verifies, for every reader session, under fault injection:
   1. No gap — a change the session must have seen as a watch event is there.
      Every PUT writes a value of its own, so each PUT can be told apart. A change
      X sent after the session's scan finished committed after the scan's revision,
      so it can only reach the reader as a watch event. If X was acknowledged
      before a PUT Y was sent, X committed before Y; a session that shows Y's event
      must show X's before it: X's value for a PUT, a DELETE event on the key
      between the PUT before X and Y for a DELETE.
   2. No phantom — every PUT value a reader sees was written by a PUT to that key.
   3. Revision monotonicity — within one watch session, event revisions strictly increase;
                              the first watch-event revision >= scan revision.

   Reconnect pattern under test (zero-race-window):
     loop {
       Step 1: register Watch FIRST  → server buffers events from this moment
       Step 2: scan_prefix           → snapshot@revision R
       Step 3: drain Watch buffer    → discard events where revision <= R (already in snapshot)
       Step 4: process new events    → revision > R
       // On CANCELED or stream error → repeat from Step 1
     }

   Writers: PUT /services/payment/node{1..N} with value \"10.0.0.N:8080#S\", S unique per PUT.
            DELETE operations are also injected to exercise tombstone handling.
   Readers: run the scan-then-watch loop, recording every (key, value, revision) they see."
  (:require [clojure.string       :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker   :as checker]
                    [client    :as client]
                    [generator :as gen]
                    [util      :as util]]
            [jepsen.d_engine.client :as grpc])
  (:import [d_engine.client ClientApi$WatchRequest
                             ClientApi$WatchEventType
                             RaftClientServiceGrpc]
           [io.grpc Status$Code StatusRuntimeException]
           [java.util.concurrent TimeUnit]
           [com.google.protobuf ByteString]))



;; ── Constants ────────────────────────────────────────────────────────────────

(def ^:private prefix-str "/services/payment/")
(def ^:private prefix-bs  (ByteString/copyFromUtf8 prefix-str))
;; Few keys, so that one key changes several times within a reader's watch
;; window: the gap check can only compare changes to the same key.
(def ^:private node-count 3)

;; watch stream deadline before we consider it idle and re-connect
(def ^:private watch-poll-ms 3000)

;; ── Encoding helpers ─────────────────────────────────────────────────────────

(defn- node-key
  "Returns ByteString for /services/payment/node{n}"
  ^ByteString [n]
  (ByteString/copyFromUtf8 (str prefix-str "node" n)))

(defn- node-val
  "Value written by one PUT to node n: its address and the PUT's own sequence
  number, so a reader's observation names the exact PUT it came from."
  [n sq]
  (str "10.0.0." n ":8080#" sq))

(def ^:private next-put (atom 0))

(defn- bs->str [^ByteString bs] (when bs (.toStringUtf8 bs)))

;; Key under the watched prefix that only the registration barrier writes; every
;; check leaves it out.
(def ^:private barrier-key (str prefix-str "barrier"))

(defn- barrier? [obs] (= barrier-key (:key obs)))

(defn- await-registered!
  "Getting the stream object does not mean the server has registered the watch: a
  change committed before it does would be missing from the stream although the
  scan that follows did not see it either. So write a value of this session's own
  under the prefix and wait until the stream delivers it; only then is the watch
  registered. True once it arrives, false if the stream ends first."
  [iter channels]
  (let [v   (str "barrier-" (System/nanoTime) "-" (rand-int 1000000))
        res (grpc/put-bytes! channels (ByteString/copyFromUtf8 barrier-key)
                             (ByteString/copyFromUtf8 v))]
    (and (= :ok (:type res))
         (try
           (loop []
             (if (.hasNext iter)
               (let [resp (.next iter)]
                 (if (and (= barrier-key (bs->str (.getKey resp)))
                          (= v (bs->str (.getValue resp))))
                   true
                   (recur)))
               false))
           (catch Exception _ false)))))

;; ── Watch helpers ─────────────────────────────────────────────────────────────

(defn- open-watch-stream
  "Opens a server-streaming Watch on ch for the given prefix.
   Returns the blocking Iterator, or nil on failure."
  [ch]
  (try
    (let [req  (-> (ClientApi$WatchRequest/newBuilder)
                   (.setClientId 77)
                   (.setKey prefix-bs)
                   (.setPrefix true)
                   (.build))
          stub (-> (RaftClientServiceGrpc/newBlockingStub ch)
                   (.withDeadlineAfter watch-poll-ms TimeUnit/MILLISECONDS))]
      (.watch stub req))
    (catch Exception e
      (warn "open-watch-stream error" (str e))
      nil)))

(defn- drain-watch-until-deadline
  "Drains events from iter until deadline or stream error.
   Returns a vector of {:key k :value v :revision r :type t} maps.
   Stops and returns on DEADLINE_EXCEEDED (expected — we use it as poll window)."
  [iter scan-revision]
  (loop [events []]
    (let [[continue? events']
          (try
            (if (.hasNext iter)
              (let [resp       (.next iter)
                    event-rev  (.getRevision resp)
                    event-type (.getEventType resp)]
                (cond
                  ;; CANCELED: server dropped events — signal caller to reconnect
                  (= event-type ClientApi$WatchEventType/WATCH_EVENT_TYPE_CANCELED)
                  (do (info "watch CANCELED — triggering reconnect")
                      [false events])

                  ;; skip events already covered by the scan snapshot
                  (<= event-rev scan-revision)
                  [true events]

                  ;; PUT
                  (= event-type ClientApi$WatchEventType/WATCH_EVENT_TYPE_PUT)
                  [true (conj events {:key      (bs->str (.getKey resp))
                                      :value    (bs->str (.getValue resp))
                                      :revision event-rev
                                      :type     :put})]

                  ;; DELETE
                  (= event-type ClientApi$WatchEventType/WATCH_EVENT_TYPE_DELETE)
                  [true (conj events {:key      (bs->str (.getKey resp))
                                      :revision event-rev
                                      :type     :delete})]

                  :else [true events]))
              [false events])
            (catch StatusRuntimeException e
              ;; DEADLINE_EXCEEDED is expected — poll window expired
              (when-not (= (.getCode (.getStatus e)) Status$Code/DEADLINE_EXCEEDED)
                (warn "watch stream error" (str (.getStatus e))))
              [false events])
            (catch Exception e
              (warn "watch drain error" (str e))
              [false events]))]
      (if continue?
        (recur events')
        events'))))

;; ── Client ────────────────────────────────────────────────────────────────────

(defrecord ScanWatchClient [endpoints channels]
  client/Client

  (open! [this test node]
    (assoc this :channels (grpc/open-all-channels endpoints)))

  (setup! [this test])

  (invoke! [this test op]
    (case (:f op)
      :put
      (let [{:keys [node seq]} (:value op)
            res (grpc/put-bytes! channels (node-key node)
                                 (ByteString/copyFromUtf8 (node-val node seq)))]
        (assoc op :type (:type res) :error (:error res)))

      :delete
      (let [{:keys [node]} (:value op)
            res (grpc/delete-bytes! channels (node-key node))]
        (assoc op :type (:type res) :error (:error res)))

      :scan-watch
      ;; Run one full scan-then-watch reconnect cycle.
      ;; Returns all observations (scan entries + watch events) with their revisions.
      (let [ch (rand-nth channels)]
        (if-let [iter (open-watch-stream ch)]
          ;; Step 1 succeeded — Watch stream open; wait until the server has
          ;; registered it, then scan
          (let [registered? (await-registered! iter channels)
                scan-res    (when registered? (grpc/scan-prefix channels prefix-bs))]
            (if (= :ok (:type scan-res))
              (let [scan-done (util/relative-time-nanos)
                    scan-rev  (:revision scan-res)
                    ;; Encode scan snapshot entries as observations
                    scan-obs  (->> (:entries scan-res)
                                   (map (fn [{:keys [key value]}]
                                          {:key      (bs->str key)
                                           :value    (bs->str value)
                                           :revision scan-rev
                                           :type     :put
                                           :source   :scan}))
                                   (remove barrier?)
                                   vec)
                    ;; Step 3+4: drain watch events with revision > scan-rev
                    watch-obs (->> (drain-watch-until-deadline iter scan-rev)
                                   (remove barrier?)
                                   (mapv #(assoc % :source :watch)))]
                (assoc op
                       :type  :ok
                       :value {:scan-revision scan-rev
                               :scan-done     scan-done
                               :observations  (into scan-obs watch-obs)}))
              (assoc op :type :info
                        :error (if registered?
                                 (str "scan failed: " (:error scan-res))
                                 "watch registration not confirmed"))))
          ;; Watch stream failed to open
          (assoc op :type :info :error "watch stream open failed")))))

  (teardown! [this test])

  (close! [this test]
    (when channels (grpc/close-all-channels channels))))

;; ── Generators ───────────────────────────────────────────────────────────────

(defn put-op [_ _]
  (let [n (inc (rand-int node-count))]
    {:type :invoke :f :put :value {:node n :seq (swap! next-put inc)}}))

(defn delete-op [_ _]
  (let [n (inc (rand-int node-count))]
    {:type :invoke :f :delete :value {:node n}}))

(defn scan-watch-op [_ _]
  {:type :invoke :f :scan-watch :value nil})

;; ── Checker ───────────────────────────────────────────────────────────────────

(defn- node-key-str [n] (str prefix-str "node" n))

(defn- changes
  "Completed PUTs and DELETEs, each with its key, its value (PUTs only), its
  outcome and the times it was sent and completed."
  [history]
  (->> history
       (reduce (fn [{:keys [open done] :as acc} op]
                 (cond
                   (not (#{:put :delete} (:f op))) acc
                   (= :invoke (:type op)) (assoc-in acc [:open (:process op)] op)
                   :else
                   (let [inv (get open (:process op))
                         n   (-> inv :value :node)]
                     {:open (dissoc open (:process op))
                      :done (conj done {:f      (:f op)
                                        :key    (node-key-str n)
                                        :value  (when (= :put (:f op))
                                                  (node-val n (-> inv :value :seq)))
                                        :type   (:type op)
                                        :sent   (:time inv)
                                        :acked  (:time op)})})))
               {:open {} :done []})
       :done))

(defn session-requirements
  "Every change the session must have seen before a PUT it did see, each with
  :missing? true when it did not."
  [acked session]
  (let [{:keys [scan-done observations]} session
        events (vec (filter #(= :watch (:source %)) observations))
        pos-of (into {} (keep-indexed (fn [i e] (when (= :put (:type e)) [(:value e) i])) events))
        scanned (set (keep #(when (= :scan (:source %)) (:key %)) observations))]
    (for [[i e] (map-indexed vector events)
          :when (= :put (:type e))
          :let  [y (get acked (:value e))]
          :when y
          x     (vals acked)
          :when (and (= (:key x) (:key e))
                     (> (:sent x) scan-done)
                     (< (:acked x) (:sent y)))
          :let  [missing?
                 (if (= :put (:f x))
                   (not (some-> (pos-of (:value x)) (< i)))
                   ;; A DELETE needs a DELETE event on the key after the PUT the
                   ;; session saw last before it, and before Y. When the session saw
                   ;; no such PUT but its scan held the key, the scan is that state.
                   (let [before-x (->> (vals acked)
                                       (filter #(and (= :put (:f %)) (= (:key %) (:key x))
                                                     (< (:acked %) (:sent x))
                                                     (some-> (pos-of (:value %)) (< i))))
                                       (map #(pos-of (:value %)))
                                       (reduce max -1))
                         start    (cond (<= 0 before-x)          before-x
                                        (contains? scanned (:key x)) -1)]
                     (and start
                          (not-any? #(and (= :delete (:type (events %))) (= (:key e) (:key (events %))))
                                    (range (inc start) i)))))]]
      {:key (:key e) :seen (:value e) :missing (or (:value x) :delete) :missing? missing?})))

(defn session-gaps
  "Changes the session must have seen before a PUT it did see, and did not."
  [acked session]
  (->> (session-requirements acked session)
       (filter :missing?)
       (map #(dissoc % :missing?))))

(defn- with-times
  "Scan-watch sessions that completed :ok, each with :sent and :done, the times its
  operation was invoked and completed."
  [history]
  (:done
   (reduce (fn [{:keys [open] :as acc} op]
             (cond
               (not= :scan-watch (:f op)) acc
               (= :invoke (:type op)) (assoc-in acc [:open (:process op)] (:time op))
               (= :ok (:type op))
               (-> acc
                   (update :done conj (assoc (:value op) :process (:process op)
                                             :sent (get open (:process op)) :done (:time op)))
                   (update :open dissoc (:process op)))
               :else (update acc :open dissoc (:process op))))
           {:open {} :done []}
           history)))

(defn phantom-deletes
  "DELETE events no DELETE could have caused. A DELETE acknowledged before the
  session was sent committed before its scan, so it can not appear as one of its
  events; neither can one sent after the session ended. A session that shows more
  DELETE events on a key than DELETEs remain for it saw a change that did not
  happen."
  [all session]
  (for [[k evs] (->> (:observations session)
                     (filter #(and (= :watch (:source %)) (= :delete (:type %))))
                     (group-by :key))
        :let [possible (count (filter #(and (= :delete (:f %)) (= k (:key %))
                                            (< (:sent %) (:done session))
                                            (or (not= :ok (:type %))
                                                (> (:acked %) (:sent session))))
                                      all))]
        :when (> (count evs) possible)]
    {:key k :delete-events (count evs) :deletes-possible possible :process (:process session)}))

(defn checker []
  (reify checker/Checker
    (check [_ test history opts]
      (let [all     (changes history)
            ;; Acknowledged changes, keyed by a PUT's value or by a DELETE's identity.
            acked   (->> all (filter #(= :ok (:type %)))
                         (map-indexed (fn [i c] [(or (:value c) [:delete i]) c]))
                         (into {}))
            written (->> all (filter #(and (= :put (:f %)) (#{:ok :info} (:type %))))
                         (map (juxt :key :value)) set)
            sessions (with-times history)
            observed (->> sessions (mapcat :observations) (filter #(= :put (:type %))))

            gaps     (->> sessions (mapcat #(map (fn [g] (assoc g :process (:process %)))
                                                 (session-gaps acked %)))
                          (take 10) vec)
            phantoms (->> observed
                          (remove #(contains? written [(:key %) (:value %)]))
                          (concat (mapcat #(phantom-deletes all %) sessions))
                          (take 10) vec)
            monotonicity-errors
            (->> sessions
                 (mapcat (fn [s]
                           (->> (:observations s) (filter #(= :watch (:source %))) (map :revision)
                                (partition 2 1)
                                (filter (fn [[a b]] (>= a b)))
                                (map (fn [[a b]] {:prev a :next b :process (:process s)})))))
                 (take 10) vec)
            handoff-errors
            (->> sessions
                 (keep (fn [s]
                         (let [first-watch-rev (->> (:observations s) (filter #(= :watch (:source %)))
                                                    (map :revision) first)]
                           (when (and first-watch-rev (< first-watch-rev (:scan-revision s)))
                             {:scan-revision (:scan-revision s)
                              :first-watch-revision first-watch-rev
                              :process (:process s)}))))
                 (take 10) vec)
            ;; How many "X before Y" requirements were checked. Zero means the gap
            ;; check compared nothing (no watch delivered anything usable), so the
            ;; run can not claim that nothing was missed.
            required (->> sessions (mapcat #(session-requirements acked %)) count)
            clean?   (and (empty? gaps) (empty? phantoms)
                          (empty? monotonicity-errors) (empty? handoff-errors))
            valid?   (cond (not clean?) false (zero? required) :unknown :else true)]
        (cond-> {:valid?             valid?
                 :required-checked   required
                 :acked-changes      (count acked)
                 :sessions           (count sessions)
                 :total-observations (count observed)}
          (seq gaps)                (assoc :gaps gaps)
          (seq phantoms)            (assoc :phantoms phantoms)
          (seq monotonicity-errors) (assoc :monotonicity-errors monotonicity-errors)
          (seq handoff-errors)      (assoc :handoff-errors handoff-errors)
          (= :unknown valid?)       (assoc :error "no watch event could be checked for gaps"))))))

;; ── Workload ─────────────────────────────────────────────────────────────────

(defn workload [opts]
  (reset! next-put 0)
  {:client          (ScanWatchClient. (:endpoints opts) nil)
   :checker         (checker)
   :generator       (gen/mix [put-op delete-op scan-watch-op])
   :final-generator (gen/once scan-watch-op)})

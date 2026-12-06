(ns jepsen.d_engine.append
  "Append workload: clients append unique integers to lists and read them back;
   Elle checks that the histories are strict serializable.

   A list is stored as the value of one d-engine key: each element is 8 bytes,
   concatenated, so a list can grow without a fixed limit. An append reads the
   list and writes it back longer with compare-and-swap, retrying when another
   client got there first. Keys rotate (see `gen-opts`), so a run can keep
   writing for as long as it lasts."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]]
            [jepsen.tests.cycle.append :as append]
            [jepsen.d_engine.client :as grpc])
  (:import (com.google.protobuf ByteString)
           (java.nio ByteBuffer)))

(def gen-opts
  "Elle's list-append generator. Ten keys are live at a time, so concurrent
   clients often meet on one key and race their compare-and-swaps. A key takes at
   most 64 appends, then a fresh key replaces it: lists stay small (512 bytes) and
   the run never runs out of keys to write. d-engine has no multi-key transaction,
   so each operation touches one key."
  {:key-count          10
   :max-writes-per-key 64
   :min-txn-length     1
   :max-txn-length     1})

(def max-cas-attempts
  "Appends that lose this many compare-and-swap races in a row give up. Every lost
   race is a definite no-op, so giving up is a definite :fail."
  50)

(defn key-bytes ^ByteString [k]
  (grpc/encode-u64 k))

(defn encode-list ^ByteString [xs]
  (let [buf (ByteBuffer/allocate (* 8 (count xs)))]
    (doseq [x xs] (.putLong buf (long x)))
    (ByteString/copyFrom (.array buf))))

(defn decode-list [^ByteString bs]
  (if (nil? bs)
    []
    (let [buf (ByteBuffer/wrap (.toByteArray bs))]
      (vec (repeatedly (quot (.remaining buf) 8) #(.getLong buf))))))

(defn- read-list
  "Reads key k. Returns {:type :ok :bytes bs :list xs}, where a missing key has a
   nil bs and an empty list, or the client's :info / :fail result."
  [channels k]
  (let [res (grpc/get-bytes channels (key-bytes k))]
    (if (= :ok (:type res))
      {:type :ok :bytes (:value res) :list (decode-list (:value res))}
      res)))

(defn- append!
  "Appends v to the list at key k with compare-and-swap, retrying lost races."
  [channels k v]
  (loop [attempt 1]
    (let [cur (read-list channels k)]
      (if (not= :ok (:type cur))
        cur
        (let [res (grpc/cas-bytes! channels (key-bytes k) (:bytes cur)
                                   (encode-list (conj (:list cur) v)))]
          (cond
            (not= :ok (:type res)) res
            (:swapped res)         {:type :ok}
            (< attempt max-cas-attempts) (recur (inc attempt))
            :else                  {:type :fail :error :too-many-cas-races}))))))

(defrecord AppendClient [endpoints channels touched]
  client/Client

  (open! [this test node]
    (assoc this :channels (grpc/open-all-channels endpoints)))

  (setup! [this test])

  (invoke! [this test op]
    (let [[f k v] (first (:value op))]
      (swap! touched conj k)
      (case f
        :r      (let [res (read-list channels k)]
                  (if (= :ok (:type res))
                    (assoc op :type :ok :value [[:r k (:list res)]])
                    (assoc op :type (:type res) :error (:error res))))
        :append (let [res (append! channels k v)]
                  (assoc op :type (:type res) :error (:error res))))))

  (teardown! [this test])

  (close! [this test]
    (when channels (grpc/close-all-channels channels))))

(def final-read-limit
  "Seconds the whole final phase may take: 10 election timeouts, the same limit as
  the liveness probe. One limit for all keys, not one per key: a run touches over
  a hundred keys, and a cluster that never serves again must not keep the run
  going for an hour."
  20)

(defn final-read
  "Reads key k after the cluster has healed, retrying every 200 ms until a read
  succeeds. The op carries :final? so final-reads-checker can find it."
  [k]
  (->> {:type :invoke :f :txn :value [[:r k nil]] :final? true}
       gen/repeat
       (gen/delay 0.2)
       gen/until-ok))

(defn final-reads-checker
  "Fails the run unless every key the run touched was read back after the cluster
  healed. A write lost to a fault only shows up when something reads that key
  again: if the cluster never serves another read, the history holds no evidence
  of the loss and Elle has nothing to flag."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [touched   (->> history
                           (filter #(= :invoke (:type %)))
                           (remove :final?)
                           (map #(second (first (:value %))))
                           set)
            read-back (->> history
                           (filter #(and (= :ok (:type %)) (:final? %)))
                           (map #(second (first (:value %))))
                           set)
            missing   (sort (remove read-back touched))]
        {:valid?        (empty? missing)
         :keys-touched  (count touched)
         :keys-not-read (vec missing)}))))

(defn rpo-checker
  "RPO=0: every append a client was told succeeded is in the final read of its
  key. Checked on its own rather than left to Elle: a lost write must fail the run
  even when no other read contradicts it. Appends with an unknown outcome may or
  may not be there. A key with no final read is reported by final-reads-checker."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [acked (->> history
                       (filter #(and (= :ok (:type %)) (not (:final? %))))
                       (keep (fn [op]
                               (let [[f k v] (first (:value op))]
                                 (when (= :append f) [k v])))))
            final (->> history
                       (filter #(and (= :ok (:type %)) (:final? %)))
                       (reduce (fn [m op]
                                 (let [[_ k xs] (first (:value op))]
                                   (assoc m k (set xs))))
                               {}))
            lost  (filter (fn [[k v]]
                            (when-let [xs (get final k)]
                              (not (contains? xs v))))
                          acked)]
        {:valid?       (empty? lost)
         :acknowledged (count acked)
         :lost-count   (count lost)
         :lost         (vec (take 20 lost))}))))

(defn workload [opts]
  (let [touched (atom (sorted-set))]
    {:client          (AppendClient. (:endpoints opts) nil touched)
     :checker         (checker/compose
                        {:rpo         (rpo-checker)
                         :elle        (append/checker {:consistency-models [:strict-serializable]
                                                       :anomalies          [:G-single]})
                         :final-reads (final-reads-checker)})
     :generator       (append/gen gen-opts)
     ;; Built when the final phase starts, from the keys the run actually touched.
     :final-generator (delay (gen/time-limit final-read-limit (map final-read @touched)))}))

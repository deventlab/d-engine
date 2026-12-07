(ns jepsen.d_engine.liveness
  "Liveness after the faults (C-6): once every fault has been healed, the cluster
  must take a write and read it back within 10 election timeouts. The probe runs as
  a nemesis operation, so it is the same for every workload, and it uses its own
  key, which no workload reads or watches."
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [control :as c]
                    [nemesis :as nemesis]]
            [jepsen.d_engine [client :as grpc]
                             [db :as db]])
  (:import (com.google.protobuf ByteString)))

(def limit-ms
  "10 election timeouts at the configured maximum of 2000 ms (config/*.toml)."
  20000)

(def probe-key (ByteString/copyFromUtf8 "/jepsen/liveness-probe"))

(def probe-op
  "Checks that the cluster serves again. Runs right after the faults are healed."
  {:type :info, :f :probe-recovery, :value nil})

(def kill-all-op
  "For the negative control only: stops every node before the probe."
  {:type :info, :f :kill-all, :value nil})

(defn probe!
  "Writes the probe key and reads it back, retrying every 200 ms, until the read
  returns the value just written or limit-ms has passed since the probe started.
  Returns {:recovered? bool :elapsed-ms n}, with the last error if it never did."
  [test]
  (let [channels (grpc/open-all-channels (:endpoints test))
        start    (System/nanoTime)
        elapsed  #(quot (- (System/nanoTime) start) 1000000)]
    (try
      (loop [last-error nil]
        (if (>= (elapsed) limit-ms)
          {:recovered? false :elapsed-ms (elapsed) :last-error last-error}
          (let [value (ByteString/copyFromUtf8 (str (System/nanoTime)))
                w     (grpc/put-bytes! channels probe-key value)
                r     (when (= :ok (:type w)) (grpc/get-bytes channels probe-key))]
            (if (and (= :ok (:type r)) (= value (:value r)))
              {:recovered? true :elapsed-ms (elapsed)}
              (do (Thread/sleep 200)
                  ;; The first line is enough; gRPC errors carry a whole stack trace.
                  (recur (some-> (or (:error r) (:error w) last-error)
                                 str str/split-lines first)))))))
      (finally (grpc/close-all-channels channels)))))

(defn with-probe
  "Wraps a nemesis: :probe-recovery runs the probe and :kill-all stops every node;
  every other operation goes to the wrapped nemesis."
  [inner]
  (reify nemesis/Nemesis
    (setup! [_ test]
      (with-probe (nemesis/setup! inner test)))
    (invoke! [_ test op]
      (case (:f op)
        :probe-recovery (assoc op :value (probe! test))
        :kill-all       (assoc op :value (c/on-nodes test (fn [_ _] (db/kill!))))
        (nemesis/invoke! inner test op)))
    (teardown! [_ test]
      (nemesis/teardown! inner test))))

(defn checker
  "Fails unless the probe saw the cluster serve again within limit-ms. The probe
  checks the time only before each attempt, and one attempt can outlast its
  deadline by several RPC timeouts, so a late success is judged here. Unknown when
  no probe was recorded, for instance because the harness failed before the end."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (if-let [result (->> history
                           (filter #(and (= :probe-recovery (:f %))
                                         (= :info (:type %))
                                         (map? (:value %))))
                           first
                           :value)]
        (assoc result
               :valid?   (boolean (and (:recovered? result)
                                       (<= (:elapsed-ms result) limit-ms)))
               :limit-ms limit-ms)
        {:valid? :unknown :error "no recovery probe was recorded"}))))

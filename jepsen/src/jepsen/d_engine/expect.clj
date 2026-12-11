(ns jepsen.d_engine.expect
  "Verdict of a negative control. A control breaks d-engine on purpose and names
  the one checker that must catch it. Any other checker failing does not count:
  the no-fsync control once passed because the cluster never served again, while
  the RPO checker it was meant to prove had compared nothing."
  (:require [clojure.edn :as edn]
            [clojure.string :as str]))

(defn checker-path
  "\"workload.final-reads\" -> [:workload :final-reads], the path of a checker's
  result in results.edn."
  [s]
  (mapv keyword (str/split s #"\.")))

(defn caught?
  "True only when the checker at path returned :valid? false. A checker that
  passed, could not decide, or is missing from the results did not catch it."
  [results path]
  (false? (:valid? (get-in results path))))

(def ^:private result-keys
  "Keys of a checker result that describe it rather than report a problem."
  #{:valid? :mode :window-count :limit-ms :expected-members :membership
    :recovered? :elapsed-ms :nodes :commits :leader-terms})

(defn known-failure?
  "True when the run failed for exactly the known reason and nothing else: the
  checker at path is invalid, the only problem it reports is error-key, and every
  other top-level checker passed. Any other failure, a safety one included, is
  not the known failure."
  [results path error-key]
  (let [r     (get-in results path)
        top   (first path)
        others (dissoc results top :valid?)]
    (and (false? (:valid? r))
         (= #{error-key} (set (remove result-keys (keys r))))
         (every? (fn [[_ v]] (or (not (map? v)) (true? (:valid? v)))) others))))

(defn read-results
  "Parses a results.edn file. Tagged values (models, records) are kept as plain data."
  [file]
  (edn/read-string {:default (fn [_ v] v)} (slurp file)))

(defn -main
  "With two arguments, exits 0 when the checker named by path caught the control.
  With a third, error-key, exits 0 when the run failed for exactly that known
  reason (see known-failure?). Exits 1 otherwise."
  ([file path error-key]
   (if (known-failure? (read-results file) (checker-path path) (keyword error-key))
     (do (println "Known failure:" path error-key) (System/exit 0))
     (do (println "Not the known failure" path error-key "- it either passed or failed otherwise")
         (System/exit 1))))
  ([file path]
    (let [p       (checker-path path)
          results (read-results file)
          r       (get-in results p)]
      (cond
        (nil? r)
        (do (println "Control NOT caught: no checker" path "in" file) (System/exit 1))

        (caught? results p)
        (do (println "Control caught by" path) (System/exit 0))

        :else
        (do (println "Control NOT caught: checker" path "returned :valid?" (:valid? r)
                     "- whatever else failed does not count")
            (System/exit 1))))))

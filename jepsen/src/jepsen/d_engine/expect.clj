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

(defn read-results
  "Parses a results.edn file. Tagged values (models, records) are kept as plain data."
  [file]
  (edn/read-string {:default (fn [_ v] v)} (slurp file)))

(defn -main
  "Exits 0 when the checker named by path caught the control, 1 otherwise."
  [file path]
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
          (System/exit 1)))))

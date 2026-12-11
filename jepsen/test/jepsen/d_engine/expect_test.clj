(ns jepsen.d-engine.expect-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [jepsen.d_engine.expect :as expect]))

;; The shape of the no-fsync control's results on commit 39f80e0b: the cluster never
;; served again, so final reads and liveness failed, and the RPO checker, with no
;; final read to compare against, returned valid.
(def no-fsync-results
  {:workload  {:rpo         {:valid? true :acknowledged 448 :lost-count 0 :lost []}
               :elle        {:valid? true}
               :final-reads {:valid? false :keys-touched 462}
               :valid?      false}
   :node-logs {:valid? true}
   :liveness  {:valid? false :recovered? false}
   :valid?    false})

(deftest a-control-is-caught-only-by-the-checker-it-names
  (is (expect/caught? no-fsync-results [:workload :final-reads]))
  (is (expect/caught? no-fsync-results [:liveness])))

(deftest other-checkers-failing-do-not-catch-a-control
  ;; The run as a whole is invalid, but the RPO checker passed: not caught.
  (is (not (expect/caught? no-fsync-results [:workload :rpo]))))

(deftest a-checker-that-could-not-decide-does-not-catch-a-control
  (is (not (expect/caught? {:liveness {:valid? :unknown}} [:liveness]))))

(deftest a-missing-checker-does-not-catch-a-control
  ;; A typo in the checker name must fail the control, not pass it.
  (is (not (expect/caught? no-fsync-results [:workload :final-read]))))

(deftest checker-paths-follow-the-results-map
  (is (= [:workload :final-reads] (expect/checker-path "workload.final-reads")))
  (is (= [:liveness] (expect/checker-path "liveness"))))

(deftest results-with-tagged-values-can-be-read
  ;; results.edn holds Knossos models as tagged records.
  (let [f (doto (java.io.File/createTempFile "results" ".edn") .deleteOnExit)]
    (spit f "{:workload {:model #knossos.model.Register{:value 1} :valid? false}}")
    (is (expect/caught? (expect/read-results (io/file f)) [:workload]))))

;; ---- known failure: the run fails for exactly the known reason ----

(def ^:private single-learner-not-removed
  {:workload  {:valid? false :mode "single-learner" :window-count 500 :node4-not-removed true}
   :node-logs {:valid? true :nodes 5}
   :liveness  {:valid? true :recovered? true}
   :valid?    false})

(deftest the-known-reason-alone-is-the-known-failure
  (is (expect/known-failure? single-learner-not-removed [:workload] :node4-not-removed)))

(deftest another-problem-in-the-same-checker-is-not-the-known-failure
  ;; A learner promoted to voter is a safety failure and must turn CI red.
  (is (not (expect/known-failure? (assoc-in single-learner-not-removed [:workload :node4-promoted] [{}])
                                  [:workload] :node4-not-removed))))

(deftest another-checker-failing-is-not-the-known-failure
  (is (not (expect/known-failure? (assoc-in single-learner-not-removed [:node-logs :valid?] false)
                                  [:workload] :node4-not-removed))))

(deftest a-run-that-passes-is-not-the-known-failure
  ;; Once the bug is fixed the job turns red, so the marking gets removed.
  (is (not (expect/known-failure? (-> single-learner-not-removed
                                      (assoc-in [:workload :valid?] true)
                                      (update :workload dissoc :node4-not-removed))
                                  [:workload] :node4-not-removed))))

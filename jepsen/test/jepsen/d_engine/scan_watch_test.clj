(ns jepsen.d-engine.scan-watch-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.d_engine.scan-watch :as sw]))

;; Times are plain numbers: only their order matters to the checker.
(defn- put [process n sq sent acked & [type]]
  [{:process process :type :invoke :f :put :value {:node n :seq sq} :time sent}
   {:process process :type (or type :ok) :f :put :value {:node n :seq sq} :time acked}])

(defn- del [process n sent acked]
  [{:process process :type :invoke :f :delete :value {:node n} :time sent}
   {:process process :type :ok :f :delete :value {:node n} :time acked}])

(defn- k [n] (str "/services/payment/node" n))
(defn- v [n sq] (str "10.0.0." n ":8080#" sq))
(defn- ev [type n sq rev] {:key (k n) :value (when sq (v n sq)) :revision rev :type type :source :watch})

(defn- session [scan-done scan-rev & events]
  {:process 9 :type :ok :f :scan-watch
   :value {:scan-revision scan-rev :scan-done scan-done :observations (vec events)}})

(defn- check [& parts] (checker/check (sw/checker) {} (vec (apply concat parts)) {}))

(deftest a-session-that-sees-every-change-in-order-passes
  (is (true? (:valid? (check (put 0 1 1 10 11) (put 0 1 2 12 13)
                             [(session 5 100 (ev :put 1 1 101) (ev :put 1 2 102))])))))

(deftest a-skipped-put-is-a-gap
  ;; PUT #1 was acknowledged before PUT #2 was sent, both after the scan: a session
  ;; that shows #2 must have shown #1 first.
  (let [r (check (put 0 1 1 10 11) (put 0 1 2 12 13)
                 [(session 5 100 (ev :put 1 2 102))])]
    (is (false? (:valid? r)))
    (is (= (v 1 1) (:missing (first (:gaps r)))))))

(deftest a-skipped-delete-is-a-gap
  ;; PUT #1, then DELETE, then PUT #2, one after the other: the DELETE event must sit
  ;; between the two PUT events.
  (let [r (check (put 0 1 1 10 11) (del 0 1 12 13) (put 0 1 2 14 15)
                 [(session 5 100 (ev :put 1 1 101) (ev :put 1 2 103))])]
    (is (false? (:valid? r)))
    (is (= :delete (:missing (first (:gaps r))))))
  (is (true? (:valid? (check (put 0 1 1 10 11) (del 0 1 12 13) (put 0 1 2 14 15)
                             [(session 5 100 (ev :put 1 1 101) (ev :delete 1 nil 102)
                                             (ev :put 1 2 103))])))))

(deftest a-change-before-the-scan-is-not-required-as-an-event
  ;; PUT #1 finished before the scan; the scan already reflects it.
  (is (true? (:valid? (check (put 0 1 1 1 2) (put 0 1 2 12 13)
                             [(session 5 100 (ev :put 1 2 102))])))))

(deftest overlapping-puts-are-not-ordered
  ;; PUT #1 was still running when PUT #2 was sent: either may commit first.
  (is (true? (:valid? (check (put 0 1 1 10 14) (put 1 1 2 12 13)
                             [(session 5 100 (ev :put 1 2 102))])))))

(deftest a-value-no-put-wrote-is-a-phantom
  (let [r (check (put 0 1 1 10 11) [(session 5 100 (ev :put 1 7 101))])]
    (is (false? (:valid? r)))
    (is (seq (:phantoms r)))))

(deftest a-value-from-a-put-with-an-unknown-outcome-is-no-phantom
  (is (true? (:valid? (check (put 0 1 1 10 11 :info) [(session 5 100 (ev :put 1 1 101))])))))

(deftest every-put-writes-a-value-of-its-own
  (is (not= (:value (sw/put-op nil nil)) (:value (sw/put-op nil nil)))))

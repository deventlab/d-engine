(ns jepsen.d-engine.liveness-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen [checker :as checker]
                    [nemesis :as nemesis]]
            [jepsen.d_engine.liveness :as liveness]))

(defn- check [history]
  (checker/check (liveness/checker) {} history {}))

(defn- probe [value] {:type :info :f :probe-recovery :value value})

(deftest a-cluster-that-serves-again-in-time-passes
  (let [r (check [(probe nil) (probe {:recovered? true :elapsed-ms 1200})])]
    (is (true? (:valid? r)))
    (is (= 1200 (:elapsed-ms r)))))

(deftest a-cluster-that-serves-again-only-after-the-limit-fails
  ;; An attempt started just before the limit can succeed seconds after it.
  (is (false? (:valid? (check [(probe {:recovered? true :elapsed-ms 22000})])))))

(deftest a-cluster-that-never-serves-again-fails
  ;; Every write timed out until the limit: the run must fail, not pass quietly.
  (is (false? (:valid? (check [(probe nil) (probe {:recovered? false :elapsed-ms 20000})])))))

(deftest a-run-without-a-probe-is-unknown
  (is (= :unknown (:valid? (check [])))))

(defn- recording-nemesis [calls]
  (reify nemesis/Nemesis
    (setup! [this _] this)
    (invoke! [_ _ op] (swap! calls conj (:f op)) (assoc op :value :inner))
    (teardown! [_ _])))

(deftest the-probe-wrapper-passes-other-operations-on
  (let [calls (atom [])
        n     (liveness/with-probe (recording-nemesis calls))]
    (is (= :inner (:value (nemesis/invoke! n {} {:type :info :f :start-partition}))))
    (is (= [:start-partition] @calls))))

(deftest the-probe-runs-in-the-wrapper-not-in-the-wrapped-nemesis
  (let [calls (atom [])
        n     (liveness/with-probe (recording-nemesis calls))]
    (with-redefs [liveness/probe! (fn [_] {:recovered? true :elapsed-ms 5})]
      (is (= {:recovered? true :elapsed-ms 5}
             (:value (nemesis/invoke! n {} liveness/probe-op)))))
    (is (= [] @calls))))

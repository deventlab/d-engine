(ns jepsen.d-engine.membership-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen [control :as c]
                    [nemesis :as nemesis]]
            [jepsen.d_engine [db :as db]
                             [membership :as membership]]))

(deftest a-joining-node-starts-with-the-same-preloads-as-a-restart
  ;; A node that joins mid-run must load the same libraries as any other start:
  ;; without no-direct-io.so a lazyfs run cannot read its data after a power loss,
  ;; and without no-fsync.so the no-fsync control does not break it.
  (let [started (atom nil)
        test    {:lazyfs true :no-fsync true}]
    (with-redefs [c/session    (fn [_] nil)
                  c/disconnect (fn [_] nil)
                  c/exec       (fn [& _] "1234")
                  db/start!    (fn [& args] (reset! started args))]
      (nemesis/invoke! (membership/membership-nemesis) test
                       {:type :info :f :join-node :value "node4"}))
    (is (= ["node4" nil (db/preload test)] @started))
    (is (= ["/usr/local/lib/no-direct-io.so" "/usr/local/lib/no-fsync.so"]
           (last @started)))))

(deftest a-joining-node-that-crashed-is-started-again
  ;; The process check must see the demo process itself. A command line match
  ;; (pgrep -f) also matched the shell running the check, so a node that crashed
  ;; right after starting was reported as started and never retried.
  (let [starts  (atom 0)
        answers (atom [false true])]
    (with-redefs [c/session    (fn [_] nil)
                  c/disconnect (fn [_] nil)
                  c/exec       (fn [& _] "1234")
                  db/start!    (fn [& _] (swap! starts inc))
                  db/running?  (fn [] (let [a (first @answers)] (swap! answers rest) a))]
      (let [op (nemesis/invoke! (membership/membership-nemesis) {}
                                {:type :info :f :join-node :value "node4"})]
        (is (= {:node "node4" :result :started :attempt 2} (:value op)))
        (is (= 2 @starts))))))

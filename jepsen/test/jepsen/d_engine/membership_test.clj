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

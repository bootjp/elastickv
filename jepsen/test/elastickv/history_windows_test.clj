(ns elastickv.history-windows-test
  (:require [clojure.test :refer :all]
            [elastickv.history-windows :as windows]))

(deftest future-actions-do-not-consume-the-enabled-candidate-budget
  (let [actions (cons {:start 0 :end 1}
                      (for [i (range 100)] {:start (+ 100 i) :end (+ 101 i)}))]
    (is (false? (binding [windows/*candidate-budget* 2]
                  (windows/serial-witness actions (fn [& _] nil)))))))

(deftest equivalent-prefixes-are-explored-only-once
  (let [actions (cons {:start 8 :end 9 :required true}
                      (for [i (range 8)] {:start i :end Long/MAX_VALUE}))
        advance (fn [state remaining [id op]]
                  (when-not (:required op) [state (dissoc remaining id)]))]
    (is (false? (binding [windows/*candidate-budget* 5000]
                  (windows/serial-witness actions advance))))))

(deftest execution-path-includes-every-mandatory-action
  (let [actions [{:start 0 :end 1} {:start 2 :end 3}]
        advance (fn [state remaining [id _]] [state (dissoc remaining id)])]
    (is (= [[1 0] [3 2]] (windows/serial-execution actions advance)))
    (is (true? (windows/serial-witness actions advance)))))

(deftest guided-search-cannot-reset-the-shared-budget
  (let [actions [{:start 0 :end 1}]
        advance (fn [state remaining [id _]] [state (dissoc remaining id)])]
    (is (= :unknown
           (binding [windows/*candidate-budget* 1]
             (windows/with-shared-budget
               (fn []
                 (is (= [[1 0]] (windows/serial-execution actions advance)))
                 (windows/serial-witness actions advance))))))))

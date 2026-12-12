(ns elastickv.history-windows-test
  (:require [clojure.test :refer :all]
            [elastickv.history-windows :as windows]))

(deftest future-actions-do-not-consume-the-enabled-candidate-budget
  (let [actions (cons {:start 0 :end 1}
                      (for [i (range 100)] {:start (+ 100 i) :end (+ 101 i)}))]
    (is (false? (binding [windows/*candidate-budget* 2]
                  (windows/serial-witness actions (fn [& _] nil)))))))

(deftest preferred-search-does-not-sort-future-actions
  (let [actions (concat [{:start 0 :end 1} {:start 0 :end 2}]
                        (for [i (range 100)] {:start (+ 100 i) :end (+ 101 i)}))]
    (is (false?
          (binding [windows/*candidate-budget* 2]
            (windows/serial-witness
              actions (fn [& _] nil)
              (fn [op]
                (when (pos? (:start op))
                  (throw (ex-info "Future action was sorted" {:op op})))
                false)))))))

(deftest equivalent-prefixes-are-explored-only-once
  (let [actions (cons {:start 8 :end 9 :required true}
                      (for [i (range 8)] {:start i :end Long/MAX_VALUE}))
        advance (fn [state remaining [id op]]
                  (when-not (:required op) [state (dissoc remaining id)]))]
    (is (false? (binding [windows/*candidate-budget* 5000]
                  (windows/serial-witness actions advance))))))

(deftest preferred-read-can-wait-for-a-mutation
  (let [actions [{:start 0 :end 2 :write true}
                 {:start 0 :end 3 :read 1}]
        advance (fn [state remaining [id op]]
                  (cond
                    (:write op) [(assoc state :value 1) (dissoc remaining id)]
                    (= (:read op) (:value state)) [state (dissoc remaining id)]))]
    (is (true? (windows/serial-witness actions advance :read)))
    (is (false? (windows/serial-witness
                  (assoc-in actions [1 :read] 2) advance :read)))))

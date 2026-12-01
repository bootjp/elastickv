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

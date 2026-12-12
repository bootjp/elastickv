(ns elastickv.redis-zset-witness-test
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer :all]
            [elastickv.redis-zset-safety-workload :as workload]))

(defn- witness [history]
  (let [pairs (#'workload/pair-invokes-with-completions history)
        mutations (#'workload/completed-mutation-window pairs)
        reads (filter (fn [{:keys [invoke complete]}]
                        (and complete (= :ok (:type complete))
                             (#{:zrange-all :zrangebyscore} (:f invoke)))) pairs)]
    (#'workload/zset-witness mutations reads)))

(deftest scheduled-history-has-a-serial-witness
  ;; A prefix of the 2026-12-12 scheduled run: open-ended :info mutations
  ;; exhausted the old 50k search before it reached a valid ordering.
  (let [history (with-open [reader (io/reader "test/fixtures/redis-zset-witness-budget.edn")]
                  (mapv edn/read-string (line-seq reader)))
        impossible (mapv (fn [op]
                           (if (and (= :ok (:type op)) (= :zrange-all (:f op)))
                             (assoc op :value [["never-written" 999.0]])
                             op))
                         history)]
    (is (true? (witness history)))
    (is (not= true (witness impossible)))))

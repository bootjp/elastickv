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

(deftest unrelated-indeterminate-writes-do-not-starve-a-required-read
  (let [unrelated (for [i (range 14)]
                    {:f :zadd :member (str "unrelated-" i) :score 1.0
                     :type :info :invoke-idx i :complete-idx nil})
        needed {:f :zadd :member "wanted" :score 2.0
                :type :info :invoke-idx 20 :complete-idx nil}
        read {:invoke {:index 21}
              :complete {:index 22 :f :zrange-all :value [["wanted" 2.0]]}}]
    (is (true? (#'workload/zset-witness (concat unrelated [needed]) [read])))
    (is (not= true
              (#'workload/zset-witness
                (concat unrelated [needed])
                [(assoc-in read [:complete :value] [["impossible" 2.0]])])))))

(deftest indeterminate-writes-do-not-starve-a-score-range-read
  (let [unrelated (for [i (range 14)]
                    {:f :zadd :member (str "unrelated-" i) :score 1.0
                     :type :info :invoke-idx i :complete-idx nil})
        needed {:f :zadd :member "wanted" :score 2.0
                :type :info :invoke-idx 20 :complete-idx nil}
        read {:invoke {:index 21}
              :complete {:index 22 :f :zrangebyscore
                         :value {:bounds [1.0 2.0] :members [["wanted" 2.0]]}}}]
    (is (true? (#'workload/zset-witness (concat unrelated [needed]) [read])))))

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

(deftest confirmed-no-op-removal-precedes-uncertain-add
  (let [members (mapv #(str "visible-" %) (range 16))
        invisible (for [i (range 16)]
                    {:f :zadd :member (str "invisible-" i) :score 1.0
                     :type :info :invoke-idx i})
        visible (map-indexed (fn [i member]
                               {:f :zadd :member member :score 1.0
                                :type :info :invoke-idx (+ 16 i)})
                             members)
        add {:f :zadd :member "x" :score 2.0 :type :info :invoke-idx 32}
        remove {:f :zrem :member "x" :removed? false :type :ok
                :invoke-idx 33 :complete-idx 36}
        read {:invoke {:index 34}
              :complete {:index 35 :f :zrange-all
                         :value (conj (mapv #(vector % 1.0) members) ["x" 2.0])}}]
    ;; The successful no-op must see x absent. Adding x first can satisfy the
    ;; read but strands the required removal among the other optional writes.
    (is (true? (#'workload/zset-witness (concat invisible visible [add remove]) [read])))))

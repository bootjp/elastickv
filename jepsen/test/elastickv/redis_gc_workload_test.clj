(ns elastickv.redis-gc-workload-test
  (:require [clojure.test :refer [deftest is]]
            [elastickv.redis-gc-workload :as gc]
            [jepsen.checker :as checker]))

(deftest gc-coverage-requires-committed-exec-writes-on-both-ranges
  (let [a [:append "a-0" 1]
        z [:append "z-0" 2]
        ra [:r "a-1" [3]]
        rz [:r "z-1" [4]]
        ok (fn [& mops] {:type :ok :value mops})
        valid? (fn [history]
                 (:valid? (checker/check (gc/coverage-checker #{"a" "z"}) {} history {})))]
    (is (not (valid? [(ok a) (ok z)])))
    (is (not (valid? [(ok a ra) {:type :info :value [z rz]}])))
    (is (not (valid? [(ok a z)])))
    (is (valid? [(ok a ra) (ok z rz)]))))

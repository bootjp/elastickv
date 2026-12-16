(ns elastickv.version-cas-test
  (:require [clojure.test :refer :all]
            [elastickv.version-cas :as cas]
            [knossos.search :as search]))

(defn call [process f fields]
  (merge {:type :invoke :key "k" :process process :f f} fields))
(defn finish [call type fields] (merge call {:type type} fields))

(def seed (call 8 :seed {:value 0}))
(def seeded (finish seed :ok {}))
(defn check [history] (cas/check-history (into [seed seeded] history)))

(def edit (call 0 :cas {:expected 10 :value 1}))
(def applied (finish edit :ok {:version 20}))
(def read-key (call 1 :version-read {}))
(def latest (finish read-key :ok {:version 20 :value 1}))
(def old (finish read-key :ok {:version 10 :value 0}))
(def reuse (call 2 :cas {:expected 10 :value 2}))
(def rejected (finish reuse :fail {:error "version-mismatch"}))
(def chain (call 0 :cas {:expected 20 :value 3}))
(def chained (finish chain :ok {:version 30}))
(def healthy [edit applied read-key latest reuse rejected chain chained])

(deftest follower-restart-requires-cas-traffic-in-each-phase
  (let [history [seed seeded edit (assoc applied :restart-phase :before)
                 read-key latest reuse (assoc rejected :restart-phase :down)
                 chain (assoc chained :restart-phase :ready)]
        check-fault #(cas/check-history % true)]
    (is (true? (:valid? (check-fault history))))
    (is (false? (:valid? (check-fault (into [seed seeded] healthy)))))
    (doseq [phase [:before :down :ready]]
      (is (false? (:valid? (check-fault
                             (mapv #(if (= phase (:restart-phase %)) (dissoc % :restart-phase) %) history))))))
    (let [no-token (call 3 :cas {:expected nil :value 4})]
      (is (false? (:valid? (check-fault
                             (into (assoc history 7 rejected)
                                   [no-token (finish no-token :fail {:restart-phase :down :error :no-token})]))))))
    (is (false? (:valid? (check-fault (assoc history 5 old)))))))

(deftest clean-history-needs-positive-and-negative-observations
  (is (true? (:valid? (check healthy))))
  (doseq [history [[] [edit (finish edit :info {}) read-key old] [edit applied read-key latest]
                   [edit applied read-key latest reuse rejected]]]
    (is (= :unknown (:valid? (check history))))))

(deftest version-read-without-requested-metadata
  (let [result (finish read-key :ok {:value 3 :error "server returned no version metadata"})
        checked (check (into healthy [read-key result]))]
    (is (false? (:valid? checked)))
    (is (= :invalid-versioned-result (-> checked :errors first :kind)))
    (is (false? (get-in checked [:linearizable :valid?]))))
  (is (true? (:valid? (check (into healthy [read-key (finish read-key :info {:error "RPC canceled"})]))))))

(deftest previously-missed-histories
  (is (= :version-regressed (-> [edit applied read-key old] check :errors first :kind)))
  (is (contains? (set (map :kind (:errors (check
                            [edit reuse applied (finish reuse :ok {:version 30})]))))
                 :token-consumed-twice))
  (is (false? (:valid? (check [edit applied reuse (finish reuse :ok {:version 30})]))))
  (is (= :lost-key (-> [edit applied read-key (finish read-key :ok {:missing true})]
                        check :errors first :kind))))

(deftest real-time-overlap-and-ambiguous-outcomes
  ;; The old read began before the CAS completed; it may linearize first.
  (is (true? (:valid? (check
                        [read-key edit applied old read-key latest reuse rejected chain chained]))))
  (is (true? (:valid? (check
                        (into healthy [reuse (finish reuse :info {:error "reply lost"})])))))
  (let [other (assoc edit :key "another")]
    (is (true? (:valid? (cas/check-history
                          (into [seed seeded (assoc seed :key "another")
                                 (assoc seeded :key "another")] (into healthy [other (finish other :ok {:version 20})])))))))
  (is (false? (:valid? (check
                         [edit applied read-key (assoc latest :value 42)]))))
  (is (false? (:valid? (check [edit (finish edit :ok {:version 10})])))))

(deftest reuse-coverage-requires-an-acknowledged-consumption-before-invocation
  (let [ambiguous (check [edit applied chain chained read-key
                                      (finish read-key :ok {:version 30 :value 3})
                                      reuse (finish reuse :info {:error "reply lost"})])
        overlap (check [edit reuse applied rejected read-key latest chain chained])]
    (is (= :unknown (:valid? ambiguous)))
    (is (= 1 (:indeterminate ambiguous)))
    (is (zero? (:rejected-reuses ambiguous)))
    (is (= :unknown (:valid? overlap)))
    (is (zero? (:rejected-reuses overlap)))))

(deftest fabricated-version-and-spurious-mismatch-are-rejected
  (doseq [value [99 999]]
    (is (false? (:valid? (check (into healthy [read-key (finish read-key :ok {:version 40 :value value})]))))))
  (let [read-initial (finish read-key :ok {:version 10 :value 0})]
    (is (false? (:valid? (check [read-key read-initial edit
                                 (finish edit :fail {:error "version-mismatch"})]))))
    (is (false? (:valid? (check [edit (finish edit :fail {:error "version-mismatch"})
                                 read-key read-initial]))))))

(deftest uncertain-writes-explain-only-matching-values-and-fresh-versions
  (let [unknown (finish edit :info {:error "reply lost"})]
    (is (true? (get-in (check [read-key old edit unknown read-key latest]) [:linearizable :valid?])))
    (is (false? (:valid? (check [read-key old edit unknown read-key
                                 (finish read-key :ok {:version 20 :value 99})]))))
    (is (false? (:valid? (check [read-key old edit unknown read-key
                                 (finish read-key :ok {:version 10 :value 1})]))))))

(deftest unobserved-initial-version-must-respect-prior-mismatches
  (is (false? (:valid? (check [edit (finish edit :fail {:error "version-mismatch"})
                               read-key old])))))

(deftest model-search-timeout-is-not-a-pass
  (with-redefs [search/run (fn [& _] {:valid? :unknown :cause :timeout})]
    (is (= :unknown (:valid? (check healthy))))))

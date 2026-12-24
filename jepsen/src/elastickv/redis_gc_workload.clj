(ns elastickv.redis-gc-workload
  "Redis list-append consistency during fence reclamation and Raft failover."
  (:gen-class)
  (:require [clojure.string :as str]
            [elastickv.cli :as cli]
            [elastickv.dynamodb-seal-workload :as leader]
            [elastickv.redis-workload :as redis]
            [jepsen.checker :as checker]
            [jepsen.generator :as gen]))

(defn- routed-operation [prefix op]
  ;; Give the two append generators independent keys.
  (update op :value (fn [mops]
                      (mapv (fn [[f k v]] [f (str prefix "-" k) v]) mops))))

(defn coverage-checker [expected-ranges]
  (reify checker/Checker
    (check [_ _ history _]
      (let [writes (for [{:keys [type value]} history
                         :when (and (= :ok type) (< 1 (count value)))
                         :let [keys (keep (fn [[f k]] (when (= :append f) k)) value)]
                         :when (seq keys)]
                     (set (map #(subs % 0 1) keys)))
            ranges (set (map first (filter #(= 1 (count %)) writes)))]
        {:valid? (= expected-ranges ranges)
         :successful-exec-write-ranges ranges}))))

(defn redis-gc-test [{:keys [local topology raftadmin-bin raft-addresses] :as opts}]
  (when-not (and local (#{:single :multi} topology) (seq raftadmin-bin) (= 3 (count raft-addresses)))
    (throw (ex-info "Redis GC acceptance requires a local single or multi topology and three Raft addresses" {})))
  (let [base (redis/elastickv-redis-test opts)
        prefixes (if (= :single topology) ["a" "z"] ["a" "b"])
        stream (fn [prefix]
                 (gen/map (fn [op] (routed-operation prefix op))
                          (:generator (redis/elastickv-append-workload opts))))]
    (assoc base
      :name (str "elastickv-redis-fence-gc-" (name topology))
      :nemesis (leader/leader-transfer-nemesis raftadmin-bin raft-addresses)
      :checker (checker/compose {:append (:checker base)
                                 :coverage (coverage-checker (set prefixes))
                                 :leader-changes (leader/leader-change-checker)})
      :generator (->> (gen/mix (mapv stream prefixes))
                      (gen/nemesis (gen/phases (gen/sleep 10)
                                               (gen/once {:type :info :f :leader-transfer})))
                      (gen/stagger (/ (double (:rate opts 10))))
                      (gen/time-limit (:time-limit opts 30))))))

(def gc-cli-opts
  [[nil "--topology TOPOLOGY" "Cluster topology (single or multi)." :parse-fn keyword]
   [nil "--ports PORTS" "Comma-separated local Redis ports."
    :parse-fn #(mapv parse-long (str/split % #","))]
   [nil "--raft-addresses ADDRESSES" "Comma-separated Raft endpoints for leader transfer."
    :parse-fn #(str/split % #",")]
   [nil "--raftadmin-bin PATH" "Path to the raftadmin binary."]])

(defn -main [& args]
  (cli/run-workload! args (into cli/common-cli-opts gc-cli-opts)
                     (fn [options]
                       (let [ports (:ports options)]
                         (assoc (cli/parse-common-opts options ports)
                           :redis-host (:host options)
                           :redis-ports ports)))
                     redis-gc-test))

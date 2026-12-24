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
  (let [protected? (= :protected-v4 topology)
        transfer? (not protected?)
        _ (when-not (and local (#{:single :multi :protected-v4} topology)
                         (or protected? (and (seq raftadmin-bin) (= 3 (count raft-addresses)))))
            (throw (ex-info "Redis acceptance requires a supported local topology and Raft addresses for leader transfer" {})))
        base (redis/elastickv-redis-test opts)
        prefixes (if (= :multi topology) ["a" "b"] ["a" "z"])
        stream (fn [prefix]
                 (gen/map (fn [op] (routed-operation prefix op))
                          (:generator (redis/elastickv-append-workload opts))))
        clients (gen/mix (mapv stream prefixes))
        generator (if transfer?
                    (gen/nemesis (gen/phases (gen/sleep 10) (gen/once {:type :info :f :leader-transfer})) clients)
                    (gen/clients clients))]
    (assoc base
      :name (if protected? "elastickv-redis-protected-v4"
                           (str "elastickv-redis-fence-gc-" (name topology)))
      :nemesis (if transfer? (leader/leader-transfer-nemesis raftadmin-bin raft-addresses) (:nemesis base))
      :checker (checker/compose (cond-> {:append (:checker base)
                                         :coverage (coverage-checker (set prefixes))}
                                  transfer? (assoc :leader-changes (leader/leader-change-checker))))
      :generator (->> generator
                      (gen/stagger (/ (double (:rate opts 10))))
                      (gen/time-limit (:time-limit opts 30))))))

(def gc-cli-opts
  [[nil "--topology TOPOLOGY" "Cluster topology (single, multi, or protected-v4)." :parse-fn keyword]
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

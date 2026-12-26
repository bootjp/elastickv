(ns elastickv.redis-workload
  (:gen-class)
  (:require [clojure.string :as str]
            [elastickv.cli :as cli]
            [elastickv.db :as ekdb]
            [elastickv.elle-checker :as elle]
            [jepsen.checker :as checker]
            [jepsen.db :as jdb]
            [jepsen [client :as client]
                    [generator :as gen]
                    [net :as net]]
            [jepsen.control :as control]
            [jepsen.os :as os]
            [jepsen.nemesis :as nemesis]
            [jepsen.nemesis.combined :as combined]
            [jepsen.os.debian :as debian]
            [jepsen.redis.client :as rc]
            [jepsen.redis.append :as redis-append]
            [jepsen.tests.cycle.append :as append]))

(def default-nodes ["n1" "n2" "n3" "n4" "n5"])

(defn- redis-exception? [x]
  (instance? Throwable x))

(defn- first-exception [xs]
  (some (fn [x]
          (when (redis-exception? x)
            x))
        xs))

(defn- mop-result-error [mops]
  (first-exception (map (fn [[_ _ v]] v) mops)))

(defn- redis-error-label [e]
  (let [data   (ex-data e)
        prefix (:prefix data)
        msg    (or (.getMessage e) "")
        upper  (str/upper-case msg)]
    (cond
      (and (= :err prefix) (= "ERR operation outcome unknown" msg)) :outcome-unknown
      (str/starts-with? upper "WRONGTYPE") :wrongtype
      prefix prefix
      (str/starts-with? upper "NOTLEADER") :notleader
      (str/starts-with? upper "MOVED")     :moved
      (str/starts-with? upper "ASK")       :ask
      (str/starts-with? upper "ERR")       :err
      :else                                :exec-error)))

(defn- exec-array-error-op [op e]
  (assoc op :type :info
            :error [:exec-array-error (redis-error-label e)]))

(defn- complete-mops-or-error [conn op mops]
  (if-let [e (mop-result-error mops)]
    (exec-array-error-op op e)
    (->> mops
         (mapv (partial redis-append/parse-read conn))
         (assoc op :type :ok, :value))))

(defn- archive-reply [reply]
  (cond (bytes? reply) {:bytes (mapv #(bit-and 255 %) reply)}
        (sequential? reply) (mapv archive-reply reply)
        :else reply))

(defn- valid-slot? [[f] reply]
  (case f
    :append (and (integer? reply) (pos? reply))
    :r (and (sequential? reply) (every? #(and (string? %) (some? (parse-long %))) reply))))

(defn- complete-exec-results [conn op replies]
  (let [mops (:value op)
        arity? (and (sequential? replies) (= (count mops) (count replies)))
        e (when (sequential? replies) (first-exception replies))
        failed-read-only? (and arity? e
                               (every? #(= :r (first %)) mops)
                               (every? redis-exception? replies))
        invalid (when arity?
                  (keep-indexed (fn [i reply]
                                  (when (and (not (redis-exception? reply))
                                             (not (valid-slot? (nth mops i) reply))) i))
                                replies))]
    (if (and arity? (nil? e) (empty? invalid))
      (let [lengths (into {} (keep-indexed (fn [i [f]] (when (= :append f) [i (nth replies i)])) mops))
            result (complete-mops-or-error conn op
                     (mapv (fn [[f k v] reply] [f k (if (= :r f) reply v)]) mops replies))]
        (cond-> result (seq lengths) (assoc :exec-lengths lengths)))
      (let [result (if e (exec-array-error-op op e)
                       (assoc op :type :info :error :invalid-exec-reply))
            ;; All failed reads carry no observation and cannot mutate state.
            ;; A partially observed read or any write remains indeterminate.
            result (if failed-read-only?
                     (assoc result :type :fail)
                     (assoc result :exec-observations
                            (vec (when (sequential? replies)
                                   (keep-indexed (fn [i reply]
                                                   (when-not (redis-exception? reply)
                                                     {:index i :operation (get mops i) :reply (archive-reply reply)}))
                                                 replies)))))]
        (cond-> result
          e (assoc :exec-errors (vec (keep-indexed (fn [i reply]
                                                     (when (redis-exception? reply)
                                                       {:index i :operation (get mops i) :error (redis-error-label reply)}))
                                                   replies)))
          (not arity?) (assoc :exec-arity {:expected (count mops)
                                           :actual (when (sequential? replies) (count replies))})
          (seq invalid) (assoc :invalid-exec-slots (vec invalid)))))))

(defn- apply-multi-op! [conn op]
  (let [exec-results (rc/with-txn conn
                       (mapv (partial redis-append/apply-mop! conn) (:value op)))]
    (complete-exec-results conn op exec-results)))

(defn- apply-single-op! [conn op]
  (->> (:value op)
       (mapv (partial redis-append/apply-mop! conn))
       (complete-mops-or-error conn op)))

(defn- preserve-unknown-leader-outcome [result]
  ;; The upstream Redis client marks NOTLEADER as a definite failure. The
  ;; reply can also arrive after EXEC committed but before its response was
  ;; delivered, so a non-idempotent transaction remains indeterminate.
  (if (and (= :fail (:type result)) (= :notleader (:error result)))
    (assoc result :type :info)
    result))

(defn- with-read-fence-outcome [op invoke!]
  (try
    (invoke!)
    (catch clojure.lang.ExceptionInfo e
      (if (and (= :err (:prefix (ex-data e)))
               (= "ERR read fence unavailable" (.getMessage e)))
        ;; Keep the outcome indeterminate across proxy and dispatch retries.
        (assoc op :type :info :error :read-fence-unavailable)
        (throw e)))))

(defrecord ElastickvRedisClient [node->port conn]
  client/Client
  (open! [this test node]
    (let [p (get node->port node 6379)
          h (or (:redis-host test) (name node))
          c (rc/open h {:port p :timeout-ms 10000})]
      (assoc this :conn c)))

  (close! [this test]
    (when-let [c (:conn this)]
      (rc/close! c))
    this)

  (setup! [this test])
  (teardown! [this test])

  (invoke! [this test op]
    (let [conn (:conn this)]
      (with-read-fence-outcome op
        #(preserve-unknown-leader-outcome
           (rc/with-exceptions op #{}
             (rc/with-conn conn
               (if (< 1 (count (:value op)))
                 (apply-multi-op! conn op)
                 (apply-single-op! conn op)))))))))

(defn elastickv-append-workload
  "Append workload that reuses jepsen-io/redis logic but targets elastickv."
  [opts]
  (let [workload (append/test {:key-count (or (:key-count opts) 12)
                               :min-txn-length 1
                               :max-txn-length (or (:max-txn-length opts) 4)
                               :max-writes-per-key (or (:max-writes-per-key opts) 128)
                               :consistency-models [:strict-serializable]})
        client (->ElastickvRedisClient (or (:node->port opts)
                                           (zipmap default-nodes (repeat 6379)))
                                       nil)]
    (assoc workload :client client
           :checker (reify checker/Checker
                      (check [_ test h opts]
                        (elle/check-exec-replies (checker/check (:checker workload) test h opts) h))))))

(defn elastickv-redis-test
  "Builds a Jepsen test map that drives elastickv's Redis protocol with the
   jepsen-io/redis append workload."
  ([] (elastickv-redis-test {}))
  ([opts]
   (let [nodes      (or (:nodes opts) default-nodes)
         redis-ports (or (:redis-ports opts) (repeat (count nodes) (or (:redis-port opts) 6379)))
         node->port (or (:node->port opts) (cli/ports->node-map redis-ports nodes))
         local?     (:local opts)
         db         (if local?
                      jdb/noop
                      (ekdb/db {:grpc-port (or (:grpc-port opts) 50051)
                                :bootstrap-members (:bootstrap-members opts)
                                :redis-port node->port
                                :raft-groups (:raft-groups opts)
                                :shard-ranges (:shard-ranges opts)
                                :encryption (:encryption opts)}))
         rate       (double (or (:rate opts) 5))
         time-limit (or (:time-limit opts) 30)
         faults     (if local?
                      []
                      (cli/normalize-faults (or (:faults opts) [:partition :kill])))
         nemesis-p  (when-not local?
                      (combined/nemesis-package {:db db
                                                 :faults faults
                                                 :interval (or (:fault-interval opts) 40)}))
         nemesis-gen (if nemesis-p
                       (:generator nemesis-p)
                       (gen/once {:type :info :f :noop}))
         workload   (elastickv-append-workload (assoc opts :node->port node->port))]
     (merge workload
            {:name            (or (:name opts) "elastickv-redis-append")
             :nodes           nodes
             :db              db
             :redis-host      (:redis-host opts)
             :os              (if local? os/noop debian/os)
             :net             (if local? net/noop net/iptables)
             :ssh             (merge {:username "vagrant"
                                      :private-key-path "/home/vagrant/.ssh/id_rsa"
                                      :strict-host-key-checking false}
                                     (when local? {:dummy true})
                                     (:ssh opts))
             :remote          control/ssh
             :nemesis         (if nemesis-p
                                (:nemesis nemesis-p)
                                nemesis/noop)
             ; Jepsen 0.3.x can't fressian-serialize some combined final gens; skip.
             :final-generator nil
             :concurrency     (or (:concurrency opts) 5)
             :generator       (->> (:generator workload)
                                   (gen/nemesis nemesis-gen)
                                   (gen/stagger (/ rate))
                                   (gen/time-limit time-limit))}))))

;; ---------------------------------------------------------------------------
;; CLI
;; ---------------------------------------------------------------------------

(def redis-cli-opts
  "Redis-specific CLI options, appended to common opts."
  [[nil "--ports PORTS" "Comma separated Redis ports (per node)."
    :default nil
    :parse-fn (fn [s]
                (->> (str/split s #",")
                     (remove str/blank?)
                     (mapv #(Integer/parseInt %))))]
   [nil "--redis-port PORT" "Redis port (applied to all nodes)."
    :default 6379
    :parse-fn #(Integer/parseInt %)]
   [nil "--max-txn-length N" "Maximum number of operations per transaction."
    :default nil
    :parse-fn #(Integer/parseInt %)]])

(defn- prepare-redis-opts
  "Transform parsed CLI options into the map expected by elastickv-redis-test."
  [options]
  (let [ports (:ports options)
        options (cli/parse-common-opts options ports)]
    (assoc options
      :redis-host (:host options)
      :redis-ports ports
      :redis-port (:redis-port options))))

(defn -main
  [& args]
  (cli/run-workload! args
                     (into cli/common-cli-opts redis-cli-opts)
                     prepare-redis-opts
                     elastickv-redis-test))

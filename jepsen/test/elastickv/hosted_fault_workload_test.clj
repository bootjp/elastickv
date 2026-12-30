(ns elastickv.hosted-fault-workload-test
  (:require [clojure.test :refer :all]
            [cognitect.aws.client.api :as aws]
            [elastickv.cli :as cli]
            [elastickv.filesystem-workload :as filesystem]
            [elastickv.hosted-fault-workload :as hosted]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.independent :as independent]
            [jepsen.nemesis :as nemesis]))

(def nodes ["n1" "n2" "n3"])

(deftest resource-setup-retries-transient-startup-errors-only
  (doseq [error [{:status 503} {:type "ServiceUnavailable"}
                {:category :cognitect.anomalies/busy} {:type "OperationOutcomeUnknown"}]]
    (let [calls (atom 0)
          delegate (reify client/Client
                     (setup! [_ _]
                       (if (= 1 (swap! calls inc))
                         (throw (ex-info "leader not ready" error)) :ready)))]
      (is (= :ready (hosted/setup-client! delegate {})))
      (is (= 2 @calls))))
  (let [calls (atom 0)
        delegate (reify client/Client
                   (setup! [_ _] (swap! calls inc)
                     (throw (ex-info "invalid request" {:status 400}))))]
    (is (thrown? clojure.lang.ExceptionInfo (hosted/setup-client! delegate {})))
    (is (= 1 @calls))))

(defn good-history [fault]
  (let [[start stop] (hosted/fault-ops fault)]
    (vec (concat
           [{:type :ok :f :txn :process 0 :value [[:append 0 1]]}]
           (mapcat (fn [[node f]]
                     [{:type :info :process :nemesis :f f :target node :value [node]}
                      {:type :info :process :nemesis :f f :target node :value :done}])
                   (for [node nodes f [start stop]] [node f]))
           [{:type :info :process :nemesis :f stop :recovery true :value :all}
            {:type :info :process :nemesis :f stop :recovery true :value :done}]
           (for [node nodes k (range 2)]
             {:type :ok :process 0 :f :txn :final true :node node
              :value [[:r k (when (zero? k) [1])]]})))))

(defn check-history [fault history]
  (checker/check (hosted/evidence-checker nodes fault 2) {} history {}))

(deftest fault-and-recovery-evidence-is-required
  (doseq [fault [:partition :kill :pause]]
    (let [history (good-history fault)]
      (is (true? (:valid? (check-history fault history))))
      (testing "no missing, failed, or unexecuted fault/heal is accepted"
        (doseq [i (range 2 15 2)]
          (is (false? (:valid? (check-history fault
                                 (assoc-in history [i :error] :nemesis-error)))))))
      (testing "every node and key must be read successfully after recovery"
        (is (false? (:valid? (check-history fault (pop history)))))
        (is (false? (:valid? (check-history fault
                               (assoc-in history [15 :type] :fail))))))
      (testing "reads before recovery cannot satisfy the gate"
        (is (false? (:valid? (check-history fault
                               (concat (subvec history 15) (subvec history 0 15)))))))
      (testing "an empty write history must fail"
        (is (false? (:valid? (check-history fault (subvec history 1)))))))))

(deftest partition-keeps-a-quorum-and-covers-every-node
  (let [ops (filter map? (hosted/fault-cycle nodes :partition 1))
        starts (filter #(= :start-partition (:f %)) ops)]
    (is (= nodes (mapv :target starts)))
    (doseq [{:keys [target value]} starts]
      (is (= (set (remove #{target} nodes)) (set (value target)))))
    (is (= 3 (count (filter #(= :stop-partition (:f %)) ops))))))

(def opts
  {:nodes nodes :faults [:kill] :fault-interval 1 :time-limit 10
   :rate 5 :concurrency 6 :key-count 2 :recovery-time 1})

(deftest normal-sdk-retry-policy-is-preserved-outside-fault-tests
  (doseq [[adapter field] [[:dynamodb :ddb] [:sqs-standard :conn] [:sqs-htfifo :sqs]]]
    (let [test (hosted/hosted-fault-test (assoc opts :adapter adapter))
          delegate (get-in test [:client :delegate])]
      (with-redefs [aws/client identity]
        (let [normal (get (client/open! delegate {} "n1") field)
              fault (get (client/open! delegate test "n1") field)]
          (is (not (contains? normal :retriable?)))
          (is (false? ((:retriable? fault) {:cognitect.anomalies/category :cognitect.anomalies/busy}))))))))

(deftest every-adapter-uses-its-production-endpoint-and-explicit-voters
  (doseq [[adapter port-key port] [[:redis :redis-port 6379]
                                  [:dynamodb :dynamo-port 8000]
                                  [:s3 :s3-port 9000]
                                  [:grpc-raw :grpc-port 50051]
                                  [:grpc-transactional :grpc-port 50051]
                                  [:sqs-standard :sqs-port 9324]
                                  [:sqs-htfifo :sqs-port 9324]]]
    (doseq [fault [:partition :kill :pause]]
      (let [test (hosted/hosted-fault-test (assoc opts :adapter adapter :faults [fault]))]
        (is (= port (get-in test [:db :opts port-key])))
        (is (= "n1=n1:50051,n2=n2:50051,n3=n3:50051"
               (get-in test [:db :opts :bootstrap-members])))
        (is (= (when (= :redis adapter) "1")
               (get-in test [:db :opts :server-env "ELASTICKV_LIST_TRACE"])))
        (is (= (when (= :redis adapter) "1")
               (get-in test [:db :opts :server-env "ELASTICKV_JEPSEN_LIST_FINGERPRINTS"])))
        (is (= (when (= :grpc-raw adapter) "1")
               (get-in test [:db :opts :server-env "ELASTICKV_RAW_TRACE"])))
        (is (= (zipmap nodes (repeat port)) (get-in test [:client :delegate :node->port])))
        (is (nil? (:final-generator test)))
        (when (= :sqs-htfifo adapter)
          (is (string? (:sqs-observation-clock-id test))))))))

(deftest grpc-raw-trace-preserves-existing-server-environment
  (let [test (hosted/hosted-fault-test (assoc opts :adapter :grpc-raw :s3-offload true))]
    (is (= {"ELASTICKV_S3_BLOB_OFFLOAD" "true"
            "ELASTICKV_RAW_TRACE" "1"}
           (get-in test [:db :opts :server-env])))))

(defn adapter-history [adapter]
  (mapv (fn [op]
          (if (= :nemesis (:process op))
            op
            (case adapter
              (:s3 :grpc-raw :grpc-transactional :filesystem-overwrite :filesystem-rename)
              (assoc op :f (if (:final op) :read :write)
                            :value (independent/tuple (if (:final op)
                                                      (second (first (:value op))) 0) 1))
              (:sqs-standard :sqs-htfifo)
              (assoc op :f (if (:final op) :recv :send)
                        :value (if (:final op) [] "message"))
              op)))
        (good-history :partition)))

(deftest every-adapter-requires-successful-recovery-through-every-node
  (doseq [adapter (keys hosted/adapters)]
    (let [history (adapter-history adapter)
          check #(checker/check (hosted/evidence-checker nodes :partition 2 1 adapter) {} % {})]
      (is (true? (:valid? (check history))))
      (is (false? (:valid? (check (filterv #(not= "n3" (:node %)) history)))))
      (is (false? (:valid? (check (mapv #(if (:final %) (assoc % :type :info) %) history))))))))

(deftest dynamodb-recovery-reads-do-not-exceed-the-transaction-key-limit
  (let [test {:concurrency 6 :nodes nodes}
        ctx (gen/context test)
        ops (loop [g (hosted/final-read-phase nodes (atom (set (range 103))) :dynamodb)
                   result []]
              (let [[op next-gen] (gen/op g test ctx)]
                (if (or (nil? op) (= :pending op)) result
                    (recur next-gen (conj result op)))))]
    (is (= 309 (count ops)))
    (is (every? #(= 1 (count (:value %))) ops))
    (doseq [[_ reads] (group-by #(mod (:process %) 3) ops)]
      (is (= (set (range 103)) (set (map #(second (first (:value %))) reads)))))))

(deftest stress-schedule-repeats-every-node
  (doseq [fault [:partition :kill :pause]]
    (let [ops (->> (hosted/fault-schedule nodes fault 1 true)
                   (filter :f) (take 12))]
      (is (= (concat nodes nodes) (map :target (take-nth 2 ops))))
      (is (= 6 (count (filter :f (hosted/fault-schedule nodes fault 1 false))))))))

(deftest stress-requires-multiple-completed-cycles-on-every-node
  (doseq [fault [:partition :kill :pause]]
    (let [history (good-history fault)
          repeated (into (subvec history 0 13) (subvec history 1))
          check #(checker/check (hosted/evidence-checker nodes fault 2 2) {} % {})]
      (is (false? (:valid? (check history))))
      (is (true? (:valid? (check repeated))))
      (is (= (zipmap nodes (repeat 2)) (:completed-fault-cycles (check repeated))))
      (is (false? (:valid? (check (assoc-in repeated [14 :error] :nemesis-error))))))))

(deftest only-the-requested-fault-nemesis-is-initialized
  (doseq [fault [:partition :kill :pause]]
    (let [test (hosted/hosted-fault-test (assoc opts :faults [fault]))]
      (is (= (if (= :partition fault)
               #{:start-partition :stop-partition}
               #{:kill :start :pause :resume})
             (set (nemesis/fs (:nemesis test))))))))

(deftest final-reads-use-every-node-endpoint-and-every-key
  (let [test {:concurrency 6 :nodes nodes}
        ctx (gen/context test)
        touched (atom #{0 1})
        generator (hosted/final-read-phase nodes touched)
        _ (swap! touched conj 12)
        ops (loop [g generator result []]
              (let [[op next-gen] (gen/op g test ctx)]
                (if (or (nil? op) (= :pending op))
                  result
                  (recur next-gen (conj result op)))))
        by-node (group-by #(mod (:process %) 3) ops)]
    (is (= 3 (count ops)))
    (is (every? :final ops))
    (is (= #{0 1 2} (set (keys by-node))))
    (doseq [[_ reads] by-node]
      (is (= [0 1 12] (mapv second (:value (first reads))))))))

(deftest rotated-keys-also-require-recovery-reads
  (let [history (into [{:type :invoke :f :txn :process 0 :value [[:append 12 1]]}]
                      (good-history :kill))]
    (is (false? (:valid? (check-history :kill history))))
    (is (= #{["n1" 12] ["n2" 12] ["n3" 12]}
           (set (:missing-final-reads (check-history :kill history)))))))

(deftest managed-test-constructs-and-rejects-disabled-or-incomplete-faults
  (is (:generator (hosted/hosted-fault-test opts)))
  (is (:generator (hosted/hosted-fault-test
                    (assoc opts :repeat-faults true :min-fault-cycles 2 :time-limit 20))))
  (is (nil? (:final-generator (hosted/hosted-fault-test opts))))
  (doseq [bad [{:local true} {:host "localhost"} {:nodes ["n1" "n2"]}
               {:nodes ["n1" "n1" "n3"]} {:concurrency 5} {:rate 0}
               {:min-fault-cycles 0} {:min-fault-cycles 2}
               {:adapter :unknown} {:adapter :s3 :concurrency 3}
               {:adapter :sqs-standard :drain-time 1}
               {:faults [:clock]} {:faults [:kill :pause]} {:time-limit 7}]]
    (is (thrown? clojure.lang.ExceptionInfo
                 (hosted/hosted-fault-test (merge opts bad)))))
  (is (thrown? clojure.lang.ExceptionInfo
               (hosted/hosted-fault-test
                 (merge opts (cli/parse-common-opts
                               {:nodes "n1,n2,n3" :host "localhost" :faults "kill"}
                               [6379 6380 6381]))))))

(deftest delete-only-retries-do-not-prove-final-queue-reads
  (let [history (adapter-history :sqs-standard)
        retry-only (mapv #(if (:final %)
                            (assoc % :receive-performed? false)
                            %) history)
        verdict (checker/check (hosted/evidence-checker nodes :partition 2 1 :sqs-standard)
                               {} retry-only {})]
    (is (false? (:valid? verdict)))
    (is (= (set nodes) (set (map first (:missing-final-reads verdict)))))))

(deftest filesystem-faults-use-real-managed-mounts
  (doseq [[adapter mode] [[:filesystem-overwrite :overwrite] [:filesystem-rename :rename]]
          fault [:partition :kill :pause]]
    (let [test (hosted/hosted-fault-test (assoc opts :adapter adapter :faults [fault]))]
      (is (= "/mnt/elastickv" (get-in test [:db :opts :filesystem-mount])))
      (is (= (zipmap nodes (repeat "/mnt/elastickv")) (get-in test [:client :delegate :node->mount-dir])))
      (is (= mode (:write-mode test)))
      (is (nil? (:local test)))
      (is (some? (get-in test [:checker :checkers :consistency :checkers :elle]))))))

(deftest managed-grpc-clients-follow-the-configured-listener-port
  (doseq [adapter [:grpc-raw :grpc-transactional]]
    (let [test (hosted/hosted-fault-test (assoc opts :adapter adapter :grpc-port 51515))]
      (is (= 51515 (get-in test [:db :opts :grpc-port])))
      (is (= (zipmap nodes (repeat 51515)) (get-in test [:client :delegate :node->port])))
      (is (= "n1=n1:51515,n2=n2:51515,n3=n3:51515"
             (get-in test [:db :opts :bootstrap-members]))))))

(deftest managed-filesystem-has-no-mode-option
  (doseq [adapter [:filesystem-overwrite :filesystem-rename]
          fault [:partition :kill :pause]]
    (let [test (hosted/hosted-fault-test (assoc opts :adapter adapter :faults [fault]))]
      (is (= "/mnt/elastickv" (get-in test [:db :opts :filesystem-mount])))
      (is (not (contains? (get-in test [:db :opts]) :filesystem-strict)))
      (is (not (contains? test :filesystem-strict)))))
  (doseq [adapter [:redis :dynamodb :s3 :grpc-raw :grpc-transactional :sqs-standard :sqs-htfifo]]
    (is (not (contains? (get-in (hosted/hosted-fault-test (assoc opts :adapter adapter)) [:db :opts])
                        :filesystem-strict)))))

(deftest hosted-filesystem-rejects-the-removed-mode-option
  (doseq [value [true false]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"filesystem-strict option has been removed"
                         (hosted/hosted-fault-test (assoc opts :adapter :filesystem-overwrite :filesystem-strict value))))))


(deftest filesystem-setup-with-unconfirmed-exit-is-not-retried-by-hosted-client
  (doseq [failure [(java.io.IOException. "SSH response lost")
                   (java.io.InterruptedIOException. "SSH interrupted")
                   (ex-info "remote command outcome unknown" {:type "OperationOutcomeUnknown"})]]
    (let [calls (atom 0)
          base (:client (filesystem/filesystem-register-workload
                          {:key-count 2 :max-retries 3 :node->mount-dir {"n1" "/mount"}}))
          delegate (client/open! base {} "n1")]
      (with-redefs-fn
        {#'filesystem/remote-exec!
         (fn [& _]
           (if (= 1 (swap! calls inc)) (throw failure) ""))}
        (fn []
          (let [result (try (hosted/setup-client! delegate {})
                            (catch Exception e e))]
            (is (instance? clojure.lang.ExceptionInfo result))
            (is (= :elastickv.filesystem-workload/seed-outcome-unknown (:type (ex-data result))))
            (is (identical? failure (ex-cause result))))
          (is (= 1 @calls))
          (is (false? @(:setup-state base))))))))

(defn- recovery-result [adapter actions observations]
  (let [faults (filter #(= :nemesis (:process %)) (good-history :pause))
        finals (for [[i [node observed]] (map-indexed vector observations)]
                 {:type :ok :final true :node node :index (+ 2535 i) :process i
                  :f (if (= :redis adapter) :txn :read) :value observed})]
    (checker/check (hosted/evidence-checker nodes :pause 0 1 adapter)
                   {} (concat actions faults finals) {})))

(deftest pause-recovery-catches-both-lost-appends-in-one-exec
  ;; #1653, reduced to the two conflicting operations. The recorded EXEC
  ;; succeeded on n1 even though the final rows omitted both appends.
  (let [invoke {:index 2502 :process 26 :type :invoke :f :txn :value [[:append 59 24]]}
        multi {:index 2503 :process 51 :type :invoke :f :txn
               :value [[:append 59 25] [:r 46 nil] [:r 60 nil] [:append 60 34]]}
        a (vec (concat (range 1 23) [26 23 24]))
        b (vec (concat (range 1 32) [36 37 33]))
        events [invoke multi
                (assoc invoke :index 2512 :type :ok :node "n3")
                (assoc multi :index 2513 :type :ok :node "n1" :exec-lengths {0 25, 3 35}
                             :value [[:append 59 25] [:r 46 [1]] [:r 60 b] [:append 60 34]])]
        check (fn [rows]
                (recovery-result :redis events
                                 (map vector nodes (for [[x y] rows] [[:r 46 [1]] [:r 59 x] [:r 60 y]]))))
        lost [(into a [27 28 29]) (into b [32 35])]
        good [(into (pop a) [25 24 27 28 29]) (into b [34 32 35])]
        bad (check (repeat lost))
        witness (:recovery-witness bad)]
    (is (empty? (:missing-final-reads bad)))
    (is (false? (:valid? bad)))
    (is (= 6 (:disagreements witness)))
    (is (= (set (for [n nodes k [59 60]] [n k 2513]))
           (set (map (juxt :node :key :write-index) (:examples witness)))))
    (is (true? (:valid? (check (repeat good)))))
    (is (= 2 (get-in (check [good lost good]) [:recovery-witness :disagreements])))
    (testing "nonadjacent EXEC slots retain their original position"
      (let [misplaced [(first good) (into b [32 34 35])]
            result (check [good misplaced good])
            witness (:recovery-witness result)]
        (is (false? (:valid? result)))
        (is (= 1 (:disagreements witness)))
        (is (= [{:node "n2" :key 60 :write-index 2513 :slot 3 :reason :wrong-position}]
               (mapv #(select-keys % [:node :key :write-index :slot :reason])
                     (:examples witness))))))))

(defn- raw-write [process index token]
  (let [op {:type :invoke :process process :f :write :index index
            :value (independent/tuple 69 token)}]
    [op (assoc op :type :ok :index (inc index))]))

(defn- raw-recovery [events values]
  (recovery-result :grpc-raw events
                   (map vector nodes (map #(independent/tuple 69 %) values))))

(deftest raw-recovery-requires-the-last-ordered-write
  ;; #1584: the second write started after the first acknowledgement.
  (let [[i3 w3] (raw-write 1 1877 3)
        [i4 w4] (raw-write 2 1884 4)
        events [i3 (assoc w3 :node "n2") i4 (assoc w4 :index 1900 :node "n3")]
        verdict (raw-recovery events [3 3 3])]
    (is (false? (:valid? verdict)))
    (is (= 3 (get-in verdict [:recovery-witness :disagreements])))
    (is (= #{1900} (set (map :write-index (get-in verdict [:recovery-witness :examples])))))
    (is (true? (:valid? (raw-recovery events [4 4 4]))))
    (is (false? (:valid? (raw-recovery events [4 nil 4]))))
    (testing "use operation order even when values decrease and a later write fails"
      (let [[i w] (raw-write 2 1904 0)
            [attempt fail] (raw-write 3 1906 5)
            history (concat events [i w attempt (assoc fail :type :fail)])]
        (is (true? (:valid? (raw-recovery history [0 0 0]))))
        (is (false? (:valid? (raw-recovery history [0 4 0]))))))))

(deftest raw-recovery-leaves-uncertain-orders-to-the-register-checker
  (let [[i a] (raw-write 1 1 3)
        [j b] (raw-write 2 3 4)]
    (doseq [events [[i j a b] [i j b a] [i a j]
                    [i a j (assoc b :type :info)]
                    ;; A timeout can still take effect after a later success.
                    [i (assoc a :type :info) j b]]]
      (let [result (raw-recovery events [3 3 3])]
        (is (true? (:valid? result)))
        (is (= 1 (get-in result [:recovery-witness :uncertain-keys])))
        (is (zero? (get-in result [:recovery-witness :ordered-keys] -1)))))))

(deftest recovery-checks-position-and-multiplicity-without-assuming-timeouts-failed
  (let [write {:type :ok :f :txn :process 0 :index 2 :value [[:append 12 7] [:append 0 7]]
               :exec-lengths {0 2, 1 1}}
        timeout {:type :info :f :txn :process 1 :value [[:append 12 9]]}
        check (fn [op row]
                (recovery-result :redis [timeout op]
                                 (for [n nodes] [n [[:r 0 [7]] [:r 12 row]]])))
        ok (check write [9 7])]
    (is (true? (:valid? ok)))
    (is (= 2 (get-in ok [:recovery-witness :acknowledged-appends])))
    (doseq [[items reason] [[nil :missing] [[] :missing] [[9 7 7] :duplicate]
                            [[7 9] :wrong-position] [[7] :wrong-position]]]
      (let [r (check write items)]
        (is (false? (:valid? r)))
        (is (= [reason reason reason] (mapv :reason (get-in r [:recovery-witness :examples]))))))
    (doseq [length [0 -1 nil Long/MAX_VALUE]]
      (is (false? (:valid? (check (assoc-in write [:exec-lengths 0] length) [9 7])))))))

(deftest recovery-checks-every-observation-and-limits-the-diagnostic
  (let [history (good-history :pause)
        extra (assoc (last history) :value [[:r 0 [1 1]]] :error "not for diagnostics")
        result (check-history :pause (concat history (repeat 17 extra)))
        witness (:recovery-witness result)]
    (is (false? (:valid? result)))
    (is (= 17 (:disagreements witness)))
    (is (= 10 (count (:examples witness))))
    (is (every? #(= #{:node :key :write-index :slot :read-index :reason} (set (keys %)))
                (:examples witness)))))

(deftest raw-recovery-isolates-ambiguous-keys
  (let [[i w] (raw-write 0 1 3)
        pending (assoc i :process 1 :index 3 :value (independent/tuple 70 4))
        rows (for [node nodes k [69 70]] [node (independent/tuple k 1)])
        r (recovery-result :grpc-raw [i w pending] rows)]
    (is (false? (:valid? r)))
    (is (= 1 (get-in r [:recovery-witness :uncertain-keys])))
    (is (= 1 (get-in r [:recovery-witness :ordered-keys])))
    (is (= [69 69 69] (mapv :key (get-in r [:recovery-witness :examples]))))))

(deftest raw-recovery-checks-every-ordered-key
  (let [values {69 3, 70 4}
        events (mapcat (fn [[process [k v]]]
                         (map #(assoc % :value (independent/tuple k v))
                              (raw-write process (* 2 process) v)))
                       (map-indexed vector (sort-by key values)))
        check (fn [stale-key]
                (recovery-result
                  :grpc-raw events
                  (for [node nodes [k v] (sort-by key values)]
                    [node (independent/tuple k (if (= k stale-key) 0 v))])))]
    (doseq [stale-key [nil 69 70]]
      (testing (str "stale key " stale-key)
        (let [result (check stale-key)
              witness (:recovery-witness result)]
          (is (empty? (:missing-final-reads result)))
          (is (= (nil? stale-key) (:valid? result)))
          (is (= 2 (:ordered-keys witness)))
          (is (= 0 (:uncertain-keys witness)))
          (is (= (if stale-key 3 0) (:disagreements witness)))
          (is (= (if stale-key (set (for [node nodes] [node stale-key])) #{})
                 (set (map (juxt :node :key) (:examples witness))))))))))

(deftest rotated-acknowledgements-require-final-reads-even-in-completion-only-histories
  (let [history (good-history :pause)
        ack {:type :ok :f :txn :process 1 :value [[:append 12 3]]}
        r (check-history :pause (cons ack history))]
    (is (false? (:valid? r)))
    (is (= (set (for [n nodes] [n 12])) (set (:missing-final-reads r)))))
  (let [r (recovery-result :grpc-raw [(second (raw-write 1 10 2))]
                           (for [n nodes] [n (independent/tuple 0 nil)]))]
    (is (false? (:valid? r)))
    (is (= (set (for [n nodes] [n 69])) (set (:missing-final-reads r))))))

(deftest raw-recovery-does-not-order-completion-only-writes
  (let [first-write (second (raw-write 1 10 3))
        second-write (second (raw-write 2 12 4))]
    (testing "response order alone does not order two writes"
      (let [result (raw-recovery [first-write second-write] [3 3 3])
            witness (:recovery-witness result)]
        (is (empty? (:missing-final-reads result)))
        (is (true? (:valid? result)))
        (is (= 1 (:uncertain-keys witness)))
        (is (= 0 (:ordered-keys witness)))
        (is (= 0 (:disagreements witness)))))
    (testing "a single completion-only write still fixes the final value"
      (let [result (raw-recovery [first-write] [3 3 3])
            witness (:recovery-witness result)]
        (is (true? (:valid? result)))
        (is (= 0 (:uncertain-keys witness)))
        (is (= 1 (:ordered-keys witness)))
        (is (= 0 (:disagreements witness))))
      (let [result (raw-recovery [first-write] [3 2 3])
            witness (:recovery-witness result)]
        (is (false? (:valid? result)))
        (is (= 1 (:disagreements witness)))
        (is (= ["n2"] (mapv :node (:examples witness))))))))

(deftest raw-recovery-requires-completion-before-the-final-phase
  (let [[invoke completion] (raw-write 3 1 3)
        faults (filter #(= :nemesis (:process %)) (good-history :pause))
        read-invoke {:type :invoke :process 0 :f :read :final true
                     :value (independent/tuple 69 nil)}
        read-ok (assoc read-invoke :type :ok :node "n1")
        remaining (for [[process node] [[1 "n2"] [2 "n3"]]]
                    {:type :ok :process process :f :read :final true :node node
                     :value (independent/tuple 69 3)})
        check (fn [events]
                (checker/check (hosted/evidence-checker nodes :pause 0 1 :grpc-raw)
                               {} (concat faults events remaining) {}))]
    (testing "a write completing during final reads leaves the key uncertain"
      (doseq [events [[invoke read-invoke read-ok completion]
                      [invoke read-invoke completion read-ok]]]
        (let [result (check events)
              witness (:recovery-witness result)]
          (is (true? (:valid? result)))
          (is (= 0 (:ordered-keys witness)))
          (is (= 1 (:uncertain-keys witness)))
          (is (= 0 (:disagreements witness))))))
    (testing "a completion before the first final invocation fixes the value"
      (let [result (check [invoke completion read-invoke read-ok])
            witness (:recovery-witness result)]
        (is (false? (:valid? result)))
        (is (= 1 (:ordered-keys witness)))
        (is (= 0 (:uncertain-keys witness)))
        (is (= 1 (:disagreements witness)))
        (is (= ["n1"] (mapv :node (:examples witness))))))))

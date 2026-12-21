(ns elastickv.redis-zset-safety-workload
  "Jepsen workload verifying stronger safety properties of elastickv's
  Redis ZSet (sorted set) implementation under faults.

  Beyond the simple visibility check in redis-zset-workload, this workload
  exercises score correctness, ordering, range queries, phantom-member
  freedom, and atomicity of compound ZSet mutations by using a custom,
  model-based Checker.

  Operations (all target a single well-known key):

    {:f :zadd          :value [member score]}   ZADD key score member
    {:f :zincrby       :value [member delta]}   ZINCRBY key delta member
    {:f :zrem          :value member}           ZREM key member
    {:f :zrange-all}                            ZRANGE key 0 -1 WITHSCORES
    {:f :zrangebyscore :value [lo hi]}          ZRANGEBYSCORE key lo hi WITHSCORES

  Semantics checked (see `zset-safety-checker`):

  1. Score correctness: the score of any member observed by a :zrange-all
     read must match the model's latest committed score for that member,
     OR must match a score written by an operation that is concurrent with
     the read (we cannot linearize concurrent writes to the same member,
     so any such \"in-flight\" value is permitted).
  2. Order preservation: the result of :zrange-all must be sorted by
     (score ascending, member lexicographically ascending).
  3. ZRANGEBYSCORE correctness: every member in a score-range read must
     have a latest committed (or concurrent) score within [lo, hi]; and
     every model member with a score in [lo, hi] must either be present
     or be subject to a concurrent mutation.
  4. No phantom members: every member observed by a read must have been
     introduced by some successful (or in-flight) operation.
  5. Atomicity: there is no explicit \"partial\" state to probe from the
     client, but the checker treats every :ok operation as atomic — any
     visible inconsistency (member present with no matching op, score
     disagreeing with any known write, etc.) is reported."
  (:require [elastickv.history-windows :as windows]
            [clojure.string :as str]
            [clojure.tools.logging :refer [warn]]
            [elastickv.cli :as cli]
            [elastickv.db :as ekdb]
            [jepsen.db :as jdb]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [net :as net]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.control :as control]
            [jepsen.nemesis :as nemesis]
            [jepsen.nemesis.combined :as combined]
            [jepsen.os :as os]
            [jepsen.os.debian :as debian]
            [knossos.linear :as linear]
            [knossos.model :as model]
            [knossos.search :as search]
            [taoensso.carmine :as car]))

;; ---------------------------------------------------------------------------
;; Constants
;; ---------------------------------------------------------------------------

(def ^:private zset-key "jepsen-zset-safety")

(def default-nodes ["n1" "n2" "n3" "n4" "n5"])

;; Keep the default universe small for contention. Scheduled long runs use a
;; larger universe so an indeterminate mutation cannot join too many later
;; operations for the same member into one bounded search batch.
(def ^:private default-member-count 16)

(defn- member-universe [member-count]
  (mapv #(str "m" %) (range member-count)))

;; ---------------------------------------------------------------------------
;; Client
;; ---------------------------------------------------------------------------

(defn- parse-double-safe
  "Parse a Redis score string into a Double. Redis serializes infinite
  scores as \"inf\" / \"+inf\" / \"-inf\", which Java's Double/parseDouble
  does not accept (it expects \"Infinity\" / \"-Infinity\"). Handle both
  encodings so the checker doesn't throw on infinite ZSET scores."
  [s]
  (let [raw   (if (bytes? s) (String. ^bytes s "UTF-8") (str s))
        lower (str/lower-case raw)]
    (cond
      (or (= lower "inf") (= lower "+inf") (= lower "infinity") (= lower "+infinity"))
      Double/POSITIVE_INFINITY

      (or (= lower "-inf") (= lower "-infinity"))
      Double/NEGATIVE_INFINITY

      :else
      (Double/parseDouble raw))))

(defn- coerce-zincrby-score
  "Carmine's ZINCRBY reply is normally a score string, but under error /
  timeout / protocol edge cases it may be nil, a numeric value, or
  something else entirely. Stringifying nil produces \"nil\", which
  parse-double-safe would then hand to Double/parseDouble and throw.
  Explicitly classify the response so the invoke! path can record
  :unknown-response as :info instead of masking it in a catch-all.

  Returns one of:
    [:ok   (double score)]
    [:nil]                    ; nil response
    [:error <string>]         ; Carmine error reply
    [:unexpected <value>]     ; anything else"
  [response]
  (cond
    (nil? response)
    [:nil]

    (number? response)
    [:ok (double response)]

    (or (string? response) (bytes? response))
    (try
      [:ok (parse-double-safe response)]
      (catch NumberFormatException _
        [:unexpected response]))

    ;; Carmine surfaces Redis error replies as exceptions by default,
    ;; but some codepaths wrap them in an ex-info / Throwable value.
    (instance? Throwable response)
    [:error (or (.getMessage ^Throwable response) (str response))]

    :else
    [:unexpected response]))

(defn- coerce-zrem-count
  "Carmine's ZREM reply is normally a Long (count of removed members),
  but under protocol edge cases / Carmine versions / RESP2 vs RESP3
  differences it can also arrive as a numeric string (\"1\") or raw
  bytes. Blindly calling `(long reply)` on those forms throws
  ClassCastException, which would fall through to the general exception
  handler and mask the real signal.

  Returns a non-negative long count. Unparseable or unexpected values
  are treated as 0 (i.e. \"nothing removed\") so the op still resolves
  as :ok. Nil replies are classified by invoke! before this helper is
  called because a missing reply means the remove may have reached Redis.
  "
  [response]
  (cond
    (number? response)
    (long response)

    (string? response)
    (try
      (Long/parseLong ^String response)
      (catch NumberFormatException _ 0))

    (bytes? response)
    (try
      (Long/parseLong (String. ^bytes response "UTF-8"))
      (catch NumberFormatException _ 0))

    :else
    0))

(defn- parse-withscores
  "Carmine returns a flat [member score member score ...] vector for
  ZRANGE WITHSCORES. Convert to a sorted vector of [member (double score)]
  preserving server-returned order (score ascending, then member).

  Throws on nil or odd-length payloads: a nil WITHSCORES reply or a reply
  with a dangling member is a protocol violation and this workload is meant
  to surface exactly that kind of anomaly, not silently drop evidence."
  [flat]
  (when (nil? flat)
    (throw (ex-info "WITHSCORES reply is nil"
                    {:payload flat})))
  (when (odd? (count flat))
    (throw (ex-info "WITHSCORES reply has odd element count"
                    {:count (count flat)
                     :payload flat})))
  (->> flat
       (partition 2)
       (mapv (fn [[m s]]
               [(if (bytes? m) (String. ^bytes m "UTF-8") (str m))
                (parse-double-safe s)]))))

(defn- zincrby!
  "Executes a ZINCRBY against conn-spec and returns Carmine's raw reply
  (normally a score string). Extracted so tests can stub the Redis call
  without going through the `car/wcar` macro."
  [conn-spec key delta member]
  (car/wcar conn-spec (car/zincrby key (double delta) member)))

(defn- zrem!
  "Executes a ZREM against conn-spec and returns Carmine's raw reply
  (normally an integer count of removed members). Extracted so tests
  can stub the Redis call without going through the `car/wcar` macro."
  [conn-spec key member]
  (car/wcar conn-spec (car/zrem key member)))

(defrecord ElastickvRedisZSetSafetyClient [node->port conn-spec]
  client/Client

  (open! [this test node]
    (let [port (get node->port node 6379)
          host (or (:redis-host test) (name node))]
      (assoc this :conn-spec {:pool {} :spec {:host host
                                              :port port
                                              :timeout-ms 2000}})))

  (close! [this _test] this)

  (setup! [this _test]
    ;; Hard-fail when :conn-spec is missing after open!. Silently (or
    ;; even loudly) proceeding would leave stale data from a previous
    ;; run under zset-key and risk false-positive checker results from
    ;; that dirty state. Better to abort the run and surface the
    ;; configuration problem.
    (let [cs (or (:conn-spec this)
                 (throw (ex-info
                          (str "ZSet safety setup! cannot clear prior state:"
                               " :conn-spec is missing on client (open! did"
                               " not populate it). Aborting to avoid running"
                               " against stale data under " zset-key ".")
                          {:type ::missing-conn-spec
                           :zset-key zset-key})))]
      ;; The cleanup DEL MUST succeed. If it fails (connection refused,
      ;; Redis error reply, timeout, whatever), stale data from a prior
      ;; run survives under zset-key and can produce false-positive
      ;; safety verdicts in the checker. Log loudly AND re-throw so
      ;; Jepsen aborts the run instead of silently running against
      ;; dirty state.
      (try
        (car/wcar cs (car/del zset-key))
        (catch Throwable t
          (warn t "ZSet safety setup! DEL failed -- aborting to avoid stale data")
          (throw (ex-info
                   (str "ZSet safety setup! failed to clear prior state at "
                        zset-key ": " (or (.getMessage t) (str t))
                        ". Refusing to run against potentially stale data.")
                   {:type ::cleanup-failed
                    :zset-key zset-key}
                   t)))))
    this)

  (teardown! [this _test] this)

  (invoke! [_ _test op]
    (let [cs conn-spec]
      (try
        (case (:f op)
          :zadd
          (let [[member score] (:value op)]
            (car/wcar cs (car/zadd zset-key (double score) member))
            (assoc op :type :ok))

          :zincrby
          (let [[member delta] (:value op)
                new-score (zincrby! cs zset-key delta member)
                [tag v]   (coerce-zincrby-score new-score)]
            (case tag
              :ok         (assoc op :type :ok :value [member v])
              :nil        (do (warn (str "ZSet safety ZINCRBY returned nil for " member))
                              (assoc op :type :info
                                        :error :nil-response))
              :error      (do (warn (str "ZSet safety ZINCRBY returned error reply: " v))
                              (assoc op :type :info
                                        :error {:kind :error-response
                                                :message v}))
              :unexpected (do (warn (str "ZSet safety ZINCRBY returned unexpected reply: " (pr-str v)))
                              (assoc op :type :info
                                        :error {:kind :unexpected-response
                                                :value (pr-str v)}))))

          :zrem
          (let [member (:value op)
                ;; Carmine normally returns an integer count. Guard
                ;; against nil / missing reply (protocol edge, closed
                ;; connection, etc.) AND against non-numeric shapes
                ;; (string "1", raw bytes) that some Carmine versions
                ;; or RESP3 codepaths surface. A naked `(long reply)`
                ;; would NPE on nil and ClassCastException on
                ;; string/bytes, falling through to the general
                ;; Exception handler and masking the real signal.
                removed (zrem! cs zset-key member)]
            (if (nil? removed)
              (do (warn (str "ZSet safety ZREM returned nil for " member))
                  (assoc op :type :info
                            :error :nil-response))
              (let [n (coerce-zrem-count removed)]
                (assoc op :type :ok :value [member (pos? n)]))))

          :zrange-all
          (let [flat (car/wcar cs (car/zrange zset-key 0 -1 "WITHSCORES"))]
            (try
              (assoc op :type :ok :value (parse-withscores flat))
              (catch Throwable t
                (warn t "ZSet safety ZRANGE returned malformed WITHSCORES payload")
                (assoc op :type :ok
                          :value {:malformed? true
                                  :error (or (.getMessage ^Throwable t) (str t))
                                  :payload flat}))))

          :zrangebyscore
          (let [[lo hi] (:value op)
                flat (car/wcar cs (car/zrangebyscore zset-key
                                                     (double lo)
                                                     (double hi)
                                                     "WITHSCORES"))]
            (try
              (assoc op :type :ok :value {:bounds [lo hi]
                                          :members (parse-withscores flat)})
              (catch Throwable t
                (warn t "ZSet safety ZRANGEBYSCORE returned malformed WITHSCORES payload")
                (assoc op :type :ok
                          :value {:bounds [lo hi]
                                  :malformed? true
                                  :error (or (.getMessage ^Throwable t) (str t))
                                  :payload flat})))))
        (catch Throwable t
          (warn t (str "ZSet safety op failed: " (:f op)))
          (assoc op :type :info :error (or (.getMessage ^Throwable t) (str t))))))))

;; ---------------------------------------------------------------------------
;; Generator
;; ---------------------------------------------------------------------------

(defn- rand-member [members] (rand-nth members))

(defn- gen-op [members]
  (let [roll (rand)]
    (cond
      (< roll 0.35)
      {:f :zadd :value [(rand-member members) (double (- (rand-int 200) 100))]}

      (< roll 0.55)
      {:f :zincrby :value [(rand-member members)
                           (double (- (rand-int 20) 10))]}

      (< roll 0.65)
      {:f :zrem :value (rand-member members)}

      (< roll 0.90)
      {:f :zrange-all}

      :else
      (let [a (- (rand-int 200) 100)
            b (- (rand-int 200) 100)]
        {:f :zrangebyscore :value [(double (min a b)) (double (max a b))]}))))

(defn- op-generator [members]
  (reify gen/Generator
    (op [this test ctx]
      [(gen/fill-in-op (gen-op members) ctx) this])
    (update [this _ _ _] this)))

;; ---------------------------------------------------------------------------
;; Checker
;; ---------------------------------------------------------------------------

(defn- sorted-by-score-then-member?
  "Validates the zset invariant: (score, member) ascending, strict."
  [entries]
  (loop [prev nil
         es entries]
    (cond
      (empty? es) true
      (nil? prev) (recur (first es) (rest es))
      :else
      (let [[pm ps] prev
            [cm cs] (first es)]
        (cond
          (< ps cs) (recur (first es) (rest es))
          (> ps cs) false
          ;; equal score: members must be strictly lexicographically ordered
          (neg? (compare pm cm)) (recur (first es) (rest es))
          :else false)))))

(defn- index-by-time
  "Return a vector of ops sorted by :index."
  [ops]
  (vec (sort-by :index ops)))

(defn- pair-invokes-with-completions
  "Returns a sequence of {:invoke inv :complete cmp} pairs for each
  completed op (ok/fail/info). Invokes without a matching completion are
  paired with nil (still in flight at history end)."
  [history]
  (let [by-process (group-by :process history)]
    (mapcat
      (fn [[_p ops]]
        (let [ops (index-by-time ops)]
          (loop [ops ops acc []]
            (if (empty? ops) acc
              (let [[o & rest-ops] ops]
                (cond
                  (= :invoke (:type o))
                  (let [c (first rest-ops)]
                    (if (and c (#{:ok :fail :info} (:type c)))
                      (recur (drop 1 rest-ops) (conj acc {:invoke o :complete c}))
                      (recur rest-ops (conj acc {:invoke o :complete nil}))))
                  :else (recur rest-ops acc)))))))
      by-process)))

(defn- mutation?
  [op]
  (#{:zadd :zincrby :zrem} (:f op)))

(defn- completed-mutation-window
  "For each completed mutation, produce
  {:member m :score s :zrem? bool? :invoke-idx i :complete-idx j :type t}.
  - :zadd: :score is the requested score (always known).
  - :zincrby: when :ok, :score is the server-returned final score. When
    :info or pending, :score is nil but :delta is still used to enumerate
    the possible resulting scores from each admissible prior state.
  - :zrem: :removed? is the boolean returned by ZREM (true iff the
    member existed). A no-op ZREM (returns 0) does NOT mutate state, so
    the model must not treat it as a deletion.
  :info / :pending mutations are still emitted so concurrent windows
  account for their possible effect."
  [pairs]
  (keep
    (fn [{:keys [invoke complete]}]
      (when (and invoke (mutation? invoke))
        (let [f (:f invoke)
              t (if complete (:type complete) :pending)
              inv-idx (:index invoke)
              ;; An indeterminate response puts no upper bound on server execution.
              cmp-idx (when (#{:ok :fail} t) (:index complete))]
          (case f
            :zadd
            (let [[m s] (:value invoke)]
              {:f :zadd :member m :score (double s)
               :type t :invoke-idx inv-idx :complete-idx cmp-idx})

            :zincrby
            (let [[m _delta] (:value invoke)
                  delta (double _delta)
                  ;; ZINCRBY's resulting score is only knowable from the
                  ;; server reply. For :info/:pending we don't have it.
                  ok? (= :ok t)
                  s (when (and ok? (vector? (:value complete)))
                      (second (:value complete)))]
              {:f :zincrby :member m :delta delta :score (some-> s double)
               :type t :invoke-idx inv-idx :complete-idx cmp-idx})

            :zrem
            (let [m (:value invoke)
                  ;; invoke! returns [member removed?]. For :info we don't
                  ;; know whether the member was removed.
                  removed? (cond
                             (and (= :ok t)
                                  (vector? (:value complete)))
                             (boolean (second (:value complete)))
                             ;; pending / info: assume removal could have
                             ;; happened; the checker treats it as a
                             ;; possibly-concurrent deletion via the
                             ;; concurrent window.
                             :else true)]
              {:f :zrem :member m :score nil
               :zrem? true :removed? removed?
               :type t :invoke-idx inv-idx :complete-idx cmp-idx})))))
    pairs))

(defn- mutations-by-member
  [mutations]
  (group-by :member mutations))

(defn- concurrent?
  "A mutation m is concurrent with a read r iff m's invoke precedes r's
  completion AND m's completion (or end-of-history) follows r's invoke."
  [m read-inv-idx read-cmp-idx]
  (and (<= (:invoke-idx m) read-cmp-idx)
       (or (nil? (:complete-idx m))
           (>= (:complete-idx m) read-inv-idx))))

(def ^:private absent-state {:present? false :score nil})

(defn- score-eq?
  [a b]
  (and (some? a)
       (some? b)
       (<= (Math/abs (- (double a) (double b))) 1.0E-9)))

(defn- apply-mutation-possibilities
  "Apply one mutation to a per-member state, returning every state still
  compatible with the mutation's reply. Empty means the reply is impossible
  from this input state; e.g. ZINCRBY returned a score other than
  previous-score + delta, or ZREM reported a real deletion of an absent
  member."
  [st m]
  (let [st (or st absent-state)]
    (case (:f m)
      :zadd
      #{{:present? true :score (:score m)}}

      :zincrby
      (let [previous-score (if (:present? st) (:score st) 0.0)
            next-score (+ previous-score (:delta m))]
        (if (and (= :ok (:type m)) (some? (:score m)))
          (if (score-eq? next-score (:score m))
            #{{:present? true :score (:score m)}}
            #{})
          #{{:present? true :score next-score}}))

      :zrem
      (cond
        ;; A confirmed no-op ZREM is only compatible with the member
        ;; being absent at the ZREM linearization point. It is not
        ;; deletion evidence, but it is still ordering evidence: if the
        ;; prior state is definitely present, Redis could not have
        ;; returned 0.
        (and (= :ok (:type m)) (false? (:removed? m)))
        (if (:present? st) #{} #{st})

        ;; A confirmed deletion proves the member was present immediately
        ;; before this ZREM in any admissible linearization.
        (and (= :ok (:type m)) (true? (:removed? m)))
        (if (:present? st) #{absent-state} #{})

        ;; :info / pending ZREM may have been skipped, removed a present
        ;; member, or observed the member absent.
        :else
        (if (:present? st) #{st absent-state} #{st})))))

(defn- advance-states
  [states m]
  (set (mapcat #(apply-mutation-possibilities % m) states)))

(defn- concurrent-mutations-for-member
  "All mutations concurrent with the read window that could have taken
  effect. :fail completions are excluded: in Jepsen, :fail means the op
  definitively did NOT execute, so it contributes neither an allowed
  score nor uncertainty about presence. :ok and :info/:pending are
  included (either may be visible to the read)."
  [muts read-inv-idx read-cmp-idx]
  (filter #(and (not= :fail (:type %))
                (concurrent? % read-inv-idx read-cmp-idx))
          muts))

(defn- effective-zrem?
  "True iff this mutation can actually remove the member.
  A completed ZREM with removed? false is a confirmed no-op and must not
  relax required-presence or candidate-absence checks."
  [m]
  (and (= :zrem (:f m))
       (not= false (:removed? m))))

(defn- indeterminate-zadd? [m]
  (and (= :zadd (:f m)) (= :info (:type m))))

(defn- indeterminate-mutation? [m]
  (= :info (:type m)))

(defn- real-time-before?
  "A timed-out mutation has no observed server-side completion."
  [a b]
  (and (not (indeterminate-mutation? a))
       (some? (:complete-idx a))
       (< (:complete-idx a) (:invoke-idx b))))

(defn- unique-mutations
  [muts]
  (->> muts
       (reduce (fn [acc m] (assoc acc (:invoke-idx m) m))
               (sorted-map))
       vals
       vec))

(defn- drop-index
  [v idx]
  (vec (concat (subvec v 0 idx) (subvec v (inc idx)))))

(defn- enabled-indexed
  [remaining]
  (keep-indexed
    (fn [idx m]
      (when-not (some #(and (not (identical? % m))
                            (real-time-before? % m))
                      remaining)
        [idx m]))
    remaining))

(def ^:private ^:dynamic *read-search-exhaustion* nil)

(defn- search-limit! [budget limit]
  (let [data {:reason ::search-limit :kind :inconclusive-zadd-history
              :cause :read-search-budget-exhausted :budget budget :limit limit}]
    (when *read-search-exhaustion* (reset! *read-search-exhaustion* data))
    (throw (ex-info "ZSET linearization search exceeded its budget" data))))

(defn- linearized-batch-states [initial-states items]
  (when (> (count items) 96) (search-limit! :operations 96))
  (let [memo (atom {})]
    (letfn [(step [states remaining]
              (let [k [states remaining]]
                (if (contains? @memo k)
                  (get @memo k)
                  (let [_ (when (>= (count @memo) 8000) (search-limit! :states 8000))
                        result (if (empty? remaining)
                                 states
                                 (reduce
                                   (fn [acc [idx item]]
                                     (let [remaining' (drop-index remaining idx)
                                           applied (advance-states states item)
                                           acc (if (::required? item)
                                                 acc
                                                 (into acc (step states remaining')))]
                                       (if (seq applied)
                                         (into acc (step applied remaining'))
                                         acc)))
                                   #{}
                                   (enabled-indexed remaining)))]
                    (swap! memo assoc k result)
                    result))))]
      (step initial-states items))))

(def ^:private ^:dynamic *read-search-cache* nil)

(defn- linearized-read-states-uncached
  "Only overlapping calls need a joint search. Carry every reachable state
   across the gap between batches. An unknown completion keeps its end open."
  [initial-states required optional]
  (let [items (sort-by :invoke-idx (concat (map #(assoc % ::required? true) required) optional))]
    (loop [states initial-states, xs items]
      (if (or (empty? xs) (empty? states))
        states
        (let [[batch tail]
              (loop [batch [(first xs)], end (or (:complete-idx (first xs)) Long/MAX_VALUE), tail (next xs)]
                (if (and (seq tail) (<= (:invoke-idx (first tail)) end))
                  (recur (conj batch (first tail))
                         (max end (or (:complete-idx (first tail)) Long/MAX_VALUE)) (next tail))
                  [batch tail]))]
          (recur (linearized-batch-states states batch) tail))))))

(defn- linearized-read-states [initial-states required optional]
  (when-let [limit (when *read-search-exhaustion* @*read-search-exhaustion*)]
    (throw (ex-info "ZSET read search already exhausted its budget" limit)))
  (if-let [cache *read-search-cache*]
    (let [key [initial-states (vec required) (vec optional)]]
      (if-some [states (get @cache key)]
        states
        (let [states (linearized-read-states-uncached initial-states required optional)]
          (swap! cache assoc key states)
          states)))
    (linearized-read-states-uncached initial-states required optional)))

(defn- possible-states-for-member
  "Enumerate possible states for one member at a read. `force-required?`
  can promote otherwise-concurrent successful mutations into the read prefix;
  this is used by cross-member prefix checks when another visible mutation
  forces all real-time predecessors into the same read prefix."
  ([mutations-by-m member read-inv-idx read-cmp-idx]
   (possible-states-for-member mutations-by-m
                               member
                               read-inv-idx
                               read-cmp-idx
                               (constantly false)))
  ([mutations-by-m member read-inv-idx read-cmp-idx force-required?]
   (let [muts (get mutations-by-m member [])
         preceding-ok? #(and (= :ok (:type %))
                             (some? (:complete-idx %))
                             (< (:complete-idx %) read-inv-idx))
         required (->> muts
                       (filter #(or (preceding-ok? %)
                                    (and (= :ok (:type %))
                                         (force-required? %))))
                       unique-mutations)
         required-ids (set (map :invoke-idx required))
         required? #(contains? required-ids (:invoke-idx %))
         concurrent (->> (concurrent-mutations-for-member muts
                                                          read-inv-idx
                                                          read-cmp-idx)
                         (remove required?))]
     (linearized-read-states #{absent-state}
                             required
                             concurrent))))

(defn- allowed-scores-for-member
  "Compute the set of states considered valid for `member` by a read
  whose window is [read-inv-idx, read-cmp-idx].

  ZINCRBY replies are state constraints, not standalone allowed scores:
  an :ok reply S is valid only if the immediately preceding score plus
  delta equals S. ZREM true is also ordering evidence: it can only occur
  after some linearized write made the member present. The checker keeps
  those constraints by enumerating the committed tail plus any optional
  :info/pending/concurrent operations in real-time-consistent orders."
  [mutations-by-m member read-inv-idx read-cmp-idx]
  (let [possible-states (possible-states-for-member mutations-by-m
                                                    member
                                                    read-inv-idx
                                                    read-cmp-idx)
        present-states (filter :present? possible-states)
        scores (set (map :score present-states))
        can-be-present? (boolean (seq present-states))
        must-be-present? (boolean (and (seq possible-states)
                                       (every? :present? possible-states)))]
    {:impossible?      (empty? possible-states)
     :scores           scores
     :can-be-present?  (boolean can-be-present?)
     :must-be-present? must-be-present?}))

(defn- score-definitely-in-range?
  "True iff the member's committed score is definitively in [lo, hi]
  for the purposes of completeness: every candidate score is inside the
  range. Used by ZRANGEBYSCORE completeness."
  [scores lo hi]
  (boolean (and (seq scores)
                (every? #(<= lo % hi) scores))))

(defn- duplicate-members
  "Return the set of members that appear more than once in entries."
  [entries]
  (->> entries
       (map first)
       frequencies
       (keep (fn [[m n]] (when (> n 1) m)))
       set))

(defn- without-mutation
  [mutations-by-m target]
  (update mutations-by-m
          (:member target)
          (fn [muts]
            (vec (remove #(= (:invoke-idx %) (:invoke-idx target))
                         muts)))))

(defn- without-mutations
  [mutations-by-m targets]
  (let [ids (set (map :invoke-idx targets))]
    (into {}
          (map (fn [[member muts]]
                 [member (vec (remove #(contains? ids (:invoke-idx %))
                                      muts))]))
          mutations-by-m)))

(defn- mutation-can-produce-score?
  [mutations-by-m m member score read-inv-idx read-cmp-idx]
  (case (:f m)
    :zadd
    (score-eq? (:score m) score)

    :zincrby
    (if (and (= :ok (:type m))
             (some? (:score m)))
      (score-eq? (:score m) score)
      (some (fn [st]
              (some #(and (:present? %)
                          (score-eq? (:score %) score))
                    (apply-mutation-possibilities st m)))
            (possible-states-for-member (without-mutation mutations-by-m m)
                                        member
                                        read-inv-idx
                                        read-cmp-idx)))

    false))

(defn- score-producer?
  [mutations-by-m m member score read-inv-idx read-cmp-idx]
  (and (not= :fail (:type m))
       (= member (:member m))
       (concurrent? m read-inv-idx read-cmp-idx)
       (mutation-can-produce-score? mutations-by-m m member score
                                    read-inv-idx read-cmp-idx)))

(defn- observed-score-requires-mutation?
  [mutations-by-m m member score read-inv-idx read-cmp-idx]
  (and (score-producer? mutations-by-m m member score
                        read-inv-idx read-cmp-idx)
       (let [{:keys [scores can-be-present?]}
             (allowed-scores-for-member (without-mutation mutations-by-m m)
                                        member
                                        read-inv-idx
                                        read-cmp-idx)]
         (or (not can-be-present?)
             (not (contains? scores score))))))

(defn- visible-state?
  [st bounds]
  (and (:present? st)
       (if-let [[lo hi] bounds]
         (<= lo (:score st) hi)
         true)))

(defn- forced-prefix-states
  [mutations-by-m member read-inv-idx read-cmp-idx force-required?]
  (let [states (possible-states-for-member
                 mutations-by-m
                 member
                 read-inv-idx
                 read-cmp-idx
                 force-required?)]
    (when (seq states)
      states)))

(defn- observed-absence-requires-zrem?
  [mutations-by-m m member read-inv-idx read-cmp-idx bounds]
  (and (effective-zrem? m)
       (not= :fail (:type m))
       (= member (:member m))
       (concurrent? m read-inv-idx read-cmp-idx)
       (let [states (possible-states-for-member (without-mutation mutations-by-m m)
                                                member
                                                read-inv-idx
                                                read-cmp-idx)]
         (and (seq states)
              (every? #(visible-state? % bounds) states)))))

(defn- score-change-can-hide-range-member?
  [mutations-by-m m member read-inv-idx read-cmp-idx bounds]
  (and bounds
       (#{:zadd :zincrby} (:f m))
       (not= :fail (:type m))
       (= member (:member m))
       (concurrent? m read-inv-idx read-cmp-idx)
       (let [before-states (possible-states-for-member
                             (without-mutation mutations-by-m m)
                             member
                             read-inv-idx
                             read-cmp-idx)
             after-states (set (mapcat #(apply-mutation-possibilities % m)
                                       before-states))]
         (and (seq before-states)
              (every? #(visible-state? % bounds) before-states)
              (some #(not (visible-state? % bounds)) after-states)))))

(defn- score-change-can-hide-range-member-candidate?
  [mutations-by-m m member read-inv-idx read-cmp-idx bounds]
  (and bounds
       (#{:zadd :zincrby} (:f m))
       (not= :fail (:type m))
       (= member (:member m))
       (concurrent? m read-inv-idx read-cmp-idx)
       (let [before-states (possible-states-for-member
                             (without-mutation mutations-by-m m)
                             member
                             read-inv-idx
                             read-cmp-idx)
             after-states (set (mapcat #(apply-mutation-possibilities % m)
                                       before-states))]
         (and (some #(visible-state? % bounds) before-states)
              (some #(not (visible-state? % bounds)) after-states)))))

(defn- score-anchor-groups
  [mutations-by-m member score read-inv-idx read-cmp-idx]
  (let [producers (->> (get mutations-by-m member)
                       (filterv #(score-producer? mutations-by-m
                                                 %
                                                 member
                                                 score
                                                 read-inv-idx
                                                 read-cmp-idx)))
        required-producers (filterv #(observed-score-requires-mutation?
                                       mutations-by-m
                                       %
                                       member
                                       score
                                       read-inv-idx
                                       read-cmp-idx)
                                    producers)
        group-required? (and (> (count producers) 1)
                             (let [{:keys [scores can-be-present?]}
                                   (allowed-scores-for-member
                                     (without-mutations mutations-by-m producers)
                                     member
                                     read-inv-idx
                                     read-cmp-idx)]
                               (or (not can-be-present?)
                                   (not (contains? scores score)))))]
    (concat
      (map (fn [anchor]
             {:member member
              :score score
              :visible-op (:f anchor)
              :visible-invoke-idx (:invoke-idx anchor)
              :force-required? #(real-time-before? % anchor)})
           required-producers)
      (when group-required?
        [{:member member
          :score score
          :visible-ops (set (map :f producers))
          :visible-invoke-idxs (set (map :invoke-idx producers))
          :force-required? (fn [m]
                             (every? #(real-time-before? m %) producers))}]))))

(defn- absence-anchor-candidate?
  [mutations-by-m m member read-inv-idx read-cmp-idx bounds]
  (and (not= :fail (:type m))
       (= member (:member m))
       (concurrent? m read-inv-idx read-cmp-idx)
       (or (effective-zrem? m)
           (score-change-can-hide-range-member-candidate?
             mutations-by-m
             m
             member
             read-inv-idx
             read-cmp-idx
             bounds))))

(defn- absence-anchor-required?
  [mutations-by-m m member read-inv-idx read-cmp-idx bounds]
  (or (observed-absence-requires-zrem?
        mutations-by-m
        m
        member
        read-inv-idx
        read-cmp-idx
        bounds)
      (score-change-can-hide-range-member?
        mutations-by-m
        m
        member
        read-inv-idx
        read-cmp-idx
        bounds)))

(defn- absence-anchor
  [member anchor]
  {:member member
   :score nil
   :visible-op (:f anchor)
   :visible-invoke-idx (:invoke-idx anchor)
   :force-required? #(real-time-before? % anchor)})

(defn- absence-anchor-groups
  [mutations-by-m member muts read-inv-idx read-cmp-idx bounds]
  (let [candidates (filterv #(absence-anchor-candidate?
                                mutations-by-m
                                %
                                member
                                read-inv-idx
                                read-cmp-idx
                                bounds)
                            muts)
        required-candidates (filterv #(absence-anchor-required?
                                         mutations-by-m
                                         %
                                         member
                                         read-inv-idx
                                         read-cmp-idx
                                         bounds)
                                      candidates)
        group-required? (and (> (count candidates) 1)
                             (let [states (possible-states-for-member
                                            (without-mutations mutations-by-m
                                                               candidates)
                                            member
                                            read-inv-idx
                                            read-cmp-idx)]
                               (and (seq states)
                                    (every? #(visible-state? % bounds)
                                            states))))]
    (concat
      (map #(absence-anchor member %) required-candidates)
      (when group-required?
        [{:member member
          :score nil
          :visible-ops (set (map :f candidates))
          :visible-invoke-idxs (set (map :invoke-idx candidates))
          :force-required? (fn [m]
                             (every? #(real-time-before? m %) candidates))}]))))

(def ^:private missing-observed ::missing-observed)

(defn- read-prefix-errors
  [mutations-by-m entries read-inv-idx read-cmp-idx bounds]
  (let [observed (into {} entries)
        all-mutations (mapcat second mutations-by-m)
        kind (if bounds :fractured-read-prefix-range :fractured-read-prefix)
        score-anchors (mapcat (fn [[member score]]
                                (score-anchor-groups mutations-by-m
                                                     member
                                                     score
                                                     read-inv-idx
                                                     read-cmp-idx))
                              entries)
        absence-anchors (mapcat (fn [[member muts]]
                                  (when-not (contains? observed member)
                                    (absence-anchor-groups mutations-by-m
                                                           member
                                                           muts
                                                           read-inv-idx
                                                           read-cmp-idx
                                                           bounds)))
                                mutations-by-m)
        anchors (concat score-anchors absence-anchors)]
    (->> (for [{:keys [member score force-required? visible-op
                       visible-invoke-idx visible-ops
                       visible-invoke-idxs]} anchors
               predecessor all-mutations
               :let [forced-states (forced-prefix-states mutations-by-m
                                                         (:member predecessor)
                                                         read-inv-idx
                                                         read-cmp-idx
                                                         force-required?)
                     forced-visible-states (filter #(visible-state? % bounds)
                                                   forced-states)
                     observed-score (get observed
                                         (:member predecessor)
                                         missing-observed)]
               :when (and (not= member (:member predecessor))
                          (= :ok (:type predecessor))
                          (force-required? predecessor)
                          (seq forced-states)
                          (if (= missing-observed observed-score)
                            (every? #(visible-state? % bounds) forced-states)
                            (not (some #(score-eq? (:score %) observed-score)
                                       forced-visible-states))))]
           (cond-> {:kind kind
                    :index read-cmp-idx
                    :visible-member member
                    :visible-score score
                    :predecessor-op (:f predecessor)
                    :predecessor-complete-idx (:complete-idx predecessor)}
             visible-op (assoc :visible-op visible-op)
             visible-invoke-idx (assoc :visible-invoke-idx visible-invoke-idx)
             visible-ops (assoc :visible-ops visible-ops)
             visible-invoke-idxs (assoc :visible-invoke-idxs visible-invoke-idxs)

             (= missing-observed observed-score)
             (assoc :omitted-member (:member predecessor))

             (not= missing-observed observed-score)
             (assoc :stale-member (:member predecessor)
                    :observed-predecessor-score observed-score
                    :forced-predecessor-scores (set (map :score forced-visible-states)))

             bounds (assoc :bounds bounds)))
         distinct)))

(defn- entry-map
  [entries]
  (into {} entries))

(defn- member-state-in-read
  [entries-by-member member]
  (if (contains? entries-by-member member)
    {:present? true :score (get entries-by-member member)}
    absent-state))

(defn- read-entries
  [{:keys [invoke complete]}]
  (case (:f invoke)
    :zrange-all (:value complete)
    :zrangebyscore (-> complete :value :members)))

(defn- malformed-read?
  [{:keys [invoke complete]}]
  (case (:f invoke)
    :zrange-all (:malformed? (:value complete))
    :zrangebyscore (:malformed? (:value complete))))

(defn- full-read?
  [{:keys [invoke]}]
  (= :zrange-all (:f invoke)))

(defn- read-bounds
  [{:keys [invoke complete]}]
  (when (= :zrangebyscore (:f invoke))
    (-> complete :value :bounds)))

(defn- read-covers-score?
  [read score]
  (if-let [[lo hi] (read-bounds read)]
    (<= lo score hi)
    true))

(defn- mutation-could-affect-read-gap?
  [m first-read-inv-idx second-read-cmp-idx]
  (and (not= :fail (:type m))
       (<= (:invoke-idx m) second-read-cmp-idx)
       (or (nil? (:complete-idx m))
           (>= (:complete-idx m) first-read-inv-idx))))

(defrecord ZSetMember [states]
  knossos.model.Model
  (step [_ {:keys [f value]}]
    (let [next-states
          (case f
            :read (set (filter (fn [state]
                                 (= (:score value)
                                    (when (visible-state? state (:bounds value))
                                      (:score state))))
                               states))
            ;; Knossos already allows pending invocations to be omitted.
            :mutation (advance-states states value))]
      (if (seq next-states)
        (->ZSetMember next-states)
        (model/inconsistent (str "Cannot apply " f " " (pr-str value)))))))

(defn- projected-operation [f value start end]
  ;; A client can submit another operation after a timed-out mutation while
  ;; the original request is still in flight. Give each operation its own
  ;; process and use the original invocation and completion indices for ordering.
  (cond-> [{:f f :value value :process start :type :invoke :index start}]
    end (conj {:f f :value value :process start :type :ok :index end})))

(defn- check-indeterminate-mutations [member mutations reads]
  (let [writes (for [m mutations :when (not= :fail (:type m))]
                 (projected-operation :mutation m (:invoke-idx m)
                                      (when-not (indeterminate-mutation? m)
                                        (:complete-idx m))))
        observations (for [{:keys [invoke complete entries] :as read} reads]
                       (projected-operation :read
                                            {:score (get entries member) :bounds (read-bounds read)}
                                            (:index invoke) (:index complete)))
        history (sort-by :index (mapcat identity (concat writes observations)))
        analysis (linear/start-analysis (->ZSetMember #{absent-state}) history)
        {:keys [valid? op cause]} (try
                                    (search/run analysis {:time-limit 30000})
                                    (finally (search/abort! analysis :finished)))]
    (case valid?
      true nil
      false {:kind :unstable-read-without-mutation :member member :index (:index op)}
      {:kind :inconclusive-zadd-history :member member :cause cause})))

(defn- comparable-stability-members
  [mutations-by-m first-read second-read first-entries second-entries]
  (if (and (full-read? first-read) (full-read? second-read))
    (set (concat (keys mutations-by-m)
                 (keys first-entries)
                 (keys second-entries)))
    (let [second-members (set (keys second-entries))
          first-members (set (keys first-entries))
          present-in-both (filter second-members (keys first-entries))
          first-only-in-second-scope (keep (fn [[member score]]
                                             (when (and (not (contains? second-members
                                                                        member))
                                                        (read-covers-score?
                                                          second-read
                                                          score))
                                               member))
                                           first-entries)
          second-only-in-first-scope (keep (fn [[member score]]
                                             (when (and (not (contains? first-members
                                                                        member))
                                                        (read-covers-score?
                                                          first-read
                                                          score))
                                               member))
                                           second-entries)]
      (set (concat present-in-both
                   first-only-in-second-scope
                   second-only-in-first-scope)))))

(defn- check-read-stability
  [mutations-by-m read-pairs]
  (let [reads (->> read-pairs
                   (filter (complement malformed-read?))
                   (sort-by #(-> % :invoke :index))
                   (mapv #(assoc % :entries (entry-map (read-entries %)))))
        affected (into {} (filter (fn [[_ mutations]] (some indeterminate-mutation? mutations)))
                       mutations-by-m)
        ;; One search across all observations retains the identities of
        ;; pending mutations. A read cannot reuse a write already linearized by
        ;; another read, even when several requests carry the same score.
        checked (when (seq reads)
                  (keep (fn [[member mutations]] (check-indeterminate-mutations member mutations reads))
                        affected))
        stable-errors
        (for [[idx later] (map-indexed vector reads)
              earlier (subvec reads 0 idx)
              :let [first-cmp-idx (-> earlier :complete :index)
                    second-inv-idx (-> later :invoke :index)]
              :when (< first-cmp-idx second-inv-idx)
              :let [first-inv-idx (-> earlier :invoke :index)
                    second-cmp-idx (-> later :complete :index)
                    first-entries (:entries earlier)
                    second-entries (:entries later)
                    members (comparable-stability-members mutations-by-m earlier later
                                                          first-entries second-entries)]
              member members
              :when (not (contains? affected member))
              :let [first-state (member-state-in-read first-entries member)
                    second-state (member-state-in-read second-entries member)]
              :when (and (not= first-state second-state)
                         (not-any? #(mutation-could-affect-read-gap? % first-inv-idx second-cmp-idx)
                                   (get mutations-by-m member [])))]
          {:kind :unstable-read-without-mutation
           :first-index first-cmp-idx
           :second-index second-cmp-idx
           :member member
           :first-state first-state
           :second-state second-state})]
    (into (vec (distinct stable-errors)) checked)))

(defn- record-bounded-check [errors check!]
  (try (check!)
       (catch clojure.lang.ExceptionInfo e
         (if (= ::search-limit (:reason (ex-data e)))
           (swap! errors conj (dissoc (ex-data e) :reason))
           (throw e))))
  @errors)

(defn- check-zrange-all
  [mutations-by-m {:keys [invoke complete] :as _pair}]
  (let [entries (:value complete)
        inv-idx (:index invoke)
        cmp-idx (:index complete)
        errors (atom [])]
    (if (:malformed? entries)
      [{:kind :malformed-read
        :index cmp-idx
        :error (:error entries)
        :payload (:payload entries)}]
      (record-bounded-check errors (fn []
        ;; 1. Ordering
        (when-not (sorted-by-score-then-member? entries)
          (swap! errors conj {:kind :unsorted
                              :index cmp-idx
                              :entries entries}))
        ;; 1b. No duplicate members: a ZSet read must return each member at
        ;; most once. A duplicate-member result could otherwise satisfy
        ;; ordering and score-membership checks while hiding a real bug.
        (let [dupes (duplicate-members entries)]
          (when (seq dupes)
            (swap! errors conj {:kind :duplicate-members
                                :index cmp-idx
                                :members dupes})))
        ;; 2. For each observed (member,score): validate presence + score.
        ;;    can-be-present? catches both phantoms (member never existed)
        ;;    and stale reads (member committed-removed before the read
        ;;    with no concurrent re-add).
        (doseq [[member score] entries]
          (let [{:keys [scores can-be-present?]}
                (allowed-scores-for-member mutations-by-m member inv-idx cmp-idx)]
            (cond
              (not can-be-present?)
              (swap! errors conj {:kind :unexpected-presence
                                  :index cmp-idx
                                  :member member
                                  :score score})
              (not (contains? scores score))
              (swap! errors conj {:kind :score-mismatch
                                  :index cmp-idx
                                  :member member
                                  :observed score
                                  :allowed scores}))))
        ;; 3. Completeness: model-required members must appear.
        ;;    A member is required-present only if every admissible
        ;;    linearization leaves it present (must-be-present?). This
        ;;    correctly skips members that an :info or concurrent ZREM
        ;;    might have removed before the read.
        (let [observed-members (into #{} (map first) entries)]
          (doseq [member (keys mutations-by-m)
                  :let [allowed (allowed-scores-for-member mutations-by-m member inv-idx cmp-idx)]]
            (if (:impossible? allowed)
              (swap! errors conj {:kind :impossible-mutation-chain
                                  :index cmp-idx
                                  :member member})
              (let [{:keys [must-be-present?]} allowed]
                (when (and must-be-present?
                           (not (contains? observed-members member)))
                  (swap! errors conj {:kind :missing-member
                                      :index cmp-idx
                                      :member member}))))))
        (doseq [error (read-prefix-errors mutations-by-m entries inv-idx cmp-idx nil)]
          (swap! errors conj error))
        @errors)))))

(defn- check-zrangebyscore
  [mutations-by-m {:keys [invoke complete] :as _pair}]
  (let [{:keys [bounds members] :as value} (:value complete)
        [lo hi] bounds
        inv-idx (:index invoke)
        cmp-idx (:index complete)
        errors (atom [])]
    (if (:malformed? value)
      [{:kind :malformed-read-range
        :index cmp-idx
        :bounds bounds
        :error (:error value)
        :payload (:payload value)}]
      (record-bounded-check errors (fn []
        (when-not (sorted-by-score-then-member? members)
          (swap! errors conj {:kind :unsorted-range
                              :index cmp-idx
                              :bounds bounds
                              :members members}))
        (let [dupes (duplicate-members members)]
          (when (seq dupes)
            (swap! errors conj {:kind :duplicate-members-range
                                :index cmp-idx
                                :bounds bounds
                                :members dupes})))
        ;; Observed members must be within bounds AND have a known allowed score.
        (doseq [[member score] members]
          (when (or (< score lo) (> score hi))
            (swap! errors conj {:kind :out-of-range
                                :index cmp-idx
                                :bounds bounds
                                :member member
                                :score score}))
          (let [{:keys [scores can-be-present?]}
                (allowed-scores-for-member mutations-by-m member inv-idx cmp-idx)]
            (cond
              (not can-be-present?)
              (swap! errors conj {:kind :unexpected-presence-range
                                  :index cmp-idx
                                  :member member
                                  :score score})
              (not (contains? scores score))
              (swap! errors conj {:kind :score-mismatch-range
                                  :index cmp-idx
                                  :member member
                                  :observed score
                                  :allowed scores}))))
        ;; Completeness within bounds: a model member must appear only when
        ;; (a) every admissible linearization leaves it present
        ;;     (must-be-present?), AND
        ;; (b) its score is definitively within [lo, hi] across all
        ;;     admissible linearizations.
        (let [observed-members (into #{} (map first) members)]
          (doseq [member (keys mutations-by-m)
                  :let [allowed (allowed-scores-for-member mutations-by-m member inv-idx cmp-idx)]]
            (if (:impossible? allowed)
              (swap! errors conj {:kind :impossible-mutation-chain
                                  :index cmp-idx
                                  :bounds bounds
                                  :member member})
              (let [{:keys [must-be-present? scores]} allowed]
                (when (and must-be-present?
                           (score-definitely-in-range? scores lo hi)
                           (not (contains? observed-members member)))
                  ;; Report the full set of admissible scores (:allowed), not
                  ;; just an arbitrary first element -- picking `(first
                  ;; scores)` on a multi-element set is misleading when
                  ;; concurrent writers leave several linearizations valid.
                  ;; :allowed matches the convention used by the sibling
                  ;; :score-mismatch-range error above. :expected-score is
                  ;; retained (as `(first scores)` for a single-element set,
                  ;; nil otherwise) for backward compatibility with any
                  ;; out-of-tree consumers.
                  (swap! errors conj {:kind :missing-member-range
                                      :index cmp-idx
                                      :bounds bounds
                                      :member member
                                      :allowed scores
                                      :expected-score (when (= 1 (count scores))
                                                        (first scores))}))))))
        (doseq [error (read-prefix-errors mutations-by-m members inv-idx cmp-idx bounds)]
          (swap! errors conj error))
        @errors)))))

(defn- impossible-mutation-reply [mutations]
  (let [{required :ok info :info pending :pending} (group-by :type mutations)]
    (when (empty? (linearized-read-states #{absent-state} required (concat info pending)))
      {:kind :impossible-mutation-reply :member (:member (first mutations))
       :invoke-indices (mapv :invoke-idx mutations)})))

(defn- mutation-reply-errors [mutations]
  (let [errors (atom [])]
    (record-bounded-check errors
                          #(when-let [error (impossible-mutation-reply mutations)]
                             (swap! errors conj error)))))

(defn- range-matches? [db {:keys [f value]}]
  (let [[lo hi] (:bounds value)
        in-range? (if (= :zrange-all f) (constantly true) #(<= lo % hi))
        entries (if (= :zrange-all f) value (:members value))]
    (and (= (if (= :zrange-all f) (count db) (count (filter in-range? (vals db)))) (count entries))
         (every? (fn [[member score]]
                   (let [current (get db member)]
                     (and (some? current)
                          (in-range? current)
                          (== (double current) (double score)))))
                 entries))))

(defn- advance-zset [db remaining [id op]]
  (let [member (:member op)
        next-db (cond
                  (:read op) (when (range-matches? db (:read op)) db)
                  (and (= :zrem (:f op)) (not= :ok (:type op))) (dissoc db member)
                  :else
                  (let [score (get db member)
                        st (if (some? score) {:present? true :score score} absent-state)]
                    (when-let [after (first (apply-mutation-possibilities st op))]
                      (if (:present? after) (assoc db member (:score after)) (dissoc db member)))))]
    (when next-db [next-db (dissoc remaining id)])))

(defn- zset-search-priority [db remaining]
  ;; A full read is a state checkpoint. Try mutations that move a mismatched
  ;; member toward that checkpoint before unrelated open-ended :info writes.
  ;; This only changes DFS order; failed candidates and all alternatives
  ;; remain in the search.
  (let [read (-> remaining first val :read)]
    (if (= :zrange-all (:f read))
      (let [expected (into {} (:value read))
            mismatched (into #{}
                             (filter #(not= (get db %) (get expected %)))
                             (concat (keys db) (keys expected)))]
        (fn [op]
          (let [member (:member op)
                wanted (get expected member)
                current (get db member)
                reaches-target?
                (case (:f op)
                  :zadd (= wanted (:score op))
                  :zincrby (and (some? wanted)
                                (score-eq? wanted (+ (or current 0.0) (:delta op))))
                  :zrem (nil? wanted)
                  false)]
            (cond
              (:read op) 0
              (and (contains? mismatched member) reaches-target?) 1
              (contains? mismatched member) 2
              :else 3))))
      (fn [op] (if (:read op) 0 1)))))

(defn- enabled-read-checkpoint [remaining]
  (let [deadline (ffirst (first remaining))]
    (some (fn [[_ {:keys [start read]}]]
            (when (and read (<= start deadline)) read))
          remaining)))

(defn- read-checkpoint-priority [db read]
  (let [{:keys [f value]} read]
    (if (#{:zrange-all :zrangebyscore} f)
      (let [[lo hi :as bounds] (:bounds value)
            expected (into {} (if bounds (:members value) value))
            project (fn [score]
                      (when (and (some? score) (or (nil? bounds) (<= lo score hi)))
                        score))]
        (fn [op]
          (if (:read op)
            0
            (let [member (:member op)
                  wanted (get expected member)
                  current (get db member)
                  after (case (:f op)
                          :zadd (:score op)
                          :zincrby (+ (or current 0.0) (:delta op))
                          :zrem nil
                          current)]
              (cond
                (= (project current) wanted) 3
                (= (project after) wanted) 1
                :else 2)))))
      (fn [op] (if (:read op) 0 1)))))

(defn- focused-zset-priority [db remaining]
  (let [rank (read-checkpoint-priority db (enabled-read-checkpoint remaining))]
    (fn [op] [(rank op) (if (= :info (:type op)) (- (:start op)) 0)])))

(defn- prefer-confirmed-no-op-removals [priority]
  (fn [db remaining]
    (let [rank (priority db remaining)]
      (fn [op]
        ;; ZREM returned 0 while this member could still be absent. Try it
        ;; before an optional add can make that reply impossible.
        [(if (and (= :zrem (:f op))
                  (= :ok (:type op))
                  (false? (:removed? op))
                  (not (contains? db (:member op))))
           0
           1)
         (rank op)]))))

(defn- advance-focused-zset [db remaining [_ op :as candidate]]
  (let [next-op (-> remaining first val)]
    (when (or (not= Long/MAX_VALUE (:end op))
              (= (:member next-op) (:member op))
              ;; A read may linearize before the earliest pending write
              ;; completes and may need an optional write to another member.
              (when-let [read (enabled-read-checkpoint remaining)]
                (< ((read-checkpoint-priority db read) op) 3)))
      (advance-zset db remaining candidate))))

(defn- zset-witness [mutations reads]
  (let [actions (concat (for [m mutations :when (not= :fail (:type m))]
                          (assoc m :start (:invoke-idx m) :end (or (:complete-idx m) Long/MAX_VALUE)))
                        (for [{:keys [invoke complete]} reads]
                          {:start (:index invoke) :end (:index complete) :read complete}))
        ;; Open-ended :info mutations remain eligible at every later read.
        ;; Budget for those candidates grows with the history, while a cap
        ;; bounds the cost of genuinely inconclusive searches.
        budget (max windows/*candidate-budget* (min 500000 (* 96 (count actions))))]
    (binding [windows/*candidate-budget* budget]
      ;; A restricted search can prove validity by finding a witness. A miss
      ;; must use the full search, since an optional update may be needed by
      ;; a later operation even when it does not help the next one.
      (if (and (some #(= Long/MAX_VALUE (:end %)) actions)
               (binding [windows/*candidate-budget* (min budget 50000)]
                 (true? (windows/serial-witness actions advance-focused-zset :read
                                                (prefer-confirmed-no-op-removals focused-zset-priority)))))
        true
        (windows/serial-witness actions advance-zset :read
                                (prefer-confirmed-no-op-removals zset-search-priority))))))

(defn- check-zset-history
  "Custom Jepsen checker: validates ZSet safety properties using a
  last-writer model combined with a concurrent-write relaxation."
  [history]
  (let [pairs (pair-invokes-with-completions history)
        mutations (completed-mutation-window pairs)
        mutations-by-m (mutations-by-member mutations)
        read-pairs (filter (fn [{:keys [invoke complete]}]
                             (and invoke complete
                                  (= :ok (:type complete))
                                  (#{:zrange-all :zrangebyscore}
                                   (:f invoke))))
                           pairs)
        all-errors (reduce
                     (fn [acc {:keys [invoke] :as pair}]
                       (into acc
                             (case (:f invoke)
                               :zrange-all    (check-zrange-all mutations-by-m pair)
                               :zrangebyscore (check-zrangebyscore mutations-by-m pair))))
                     []
                     read-pairs)
        all-errors (into all-errors (mapcat mutation-reply-errors (vals mutations-by-m)))
        all-errors (if (seq all-errors) all-errors
                       (check-read-stability mutations-by-m read-pairs))
        all-errors (vec (distinct all-errors))
        ;; The per-member search enumerates every reachable state. If that
        ;; enumeration alone exhausts its state budget, one complete ordering
        ;; can still prove the history valid within the separate witness budget.
        state-budget-exhausted? (and (seq all-errors)
                                     (every? #(and (= :read-search-budget-exhausted (:cause %))
                                                   (= :states (:budget %)))
                                             all-errors))
        witness (when (and (seq read-pairs)
                           (or (empty? all-errors) state-budget-exhausted?))
                  (zset-witness mutations read-pairs))
        all-errors (cond
                     (and state-budget-exhausted? (true? witness)) []
                     (and (empty? all-errors) (false? witness))
                     [{:kind :no-consistent-zset-history}]
                     :else all-errors)
        by-kind (group-by :kind all-errors)
        ;; Vacuous-pass guard: if the run produced zero
        ;; successful reads, we have no evidence that the system
        ;; under test actually satisfies ZSet safety -- every op
        ;; may have been downgraded to :info because Redis was
        ;; unreachable or every read timed out. Returning
        ;; `:valid? true` in that case would be a false-green.
        ;; Emit `:valid? :unknown` with a diagnostic reason; the
        ;; cli's `fail-on-invalid!` treats anything other than
        ;; `true` as a failure (see elastickv.cli/fail-on-invalid!).
        no-successful-reads? (zero? (count read-pairs))
        valid? (cond
                 (seq (remove #(= :inconclusive-zadd-history (:kind %)) all-errors)) false
                 (seq all-errors)      :unknown
                 no-successful-reads?  :unknown
                 :else                 witness)]
    (cond-> {:valid? valid?
             :reads  (count read-pairs)
             :mutations (count mutations)
             :error-count (count all-errors)
             :errors-by-kind (into {} (map (fn [[k v]] [k (count v)]) by-kind))
             :first-errors (take 20 all-errors)}
      (= :unknown witness) (assoc :reason :zset-search-limit)
      (and (= :unknown valid?) (seq all-errors)) (assoc :reason :zset-search-limit)
      no-successful-reads?
      (assoc :reason
             (str "No successful :zrange-all / :zrangebyscore reads"
                  " completed -- cannot assert ZSet safety. Likely"
                  " Redis was unreachable or every read timed out;"
                  " re-run against a healthy cluster.")))))

(defn zset-safety-checker []
  (reify checker/Checker
    (check [_ _test history _opts]
      (binding [*read-search-cache* (atom {})
                *read-search-exhaustion* (atom nil)]
        (check-zset-history history)))))

;; ---------------------------------------------------------------------------
;; Workload
;; ---------------------------------------------------------------------------

(defn elastickv-zset-safety-workload
  [opts]
  (let [node->port (or (:node->port opts)
                       (zipmap default-nodes (repeat 6379)))
        client (->ElastickvRedisZSetSafetyClient node->port nil)]
    {:client    client
     :checker   (checker/compose
                  {:zset-safety (zset-safety-checker)
                   :timeline    (timeline/html)})
     :generator (op-generator (member-universe (or (:member-count opts)
                                                  default-member-count)))
     :final-generator (gen/once {:f :zrange-all})}))

(defn elastickv-zset-safety-test
  "Builds a Jepsen test map that drives elastickv's Redis ZSet safety
  workload."
  ([] (elastickv-zset-safety-test {}))
  ([opts]
   (let [nodes       (or (:nodes opts) default-nodes)
         redis-ports (or (:redis-ports opts)
                         (repeat (count nodes) (or (:redis-port opts) 6379)))
         node->port  (or (:node->port opts)
                         (cli/ports->node-map redis-ports nodes))
         local?      (:local opts)
         db          (if local?
                       jdb/noop
                       (ekdb/db {:grpc-port  (or (:grpc-port opts) 50051)
                                 :redis-port node->port
                                 :raft-groups (:raft-groups opts)
                                 :shard-ranges (:shard-ranges opts)
                                 :encryption (:encryption opts)}))
         rate        (double (or (:rate opts) 10))
         time-limit  (or (:time-limit opts) 60)
         faults      (if local?
                       []
                       (cli/normalize-faults (or (:faults opts) [:partition :kill])))
         nemesis-p   (when-not local?
                       (combined/nemesis-package {:db       db
                                                  :faults   faults
                                                  :interval (or (:fault-interval opts) 40)}))
         nemesis-gen (if nemesis-p
                       (:generator nemesis-p)
                       (gen/once {:type :info :f :noop}))
         workload    (elastickv-zset-safety-workload
                       (assoc opts :node->port node->port))]
     (merge workload
            {:name        (or (:name opts) "elastickv-redis-zset-safety")
             :nodes       nodes
             :db          db
             :redis-host  (:redis-host opts)
             :os          (if local? os/noop debian/os)
             :net         (if local? net/noop net/iptables)
             :ssh         (merge {:username             "vagrant"
                                  :private-key-path     "/home/vagrant/.ssh/id_rsa"
                                  :strict-host-key-checking false}
                                 (when local? {:dummy true})
                                 (:ssh opts))
             :remote      control/ssh
             :nemesis     (if nemesis-p (:nemesis nemesis-p) nemesis/noop)
             ;; The inner workload's :final-generator is the trivially-
             ;; serializable (gen/once {:f :zrange-all}) -- a single
             ;; Limit defrecord wrapping a plain map. It round-trips
             ;; through Jepsen 0.3.x's Fressian store cleanly
             ;; (verified at 86 bytes), so we don't override it here.
             :concurrency (or (:concurrency opts) 5)
             :generator   (->> (:generator workload)
                               (gen/nemesis nemesis-gen)
                               (gen/stagger (/ rate))
                               (gen/time-limit time-limit))}))))

;; ---------------------------------------------------------------------------
;; CLI
;; ---------------------------------------------------------------------------

(def zset-safety-cli-opts
  [[nil "--ports PORTS" "Comma-separated Redis ports (per node)."
    :default nil
    :parse-fn (fn [s]
                (->> (str/split s #",")
                     (remove str/blank?)
                     (mapv #(Integer/parseInt %))))]
   [nil "--redis-port PORT" "Redis port applied to all nodes."
    :default 6379
    :parse-fn #(Integer/parseInt %)]
   [nil "--member-count COUNT" "Number of distinct ZSet members."
    :default default-member-count
    :parse-fn #(Integer/parseInt %)
    :validate [pos? "Member count must be positive"]]])

(defn- prepare-zset-safety-opts [options]
  (let [ports (or (:ports options) nil)
        options (cli/parse-common-opts options ports)]
    (assoc options
      :redis-host  (:host options)
      :redis-ports ports
      :redis-port  (:redis-port options))))

(defn -main [& args]
  (cli/run-workload! args
                     (into cli/common-cli-opts zset-safety-cli-opts)
                     prepare-zset-safety-opts
                     elastickv-zset-safety-test))

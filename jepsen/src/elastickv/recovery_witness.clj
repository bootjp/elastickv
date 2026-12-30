(ns elastickv.recovery-witness
  "Independent checks of successful final observations in hosted fault tests."
  (:require [elastickv.history-windows :as windows]))

(defn- summarize [errors]
  (reduce (fn [result error]
            (cond-> (update result :disagreements inc)
              (< (count (:examples result)) 10) (update :examples conj error)))
          {:disagreements 0 :examples []} errors))

(defn- append-error [items counts token length]
  (cond
    (not (contains? counts token)) :missing
    (> (counts token) 1) :duplicate
    (and (not= ::unrecorded length)
         (not (and (integer? length) (<= 1 length (count items))
                   (= token (nth items (dec length))))))
    :wrong-position))

(defn check-appends
  "The list generator uses a unique token per key and append. Timeouts
   may leave additional tokens. EXEC lengths are one-based list positions."
  [writes finals]
  (let [acks (group-by :key
                       (for [op writes
                             [slot [f k token]] (map-indexed vector (:value op))
                             :when (= :append f)]
                         {:key k :token token :write-index (:index op) :slot slot
                          :length (get (:exec-lengths op) slot ::unrecorded)}))
        errors (for [read finals :when (= :txn (:f read))
                     [f k row] (:value read) :when (= :r f)
                     :let [items (when (sequential? row) (vec row))
                           counts (frequencies items)]
                     {:keys [token length write-index slot]} (acks k)
                     :let [reason (append-error items counts token length)]
                     :when reason]
                 {:node (:node read) :key k :write-index write-index :slot slot
                  :read-index (:index read) :reason reason})]
    (assoc (summarize errors) :acknowledged-appends (reduce + (map count (vals acks))))))

(defn- write-key [{:keys [invoke completion]}]
  (first (:value (or invoke completion))))

(defn- ordered-last [writes before]
  ;; A pending or indeterminate write can still take effect after any
  ;; successful write. Its response time does not close its write interval.
  (when (every? #(= :ok (:type (:completion %))) writes)
    (let [last-write (apply max-key :start writes)]
      (when (and (< (:end last-write) before)
                 (or (:invoke last-write) (= 1 (count writes)))
                 (every? #(or (= (:start %) (:start last-write))
                              (< (:end %) (:start last-write)))
                         writes))
        (:completion last-write)))))

(defn check-registers
  "Only a write ordered after every other possible writer fixes the
   final register value. Leave ambiguous keys to the consistency checker."
  [history finals]
  (let [before (or (first (keep-indexed #(when (:final %2) %1) history))
                   (count history))
        by-key (group-by write-key
                         (for [{:keys [invoke completion] :as window} (windows/operations history)
                               :let [op (or invoke completion)]
                               :when (and (= :write (:f op))
                                          (not= :nemesis (:process op))
                                          (not= :fail (:type completion)))]
                           window))
        ordered (into {} (for [[k writes] by-key
                               :let [op (ordered-last writes before)]
                               :when op]
                           [k op]))
        errors (for [read finals :when (= :read (:f read))
                     :let [[k v] (:value read)
                           write (ordered k)]
                     :when (and write (not= v (second (:value write))))]
                 {:node (:node read) :key k :write-index (:index write)
                  :read-index (:index read) :reason :wrong-value})]
    (assoc (summarize errors)
           :ordered-keys (count ordered)
           :uncertain-keys (- (count by-key) (count ordered)))))

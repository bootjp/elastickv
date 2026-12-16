(ns elastickv.history-windows)

(defn operations
  "Pair invocations with outcomes using positions in the original history.
   A pending operation has no completion. Completion-only fixtures use the
   completion position as the earliest observed start."
  [history]
  (let [{:keys [pending done]}
        (reduce (fn [state [index op]]
                  (let [id [(:process op) (:f op)]
                        pending (get-in state [:pending id])]
                    (case (:type op)
                      :invoke (cond-> (assoc-in state [:pending id] {:start index :invoke op})
                                pending (update :done conj pending))
                      (:ok :info :fail)
                      (-> state
                          (update :pending dissoc id)
                          (update :done conj (assoc (or pending {:start index})
                                                    :end index :completion op)))
                      state)))
                {:pending {} :done []}
                (map-indexed vector history))]
    (into done (vals pending))))

(def ^:dynamic *candidate-budget* 50000)
(def ^:dynamic ^:private *remaining-candidates* nil)

(defn consume-candidate! []
  (when (neg? (vswap! *remaining-candidates* dec))
    (throw (ex-info "Candidate budget exhausted" {:reason ::budget}))))

(defn with-shared-budget
  "Nested searches and validation share one candidate limit."
  [search]
  (binding [*remaining-candidates* (or *remaining-candidates* (volatile! *candidate-budget*))]
    (try (search)
         (catch clojure.lang.ExceptionInfo e
           (if (= ::budget (:reason (ex-data e))) :unknown (throw e))))))

(defn serial-execution
  "Search for a single execution of all mandatory actions. The earliest
   outstanding completion bounds the next choice. Optional actions have an
   open deadline and may be omitted once every mandatory action is satisfied.
   Return the action-ID path, false, or :unknown. advance returns the next
   [state remaining-actions], or nil on a mismatch. prefer? changes only
   the order in which eligible candidates are explored."
  ([actions advance] (serial-execution actions advance nil))
  ([actions advance prefer?]
   (let [initial (into (sorted-map) (map (fn [op] [[(:end op) (:start op)] op]) actions))]
     (with-shared-budget
       (fn []
         (loop [todo (list [{} initial []]), visited #{}]
           (if-let [[state remaining path] (first todo)]
             (if (contains? visited [state remaining])
               (recur (rest todo) visited)
               (let [deadline (ffirst (first remaining))]
                 (if (or (nil? deadline) (= Long/MAX_VALUE deadline))
                   path
                   (let [enabled (filter (fn [[_ op]] (<= (:start op) deadline)) remaining)
                         candidates (if prefer?
                                      (sort-by (fn [[_ op]] (if (prefer? op) 0 1)) enabled)
                                      enabled)
                         branches (keep (fn [[id _ :as candidate]]
                                          (consume-candidate!)
                                          (when-let [[next-state next-remaining] (advance state remaining candidate)]
                                            [next-state next-remaining (conj path id)]))
                                        candidates)]
                     (recur (concat branches (rest todo)) (conj visited [state remaining]))))))
             false)))))))

(defn serial-witness
  ([actions advance] (serial-witness actions advance nil))
  ([actions advance prefer?]
   (let [result (serial-execution actions advance prefer?)]
     (if (vector? result) true result))))

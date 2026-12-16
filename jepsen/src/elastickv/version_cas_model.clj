(ns elastickv.version-cas-model
  "One execution must explain every returned value/version and CAS verdict."
  (:require [knossos.linear :as linear]
            [knossos.model :as model]
            [knossos.search :as search]))

(defn- version? [v] (and (integer? v) (pos? v)))

(defn- matches-version? [row version]
  (and row (version? version)
       (if-let [known (:version row)]
         (= version known)
         (and (> version (:floor row))
              (not (contains? (:excluded row) version))))))

(defn- replacement [row call result]
  (let [{:keys [expected value]} call
        version (:version result)]
    (when (and (matches-version? row expected) (integer? value)
               (or (nil? result) (and (version? version) (> version expected)
                                     (= value (:value result)))))
      (if result {:value value :version version}
          {:value value :floor expected :excluded #{}}))))

(defn- observation [row result]
  (cond
    (:error result) nil
    (:missing result)
    (when (nil? row) ::absent)
    :else
    (when (and (= (:value row) (:value result))
               (matches-version? row (:version result)))
      {:value (:value row) :version (:version result)})))

(defrecord Register [rows]
  knossos.model.Model
  (step [_ {:keys [f value]}]
    (let [{:keys [call result]} value
          {:keys [key expected]} call
          row (get rows key)
          next-row
          (case f
            :seed {:value (:value call)
                   :floor (or (:version row) (:floor row) 0) :excluded #{}}
            :cas (replacement row call result)
            :version-read (observation row result)
            :cas-mismatch
            (when (and (version? expected) (or (nil? row) (not= expected (:version row))))
              (cond
                (nil? row) ::absent
                (:version row) row
                :else (update row :excluded conj expected))))]
      (if next-row
        (->Register (if (= ::absent next-row) (dissoc rows key) (assoc rows key next-row)))
        (model/inconsistent (str "No issued version explains " f " " (pr-str value)))))))

(defn- project-operation [start call end result]
  (let [mismatch? (and (= :cas (:f call)) (= :fail (:type result))
                       (= "version-mismatch" (:error result)))
        success? (= :ok (:type result))
        uncertain? (or (nil? result) (= :info (:type result)))]
    (when (or success? mismatch? (and uncertain? (#{:seed :cas} (:f call))))
      (let [op {:process start :f (if mismatch? :cas-mismatch (:f call))
                :value {:call call :result (when success? result)} :index start :type :invoke}]
        (cond-> [op]
          (or success? mismatch?) (conj (assoc op :type :ok :index end)))))))

(defn projected-history [history]
  (let [{:keys [pending operations]}
        (reduce (fn [state [index op]]
                  (if-not (#{:seed :cas :version-read} (:f op))
                    state
                    (let [process (:process op)]
                      (if (= :invoke (:type op))
                        (assoc-in state [:pending process] [index op])
                        (let [[start call] (get-in state [:pending process])]
                          (cond-> (update state :pending dissoc process)
                            call (update :operations into (project-operation start call index op))))))))
                {:pending {} :operations []} (map-indexed vector history))]
    (sort-by :index
             (into operations (mapcat (fn [[_ [start call]]]
                                        (project-operation start call nil nil)) pending)))))

(defn check-history [history]
  (let [analysis (linear/start-analysis (->Register {}) (projected-history history))]
    (try
      (select-keys (search/run analysis {:time-limit 30000}) [:valid? :cause :op])
      (finally (search/abort! analysis :finished)))))

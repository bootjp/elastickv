(ns elastickv.dynamodb-seal-evidence
  "Join a completed seal history to its consistent scans across restart."
  (:gen-class)
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [elastickv.dynamodb-conditions :as conditions]
            [elastickv.elle-checker :as elle]
            [elastickv.history-windows :as windows]))

(defn- require! [condition message]
  (when-not condition (throw (ex-info message {}))))

(defn- check-transfer! [[request response]]
  ;; A Jepsen nemesis records both the request and the response as :info.
  (let [{:keys [from to]} (:value response)]
    (require! (and (every? #(and (= :leader-transfer (:f %)) (= :info (:type %))
                                (nil? (:error %))) [request response])
                   (nil? (:value request))
                   (every? #(and (string? %) (not (str/blank? %))) [from to])
                   (not= from to))
              "Unverified DynamoDB seal leadership transfer")))

(defn- checked-changes [history results]
  (let [leader (:leader-changes results)
        transfers (partition-all 2 (filter #(= :nemesis (:process %)) history))]
    (require! (and (true? (:valid? results)) (true? (:valid? leader))
                   (true? (get-in results [:append :valid?]))
                   (true? (get-in results [:append :conditions :valid?]))
                   (= [] (:failures leader)))
              "A required Jepsen checker did not pass")
    (require! (and (= (:event-count leader) (count history))
                   (= (range (count history)) (map :index history)))
              "Incomplete DynamoDB seal history")
    (doseq [pair transfers] (check-transfer! pair))
    (require! (and (<= 6 (count transfers))
                   (= (count transfers) (:verified-leader-changes leader)))
              "Insufficient or inconsistent leadership changes")
    (count transfers)))

(defn- observation? [xs]
  (or (nil? xs) (and (vector? xs) (every? pos-int? xs))))

(defn- request-shape [op]
  (require! (and (vector? (:value op)) (seq (:value op))) "Malformed transaction")
  (mapv (fn [mop]
          (require! (and (vector? mop) (= 3 (count mop))) "Malformed operation")
          (let [[f k v] mop]
            (require! (and (nat-int? k)
                           (case f
                             :append (pos-int? v)
                             :r (if (= :ok (:type op)) (observation? v) (nil? v))
                             false))
                      "Invalid key, read or append")
            [f k (when (= :append f) v)]))
        (:value op)))

(defn- checked-transaction [{:keys [invoke completion]}]
  (require! (and invoke completion) "Unpaired client event")
  (let [mops (request-shape invoke)
        keys-seen (set (map second mops))
        pairs (keep (fn [[f k v]] (when (= :append f) [k v])) mops)]
    (require! (= mops (request-shape completion)) "Operation changed between invocation and completion")
    ;; A successful multi-op write always records the TransactGetItems
    ;; result. A condition rejection records it under a distinct field.
    (when (and (= :ok (:type completion)) (next mops) (seq pairs))
      (require! (contains? completion :write-snapshot) "Missing successful write snapshot"))
    (when (contains? completion :condition-snapshot)
      (require! (and (= :fail (:type completion)) (not (contains? completion :write-snapshot)))
                "Invalid condition rejection"))
    (doseq [field [:write-snapshot :condition-snapshot] :when (contains? completion field)]
      (let [snapshot (get completion field)]
        (require! (and (map? snapshot) (= keys-seen (set (keys snapshot)))
                       (every? observation? (vals snapshot)))
                  "Invalid pre-write observation")))
    {:outcome (:type completion) :pairs pairs}))

(defn- checked-transactions [history]
  (let [clients (remove #(= :nemesis (:process %)) history)]
    (doseq [op clients]
      (require! (and (nat-int? (:process op)) (= :txn (:f op))
                     (#{:invoke :ok :fail :info} (:type op)))
                "Unexpected client event"))
    (mapv checked-transaction (windows/operations clients))))

(defn- check-terminal-state! [history table]
  ;; No workload writes occur between the six scans. Treat their shared
  ;; result as one final read, including absent keys. The existing witness
  ;; then checks the same serialization for snapshots, replies and restart.
  (let [touched (into #{} (comp (filter #(= :txn (:f %))) (mapcat :value) (map second)) history)
        read-op {:f :txn :process ::restart}
        invoke (assoc read-op :type :invoke :value (mapv #(vector :r % nil) touched))
        reply (assoc read-op :type :ok :value (mapv #(vector :r % (get table %)) touched))
        extended (conj (vec history) invoke reply)]
    ;; Match the upper bound of condition-verdict. An exhausted search
    ;; cannot establish that the restarted contents are consistent.
    (require! (true? (binding [windows/*candidate-budget* 500000]
                       (conditions/append-witness extended)))
              "No verified serial execution reaches the restart scans")))

(defn- number-attr [attr tag]
  (let [s (get attr tag)
        n (when (string? s) (parse-long s))]
    (require! (and (nat-int? n) (= s (str n)) (= attr {tag s}))
              "Invalid seal key or list token")
    n))

(defn- scan-table [rows]
  (reduce (fn [table row]
            (let [k (number-attr (get row "pk") "S")
                  values (get-in row ["val" "L"])]
              (require! (and (= #{"pk" "val"} (set (keys row)))
                             (= {"L" values} (get row "val"))
                             (vector? values) (seq values))
                        "Invalid seal table row")
              (require! (not (contains? table k)) "Duplicate seal table row")
              (assoc table k (mapv #(number-attr % "N") values))))
          {} rows))

(defn- positions [table]
  (let [pairs (for [[k vs] table [i v] (map-indexed vector vs)] [[k v] i])
        indexes (into {} pairs)]
    (require! (= (count pairs) (count indexes)) "Repeated token in final table")
    indexes))

(defn- visible? [indexes {:keys [pairs outcome]}]
  (let [n (count (filter #(contains? indexes %) pairs))]
    (require! (case outcome
                :ok (= n (count pairs))
                :fail (zero? n)
                :info (or (zero? n) (= n (count pairs))))
              "Final table disagrees with a transaction outcome")
    (when (pos? n)
      ;; One UpdateItem per key appends the transaction's values as a unit.
      (doseq [batch (vals (group-by first pairs))]
        (let [start (indexes (first batch))]
          (require! (= (range start (+ start (count batch))) (map indexes batch))
                    "A same-key batch was split or reordered")))
      true)))

(defn verify [history results scans]
  (let [changes (checked-changes history results)
        txns (checked-transactions history)
        pairs (mapcat :pairs txns)
        invoked (set pairs)
        acknowledged (mapcat :pairs (filter #(= :ok (:outcome %)) txns))
        tables (mapv scan-table scans)
        indexes (positions (first tables))]
    (require! (and (= 6 (count tables)) (apply = tables)) "Six matching scans required")
    (require! (= (count pairs) (count invoked)) "Ambiguous append identity")
    (require! (seq acknowledged) "No acknowledged append")
    (require! (every? invoked (keys indexes)) "Unexpected token in final table")
    (let [visible (filterv #(visible? indexes %) txns)
          unknowns #(count (filter (fn [tx] (= :info (:outcome tx))) %))]
      (check-terminal-state! history (first tables))
      {:valid? true
       :events (count history)
       :leader-changes changes
       :scans (count tables)
       :items (count (first tables))
       :acknowledged-appends (count acknowledged)
       :indeterminate-transactions (unknowns txns)
       :visible-indeterminate-transactions (unknowns visible)})))

(defn- read-scan [file]
  (with-open [reader (io/reader file)]
    (mapv json/read-str (line-seq reader))))

(defn verify-directory [run-dir scan-dir]
  (let [history (elle/read-history (io/file run-dir "history.edn"))
        results (elle/read-history (io/file run-dir "results.edn"))
        scans (for [phase ["before" "after"] node [1 2 3]]
                (read-scan (io/file scan-dir (str "dynamodb-seal-" phase "-n" node ".jsonl"))))]
    (require! (= 1 (count results)) "One checker result required")
    (verify history (first results) scans)))

(defn -main [run-dir scan-dir]
  (prn (verify-directory run-dir scan-dir)))

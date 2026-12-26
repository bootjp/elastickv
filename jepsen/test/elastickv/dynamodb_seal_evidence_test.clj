(ns elastickv.dynamodb-seal-evidence-test
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.test :refer :all]
            [elastickv.dynamodb-seal-evidence :as evidence])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- transfer []
  (let [op {:process :nemesis :type :info :f :leader-transfer}]
    [(assoc op :value nil) (assoc op :value {:from "a" :to "b"})]))

(defn- txn [outcome & appends]
  (let [op {:process 0 :f :txn :value (vec appends)}]
    [(assoc op :type :invoke) (assoc op :type outcome)]))

(defn- events [changes & transactions]
  (mapv #(assoc %2 :index %1) (range)
        (apply concat (concat (repeatedly changes transfer) transactions))))

(defn- result [history]
  {:valid? true
   :append {:valid? true :conditions {:valid? true}}
   :leader-changes {:valid? true
                    :event-count (count history)
                    :verified-leader-changes (count (filter #(and (= :nemesis (:process %)) (:value %)) history))
                    :failures []}})

(defn- item [k & values]
  {"pk" {"S" (str k)} "val" {"L" (mapv #(hash-map "N" (str %)) values)}})

(defn- scans [rows] (vec (repeat 6 rows)))

(def ok (txn :ok [:append 0 1] [:r 1 nil] [:append 0 2]))
(def indeterminate (txn :info [:append 1 1] [:append 0 3]))
(def failed (txn :fail [:append 0 4]))
(def history (events 6 ok indeterminate failed))
(def verdict (result history))
(def complete [(item 0 1 2 3) (item 1 1)])

(deftest complete-restart
  (doseq [[rows ambiguous] [[complete 1] [[(item 0 1 2)] 0]]]
    (let [summary (evidence/verify history verdict (scans rows))]
      (is (true? (:valid? summary)))
      (is (= 2 (:acknowledged-appends summary)))
      (is (= 1 (:indeterminate-transactions summary)))
      (is (= ambiguous (:visible-indeterminate-transactions summary)))
      (is (= 6 (:leader-changes summary)))
      (is (= 6 (:scans summary))))))

(deftest unchanged-scans-can-still-be-wrong
  (doseq [[why rows] [["lost acknowledged append" [(item 0 1)]]
                      ["repeated token" [(item 0 1 2 2)]]
                      ["reordered write" [(item 0 2 1)]]
                      ["interleaved batch" [(item 0 1 3 2) (item 1 1)]]
                      ["failed write" [(item 0 1 2 4)]]
                      ["unknown write" [(item 0 1 2 5)]]
                      ["part of an ambiguous transaction" [(item 0 1 2 3)]]
                      ["duplicate row" [(item 0 1 2) (item 0 1 2)]]
                      ["no items" []]
                      ["invalid type" [(item 0 1 2) {"pk" {"S" "1"} "val" {"S" "1"}}]]
                      ["malformed number" [(item 0 1 "02")]]
                      ["empty list" [(item 0 1 2) (item 1)]]]]
    (testing why
      (is (thrown? clojure.lang.ExceptionInfo (evidence/verify history verdict (scans rows)))))))

(deftest six-endpoints-must-agree
  (doseq [n (range 6)]
    ;; Both observations are independently possible for an indeterminate write.
    (is (thrown? clojure.lang.ExceptionInfo
                 (evidence/verify history verdict (assoc (scans complete) n [(item 0 1 2)])))))
  (is (thrown? clojure.lang.ExceptionInfo (evidence/verify history verdict (take 5 (scans complete))))))

(deftest history-and-checker-results-must-agree
  (doseq [r [(assoc verdict :valid? :unknown)
             (assoc-in verdict [:append :valid?] false)
             (assoc-in verdict [:append :conditions :valid?] false)
             (assoc-in verdict [:leader-changes :valid?] false)
             (assoc-in verdict [:leader-changes :verified-leader-changes] 7)
             (update verdict :leader-changes dissoc :event-count)
             (assoc-in verdict [:leader-changes :failures] [:failed])]]
    (is (thrown? clojure.lang.ExceptionInfo (evidence/verify history r (scans complete)))))
  (let [full (events 6 ok (txn :ok [:append 2 1]))
        truncated (vec (drop-last 2 full))]
    (is (thrown? clojure.lang.ExceptionInfo
                 (evidence/verify truncated (result full) (scans [(item 0 1 2)])))))
  (doseq [h [(events 5 ok)
             (events 6 failed)
             (events 6 ok ok)
             (events 6 ok (txn :ok [:r 0 nil] [:append 0 1]))
             (assoc-in history [1 :value :to] "a")
             (assoc-in history [0 :index] 42)
             (assoc-in history [13 :value 0 2] 4)
             (assoc-in history [12 :process] 9)
             (assoc-in history [13 :type] :unknown)
             (vec (butlast history))]]
    (is (thrown? clojure.lang.ExceptionInfo (evidence/verify h (result h) (scans [(item 0 1 2)]))))))

(deftest verifies-the-archived-layout
  (let [dir (.toFile (Files/createTempDirectory "seal-evidence" (make-array FileAttribute 0)))
        result-file (io/file dir "results.edn")
        last-scan (io/file dir "dynamodb-seal-after-n3.jsonl")]
    (try
      (spit (io/file dir "history.edn") (apply str (map prn-str history)))
      (spit result-file (prn-str verdict))
      (doseq [phase ["before" "after"] n [1 2 3]]
        (spit (io/file dir (str "dynamodb-seal-" phase "-n" n ".jsonl"))
              (apply str (map #(str (json/write-str %) "\n") complete))))
      (is (= (evidence/verify history verdict (scans complete))
             (evidence/verify-directory dir dir)))
      (spit result-file (prn-str verdict) :append true)
      (is (thrown? clojure.lang.ExceptionInfo (evidence/verify-directory dir dir)))
      (spit result-file (prn-str verdict))
      (io/delete-file last-scan)
      (is (thrown? java.io.FileNotFoundException (evidence/verify-directory dir dir)))
      (finally
        (doseq [file (reverse (file-seq dir))] (io/delete-file file))))))

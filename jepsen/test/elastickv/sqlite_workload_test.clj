(ns elastickv.sqlite-workload-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer :all]
            [elastickv.filesystem-workload :as fs]
            [jepsen.checker :as checker]
            [jepsen.history :as history]
            [elastickv.sqlite-workload :as workload]
            [jepsen.client :as client]
            [jepsen.independent :as independent])
  (:import (java.nio.file Files)
           (java.nio.file.attribute FileAttribute)))

(deftest sqlite-client-writes-and-reads-real-database
  (let [dir (str (Files/createTempDirectory "elastickv-sqlite" (make-array FileAttribute 0)))
        test (workload/elastickv-sqlite-test
               {:local true :nodes ["n1"] :node->mount-dir {"n1" dir}
                :concurrency 1 :key-count 1 :require-fuse-mount false})
        c (client/open! (:client test) test "n1")]
    (try
      (client/setup! c test)
      (is (= -1 (workload/read-value (workload/database-path dir 0))))
      (is (= :ok (:type (client/invoke! c test
                         {:f :write :value (independent/tuple 0 42)}))))
      (let [op {:f :read :value (independent/tuple 0 nil)}
            regular (client/invoke! c test op)
            final (client/invoke! c test (assoc op :final true))]
        (is (= (independent/tuple 0 42) (:value regular) (:value final)))
        (is (not (contains? regular :final-observation)))
        (is (= {:key 0 :node "n1" :stop-reason :success}
               (select-keys (:final-observation final) [:key :node :stop-reason]))))
      (is (= "SQLite format 3\u0000" (let [header (byte-array 16)]
                                          (with-open [in (io/input-stream (workload/database-path dir 0))]
                                            (.read in header))
                                          (String. header 0 16 "US-ASCII"))))
      (finally
        (doseq [f (reverse (file-seq (io/file dir)))]
          (io/delete-file f true))))))

(deftest sqlite-final-read-detects-missing-database
  (let [dir (str (Files/createTempDirectory "elastickv-sqlite" (make-array FileAttribute 0)))
        test (workload/elastickv-sqlite-test
               {:local true :nodes ["n1"] :node->mount-dir {"n1" dir}
                :concurrency 1 :key-count 1 :require-fuse-mount false})
        c (client/open! (:client test) test "n1")]
    (try
      (client/setup! c test)
      (io/delete-file (workload/database-path dir 0))
      (let [result (client/invoke! c test {:f :read :value (independent/tuple 0 nil) :final true})]
        (is (= (independent/tuple 0 :missing) (:value result)))
        (is (= workload/max-retries (get-in result [:final-observation :attempts])))
        (is (= :attempt-limit (get-in result [:final-observation :stop-reason]))))
      (finally
        (doseq [f (reverse (file-seq (io/file dir)))]
          (io/delete-file f true))))))

(deftest sqlite-final-read-distinguishes-corruption-from-mount-failure
  (let [dir (str (Files/createTempDirectory "elastickv-sqlite" (make-array FileAttribute 0)))
        test (workload/elastickv-sqlite-test
               {:local true :nodes ["n1"] :node->mount-dir {"n1" dir}
                :concurrency 1 :key-count 1 :require-fuse-mount false})
        c (client/open! (:client test) test "n1")
        op {:f :read :value (independent/tuple 0 nil) :final true}]
    (try
      (client/setup! c test)
      (spit (workload/database-path dir 0) "not a SQLite database")
      (is (= (independent/tuple 0 :corrupt)
             (:value (client/invoke! c test op))))
      (with-redefs [workload/require-sqlite-mount!
                   (fn [_ _] (throw (ex-info "mount unavailable" {})))]
        (let [result (client/invoke! c test op)]
          (is (= :fail (:type result)))
          (is (= :not-retryable (get-in result [:final-observation :stop-reason])))))
      (finally
        (doseq [f (reverse (file-seq (io/file dir)))]
          (io/delete-file f true))))))

(defn- observe-sqlite [read!]
  (let [test (workload/elastickv-sqlite-test
               {:local true :nodes ["n1"] :node->mount-dir {"n1" "/test"}
                :concurrency 1 :key-count 1 :require-fuse-mount false})
        c (client/open! (:client test) test "n1")
        op {:process 0 :f :read :value (independent/tuple 0 nil) :final true}]
    (with-redefs [workload/require-sqlite-mount! (fn [_ _])
                  workload/read-value read!]
      (let [result (client/invoke! c test op)
            verdict (checker/check (fs/final-reads-checker) {}
                      (history/history [(update result :value second)]) {})]
        [result verdict]))))

(deftest sqlite-final-read-records-retries-and-availability
  (let [calls (atom 0)
        [result verdict] (observe-sqlite
                           (fn [_]
                             (if (= 1 (swap! calls inc))
                               (throw (ex-info "database is locked" {}))
                               42)))
        obs (:final-observation result)]
    (is (= :ok (:type result)))
    (is (= 2 (:attempts obs)))
    (is (= workload/max-retries (:original-attempt-limit obs)))
    (is (true? (:valid? verdict)))
    (is (true? (get-in verdict [:availability :observation-metadata-complete?])))
    (is (true? (get-in verdict [:availability :within-original-attempt-limit?])))
    (is (true? (get-in verdict [:availability :within-observation-deadline?])))))

(deftest sqlite-final-read-distinguishes-late-success-from-timeout
  (doseq [success? [true false]]
    (let [now (atom 0)
          calls (atom 0)]
      (with-redefs-fn
        {#'fs/final-read-now-ns #(long @now)}
        (fn []
          (let [[result verdict] (observe-sqlite
                                   (fn [_]
                                     (swap! calls inc)
                                     (reset! now 31000000000)
                                     (if success?
                                       42
                                       (throw (ex-info "SQLite database missing" {:kind :missing})))))]
            (when success?
              (is (= (independent/tuple 0 42) (:value result))))
            (is (= 1 @calls))
            (is (= 31000 (get-in result [:final-observation :elapsed-ms])))
            (is (= (if success? :ok :fail) (:type result)))
            (is (= (if success? true :unknown) (:valid? verdict)))
            (is (false? (get-in verdict [:availability :within-observation-deadline?])))))))))

(deftest sqlite-final-observation-includes-lock-wait
  (let [lock (Object.)
        c (workload/map->SQLiteClient {:node "n1" :mount-dir "/test" :final-read-lock lock})]
    (with-redefs [fs/final-read-now-ns #(if (Thread/holdsLock lock) 5000000 0)
                  workload/require-sqlite-mount! (fn [_ _])
                  workload/read-value (fn [_] (is (Thread/holdsLock lock)) 42)]
      (let [result (client/invoke! c {} {:f :read :value (independent/tuple 0 nil) :final true})]
        (is (= 5 (get-in result [:final-observation :elapsed-ms])))))))

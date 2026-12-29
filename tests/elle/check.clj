(require '[clojure.data.json :as json]
         '[clojure.java.io :as io]
         '[elle.rw-register :as register]
         '[jepsen.history :as history])

(defn micro [{:keys [sql rows]}]
  (if-let [[_ k] (re-matches #"SELECT v FROM registers WHERE k=(\d+)" sql)]
    (do
      (when-not (and (vector? rows) (= 1 (count rows)) (nat-int? (first rows)))
        (throw (ex-info "Expected one register value" {:sql sql :rows rows})))
      ;; Elle represents the initial version by nil.
      [:r (parse-long k) (when-not (= [0] rows) (first rows))])
    (let [[_ v k] (re-matches #"UPDATE registers SET v=(\d+) WHERE k=(\d+)" sql)]
      (when-not (and k (pos-int? (parse-long v)) (= [] rows))
        (throw (ex-info "Expected a register update" {:sql sql :rows rows})))
      [:w (parse-long k) (parse-long v)])))

(defn transaction [isolation [id events]]
  (when-not (and (nat-int? id) (< 2 (count events))
                 (= (:sql (first events)) (str "BEGIN ISOLATION LEVEL " isolation))
                 (every? #(and (boolean? (:ambiguous %))
                               (nat-int? (:invoke %)) (nat-int? (:complete %))
                               (< (:invoke %) (:complete %))) events)
                 (not-any? :ambiguous (butlast events))
                 (= "COMMIT" (:sql (last events)))
                 (not-any? :sqlstate events))
    (throw (ex-info "Expected a complete register transaction" {:session id})))
  (let [end (last events)
        ops (mapv micro (butlast (rest events)))
        op {:process id :f :txn}]
    [(assoc op :time (:invoke (first events)) :type :invoke
            :value (mapv (fn [[f k v]] [f k (when (= f :w) v)]) ops))
     (assoc op :time (:complete end) :type (if (:ambiguous end) :info :ok)
            :value ops)]))

(defn check [{:keys [target isolation events]}]
  (when-not (and (= target "three-voter-registers") (vector? events) (seq events))
    (throw (ex-info "Expected register history" {:target target})))
  (let [model (case isolation
                "READ COMMITTED" :read-committed
                "REPEATABLE READ" :snapshot-isolation)
        ops (->> events (group-by :session) (mapcat (partial transaction isolation))
                 (sort-by :time) vec)]
    ;; The register generator reuses keys only after the previous writer finishes.
    (reduce (fn [active {:keys [type value]}]
              (reduce (fn [keys [f k]]
                        (cond
                          (not= :w f) keys
                          (not= :invoke type) (disj keys k)
                          (contains? keys k) (throw (ex-info "Overlapping writers" {:key k}))
                          :else (conj keys k)))
                      active value))
            #{} ops)
    ;; Read Committed permits a new version on a subsequent statement.
    ;; Elle's internal check also flags those changes, so enable it only for SI.
    (register/check (cond-> {:consistency-models [model]}
                      (= model :snapshot-isolation) (assoc :anomalies [:internal]))
                    (history/history ops))))

(defn check-line [path n line]
  (try
    (let [h (json/read-str line :key-fn keyword)
          result (check h)]
      (when-not (true? (:valid? result))
        (prn (:faults h) (:isolation h) result)
        (throw (ex-info "Elle could not validate history" {:file path :line n})))
      (:isolation h))
    (catch Exception e
      (println path "line" n (.getMessage e))
      (throw e))))

(defn check-file [path]
  (with-open [r (io/reader path)]
    (let [counts (frequencies (map-indexed #(check-line path (inc %1) %2) (line-seq r)))]
      (println path "histories checked" counts)
      (doseq [level ["READ COMMITTED" "REPEATABLE READ"]]
        (when-not (contains? counts level)
          (throw (ex-info (str "No histories for " level) {:file path})))))))

(try
  (when-not (seq *command-line-args*) (throw (Exception. "Supply a JSONL file")))
  (run! check-file *command-line-args*)
  (finally (shutdown-agents)))

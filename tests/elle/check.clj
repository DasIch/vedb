(require '[clojure.data.json :as json]
         '[clojure.java.io :as io]
         '[elle.rw-register :as register]
         '[jepsen.history :as history])

(defn micro [{:keys [sql rows]}]
  (if-let [[_ k] (re-matches #"SELECT v FROM registers WHERE k=(\d+)" sql)]
    (do
      (when-not (= 1 (count rows))
        (throw (ex-info "Expected one register value" {:sql sql :rows rows})))
      ;; Elle represents the initial version by nil.
      [:r (parse-long k) (when-not (= [0] rows) (first rows))])
    (let [[_ v k] (re-matches #"UPDATE registers SET v=(\d+) WHERE k=(\d+)" sql)]
      [:w (parse-long k) (parse-long v)])))

(defn transaction [[id events]]
  (when-not (and (.startsWith (:sql (first events)) "BEGIN ISOLATION LEVEL ")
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
  (when-not (= target "three-voter-registers")
    (throw (ex-info "Expected register history" {:target target})))
  (let [model (case isolation
                "READ COMMITTED" :read-committed
                "REPEATABLE READ" :snapshot-isolation)
        ops (->> events (group-by :session) (mapcat transaction) (sort-by :time) vec)]
    ;; Read Committed permits a new version on a subsequent statement.
    ;; Elle's internal check also flags those changes, so enable it only for SI.
    (register/check (cond-> {:consistency-models [model]}
                      (= model :snapshot-isolation) (assoc :anomalies [:internal]))
                    (history/history ops))))

(defn check-file [path]
  (with-open [r (io/reader path)]
    (loop [n 0]
      (if-let [line (.readLine r)]
        (let [h (json/read-str line :key-fn keyword)
              result (check h)]
          (when-not (true? (:valid? result))
            (prn path (inc n) (:faults h) (:isolation h) result)
            (throw (ex-info "Elle could not validate history" {:file path :line (inc n)})))
          (recur (inc n)))
        (if (zero? n)
          (throw (ex-info "Empty history file" {:file path}))
          (println path n "histories checked"))))))

(try
  (when-not (seq *command-line-args*) (throw (Exception. "Supply a JSONL file")))
  (run! check-file *command-line-args*)
  (finally (shutdown-agents)))

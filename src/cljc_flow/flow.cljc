;;   Copyright (c) Rich Hickey and contributors. All rights reserved.
;;   The use and distribution terms for this software are covered by the
;;   Eclipse Public License 1.0 (http://opensource.org/licenses/eclipse-1.0.php)
;;   which can be found in the file epl-v10.html at the root of this distribution.
;;   By using this software in any fashion, you are agreeing to be bound by
;;   the terms of this license.
;;   You must not remove this notice, or any other, from this software.
;;
;;   Copyright (c) 2026 Will Cohen
;;   SPDX-License-Identifier: EPL-1.0

(ns cljc-flow.flow
  "Refer to the ns docstring of clojure.core.async.flow.

   cljc-flow: this namespace ports clojure.core.async.flow, and the Graph
   of clojure.core.async.flow.impl, to squint. The cljc-flow: notes in the
   docstrings give the differences from upstream."
  (:require ["./core.mjs" :as a]
            ["./proc.mjs" :as proc]))

(defn lift*->step
  "given a fn f taking one arg and returning a collection of non-nil
  values, creates a step fn as needed by process, with one input
  and one output (named :in and :out), and no state."
  [f]
  (fn
    ([] {:ins {:in (str "the argument to " f)}
         :outs {:out (str "the return of " f)}})
    ([_arg-map] nil)
    ([_state _transition] nil)
    ([_state _input msg] [nil {:out (f msg)}])))

(defn lift1->step
  "like lift*->step except taking a fn returning one value, which when
  nil will yield no output."
  [f]
  (fn
    ([] {:ins {:in (str "the argument to " f)}
         :outs {:out (str "the return of " f)}})
    ([_arg-map] nil)
    ([_state _transition] nil)
    ([_state _input msg] [nil (when-some [m (f msg)] {:out (vector m)})])))

(defn map->step
  "given a map of functions corresponding to step fn arities (see
  'process'), returns a step fn suitable for passing to 'process'. You
  can use this map form to compose the proc logic from disparate
  functions or to leverage the optionality of some of the entry
  points.

  The keys in the map are:
  :describe, arity 0 - required
  :init, arity 1 - optional, but should be provided if 'describe' returns :params.
  :transition, arity 2 - optional
  :transform, arity 3 - required"
  [{:keys [describe init transition transform]}]
  (assert (and describe transform) "must provide :describe and :transform")
  (fn
    ([] (describe))
    ([arg-map] (when init (init arg-map)))
    ([state trans] (if transition (transition state trans) state))
    ([state input msg] (transform state input msg))))

(defn futurize
  "Takes a fn f and returns a fn that takes the same arguments as f
  and immediately returns a future, having started a thread for the
  indicated workload, or via the supplied executor, that invokes f
  with those args and completes that future with its return.

  futurize accepts kwarg options:
  :exec - one of the workloads :mixed, :io, :compute
          or a j.u.c.Executor object,
          default :mixed

  cljc-flow: the returned fn returns a promise, where upstream returns a
  future. :exec takes an exec fn, as the :compute-exec of create-flow
  does, where upstream takes an Executor. With a workload keyword, f runs
  in a subsequent microtask."
  [f & {:keys [exec] :or {exec :mixed}}]
  ;; A bad :exec throws on the first call, and `f` does not run inline,
  ;; because futurize calls each :exec that is not a workload keyword.
  (let [exec-fn (when-not (contains? #{:mixed :io :compute} exec) exec)]
    (fn [& args]
      (if exec-fn
        (exec-fn (fn [] (apply f args)))
        (.then (js/Promise.resolve nil) (fn [] (apply f args)))))))

(defn process
  "Given a function of four arities (0-3), aka the 'step-fn',
  returns a launcher that creates a process compliant with the process
  protocol (see the spi/ProcLauncher doc).

  The possible arities for the step-fn are

  0 - 'describe',   () -> description
  1 - 'init',       (arg-map) -> initial-state
  2 - 'transition', (state transition) -> state'
  3 - 'transform',  (state input msg) -> [state' output-map]

  This is the core facility for defining the logic for processes via
  ordinary functions. Using a var holding a fn as the 'step-fn' is the
  preferred method for defining a proc, as it enables
  hot-code-reloading of the proc logic in a flow, and better names in
  datafy.

  arity 0 - 'describe', () -> description
  where description is a map with possible keys:
  :params :ins and :outs, each of which in turn is a map of keyword to doc string
  :signal-select - a predicate of a signal-id. Messages on approved
                   signals will appear in the transform arity (see below)
                   For the simple case of enumerated signal-ids, use a set,
                   e.g. #{:this/signal :that/signal}
                   If no :signal-select is provided, no signals will be received
  :ping-map-fn - (state) -> ping-map. Defaults to identity. Given the state,
                 should return a (preferably all data) map, which is conveyed
                 under ::flow/state in ping/ping-proc replies.
  :workload with possible values of :mixed :io :compute.
  All entries in the describe return map are optional.
  
  :params describes the initial arguments to setup the state for the function.
  :ins enumerates the process input[s], for which the flow will create channels
  :outs enumerates the process output[s], for which the flow _may_ create channels.
  :workload - describes the nature of the workload, one of :mixed :io or :compute
          an :io workload should not do extended computation
          a :compute workload should never block
  
  No io-id key may be present in both :ins and :outs, allowing for a
  uniform channel coordinate system of [:process-id :channel-id]. The
  ins/outs/params returned will be the ins/outs/params of the
  process. describe may be called by users to understand how to use
  the proc. It will also be called by the impl in order to discover
  what channels are needed.

  arity 1 - 'init', (arg-map) -> initial-state
  
  The init arity will be called once by the process to establish any initial
  state. The arg-map will be a map of param->val, as supplied in the
  flow def. The key ::flow/pid will be added, mapped to the pid
  associated with the process (useful e.g. if the process wants to
  refer to itself in reply-to coordinates). 

  Optionally, a returned init state may contain the
  keys ::flow/in-ports and/or ::flow/out-ports. These should be maps
  of cid -> a core.async.channel. The cids must not conflict with the
  in/out ids. These channels will become part of the input/output set
  of the process, but are not otherwise visible/resolvable within the
  flow. Ports are a way to allow data to enter or exit the flow from
  outside of it. Use :transition to coordinate the lifecycle of these
  external channels.

  Optionally, _any_ returned state, whether from init, transition
  or transform, may contain the key ::flow/input-filter, a predicate
  of cid. Only inputs (including in-ports) satisfying the predicate
  will be part of the next channel read set. In the absence of this
  predicate all inputs are read.

  arity 2 - 'transition', (state transition) -> state'

  The transition arity will be called when the process makes a state
  transition, transition being one of ::flow/resume, ::flow/pause
  or ::flow/stop

  With this a process impl can track changes and coordinate
  resources, especially cleaning up any resources on :stop, since the
  process will no longer be used following that. See the SPI for
  details. state' will be the state supplied to subsequent calls.

  arity 3 - 'transform', (state in-or-signal-id msg) -> [state' output]
  where output is a map of outid->[msgs*]

  The transform arity will be called every time a message arrives at
  any of the inputs or signals (selected via :signal-select in
  describe), identified by the id. Output can be sent to none, any or
  all of the :outs enumerated, and/or an input named by a [pid in-id]
  coord tuple (e.g. for reply-to), and/or to the ::flow/report
  output.

  You can broadcast output to all processes selecting a signal via
  the special coord [::flow/cast a-signal-id] Note that signals cannot
  be sent to a particular process.

  A step need not output at all (output or msgs can be empty/nil),
  however an output _message_ may never be nil (per core.async
  channels). state' will be the state supplied to subsequent calls.

  process also accepts an option map with keys:
  :workload - one of :mixed, :io or :compute
  :compute-timeout-ms - if :workload is :compute, this timeout (default 5000 msec)
                will be used when getting the return from the future - see below

  A :workload supplied as an option to process will override
  any :workload returned by the :describe fn of the process. If neither
  are provded the default is :mixed.

  In the :workload context of :mixed or :io, this dictates the type of
  thread in which the process loop will run, _including its calls to
  transform_. 

  When :io is specified, transform should not do extensive computation.

  When :compute is specified, each call to transform will be run in a
  separate thread. The process loop will run in an :io context (since
  it no longer directly calls transform, all it does is I/O) and it
  will submit transform to the :compute executor then await (blocking,
  for compute-timeout-ms) the completion of the future returned by the
  executor. If the future times out it will be reported
  on ::flow/error.

  When :compute is specified transform must not block!

  cljc-flow: process returns a fn, where upstream returns an
  spi/ProcLauncher. Call the fn with no arguments to get the description.
  On squint, the transform arity can return a promise of [state' output].
  An output map with a coord key must be a js/Map, because a squint map
  changes a vector key into a string.

  A :compute step without a :compute-exec pool runs in its process loop.
  The compute timeout has no effect on a synchronous transform. The
  transform keeps the thread until it returns, and the promise of the
  step then settles before the timeout can occur."
  ([step-fn] (process step-fn nil))
  ([step-fn opts] (proc/process step-fn opts)))

;; Each map here is pid -> io-id -> value, where upstream uses a
;; [pid io-id] key. A squint map changes that key into the string
;; "pid,io-id", and reduce-kv then gives the string as the key.

(defn- chan-for
  [error-ch pid cid {:keys [buf-or-n xform]}]
  (if xform
    (a/chan buf-or-n xform
            (fn [ex]
              (a/put! error-ch
                      #:clojure.core.async.flow{:ex ex :pid pid :cid cid :xform xform})
              nil))
    (a/chan (or buf-or-n 10))))

;; Because squint cannot call a map that arrives as an argument, copts
;; reads chan-opts with get, where upstream calls (chan-opts %).
(defn- prep-proc [ret pid {:keys [proc args chan-opts] :or {chan-opts {}}}]
  (let [{:keys [ins outs signal-select]} (proc)
        copts (fn [cs]
                (zipmap (keys cs) (map #(get chan-opts %) (keys cs))))
        inopts (copts ins)
        outopts (copts outs)]
    (when (or (some (partial contains? inopts) (keys outopts))
              (some (partial contains? outopts) (keys inopts)))
      (throw (ex-info ":ins and :outs cannot share ids within a process"
                      {:pid pid :ins (keys inopts) :outs (keys outopts)})))
    (assoc ret pid {:pid pid :proc proc :ins inopts :outs outopts :args args :signal-select signal-select})))

(defn- io-opts [proc-descs io-key]
  (reduce-kv (fn [acc pid desc] (assoc acc pid (get desc io-key)))
             {}
             proc-descs))

(defn- declared? [opts pid io-id]
  (contains? (get opts pid) io-id))

;; conn-map keeps the targets of an output in a vector, because a squint
;; set compares vectors by identity and keeps two equal targets. Upstream
;; uses a set. conn-map skips a target that is in the vector.
(defn- conn-map [conns in-opts out-opts]
  (reduce (fn [acc [[out-pid out-id] [in-pid in-id :as target] :as conn]]
            (if (and (declared? out-opts out-pid out-id)
                     (declared? in-opts in-pid in-id))
              (let [targets (get-in acc [out-pid out-id] [])]
                (if (some #(= % target) targets)
                  acc
                  (assoc-in acc [out-pid out-id] (conj targets target))))
              (throw (ex-info "invalid connection" {:conn conn}))))
          {}
          conns))

(defn- needs-mult? [out-pid targets]
  (or (< 1 (count targets))
      (= out-pid (first (first targets)))))

(defn- out-channels [error-ch out-opts in-chans conns]
  (reduce-kv
   (fn [acc pid outs]
     (reduce-kv
      (fn [acc out-id opts]
        (let [targets (get-in conns [pid out-id])]
          (assoc-in acc [pid out-id]
                    (cond
                      (empty? targets) nil

                      (needs-mult? pid targets)
                      (let [ch (chan-for error-ch pid out-id opts)
                            m (a/mult ch)]
                        (doseq [target targets]
                          (a/tap m (get-in in-chans target)))
                        ch)

                      :else (get-in in-chans (first targets))))))
      acc
      outs))
   {}
   out-opts))

(defn create-flow
  "Creates a flow from the supplied configuration: a map containing the
  keys :procs and :conns, and optionally :mixed-exec/:io-exec/:compute-exec

  :procs - a map of pid->proc-def
  where proc-def is a map with keys :proc, :args, :chan-opts

  :proc - a function that starts a process
  :args - a map of param->val which will be passed to the process ctor
  :chan-opts - a map of io-id->{:keys [buf-or-n xform]},
               where io-id is an input/output name, and buf-or-n
               and xform have their meanings per core.async/chan
               the default for inputs and outputs is {:buf-or-n 10}
  
  :conns - a collection of [[from-pid outid] [to-pid inid]] tuples.

  Inputs and outputs support multiple connections. When an output is
  connected multiple times every connection will get every message, as
  per a core.async/mult. Note that non-multed outputs do not have
  corresponding channels and thus any chan-opts will be ignored.

  Broadcast signals are conveyed to a process via a channel with an
  async/sliding-buffer of size 100, thus signals not handled in a
  timely manner will be dropped in favor of later arriving signals.
  
  :mixed-exec/:io-exec/:compute-exec -> Executor
  These can be used to specify the Executor to use for the
  corresonding workload, in lieu of the lib defaults.

  N.B. The flow is not started. See 'start'

  cljc-flow: create-flow returns a map, where upstream returns a Graph.
  :mixed-exec, :io-exec and :compute-exec each take nil or an exec fn,
  where upstream takes an Executor. An exec fn gets a job, a fn of no
  arguments. It calls the job and returns a promise of the value of the
  job. If the job throws, the promise rejects with the thrown value.
  cljc-flow uses only :compute-exec, because JavaScript runs all the
  process loops on one thread.

  The job runs on the thread of the flow, because a web worker cannot get
  a copy of a fn. The exec fn sets only the time when the job runs. To use
  a worker, send data to it from the transform, and return a promise of
  [state' output]."
  [{:keys [procs conns mixed-exec io-exec compute-exec]}]
  (let [execs {:mixed mixed-exec :io io-exec :compute compute-exec}
        _ (assert (every? #(or (nil? %) (fn? %)) (vals execs))
                  "mixed-exec, io-exec and compute-exec must be fns")
        proc-descs (reduce-kv prep-proc {} procs)
        in-opts (io-opts proc-descs :ins)
        out-opts (io-opts proc-descs :outs)]
    {:proc-descs proc-descs
     :in-opts in-opts
     :out-opts out-opts
     :conns (conn-map conns in-opts out-opts)
     :execs execs
     :running (atom nil)}))

(defn- build-in-chans [error-ch in-opts]
  (reduce-kv (fn [acc pid ins]
               (assoc acc pid
                      (reduce-kv (fn [acc2 in-id opts]
                                   (assoc acc2 in-id
                                          (chan-for error-ch pid in-id opts)))
                                 {}
                                 ins)))
             {}
             in-opts))

(defn- build-castees [proc-descs]
  (reduce-kv (fn [acc pid {:keys [signal-select]}]
               (if signal-select
                 (assoc acc pid
                        {:select signal-select
                         :chan (a/chan (a/sliding-buffer 100))})
                 acc))
             {}
             proc-descs))

(defn- write-chan
  [in-chans out-chans coord]
  (if-let [[_ ch] (when (vector? coord)
                    (let [[pid io-id] coord]
                      (or (find (get in-chans pid) io-id)
                          (find (get out-chans pid) io-id))))]
    ch
    (throw (ex-info "can't resolve channel with io-id" {:io-id coord}))))

(defn- launch
  [{:keys [proc-descs in-opts out-opts conns execs]}]
  (let [error-ch (a/chan (a/sliding-buffer 100))
        report-ch (a/chan (a/sliding-buffer 100))
        in-chans (build-in-chans error-ch in-opts)
        out-chans (out-channels error-ch out-opts in-chans conns)
        ;; Upstream taps one control channel with a mult, and each process
        ;; checks ::flow/to. Because cljc-flow makes one control channel for
        ;; each process, a command does not wait for a different process
        ;; that does not read its channel.
        control-chs (reduce (fn [acc pid] (assoc acc pid (a/chan 10)))
                            {}
                            (keys proc-descs))
        castees (build-castees proc-descs)
        cast! (fn [signal-id msgs]
                (doseq [{:keys [select chan]} (vals castees)]
                  (when (a/accepts? select signal-id)
                    (doseq [m msgs]
                      (a/put! chan [signal-id m])))))
        write-chan (partial write-chan in-chans out-chans)
        running {:control-chs control-chs
                 :write-chan write-chan
                 :cast! cast!
                 :error-ch error-ch
                 :report-ch report-ch}]
    (try
      (doseq [[pid {:keys [proc args]}] proc-descs]
        (proc {:pid pid
               :args (assoc (or args {}) :clojure.core.async.flow/pid pid)
               :ins (get in-chans pid)
               :outs (assoc (get out-chans pid)
                            proc/error-out error-ch
                            proc/report-out report-ch)
               :control-ch (get control-chs pid)
               :casts-ch (get-in castees [pid :chan])
               :write-chan write-chan
               :cast! cast!
               :execs execs}))
      (catch :default ex
        (doseq [ch (vals control-chs)]
          (a/put! ch #:clojure.core.async.flow{:command proc/stop-transition}))
        (throw ex)))
    running))

(defn- running-chans [flow]
  (or @(:running flow)
      (throw (js/Error. "flow not running"))))

(defn start
  "starts the entire flow from init values. The processes start paused.
  Call 'resume' or 'resume-proc' to start flow.  Returns a map with keys:
  
  :report-chan - a core.async chan for reading.'ping' responses
  will show up here, as will any explicit ::flow/report outputs
  from :transform
  
  :error-chan - a core.async chan for reading. Any (and only)
  exceptions thrown anywhere on any thread inside a flow will appear
  in maps sent here. There will at least be a ::flow/ex entry with the
  exception, and may be additional keys for pid, state, status etc
  depending on the context of the error."
  [flow]
  (if-let [{:keys [report-ch error-ch]} @(:running flow)]
    {:report-chan report-ch :error-chan error-ch :already-running true}
    (let [running (launch flow)]
      (reset! (:running flow) running)
      {:report-chan (:report-ch running)
       :error-chan (:error-ch running)})))

;; Upstream puts each command on one control channel that all processes
;; read. A command gives true, also for a pid that has no process, because
;; upstream returns the result of that put.
(defn- command! [flow pid command]
  (let [{:keys [control-chs]} (running-chans flow)]
    (if-let [ch (get control-chs pid)]
      (a/put-promise ch #:clojure.core.async.flow{:command command})
      (js/Promise.resolve true))))

(defn- broadcast! [flow command]
  (let [{:keys [control-chs]} (running-chans flow)]
    (.then (js/Promise.all
            (to-array (map (fn [ch]
                             (a/put-promise ch #:clojure.core.async.flow{:command command}))
                           (vals control-chs))))
           (fn [oks] (every? true? oks)))))

(defn ^:async stop
  "shuts down the flow, stopping all procsesses and closing the error
  and report channels. The flow can be started again

  cljc-flow: stop returns a promise of true, or of nil if the flow does not
  run."
  [flow]
  (when-let [{:keys [error-ch report-ch]} @(:running flow)]
    ;; Upstream holds a lock for the whole stop. cljc-flow clears :running
    ;; before the first await, because a stop or a start during this stop
    ;; must see a flow that does not run.
    (let [sent (broadcast! flow proc/stop-transition)]
      (reset! (:running flow) nil)
      (await sent)
      (a/close! error-ch)
      (a/close! report-ch)
      true)))

(defn pause
  "pauses a running flow

  cljc-flow: pause returns a promise of true."
  [flow]
  (broadcast! flow proc/pause-transition))

(defn resume
  "resumes a paused flow

  cljc-flow: resume returns a promise of true."
  [flow]
  (broadcast! flow proc/resume-transition))

(defn pause-proc
  "pauses a process

  cljc-flow: pause-proc returns a promise of true."
  [flow pid]
  (command! flow pid proc/pause-transition))

(defn resume-proc
  "resumes a process

  cljc-flow: resume-proc returns a promise of true."
  [flow pid]
  (command! flow pid proc/resume-transition))

(defn- ^:async ping-control
  "Send a ping on `control-ch`. Return a promise of the reply, or of nil if
   no reply comes in `timeout-ms`."
  [control-ch timeout-ms]
  (let [reply-ch (a/chan 1)]
    (await (a/put-promise control-ch
                          #:clojure.core.async.flow{:command proc/ping-command
                                                    :reply-chan reply-ch}))
    (first (await (a/alts-promise [reply-ch (a/timeout timeout-ms)])))))

;; ping and ping-proc check that the flow runs before they return the
;; promise, because a flow that does not run must throw from the call, as
;; it does upstream.
(defn ping-proc
  "like ping, but just pings the specified process

  cljc-flow: ping-proc returns a promise. For a pid with no process, the
  promise resolves to nil immediately."
  [flow pid & {:keys [timeout-ms] :or {timeout-ms 1000}}]
  (let [{:keys [control-chs]} (running-chans flow)]
    ;; Upstream sends the ping to all processes, and waits timeout-ms for a
    ;; pid with no process. Here the promise resolves to nil immediately,
    ;; because such a pid has no control channel.
    (if-let [control-ch (get control-chs pid)]
      (ping-control control-ch timeout-ms)
      (js/Promise.resolve nil))))

(defn- replies->map [pids replies]
  (not-empty
   (reduce (fn [acc [pid reply]]
             (if (some? reply) (assoc acc pid reply) acc))
           {}
           (map vector pids replies))))

(defn ping
  "pings all processes, returning a map of pid -> proc status and
  state, for those procs that reply within timeout-ms (default 1000).
  The value at ::flow/state is that returned by the proc's
  :ping-map-fn (see process).

  cljc-flow: ping returns a promise. In each reply, ::flow/ins and
  ::flow/outs hold the channels, where upstream gives a map for each."
  [flow & {:keys [timeout-ms] :or {timeout-ms 1000}}]
  (let [{:keys [control-chs]} (running-chans flow)
        pids (vec (keys control-chs))]
    (.then (js/Promise.all
            (to-array (map (fn [pid] (ping-control (get control-chs pid) timeout-ms))
                           pids)))
           (fn [replies] (replies->map pids replies)))))

(defn inject
  "asynchronously puts the messages on the channel corresponding to
  the input or output of the process, returning a future that will
  complete when done. You can broadcast messages on a signal using the
  special coord [::flow/cast a-signal-id]. Note that signals cannot be
  sent to a particular process.

  cljc-flow: inject returns a promise, where upstream returns a future."
  [flow [target id :as coord] msgs]
  (let [{:keys [write-chan cast!]} (running-chans flow)
        do-io (if (= target proc/cast-to)
                (fn [] (cast! id msgs))
                (let [ch (write-chan coord)]
                  (fn ^:async put-all []
                    (doseq [m msgs]
                      (await (a/put-promise ch m))))))]
    ((futurize do-io :exec :io))))

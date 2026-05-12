;; Copyright (c) 2026 Will Cohen
;;
;; Part of cljc-flow, under the Eclipse Public License 1.0.
;; See LICENSE for license information.
;; SPDX-License-Identifier: EPL-1.0

(ns cljc-flow.flow-test
  "The parity tests for the flow layer. The same source runs against
   clojure.core.async.flow on the JVM and against cljc-flow.flow on squint.
   A test that fails shows that the two libraries do not agree."
  (:require
   #?(:clj [clojure.test :refer [deftest is]]
      :cljs [cljs.test :refer [deftest is]])
   #?(:clj [clojure.core.async :as a]
      :cljs ["../../out/cljc_flow/core.mjs" :as a])
   #?(:clj [clojure.core.async.flow :as flow]
      :cljs ["../../out/cljc_flow/flow.mjs" :as flow])
   ;; ::fk/x is upstream's keyword on the two platforms, as in
   ;; upstream_flow_test.
   #_{:clj-kondo/ignore [:duplicate-require]}
   [clojure.core.async.flow :as-alias fk]
   #?(:clj [cljc-flow.harness :as h]
      :cljs ["./harness.mjs" :as h])))

(defn- listening-step [heard]
  (flow/map->step
   {:describe (fn [] {:ins {:in "anything"} :signal-select #{:tick}})
    :transform (fn [state in msg] (swap! heard conj [in msg]) [state nil])}))

(deftest one-output-feeds-every-connection
  (let [left (atom [])
        right (atom [])
        config {:procs {:src {:proc (flow/process (h/doubling-step))}
                        :left {:proc (flow/process (h/collecting-step left))}
                        :right {:proc (flow/process (h/collecting-step right))}}
                :conns [[[:src :out] [:left :in]]
                        [[:src :out] [:right :in]]]}]
    (h/check (h/run-flow config {:injects [[[:src :in] [1 2]]]})
             (fn [_]
               (is (= [2 4] @left) "the first connection sees every message")
               (is (= [2 4] @right) "so does the second")))))

(deftest a-connection-listed-twice-delivers-once
  (let [sink (atom [])
        config {:procs {:src {:proc (flow/process (h/doubling-step))}
                        :snk {:proc (flow/process (h/collecting-step sink))}}
                :conns [[[:src :out] [:snk :in]]
                        [[:src :out] [:snk :in]]]}]
    (h/check (h/run-flow config {:injects [[[:src :in] [1]]]})
             (fn [_]
               (is (= [2] @sink)
                   "a duplicate conn tuple is one connection")))))

(deftest ins-and-outs-cannot-share-an-id
  (let [step (flow/map->step
              {:describe (fn [] {:ins {:x "an input"} :outs {:x "an output"}})
               :transform (fn [state _in _msg] [state nil])})]
    (is (h/throws? (fn [] (flow/create-flow {:procs {:p {:proc (flow/process step)}}
                                             :conns []})))
        "create-flow refuses a process with one id in :ins and in :outs")))

(deftest a-connection-to-an-undeclared-id-throws
  (let [procs {:src {:proc (flow/process (h/doubling-step))}
               :snk {:proc (flow/process (h/collecting-step (atom [])))}}
        ex (h/thrown (fn [] (flow/create-flow {:procs procs
                                               :conns [[[:src :nope] [:snk :in]]]})))]
    (is (= "invalid connection" (ex-message ex))
        "create-flow refuses a connection from an undeclared output")
    (is (= {:conn [[:src :nope] [:snk :in]]} (ex-data ex))
        "the ex-data names the connection")
    (is (h/throws? (fn [] (flow/create-flow {:procs procs
                                             :conns [[[:src :out] [:snk :nope]]]})))
        "and a connection to an undeclared input")))

(deftest create-flow-refuses-a-bad-exec
  (let [config {:procs {:p {:proc (flow/process (h/doubling-step))}} :conns []}]
    (doseq [k [:mixed-exec :io-exec :compute-exec]]
      (is (h/throws? (fn [] (flow/create-flow (assoc config k :not-an-exec))))
          "each exec slot takes nil, or an Executor on the JVM and a fn on squint"))))

(deftest transitions-reach-the-two-arg-arity
  (let [seen (atom [])
        step (flow/map->step
              {:describe (fn [] {:ins {:in "anything"}})
               :init (fn [_args] {})
               :transition (fn [state transition] (swap! seen conj transition) state)
               :transform (fn [state _in _msg] [state nil])})
        config {:procs {:only {:proc (flow/process step)}} :conns []}]
    (h/check (h/run-flow config {})
             (fn [_]
               (is (= [::fk/resume ::fk/stop] @seen)
                   "resume and stop each reach the step-fn once")))))

(deftest a-stop-during-a-blocked-write-reaches-the-transition-arity
  (let [seen (atom [])
        counting (flow/map->step
                  {:describe (fn [] {:ins {:in "anything"}
                                     :outs {:out "five per message"}})
                   :init (fn [_args] {:n 0})
                   :transition (fn [state transition]
                                 (swap! seen conj [transition (:n state)])
                                 state)
                   :transform (fn [state _in _msg]
                                [{:n (inc (:n state))} {:out [1 2 3 4 5]}])})
        config {:procs {:src {:proc (flow/process counting)}
                        :snk {:proc (flow/process (h/collecting-step (atom [])))
                              :chan-opts {:in {:buf-or-n 1}}}}
                :conns [[[:src :out] [:snk :in]]]}]
    ;; Because :snk is paused and buffers one message, :src writes one
    ;; output and is parked on the second when the stop arrives.
    (h/check (h/run-flow config {:paused [:snk] :injects [[[:src :in] [:go]]]})
             (fn [_]
               (is (= [[::fk/resume 0] [::fk/stop 1]] @seen)
                   "the stop reaches the transition arity, with the transform's new state")))))

(deftest a-throwing-step-reports-on-the-error-channel
  (let [step (flow/map->step
              {:describe (fn [] {:ins {:in "anything"}})
               :transform (fn [_state _in _msg] (throw (ex-info "boom" {})))})
        config {:procs {:bad {:proc (flow/process step)}} :conns []}]
    (h/check (h/run-flow config {:injects [[[:bad :in] [:trigger]]]})
             (fn [{:keys [error]}]
               (is (= 1 (count error)) "one failure yields one error message")
               (is (= :bad (get (first error) ::fk/pid))
                   "the error names the process it came from")
               (is (some? (get (first error) ::fk/ex))
                   "the error carries the thrown value")))))

(deftest a-throwing-transition-reports-on-the-error-channel
  (let [step (flow/map->step
              {:describe (fn [] {:ins {:in "anything"}})
               :transition (fn [state transition]
                             (if (= transition ::fk/resume)
                               (throw (ex-info "no resume" {}))
                               state))
               :transform (fn [state _in _msg] [state nil])})
        config {:procs {:p {:proc (flow/process step)}} :conns []}]
    (h/check (h/run-flow config {})
             (fn [{:keys [error]}]
               (is (= 1 (count error)) "the failed resume is one error")
               (is (= :p (get (first error) ::fk/pid))
                   "which names the process")
               (is (some? (get (first error) ::fk/ex))
                   "and carries the exception")))))

(deftest a-throwing-signal-transform-reports-the-casts-channel
  (let [step (flow/map->step
              {:describe (fn [] {:ins {:in "anything"} :signal-select #{:tick}})
               :transform (fn [_state _in _msg] (throw (ex-info "boom" {})))})
        config {:procs {:p {:proc (flow/process step)}} :conns []}]
    (h/check (h/run-flow config {:injects [[[::fk/cast :tick] [:now]]]})
             (fn [{:keys [error]}]
               (is (= [[::fk/casts [:tick :now]]]
                      (mapv (fn [e] [(get e ::fk/cid) (get e ::fk/msg)]) error))
                   "the error gives ::flow/casts as the cid and [signal-id msg] as the msg")))))

(deftest emitting-on-an-unconnected-output-reports-an-error
  (let [config {:procs {:src {:proc (flow/process (h/doubling-step))}}
                :conns []}]
    (h/check (h/run-flow config {:injects [[[:src :in] [1]]]})
             (fn [{:keys [error]}]
               (is (= 1 (count error))
                   "an output nothing is connected to is an error, not a drop")
               (is (= :src (get (first error) ::fk/pid)))
               (is (some? (get (first error) ::fk/ex)))))))

(deftest an-init-that-throws-stops-the-processes-already-started
  (let [seen (atom [])
        started (flow/map->step
                 {:describe (fn [] {:ins {:in "anything"}})
                  :transition (fn [state transition] (swap! seen conj transition) state)
                  :transform (fn [state _in _msg] [state nil])})
        failing (flow/map->step
                 {:describe (fn [] {:ins {:in "anything"}})
                  :init (fn [_args] (throw (ex-info "init boom" {})))
                  :transform (fn [state _in _msg] [state nil])})
        ;; Because :a starts before :z on the two platforms, :a runs when
        ;; the init of :z throws.
        config {:procs {:a {:proc (flow/process started)}
                        :z {:proc (flow/process failing)}}
                :conns []}]
    (is (h/throws? (fn [] (flow/start (flow/create-flow config))))
        "start rethrows the init's exception")
    ;; :a handles the stop after start throws.
    (h/check (h/settle 100)
             (fn [_]
               (is (= [::fk/stop] @seen)
                   "and the process that had started is told to stop")))))

;; The describe lists ::flow/report in :outs. The flow must still give the
;; process the report channel.
(deftest report-output-reaches-the-report-channel
  (let [step (flow/map->step
              {:describe (fn [] {:ins {:in "anything"}
                                 :outs {::fk/report "the reports"}})
               :transform (fn [state _in msg]
                            [state {::fk/report [(inc msg)]}])})
        config {:procs {:talker {:proc (flow/process step)}} :conns []}]
    (h/check (h/run-flow config {:injects [[[:talker :in] [41]]]})
             (fn [{:keys [report]}]
               (is (= [42] report)
                   "output on ::flow/report arrives on the report channel")))))

(deftest init-receives-the-args-and-the-pid
  (let [step (flow/map->step
              {:describe (fn [] {:params {:factor "a multiplier"} :ins {:in "numbers"}})
               :init identity
               :transform (fn [state _in _msg] [state nil])})
        config {:procs {:mul {:proc (flow/process step) :args {:factor 3}}}
                :conns []}]
    (h/check (h/run-flow config {:probe h/ping-all})
             (fn [pinged]
               (let [state (get (get pinged :mul) ::fk/state)]
                 (is (= 3 (:factor state)) "the proc-def's :args reach init")
                 (is (= :mul (get state ::fk/pid))
                     "init also receives ::flow/pid"))))))

(deftest chan-opts-apply-a-transducer-to-an-input
  (let [sink (atom [])
        config {:procs {:snk {:proc (flow/process (h/collecting-step sink))
                              :chan-opts {:in {:buf-or-n 4 :xform (map inc)}}}}
                :conns []}]
    (h/check (h/run-flow config {:injects [[[:snk :in] [1 2]]]})
             (fn [_]
               (is (= [2 3] @sink)
                   "an :xform in chan-opts runs on the way into the process")))))

(deftest a-chan-opts-xform-needs-a-buf-or-n
  (let [config {:procs {:snk {:proc (flow/process (h/collecting-step (atom [])))
                              :chan-opts {:in {:xform (map inc)}}}}
                :conns []}]
    (is (h/throws? (fn [] (flow/start (flow/create-flow config))))
        "the default buffer of 10 is only for a channel without an :xform")))

(deftest signals-reach-only-the-selecting-processes
  (let [heard (atom [])
        deaf (atom [])
        config {:procs {:listener {:proc (flow/process (listening-step heard))}
                        :ignorer {:proc (flow/process (h/collecting-step deaf))}}
                :conns []}]
    (h/check (h/run-flow config {:injects [[[::fk/cast :tick] [:now]]]})
             (fn [_]
               (is (= [[:tick :now]] @heard)
                   "a selecting process receives the signal id and the message")
               (is (= [] @deaf)
                   "a process that selects no signals receives nothing")))))

(deftest a-cast-output-reaches-the-selecting-process
  (let [heard (atom [])
        caster (flow/map->step
                {:describe (fn [] {:ins {:in "anything"}})
                 :transform (fn [state _in msg]
                              [state (h/coord-output [::fk/cast :tick] [msg])])})
        config {:procs {:caster {:proc (flow/process caster)}
                        :listener {:proc (flow/process (listening-step heard))}}
                :conns []}]
    (h/check (h/run-flow config {:injects [[[:caster :in] [:now]]]})
             (fn [{:keys [error]}]
               (is (= [[:tick :now]] @heard)
                   "a [::flow/cast signal-id] output key sends its messages as signals")
               (is (= [] error))))))

(deftest a-coord-output-reaches-the-named-input
  (let [sink (atom [])
        router (flow/map->step
                {:describe (fn [] {:ins {:in "anything"}})
                 :transform (fn [state _in msg]
                              [state (h/coord-output [:snk :in] [msg])])})
        config {:procs {:router {:proc (flow/process router)}
                        :snk {:proc (flow/process (h/collecting-step sink))}}
                :conns []}]
    (h/check (h/run-flow config {:injects [[[:router :in] [:direct]]]})
             (fn [{:keys [error]}]
               (is (= [:direct] @sink)
                   "a [pid in-id] output key writes to that input without a connection")
               (is (= [] error))))))

(deftest a-coord-output-can-name-an-output
  (let [sink (atom [])
        router (flow/map->step
                {:describe (fn [] {:ins {:in "anything"}})
                 :transform (fn [state _in msg]
                              [state (h/coord-output [:src :out] [msg])])})
        config {:procs {:router {:proc (flow/process router)}
                        :src {:proc (flow/process (h/doubling-step))}
                        :snk {:proc (flow/process (h/collecting-step sink))}}
                :conns [[[:src :out] [:snk :in]]]}]
    (h/check (h/run-flow config {:injects [[[:router :in] [:via-output]]]})
             (fn [{:keys [error]}]
               (is (= [:via-output] @sink)
                   "a [pid out-id] output key writes to the channel of that output")
               (is (= [] error))))))

(deftest a-coord-output-to-an-unconnected-output-is-dropped
  (let [router (flow/map->step
                {:describe (fn [] {:ins {:in "anything"}})
                 :transform (fn [state _in msg]
                              [state (h/coord-output [:src :out] [msg])])})
        config {:procs {:router {:proc (flow/process router)}
                        :src {:proc (flow/process (h/doubling-step))}}
                :conns []}]
    (h/check (h/run-flow config {:injects [[[:router :in] [:dropped]]]})
             (fn [{:keys [error]}]
               (is (= [] error)
                   "the resolver gives nil for an output with no connection, and the process drops the messages")))))

(deftest inject-at-an-undeclared-coord-throws
  (let [config {:procs {:p {:proc (flow/process (h/doubling-step))}} :conns []}]
    (h/check (h/run-flow config {:probe (fn [f _]
                                          (h/thrown (fn [] (flow/inject f [:p :nope] [:msg]))))})
             (fn [ex]
               (is (= "can't resolve channel with io-id" (ex-message ex))
                   "inject throws when it is called, before it returns")
               (is (= {:io-id [:p :nope]} (ex-data ex)))))))

(deftest a-paused-process-holds-its-messages
  (let [sink (atom [])
        config {:procs {:snk {:proc (flow/process (h/collecting-step sink))}}
                :conns []}]
    (h/check (h/run-flow config {:paused [:snk]
                                 :injects [[[:snk :in] [1 2]]]})
             (fn [_]
               (is (= [] @sink)
                   "a paused process reads no messages")))))

(deftest ping-reports-status-and-state
  (let [config {:procs {:a {:proc (flow/process (h/doubling-step))}
                        :b {:proc (flow/process (h/doubling-step))}}
                :conns [[[:a :out] [:b :in]]]}]
    (h/check (h/run-flow config {:probe h/ping-all})
             (fn [pinged]
               (is (= [:a :b] (sort (keys pinged)))
                   "ping answers for every process")
               (is (= :running (get (get pinged :a) ::fk/status))
                   "a resumed process reports :running")
               (is (= :a (get (get pinged :a) ::fk/pid))
                   "each answer names its process")))))

(deftest lift1-step-swallows-a-nil-return
  (let [sink (atom [])
        config (h/pipeline (flow/process
                            (flow/lift1->step (fn [n] (when (odd? n) n))))
                           sink)]
    (h/check (h/run-flow config {:injects [[[:src :in] [1 2 3 4]]]})
             (fn [{:keys [error]}]
               (is (= [1 3] @sink)
                   "lift1->step emits nothing when the fn returns nil")
               (is (= [] error)
                   "and a nil return gives no error")))))

(deftest lift-star-step-emits-every-value-of-the-collection
  (let [sink (atom [])
        config (h/pipeline (flow/process (flow/lift*->step (fn [n] [n n])))
                           sink)]
    (h/check (h/run-flow config {:injects [[[:src :in] [1 2]]]})
             (fn [_]
               (is (= [1 1 2 2] @sink)
                   "lift*->step emits each item the fn returns")))))

(deftest map-step-composes-the-four-arities
  (let [sink (atom [])
        step (flow/map->step
              {:describe (fn [] {:params {:base "a starting count"}
                                 :ins {:in "numbers"}
                                 :outs {:out "running totals"}})
               :init (fn [args] {:total (:base args)})
               :transition (fn [state _transition] state)
               :transform (fn [state _in msg]
                            (let [total (+ (:total state) msg)]
                              [{:total total} {:out [total]}]))})
        config {:procs {:sum {:proc (flow/process step) :args {:base 10}}
                        :snk {:proc (flow/process (h/collecting-step sink))}}
                :conns [[[:sum :out] [:snk :in]]]}]
    (h/check (h/run-flow config {:injects [[[:sum :in] [1 2 3]]]})
             (fn [_]
               (is (= [11 13 16] @sink)
                   "map->step threads state from init through every transform")))))

(deftest a-compute-workload-produces-the-same-output
  (let [sink (atom [])
        config (h/pipeline (flow/process (h/doubling-step)
                                         {:workload :compute
                                          :compute-timeout-ms 2000})
                           sink)]
    (h/check (h/run-flow config {:injects [[[:src :in] [1 2 3]]]})
             (fn [_]
               (is (= [2 4 6] @sink)
                   "declaring :workload :compute does not change the result")))))

(deftest a-compute-step-that-takes-too-long-reports-an-error
  (let [config {:procs {:slow {:proc (flow/process (h/stalling-step 400)
                                                   {:workload :compute
                                                    :compute-timeout-ms 50})}}
                :conns []}]
    (h/check (h/run-flow config {:injects [[[:slow :in] [:go]]]})
             (fn [{:keys [error]}]
               (is (= 1 (count error))
                   "a transform that takes more than :compute-timeout-ms reports one error")
               (is (= :slow (get (first error) ::fk/pid))
                   "which names the process")))))

(deftest a-stopped-flow-can-start-again
  (let [sink (atom [])
        f (flow/create-flow (h/pipeline sink))
        opts {:injects [[[:src :in] [1 2]]]
              :probe (fn [_ _] (let [seen @sink] (reset! sink []) seen))}]
    (h/check (h/run f opts)
             (fn [first-run]
               (h/check (h/run f opts)
                        (fn [second-run]
                          (is (= [2 4] first-run) "the first run carries every message")
                          (is (= [2 4] second-run)
                              "and so does the run after a stop and a restart")))))))

(deftest a-second-start-reports-already-running
  (let [config {:procs {:p {:proc (flow/process (h/doubling-step))}} :conns []}]
    (h/check (h/run-flow config {:probe (fn [f started] [started (flow/start f)])})
             (fn [[first-start second-start]]
               (is (nil? (:already-running first-start))
                   "the first start has no :already-running")
               (is (true? (:already-running second-start))
                   "a start of a running flow has :already-running true")
               (is (identical? (:report-chan first-start) (:report-chan second-start))
                   "and returns the same channels")))))

(deftest each-command-returns-true
  (let [config {:procs {:p {:proc (flow/process (h/doubling-step))}} :conns []}]
    (h/check (h/run-flow config {:probe (fn [f _]
                                          (h/all [(flow/pause f)
                                                  (flow/resume f)
                                                  (flow/pause-proc f :p)
                                                  (flow/resume-proc f :p)
                                                  (flow/pause-proc f :no-such-pid)]))})
             (fn [returns]
               (is (= [true true true true true] returns)
                   "pause, resume, pause-proc and resume-proc return true, also for an unknown pid")))))

(deftest a-command-to-a-flow-that-does-not-run-throws
  (let [f (flow/create-flow {:procs {:p {:proc (flow/process (h/doubling-step))}}
                             :conns []})
        ex (h/thrown (fn [] (flow/pause f)))]
    (is (= "flow not running" (ex-message ex)))
    (is (nil? (ex-data ex)) "the error is not an ex-info")))

(deftest a-ping-of-a-flow-that-does-not-run-throws
  (let [f (flow/create-flow {:procs {:p {:proc (flow/process (h/doubling-step))}}
                             :conns []})]
    (is (= "flow not running" (ex-message (h/thrown (fn [] (flow/ping f)))))
        "ping throws when it is called, before it returns")
    (is (= "flow not running" (ex-message (h/thrown (fn [] (flow/ping-proc f :p)))))
        "and so does ping-proc")))

;; Because upstream holds a lock for the whole stop, the two stops run one
;; after the other on the JVM, in either sequence.
(deftest overlapping-stops-return-true-once
  (let [config {:procs {:p {:proc (flow/process (h/doubling-step))}} :conns []}]
    (h/check (h/run-flow config {:probe (fn [f _]
                                          (h/concurrently [(fn [] (flow/stop f))
                                                           (fn [] (flow/stop f))]))})
             (fn [returns]
               (is (= 1 (count (filter true? returns)))
                   "one of two overlapping stops returns true")
               (is (= 1 (count (filter nil? returns)))
                   "and the other returns nil, as a stop of a stopped flow does")))))

(deftest ping-reports-the-transform-count-and-io-sets
  (let [config (h/pipeline (atom []))]
    ;; Five messages, because no io set in this flow has five entries. A
    ;; count that does not come from the loop cannot pass by accident.
    (h/check (h/run-flow config {:injects [[[:src :in] [1 2 3 4 5]]]
                                 :probe h/ping-all})
             (fn [pinged]
               (let [src (get pinged :src)]
                 (is (= 5 (get src ::fk/count))
                     "ping reports the number of messages transformed")
                 (is (= [:in] (keys (get src ::fk/ins)))
                     "the ins map carries the declared inputs")
                 (is (= [:out] (keys (get src ::fk/outs)))
                     "the outs map excludes the reserved error and report outs"))))))

;; The stall must be longer than all the waits and the two ping timeouts,
;; with a margin for a slow machine. A stall of 2000 ms is a margin of more
;; than 3x, because the waits are 150 ms and each ping is 200 ms.
(deftest ping-omits-a-process-stuck-in-its-transform
  (let [config {:procs {:stuck {:proc (flow/process (h/stalling-step 2000))}
                        :ok {:proc (flow/process (h/doubling-step))}}
                :conns []}]
    (h/check (h/run-flow config {:injects [[[:stuck :in] [:go]]]
                                 :wait-ms 100
                                 :probe (h/ping-both :stuck 200)})
             (fn [{:keys [all one]}]
               (is (= [:ok] (keys all))
                   "ping returns only the processes that answered in time")
               (is (nil? one)
                   "ping-proc yields nil when the process cannot answer")))))

(deftest ping-yields-nil-when-no-process-answers
  (let [config {:procs {:stuck {:proc (flow/process (h/stalling-step 2000))}}
                :conns []}]
    (h/check (h/run-flow config {:injects [[[:stuck :in] [:go]]]
                                 :wait-ms 100
                                 :probe (h/ping-both :stuck 200)})
             (fn [{:keys [all one]}]
               (is (nil? all)
                   "a ping that no process answers yields nil, not an empty map")
               (is (nil? one)
                   "and a single-process ping on it yields nil too")))))

;; This test has no stall, because the write stays parked until the stop
;; of the harness releases it. The waits are only for :src to take the
;; first message and park on the second.
(deftest ping-during-a-blocked-write-reports-the-pre-transform-state
  (let [counting (flow/map->step
                  {:describe (fn [] {:ins {:in "anything"} :outs {:out "the same"}})
                   :init (fn [_args] {:n 0})
                   :transform (fn [state _in msg]
                                [{:n (inc (:n state))} {:out [msg]}])})
        config {:procs {:src {:proc (flow/process counting)}
                        :snk {:proc (flow/process (h/collecting-step (atom [])))
                              :chan-opts {:in {:buf-or-n 1}}}}
                :conns [[[:src :out] [:snk :in]]]}]
    ;; Because :snk is paused and its input buffers one message, :src
    ;; writes the first output and then parks on the second.
    (h/check (h/run-flow config {:paused [:snk]
                                 :injects [[[:src :in] [:a :b :c]]]
                                 :probe h/ping-all})
             (fn [pinged]
               (is (= 1 (:n (get (get pinged :src) ::fk/state)))
                   "a ping answered mid-write reports the state before the blocked transform")))))

(deftest in-ports-and-out-ports-join-the-process-io-set
  (let [ext-in (a/chan 5)
        ext-out (a/chan 5)
        step (flow/map->step
              {:describe (fn [] {})
               :init (fn [_args] {::fk/in-ports {:from ext-in}
                                  ::fk/out-ports {:to ext-out}})
               :transform (fn [state in msg] [state {:to [[in (* 2 msg)]]}])})
        config {:procs {:bridge {:proc (flow/process step)}} :conns []}]
    (a/put! ext-in 3)
    (a/put! ext-in 4)
    (h/check (h/run-flow config {})
             (fn [_]
               (is (= [[:from 6] [:from 8]] (h/poll-all ext-out))
                   "an in-port feeds the transform under its cid and an out-port carries the output")
               ;; run-flow stops the flow and waits before it calls this fn.
               ;; Because the ports belong to the user, they must be open
               ;; after the stop.
               (is (h/open? ext-in)
                   "stopping the flow leaves the user's in-port open")
               (is (h/open? ext-out)
                   "and the user's out-port open")))))

(deftest an-input-filter-selects-the-inputs
  (let [seen (atom [])
        step (flow/map->step
              {:describe (fn [] {:ins {:a "read" :b "not read"}})
               :init (fn [_args] {::fk/input-filter #{:a}})
               :transform (fn [state in msg] (swap! seen conj [in msg]) [state nil])})
        config {:procs {:p {:proc (flow/process step)}} :conns []}]
    (h/check (h/run-flow config {:injects [[[:p :a] [1]] [[:p :b] [2]]]})
             (fn [_]
               (is (= [[:a 1]] @seen)
                   "the process reads only the inputs that ::flow/input-filter accepts")))))

(deftest a-closed-in-port-leaves-the-read-set
  (let [ext-in (a/chan 5)
        seen (atom [])
        step (flow/map->step
              {:describe (fn [] {})
               :init (fn [_args] {::fk/in-ports {:from ext-in}})
               :transform (fn [state in msg] (swap! seen conj [in msg]) [state nil])})
        config {:procs {:p {:proc (flow/process step)}} :conns []}]
    (a/put! ext-in 1)
    (a/close! ext-in)
    (h/check (h/run-flow config {})
             (fn [_]
               (is (= [[:from 1] [:from nil]] @seen)
                   "the transform gets one nil for the closed input, and no more")))))

(deftest starting-without-args-throws-when-params-declared
  (let [step (flow/map->step
              {:describe (fn [] {:params {:factor "required"} :ins {:in "numbers"}})
               :init identity
               :transform (fn [state _in _msg] [state nil])})
        launcher (flow/process step)]
    (is (= "Assert failed: must provide :args if :params\n(or (not params) args)"
           (ex-message (h/thrown (fn [] (h/start-proc launcher {:pid :p})))))
        "a step declaring :params cannot start without :args")))

#?(:cljs (h/run-suite! "cljc-flow.flow-test"))

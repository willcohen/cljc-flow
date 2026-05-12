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

(ns cljc-flow.harness
  "The adapters for the parity suites.

   All assertions in the suites are shared source. This namespace has only
   the code that is different on each platform. That is the code that
   operates a flow or a channel, because the JVM blocks where squint
   returns a promise. It is also the code that reaches a different API,
   for example an Executor or an exec fn. Keep each adapter small. The suites
   compare the two libraries, and they cannot compare logic that is in an
   adapter."
  (:refer-clojure :exclude #?(:clj [await take] :cljs [take]))
  (:require
   #?(:clj [clojure.core.async :as a]
      :cljs ["../../out/cljc_flow/core.mjs" :as a])
   #?(:clj [clojure.core.async.flow :as flow]
      :cljs ["../../out/cljc_flow/flow.mjs" :as flow])
   #?(:clj [clojure.core.async.flow.spi :as spi])
   #?(:clj [clojure.core.async.impl.protocols :as impl]
      :cljs ["../../out/cljc_flow/protocols.mjs" :as impl])
   #?(:cljs [cljs.test :as t]))
  #?(:clj (:import [java.util.concurrent Executor ExecutionException Future TimeUnit])))

(def settle-ms 250)

#?(:clj
   (defn await
     "Because a JVM operation blocks and returns its value, the same
      ^:async body runs on the two platforms. A suite that refers this fn
      on the JVM can write a go block of upstream as an ^:async fn."
     [x]
     x))

(defn all
  [results]
  #?(:clj (vec results)
     :cljs (js/Promise.all (to-array results))))

(defn check
  "Call `assertions` with `result`. On the JVM, `result` is a value, or a
   delay that check forces. On squint, `result` is a promise, and `check`
   returns the chained promise. The test returns that promise, and
   cljs.test waits for it."
  [result assertions]
  #?(:clj (assertions (force result))
     :cljs (.then result assertions)))

(defn async-done
  "Return [done finished], the port of the async macro of cljs.test. Call
   `done` when the test completes. Give `finished` to check. On the JVM,
   check waits up to 10 s for `done`. On squint, `finished` is a promise."
  []
  #?(:clj (let [p (promise)]
            [(fn [] (deliver p true)) (delay (deref p 10000 :timeout))])
     :cljs (let [r (js/Promise.withResolvers)]
             [(fn [] ((.-resolve r) true)) (.-promise r)])))

(defn throws?
  [thunk]
  (try (thunk) false
       (catch #?(:clj Throwable :cljs :default) _ true)))

(defn thrown
  [thunk]
  (try (thunk) nil
       (catch #?(:clj Throwable :cljs :default) e e)))

(defn doubling-step
  []
  (flow/map->step
   {:describe (fn [] {:ins {:in "numbers"} :outs {:out "doubled numbers"}})
    :transform (fn [state _in msg] [state {:out [(* 2 msg)]}])}))

(defn collecting-step
  [sink]
  (flow/map->step
   {:describe (fn [] {:ins {:in "anything"}})
    :transform (fn [state _in msg]
                 (swap! sink conj msg)
                 [state nil])}))

(defn pipeline
  ([sink] (pipeline (flow/process (doubling-step)) sink))
  ([src-proc sink]
   {:procs {:src {:proc src-proc}
            :snk {:proc (flow/process (collecting-step sink))}}
    :conns [[[:src :out] [:snk :in]]]}))

(defn poll-all
  "Return all values that `ch` holds at this time. One body, because
   poll! does not block on the JVM or on squint."
  [ch]
  (loop [acc []]
    (if-let [v (a/poll! ch)]
      (recur (conj acc v))
      acc)))

(defn drain
  [ch]
  #?(:clj (a/<!! (a/into [] ch))
     :cljs (a/take-promise (a/into [] ch))))

(defn drain-all
  [chs]
  #?(:clj (mapv drain chs)
     :cljs (js/Promise.all (to-array (map drain chs)))))

(defn take1
  [ch]
  #?(:clj (first (a/alts!! [ch (a/timeout settle-ms)]))
     :cljs (.then (a/alts-promise [ch (a/timeout settle-ms)]) first)))

(defn alts-ports
  "Do `n` alts on `ports` without :priority. Return the port of each alts.
   Each port must have `n` operations ready. If not, an alts parks."
  [ports n]
  #?(:clj (vec (repeatedly n #(second (a/alts!! ports))))
     :cljs (.then (js/Promise.all (to-array (repeatedly n #(a/alts-promise ports))))
                  (fn [results] (mapv second results)))))

(defn settle
  [ms]
  #?(:clj (Thread/sleep ms)
     :cljs (js/Promise. (fn [resolve] (js/setTimeout resolve ms)))))

(defn put
  [ch v]
  #?(:clj (a/>!! ch v)
     :cljs (a/put-promise ch v)))

(defn take
  [ch]
  #?(:clj (a/<!! ch)
     :cljs (a/take-promise ch)))

(defn alts
  ([ports] (alts ports nil))
  ([ports opts]
   #?(:clj (apply a/alts!! ports (mapcat identity opts))
      :cljs (a/alts-promise ports opts))))

(defn spawn
  "Call `f` and do not wait for it. On the JVM, `f` runs in a future. On
   squint, `f` is an ^:async fn, and the call returns at its first await."
  [f]
  #?(:clj (future (f))
     :cljs (f)))

(defn concurrently
  [thunks]
  #?(:clj (mapv deref (mapv (fn [f] (future (f))) thunks))
     :cljs (js/Promise.all (to-array (map (fn [f] (f)) thunks)))))

(defn- outputs [_f {:keys [report-chan error-chan]}]
  {:report (poll-all report-chan)
   :error (poll-all error-chan)})

(defn ^:async run
  "Start the flow `f` and resume it. Pause each pid in :paused, inject
   each [coord msgs] of :injects, and wait :wait-ms. Then call :probe with
   `f` and the map that start returned, and stop the flow.

   Return the value of :probe, or a promise of it on squint. The default
   probe returns {:report [...] :error [...]}."
  [f {:keys [injects paused wait-ms probe] :or {wait-ms settle-ms probe outputs}}]
  (let [started (flow/start f)]
    (await (flow/resume f))
    (doseq [pid paused] (await (flow/pause-proc f pid)))
    (await (settle 50))
    (doseq [[coord msgs] injects] (await (flow/inject f coord msgs)))
    (await (settle wait-ms))
    (let [result (await (probe f started))]
      (await (flow/stop f))
      ;; stop returns before each process handles the command. A test of
      ;; stop behavior must wait for that.
      (await (settle 100))
      result)))

(defn run-flow
  [config opts]
  (run (flow/create-flow config) opts))

(defn ping-all
  [f _]
  (flow/ping f))

(defn ping-both
  [pid timeout-ms]
  (fn ^:async probe [f _]
    (let [all (await (flow/ping f :timeout-ms timeout-ms))
          one (await (flow/ping-proc f pid :timeout-ms timeout-ms))]
      {:all all :one one})))

(defn force-future
  "Return the result of a futurized call. On the JVM this is a deref of
   the future. On squint it is the promise, and `check` chains it."
  [fut]
  #?(:clj (deref fut)
     :cljs fut))

(defn flagging-exec
  "Return an exec that sets the atom `flag` to true when it gets a job. On
   the JVM it is the Executor of upstream's test. On squint it is an exec
   fn."
  [flag]
  #?(:clj (reify Executor
            (execute [_ r]
              (reset! flag true)
              (future (.run ^Runnable r))))
     :cljs (fn [job]
             (reset! flag true)
             (.then (js/Promise.resolve nil) (fn [_] (job))))))

(defn future-cause
  "Return what the fn of the futurized call `fut` threw, or nil. On the
   JVM, .get throws an ExecutionException that has the error as its cause.
   On squint, the promise rejects with the error."
  [fut]
  #?(:clj (try (.get ^Future fut 1000 TimeUnit/MILLISECONDS)
               nil
               (catch ExecutionException e (.getCause e)))
     :cljs (.then fut (fn [_] nil) identity)))

(defn unblocking-buffer?
  "Return true if `b` does not block a put. Because cljc-flow/core does
   not export upstream's unblocking-buffer?, the squint body tests the
   marker protocol, as upstream's fn does."
  [b]
  #?(:clj (a/unblocking-buffer? b)
     :cljs (satisfies? impl/UnblockingBuffer b)))

(defn open? [ch]
  (not (impl/closed? ch)))

(defn coord-output
  "Return the output map of a transform that writes `msgs` to `coord`, a
   [pid in-id] or a [::flow/cast signal-id]. Because a squint map changes
   a vector key into a string, the squint body is a js/Map."
  [coord msgs]
  #?(:clj {coord msgs}
     :cljs (js/Map. [[coord msgs]])))

(defn start-proc
  "Start `launcher` with `config` and without a flow. Upstream starts a
   launcher through the spi protocol. The launcher of cljc-flow is a fn."
  [launcher config]
  #?(:clj (spi/start launcher config)
     :cljs (launcher config)))

(defn stalling-step
  [ms]
  (flow/map->step
   {:describe (fn [] {:ins {:in "anything"}})
    :transform (fn [state _in _msg]
                 #?(:clj (do (Thread/sleep ms) [state nil])
                    :cljs (js/Promise.
                           (fn [resolve]
                             (js/setTimeout (fn [] (resolve [state nil])) ms)))))}))

#?(:cljs
   (defn run-suite!
     "Run the tests of the namespace `ns-name`. Exit node with 1 if a test
      fails. The name is an argument because squint gives a run-tests call
      without arguments the namespace in which squint compiles the call.

      A suite that stops must fail. A deadlocked test leaves no pending
      timer. The event loop of node then becomes empty, and the process
      exits with 0 and no summary. CI reads that as a pass. The watchdog
      timer keeps the event loop open until the summary clears it."
     [ns-name]
     (let [watchdog (js/setTimeout
                     (fn []
                       (js/console.error "watchdog: suite did not complete")
                       (some-> js/globalThis.process (.exit 1)))
                     60000)]
       (.then (js/Promise.resolve (t/run-tests ns-name))
              (fn [results]
                (js/clearTimeout watchdog)
                (when (pos? (+ (or (get results "fail") 0)
                               (or (get results "error") 0)))
                  (some-> js/globalThis.process (.exit 1))))))))

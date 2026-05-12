;; Copyright (c) 2026 Will Cohen
;;
;; Part of cljc-flow, under the Eclipse Public License 1.0.
;; See LICENSE for license information.
;; SPDX-License-Identifier: EPL-1.0

(ns cljc-flow.workload-test
  "The tests that run only on squint. The tests of the exec fn are here,
   because upstream takes an Executor in its place. The other tests are
   for behavior that the parity suites cannot see through the public API."
  #?(:cljs (:require [cljs.test :refer [deftest is]]
                     ["../../out/cljc_flow/core.mjs" :as a]
                     ["../../out/cljc_flow/flow.mjs" :as flow]
                     ["./harness.mjs" :as h])))

#?(:cljs
   (do
     (defn- recording-exec [submits]
       (fn [job]
         (swap! submits inc)
         (js/Promise. (fn [resolve] (resolve (job))))))

     (deftest a-compute-step-goes-to-the-compute-pool
       (let [sink (atom [])
             submits (atom 0)
             pool (recording-exec submits)
             config (assoc (h/pipeline (flow/process (h/doubling-step)
                                                     {:workload :compute})
                                       sink)
                           :compute-exec pool)]
         (h/check (h/run-flow config {:injects [[[:src :in] [1 2 3]]]})
                  (fn [_]
                    (is (= 3 @submits)
                        "every transform of a :compute step reaches the pool")
                    (is (= [2 4 6] @sink)
                        "and the pool's return still flows downstream")))))

     (deftest a-mixed-step-never-reaches-the-pool
       (let [sink (atom [])
             submits (atom 0)
             pool (recording-exec submits)
             config (assoc (h/pipeline sink)
                           :compute-exec pool)]
         (h/check (h/run-flow config {:injects [[[:src :in] [1 2]]]})
                  (fn [_]
                    (is (= 0 @submits) "a :mixed step runs inline")
                    (is (= [2 4] @sink))))))

     (deftest process-opts-override-the-declared-workload
       (let [sink (atom [])
             submits (atom 0)
             pool (recording-exec submits)
             declared (flow/map->step
                       {:describe (fn [] {:workload :compute
                                          :ins {:in "numbers"}
                                          :outs {:out "numbers"}})
                        :transform (fn [state _in msg] [state {:out [msg]}])})
             config (assoc (h/pipeline (flow/process declared {:workload :mixed})
                                       sink)
                           :compute-exec pool)]
         (h/check (h/run-flow config {:injects [[[:src :in] [1]]]})
                  (fn [_]
                    (is (= 0 @submits)
                        ":workload in the process opts wins over the describe map")
                    (is (= [1] @sink))))))

     ;; A timer that race-timeout does not clear keeps node open for the
     ;; full timeout after the flow stops. The test records each timer that
     ;; has the compute timeout of the step as its delay, and each timer
     ;; that clearTimeout gets.
     (deftest a-settled-compute-step-clears-its-timer
       (let [sink (atom [])
             timeout-ms 987654
             timers (atom #{})
             cleared (atom #{})
             set-timeout js/globalThis.setTimeout
             clear-timeout js/globalThis.clearTimeout
             config (assoc (h/pipeline (flow/process (h/doubling-step)
                                                     {:workload :compute
                                                      :compute-timeout-ms timeout-ms})
                                       sink)
                           :compute-exec (recording-exec (atom 0)))]
         (set! js/globalThis.setTimeout
               (fn [f ms]
                 (let [id (set-timeout f ms)]
                   (when (= ms timeout-ms) (swap! timers conj id))
                   id)))
         (set! js/globalThis.clearTimeout
               (fn [id]
                 (swap! cleared conj id)
                 (clear-timeout id)))
         (.finally
          (h/check (h/run-flow config {:injects [[[:src :in] [1 2 3]]]})
                   (fn [_]
                     (is (= [2 4 6] @sink))
                     (is (= 3 (count @timers))
                         "each transform through the pool starts one timer")
                     (is (every? #(contains? @cleared %) @timers)
                         "and each timer is cleared when its step settles")))
          (fn []
            (set! js/globalThis.setTimeout set-timeout)
            (set! js/globalThis.clearTimeout clear-timeout)))))

     ;; The parity suites cannot see this. A put to a closed channel gives
     ;; false immediately on the two platforms, with or without the untap.
     ;; The mult of upstream is a reify that a test cannot examine. Only the
     ;; taps map of cljc-flow is open to a test.
     (deftest a-tap-whose-channel-closed-is-removed
       (let [src (a/chan 4)
             m (a/mult src)
             t (a/chan 1)]
         (a/tap m t)
         (a/close! t)
         (a/offer! src 1)
         (a/close! src)
         (h/check (h/settle 100)
                  (fn [_]
                    (is (zero? (.-size (:taps m)))
                        "a put refused by a closed tap untaps it")))))

     ;; Upstream's cljs impl logs with console.log. Because upstream's JVM
     ;; impl gives the error to the uncaught exception handler of the
     ;; thread, the parity suites cannot compare the two.
     (deftest the-default-ex-handler-logs-the-error-and-adds-nothing
       (let [logged (atom [])
             log js/console.log
             boom (ex-info "boom" {})
             ch (a/chan 2 (map (fn [x] (if (= x :bad) (throw boom) x))))]
         (set! js/console.log (fn [x] (swap! logged conj x)))
         (try
           (a/offer! ch :bad)
           (a/offer! ch :good)
           (finally (set! js/console.log log)))
         (is (= [boom] @logged) "the handler logs the error with console.log")
         (is (= [:good] (h/poll-all ch)) "and adds no value for it")))

     ;; Because the JVM calls the callback on a different thread, a parity
     ;; test cannot tell when it runs.
     (deftest a-parked-take-callback-runs-after-put-returns
       (let [ch (a/chan)
             seen (atom [])]
         (a/take! ch (fn [v] (swap! seen conj v)))
         (a/put! ch :v)
         (is (= [] @seen)
             "put! does not call the callback of a parked take on its own stack")
         (h/check (h/settle 10)
                  (fn [_]
                    (is (= [:v] @seen) "a later task calls it")))))

     (defn- heap-mb []
       (js/globalThis.gc)
       (/ (.-heapUsed (js/process.memoryUsage)) 1e6))

     (defn- ^:async count-until-closed [ch]
       (loop [n 0]
         (if (nil? (await (a/take-promise ch)))
           n
           (recur (inc n)))))

     (defn- ^:async heap-growth
       "Put `n` values on `from` while `outs` drain. Return the growth of
        the heap in MB before `from` closes, and the counts of `outs`."
       [from outs n]
       (let [counts (js/Promise.all (to-array (map count-until-closed outs)))
             h0 (heap-mb)]
         (loop [i 0]
           (when (< i n)
             (await (a/put-promise from i))
             (recur (inc i))))
         (let [growth (- (heap-mb) h0)]
           (a/close! from)
           {:growth growth :counts (vec (await counts))})))

     ;; A loop that recurs through a new call of its async fn holds each
     ;; promise of the chain until the loop ends, about 100 bytes a value.
     ;; Upstream's go-loop holds nothing. bb test:cljs runs this suite with
     ;; --expose-gc.
     (deftest a-long-pipe-or-mult-holds-no-memory-for-each-value
       (is (fn? js/globalThis.gc) "node runs with --expose-gc")
       (let [n 100000
             pipe-from (a/chan 1)
             pipe-to (a/chan 1)
             mult-from (a/chan 1)
             m (a/mult mult-from)
             taps [(a/chan 1) (a/chan 1)]]
         (a/pipe pipe-from pipe-to)
         (doseq [t taps] (a/tap m t))
         (h/check (js/Promise.all #js [(heap-growth pipe-from [pipe-to] n)
                                       (heap-growth mult-from taps n)])
                  (fn [[piped multed]]
                    (is (= [n] (:counts piped)))
                    (is (< (:growth piped) 3)
                        "a pipe of 100000 values keeps less than 3 MB")
                    (is (= [n n] (:counts multed)))
                    (is (< (:growth multed) 3)
                        "and so does a mult")))))

     ;; Because a callback with on-caller? false runs on a dispatch thread
     ;; on the JVM, a parity test cannot tell when it runs.
     (deftest on-caller-false-defers-the-callback
       (let [ch (a/chan 1)
             seen (atom [])]
         (a/put! ch :v (fn [ok] (swap! seen conj [:put ok])) false)
         (a/take! ch (fn [v] (swap! seen conj [:take v])) false)
         (is (= [] @seen) "neither callback runs before its call returns")
         (h/check (h/settle 10)
                  (fn [_]
                    (is (= [[:put true] [:take :v]] @seen)
                        "a later microtask runs each callback")))))

     ;; Because the JVM has threads, the host does not wait for a loop. On
     ;; squint the interval can run only when the loop waits for a
     ;; macrotask.
     (deftest a-busy-channel-loop-yields-to-the-host
       (let [ch (a/chan)
             ticks (atom 0)
             interval (js/setInterval (fn [] (swap! ticks inc)) 1)]
         ((fn ^:async produce []
            (loop [i 0]
              (if (< i 50000)
                (do (await (a/put-promise ch i))
                    (recur (inc i)))
                (a/close! ch)))))
         (h/check ((fn ^:async consume []
                     (loop [n 0]
                       (if (nil? (await (a/take-promise ch)))
                         n
                         (recur (inc n))))))
                  (fn [n]
                    (js/clearInterval interval)
                    (is (= 50000 n) "the consumer gets every value")
                    (is (pos? @ticks)
                        "and the interval ran while the two loops were busy")))))

     (h/run-suite! "cljc-flow.workload-test")))

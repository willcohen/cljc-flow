;; Copyright (c) 2026 Will Cohen
;;
;; Part of cljc-flow, under the Eclipse Public License 1.0.
;; See LICENSE for license information.
;; SPDX-License-Identifier: EPL-1.0

(ns cljc-flow.channel-test
  "The parity tests for the channel layer. The same source runs against
   clojure.core.async on the JVM and against cljc-flow.core on squint. A
   test that fails shows that the two libraries do not agree."
  (:require
   #?(:clj [clojure.test :refer [deftest is]]
      :cljs [cljs.test :refer [deftest is]])
   #?(:clj [clojure.core.async :as a]
      :cljs ["../../out/cljc_flow/core.mjs" :as a])
   #?(:clj [cljc-flow.harness :as h]
      :cljs ["./harness.mjs" :as h])))

(deftest a-closed-channel-drains-then-yields-nil
  (let [ch (a/chan 2)]
    (a/offer! ch :a)
    (a/close! ch)
    (is (= false (a/offer! ch :b)) "a closed channel refuses a put")
    (is (= [:a nil nil] [(a/poll! ch) (a/poll! ch) (a/poll! ch)])
        "buffered values survive the close, then takes yield nil")))

(deftest a-transducer-needs-a-buffer
  (is (h/throws? (fn [] (a/chan nil (map inc))))
      "an unbuffered channel refuses a transducer, because nothing would run it"))

(deftest put-and-take-callbacks-run-when-the-op-completes-at-once
  (let [ch (a/chan 1)
        puts (atom [])
        takes (atom [])]
    (is (= true (a/put! ch :v (fn [ok] (swap! puts conj ok))))
        "put! returns the result of a put that completes at once")
    (is (= [true] @puts) "and runs the callback with it")
    (is (nil? (a/take! ch (fn [v] (swap! takes conj v)))) "take! returns nil")
    (is (= [:v] @takes) "and runs the callback with the value")
    (is (= true (a/put! ch :w)) "put! without a callback returns the result too")))

(deftest callbacks-with-on-caller-false-still-run
  (let [ch (a/chan 1)
        [done finished] (h/async-done)
        seen (atom [])
        record (fn [x] (when (= 2 (count (swap! seen conj x))) (done)))]
    (is (= true (a/put! ch :v #(record [:put %]) false))
        "put! with on-caller? false returns the result of a put that completes at once")
    (is (nil? (a/take! ch #(record [:take %]) false))
        "take! with on-caller? false returns nil")
    (h/check finished
             (fn [_]
               (is (= [[:put true] [:take :v]] (sort-by first @seen))
                   "and each callback runs with its value")))))

(deftest alts-prefers-the-first-ready-port
  (let [first-ch (a/chan 1)
        second-ch (a/chan 1)]
    (a/offer! first-ch :first)
    (a/offer! second-ch :second)
    (h/check (h/alts [first-ch second-ch] {:priority true :default :none})
             (fn [r]
               (is (= [:first first-ch] r)
                   "with both ports ready, priority order decides")
               (is (= :second (a/poll! second-ch))
                   "the port that lost is left untouched")))))

(deftest alts-completes-on-a-closed-port
  (let [taken (a/chan 1)
        written (a/chan 1)]
    (a/close! taken)
    (a/close! written)
    (h/check (h/alts [taken] {:priority true :default :none})
             (fn [r]
               (is (= [nil taken] r)
                   "a take on a closed port completes with nil, not the default")
               (h/check (h/alts [[written :v]] {:priority true :default :none})
                        (fn [r2]
                          (is (= [false written] r2)
                              "a put on a closed port completes with false")))))))

(deftest alts-needs-at-least-one-port
  (is (= "Assert failed: alts must have at least one channel operation\n(pos? (count ports))"
         (ex-message (h/thrown (fn [] (h/alts [] {:priority true})))))
      "an alts with no ports throws when it is called"))

(deftest alts-refuses-a-nil-put
  (let [ch (a/chan 1)]
    (is (h/throws? (fn [] (h/alts [ch [ch nil]] {:priority true})))
        "an alts with a nil put throws when it is called, before it tries a port")
    (is (h/open? ch))))

(deftest alts-without-priority-picks-a-random-port
  (let [first-ch (a/chan 40)
        second-ch (a/chan 40)]
    (dotimes [_ 40]
      (a/offer! first-ch :x)
      (a/offer! second-ch :x))
    ;; One port gets all 40 alts by chance one time in 2^39.
    (h/check (h/alts-ports [first-ch second-ch] 40)
             (fn [chosen]
               (is (some #(identical? first-ch %) chosen)
                   "with both ports ready, some alts take from the first")
               (is (some #(identical? second-ch %) chosen)
                   "and some take from the second")))))

(deftest to-chan-takes-an-infinite-seq
  (h/check (h/take1 (a/to-chan! (range)))
           (fn [v]
             (is (= 0 v) "to-chan! counts at most 100 items to size its buffer"))))

(deftest onto-chan-returns-a-channel-that-closes-after-the-puts
  (let [ch (a/chan 4)]
    (h/check (h/drain (a/onto-chan! ch [:a :b] false))
             (fn [xs]
               (is (= [] (vec xs)) "the returned channel closes with no value")
               (is (= [:a :b] (h/poll-all ch))
                   "after each item is on the channel")
               (is (h/open? ch) "and the channel stays open")))))

(deftest pipe-returns-the-target-channel
  (let [to (a/chan 4)]
    (is (identical? to (a/pipe (a/to-chan! [1 2 3]) to))
        "pipe returns the target channel itself")))

(deftest pipe-with-close-false-leaves-the-target-open
  (let [to (a/chan 4)]
    (a/pipe (a/to-chan! [1 2]) to false)
    (h/check (h/settle 100)
             (fn [_]
               (is (= [1 2] (h/poll-all to)) "every value arrives")
               (is (h/open? to) "and the target stays open when the source closes")))))

(deftest merge-takes-one-value-at-a-time
  (let [c1 (a/chan 2)
        c2 (a/chan 2)]
    (doseq [ch [c1 c2]]
      (a/offer! ch :a)
      (a/offer! ch :b))
    (a/merge [c1 c2])
    (h/check (h/settle 100)
             (fn [_]
               (is (= 3 (+ (count (h/poll-all c1)) (count (h/poll-all c2))))
                   "a merge with no taker on out takes one value and waits for out")))))

(deftest merge-of-no-channels-closes
  (h/check (h/drain (a/merge []))
           (fn [xs] (is (= [] xs) "a merge with no sources closes at once"))))

(deftest split-accepts-a-set-as-the-predicate
  (let [[members others] (a/split #{2 4} (a/to-chan! [1 2 3 4]) 4 4)]
    (h/check (h/drain-all [members others])
             (fn [[m o]]
               (is (= [2 4] (vec m)) "a set routes its members to the true channel")
               (is (= [1 3] (vec o)) "and every other value to the false channel")))))

(deftest a-nil-result-closes-the-result-channel
  (h/check (h/drain-all [(a/reduce (fn [_ _] nil) :init (a/to-chan! [1 2]))
                         (a/transduce (map inc)
                                      (fn ([_] nil) ([acc _] acc))
                                      :init
                                      (a/to-chan! [1 2]))])
           (fn [[reduced transduced]]
             (is (= [] (vec reduced))
                 "a reduce to nil gives a channel that closes with no value")
             (is (= [] (vec transduced))
                 "and so does a transduce to nil"))))

(deftest into-collects-into-a-seed
  (h/check (h/drain (a/into [:seed] (a/to-chan! [1 2])))
           (fn [xs]
             (is (= [[:seed 1 2]] xs)
                 "into conjoins onto the collection it is given"))))

(deftest transduce-calls-the-completion-arity
  (let [f (fn
            ([acc] (conj acc :done))
            ([acc v] (conj acc v)))]
    (h/check (h/drain (a/transduce (map inc) f [] (a/to-chan! [1 2])))
             (fn [xs]
               (is (= [[2 3 :done]] xs)
                   "the result goes through the one-argument arity of f")))))

(deftest a-mult-without-taps-consumes-and-drops
  (let [src (a/chan 4)
        m (a/mult src)
        t (a/chan 4)]
    (a/offer! src 1)
    (a/offer! src 2)
    ;; The wait lets the loop of the mult take 1 and 2 before the tap.
    (h/check (h/settle 100)
             (fn [_]
               (a/tap m t)
               (a/offer! src 3)
               (a/close! src)
               (h/check (h/drain t)
                        (fn [xs]
                          (is (= [3] (vec xs))
                              "values that arrive while no tap is registered are dropped")))))))

(deftest a-tap-with-close-false-stays-open
  (let [src (a/chan 4)
        m (a/mult src)
        stays (a/chan 4)
        closes (a/chan 4)]
    (a/tap m stays false)
    (is (identical? closes (a/tap m closes)) "tap returns the channel")
    (a/onto-chan! src [1])
    (h/check (h/drain closes)
             (fn [xs]
               (is (= [1] (vec xs)) "a close? true tap gets the values and closes")
               (is (= [1] (h/poll-all stays)) "a close? false tap gets the same values")
               (is (h/open? stays) "and stays open when the source closes")))))

(deftest a-mult-blocks-the-source-while-a-tap-is-full
  (let [src (a/chan 1)
        m (a/mult src)
        t (a/chan 1)]
    (a/tap m t)
    (a/offer! src 1)
    ;; After the wait, t holds 1. Because t is full, the loop of the mult
    ;; then parks on the put of 2, and 3 fills src.
    (h/check (h/settle 100)
             (fn [_]
               (a/offer! src 2)
               (a/offer! src 3)
               (is (nil? (a/offer! src 4))
                   "with the distribution parked, the source's buffer stays full")
               (a/close! src)
               (h/check (h/drain t)
                        (fn [xs]
                          (is (= [1 2 3] (vec xs))
                              "the refused value never reaches the tap")))))))

(deftest untap-detaches-only-that-tap
  (let [src (a/chan 4)
        m (a/mult src)
        stays (a/chan 4)
        leaves (a/chan 4)]
    (a/tap m stays)
    (a/tap m leaves)
    (is (nil? (a/untap m leaves)) "untap returns nil")
    (a/onto-chan! src [1 2])
    (h/check (h/drain stays)
             (fn [xs]
               (is (= [1 2] (vec xs)) "the remaining tap still gets every value")
               (is (= [] (h/poll-all leaves)) "the untapped channel gets nothing")))))

(deftest untap-all-detaches-every-tap
  (let [src (a/chan 4)
        m (a/mult src)
        t1 (a/chan 4)
        t2 (a/chan 4)]
    (a/tap m t1)
    (a/tap m t2)
    (is (nil? (a/untap-all m)) "untap-all returns nil")
    (a/offer! src 1)
    (a/close! src)
    (h/check (h/settle 100)
             (fn [_]
               (is (= [] (h/poll-all t1)) "the first former tap receives nothing")
               (is (= [] (h/poll-all t2)) "nor does the second")))))

(deftest a-reduced-xform-closes-the-channel
  (let [ch (a/chan 4 (take 2))]
    (is (= [true true false] [(a/offer! ch 1) (a/offer! ch 2) (a/offer! ch 3)])
        "the put that completes the transducer closes the channel")
    (is (= [1 2 nil] [(a/poll! ch) (a/poll! ch) (a/poll! ch)])
        "the values before the close stay available")))

(deftest an-ex-handler-return-goes-into-the-buffer
  (let [boom (fn [x] (if (= x :bad) (throw (ex-info "boom" {})) x))
        recovered (a/chan 4 (map boom) (fn [_ex] :recovered))
        dropped (a/chan 4 (map boom) (fn [_ex] nil))]
    (doseq [ch [recovered dropped]
            v [:a :bad :b]]
      (a/offer! ch v))
    (is (= [:a :recovered :b] (h/poll-all recovered))
        "a non-nil return of the ex-handler replaces the value that threw")
    (is (= [:a :b] (h/poll-all dropped))
        "a nil return adds nothing")))

#?(:cljs (h/run-suite! "cljc-flow.channel-test"))

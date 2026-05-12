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

(ns cljc-flow.upstream-async-test
  "A port of cljs.core.async.tests of core.async 1.10.874-alpha3. The same
   source runs against clojure.core.async on the JVM and against
   cljc-flow/core on squint.

   squint has no go macro. A go block becomes an ^:async fn, and <!, >!
   and alts! become an await of h/take, h/put and h/alts. On the JVM, the
   await of the harness gives its argument, and the body blocks. The async
   macro of cljs.test becomes h/async-done. clojure.test counts only the
   assertions of the test thread. Because a callback can run on a
   different JVM thread, its is moves after the wait."
  #?(:clj (:refer-clojure :exclude [await]))
  (:require
   #?(:clj [clojure.test :refer [deftest is testing]]
      :cljs [cljs.test :refer [deftest is testing]])
   #?(:clj [clojure.core.async :refer [put! take! chan promise-chan
                                       close! offer! poll!] :as async]
      :cljs ["../../out/cljc_flow/core.mjs" :refer [put! take! chan promise-chan
                                                    close! offer! poll!] :as async])
   #?(:clj [cljc-flow.harness :as h :refer [await]]
      :cljs ["./harness.mjs" :as h])))

;; These deftests of upstream are not here.
;;
;; They test the go macro, which cljc-flow does not have:
;; close-on-exception-tests, test-locals-alias-globals, test-js-literals
;; and test-js-literals-chans. test-alt!-and-alts! keeps only the testing
;; form of alts!, because alt! is a macro of go.
;;
;; They test fns that cljc-flow/core does not have: test-map<, test-map>,
;; test-filter<, test-remoev<, test-filter>, test-remove>, test-mapcat<,
;; test-mapcat>, test-map, test-mix, test-pub-sub, test-unique,
;; test-partition and test-partition-by.
;;
;; timeout-tests is in a #_ form upstream.

;; latch and inc! are the helpers of cljs.core.async.test-helpers.
(defn latch [m f]
  (let [r (atom 0)]
    (add-watch r :latch
               (fn [_ _ _o n]
                 (when (== n m) (f))))
    r))

(defn inc! [r]
  (swap! r inc))

;; As upstream has it, (inc! l) is the on-caller? argument of take!.
;; Because each take completes immediately, its callback runs on the
;; calling thread.
;; The put callbacks take an argument, because a JVM fn must accept the one
;; that put! gives.
(deftest test-put-take-chan-1
  (let [[done finished] (h/async-done)
        c (chan 1)
        l (latch 2 done)]
    (put! c 42 (fn [_] (is true) (inc! l)))
    (take! c #(do (is (= 42 %))) (inc! l))
    (h/check finished (fn [_]))))

;; The put completes when take! runs. Because its callback can then run
;; on a different JVM thread, its is moves after the wait.
(deftest test-put-take-chan
  (let [[done finished] (h/async-done)
        c (chan)
        l (latch 2 done)
        put-called (atom false)]
    (put! c 42 (fn [_] (reset! put-called true) (inc! l)))
    (take! c #(do (is (= 42 %))) (inc! l))
    (h/check finished
             (fn [_]
               (is @put-called)))))

;; Upstream puts x and closes the channel in a go block. onto-chan! does
;; the same put and close.
(defn identity-chan
  [x]
  (let [c (chan 1)]
    (async/onto-chan! c [x])
    c))

(deftest test-identity-chan
  ((fn ^:async go-block []
     (is (= (await (h/take (identity-chan 42))) 42)))))

(deftest test-identity-chan-alts!
  (let [c (identity-chan 42)]
    ((fn ^:async go-block []
       (is (= [42 c] (await (h/alts [c]))))))))

(deftest alt-tests
  (testing "alts! works at all"
    (let [c (identity-chan 42)]
      ((fn ^:async go-block []
         (is (= [42 c] (await (h/alts [c])))))))))

(deftest test-alt!-and-alts!
  (testing "alts! can use default"
    ((fn ^:async go-block []
       (is
        (= [42 :default]
           (await (h/alts [(chan 1)] {:default 42}))))))))

(deftest queue-limits
  (testing "async put!s are limited"
    (let [c (chan)]
      (dotimes [x 1024]
        (put! c x))
      (is (h/throws? (fn [] (put! c 42))))
      (take! c (fn [x] (is (= x 0))))))
  (testing "async take!s are limited"
    (let [c (chan)]
      (dotimes [_ 1024]
        (take! c (fn [_x])))
      (is (h/throws? (fn [] (take! c (fn [_x])))))
      (put! c 42))))

;; Upstream runs the two testing forms in go blocks. Because each alts!
;; has a :default, it completes immediately, and the forms run here in
;; sequence.
(deftest cleanup
  (testing "alt handlers are removed from put!"
    (let [c (chan)]
      (dotimes [x 1024]
        (h/alts [[c x]] {:default 42}))
      (put! c 42)))
  (testing "alt handlers are removed from take!"
    (let [c (chan)]
      (dotimes [_ 1024]
        (h/alts [c] {:default 42}))
      (take! c (fn [_x] nil)))))

(deftest test-pipe
  ((fn ^:async go-block []
     (is (= [1 2 3 4 5]
            (let [out (chan)]
              (async/pipe (async/to-chan! [1 2 3 4 5])
                          out)
              (await (h/take (async/into [] out)))))))))

(deftest test-split
  ;; Must provide buffers for channels else the tests won't complete
  ((fn ^:async go-block []
     (let [[even odd] (async/split even? (async/to-chan! [1 2 3 4 5 6]) 5 5)]
       (is (= [2 4 6] (await (h/take (async/into [] even)))))
       (is (= [1 3 5] (await (h/take (async/into [] odd)))))))))

(deftest test-merge
  ;; merge uses alt, so results can be in any order, we're using
  ;; frequencies as a way to make sure we get the right result.
  ((fn ^:async go-block []
     (is (= {0 4, 1 4, 2 4, 3 4}
            (frequencies
             (await (h/take (async/into []
                                        (async/merge
                                         [(async/to-chan! (range 4))
                                          (async/to-chan! (range 4))
                                          (async/to-chan! (range 4))
                                          (async/to-chan! (range 4))]))))))))))

(deftest test-mult
  ((fn ^:async go-block []
     (let [a (chan 4)
           b (chan 4)
           src (chan)
           m (async/mult src)]
       (async/tap m a)
       (async/tap m b)
       (async/pipe (async/to-chan! (range 4)) src)
       (is (= [0 1 2 3] (await (h/take (async/into [] a)))))
       (is (= [0 1 2 3] (await (h/take (async/into [] b)))))))))

(deftest test-reduce
  (h/all
   [((fn ^:async go-block []
       (is (= 0 (await (h/take (async/reduce + 0 (async/to-chan! []))))))))
    ((fn ^:async go-block []
       (is (= 45 (await (h/take (async/reduce + 0 (async/to-chan! (range 10)))))))))
    ((fn ^:async go-block []
       (is (= :foo (await (h/take (async/reduce #(if (= %2 2) (reduced :foo) %1) 0
                                                (async/to-chan! (range 10)))))))))]))

(deftest dispatch-bugs
  (testing "puts are moved to buffers"
    (let [[done finished] (h/async-done)
          c (chan 1)
          a (atom 0)]
      (put! c 42 (fn [_] (swap! a inc))) ;; Goes into buffer
      (put! c 42 (fn [_] (swap! a inc))) ;; Goes into puts
      (take! c
             (fn [_]
               ;; Should release the iten in the puts and
               ;; put its value into the buffer, dispatching the callback
               (done)))
      (h/check finished
               (fn [_]
                 (h/check (h/take (async/timeout 500))
                          (fn [_]
                            ;; Thus this should be 2
                            (is (= @a 2)))))))))

(defn ^:async put-integers [c n]
  (loop [i 0]
    (if (< i n)
      (do
        (await (h/take (async/timeout 10)))
        (await (h/put c i))
        (recur (inc i)))
      (close! c))))

(defn integer-chan
  "Returns a channel upon which will be placed integers from 0 to n (exclusive) at 10 ms intervals, using the provided xform"
  [n xform]
  (let [c (chan 1 xform)]
    (h/spawn #(put-integers c n))
    c))

(deftest test-transducers
  (h/all
   [(testing "base case without transducer"
      ((fn ^:async go-block []
         (is (= (range 10)
                (await (h/take (async/into [] (integer-chan 10 nil)))))))))
    (testing "mapping transducer"
      ((fn ^:async go-block []
         (is (= (map str (range 10))
                (await (h/take (async/into [] (integer-chan 10 (map str))))))))))
    (testing "filtering transducer"
      ((fn ^:async go-block []
         (is (= (filter even? (range 10))
                (await (h/take (async/into [] (integer-chan 10 (filter even?))))))))))
    (testing "flatpmapping transducer"
      (let [pair-of (fn [x] [x x])]
        ((fn ^:async go-block []
           (is (= (mapcat pair-of (range 10))
                  (await (h/take (async/into [] (integer-chan 10 (mapcat pair-of)))))))))))
    (testing "partitioning transducer"
      (h/all
       [((fn ^:async go-block []
           (is (= [[0 1 2 3 4] [5 6 7]]
                  (await (h/take (async/into [] (integer-chan 8 (partition-all 5)))))))))
        ((fn ^:async go-block []
           (is (= [[0 1 2 3 4] [5 6 7 8 9]]
                  (await (h/take (async/into [] (integer-chan 10 (partition-all 5)))))))))]))]))

(deftest test-bufferless
  (let [c (chan)]
    (h/check (h/concurrently
              [(fn [] (h/alts [c (async/timeout 6000)] {:priority true}))
               (fn [] (h/alts [[c :value] (async/timeout 6000)] {:priority true}))])
             (fn [[taken put]]
               (is (= [:value c] taken))
               (is (= [true c] put))))))

;; Upstream takes in a go block. The channel of the go block gets the value
;; and closes.
;; take! with a callback does the same on the two platforms.
(defn go-take [c]
  (let [out (chan 1)]
    (take! c (fn [v]
               (when (some? v) (put! out v))
               (close! out)))
    out))

(deftest test-promise-chan
  ;; Each take is in a let before its =, because squint evaluates the
  ;; middle argument of an = of 3 or more arguments two times.
  (h/all
   [(testing "put on promise-chan fulfills all pending takers"
      (let [c  (promise-chan)
            t1 (go-take c)
            t2 (go-take c)]
        ((fn ^:async go-block []
           (await (h/put c :val))
           (let [v1 (await (h/take t1))
                 v2 (await (h/take t2))]
             (is (= :val v1 v2)))
           (testing "then puts succeed but are dropped"
             (put! c :LOST)
             (is (= :val (await (h/take c)))))
           (testing "then takes succeed with the original value"
             (let [v1 (await (h/take c))
                   v2 (await (h/take c))
                   v3 (await (h/take c))]
               (is (= :val v1 v2 v3))))
           (testing "then after close takes continue returning val"
             (close! c)
             (let [v1 (await (h/take c))
                   v2 (await (h/take c))]
               (is (= :val v1 v2))))))))
    (testing "close on promise-chan fulfills all pending takers"
      ((fn ^:async go-block []
         (let [c  (promise-chan)
               t1 (go-take c)
               t2 (go-take c)]
           (close! c)
           (let [v1 (await (h/take t1))
                 v2 (await (h/take t2))]
             (is (= nil v1 v2)))
           (testing "then takes return nil"
             (let [v1 (await (h/take t1))
                   v2 (await (h/take t1))
                   v3 (await (h/take t2))
                   v4 (await (h/take t2))]
               (is (= nil v1 v2 v3 v4))))))))
    (testing "close after put on promise-chan continues delivering promised value"
      ((fn ^:async go-block []
         (let [c (promise-chan)]
           (await (h/put c :val)) ;; deliver
           (let [v1 (await (h/take c))
                 v2 (await (h/take c))]
             (is (= :val v1 v2)))
           (close! c)
           (let [v1 (await (h/take c))
                 v2 (await (h/take c))]
             (is (= :val v1 v2)))))))]))

(deftest test-offer-poll-go
  (let [c (chan 2)]
    (is (= [true true 5 6 nil]
           [(offer! c 5) (offer! c 6) (poll! c) (poll! c) (poll! c)])))
  (let [c (chan 2)]
    (is (true? (offer! c 1)))
    (is (true? (offer! c 2)))
    (is (nil? (offer! c 3)))
    (is (= 1 (poll! c)))
    (is (= 2 (poll! c)))
    (is (nil? (poll! c))))
  (let [c (chan)]
    (is (nil? (offer! c 1)))
    (is (nil? (poll! c)))))

;; Because upstream compares without is, this test asserts nothing. It
;; stays as upstream has it.
(deftest test-transduce
  ((fn ^:async go-block []
     (= [1 2 3 4 5]
        (await (h/take (async/transduce (map inc) conj [] (async/to-chan! (range 5)))))))))

(defn ^:async write-on-closed [open closed]
  (try
    (dotimes [_ 1e4] (await (h/alts [open [closed true]] {:priority true})))
    :ok
    (catch #?(:clj Throwable :cljs :default) _e
      :ko)))

(deftest test-write-on-closed
  (let [closed (doto (chan) close!)
        open (chan)]
    ((fn ^:async go-block []
       (is (= :ok
              (await (write-on-closed open closed))))))))

#?(:cljs (h/run-suite! "cljc-flow.upstream-async-test"))

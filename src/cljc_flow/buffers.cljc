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

(ns cljc-flow.buffers
  "A port of cljs.core.async.impl.buffers. The rb-* fns replace the
   methods of upstream's RingBuffer."
  (:require #_{:clj-kondo/ignore [:unused-referred-var]}
            ["./protocols.mjs" :as pt :refer [Buffer UnblockingBuffer
                                                Buffer_full_QMARK_ Buffer_remove_BANG_
                                                Buffer_add_BANG__STAR_ Buffer_close_buf_BANG_]]))

(defn- acopy [src src-start dest dest-start len]
  (loop [cnt 0]
    (when (< cnt len)
      (aset dest
            (+ dest-start cnt)
            (aget src (+ src-start cnt)))
      (recur (inc cnt)))))

;; Upstream makes the ring-buffer operations Object methods of RingBuffer.
;; Before 0.16.215, squint defined an Object method with a dash in its
;; name, such as unbounded-unshift, under the name as written, and munged
;; the name at the call. The call then found no method. Here the
;; operations are the rb-* fns. Because squint has no make-array, the
;; arrays come from js/Array.
(deftype RingBuffer [^:mutable head ^:mutable tail ^:mutable length ^:mutable arr])

(defn rb-pop [rb]
  (when-not (zero? (.-length rb))
    (let [x (aget (.-arr rb) (.-tail rb))]
      (aset (.-arr rb) (.-tail rb) nil)
      (set! (.-tail rb) (js-mod (inc (.-tail rb)) (alength (.-arr rb))))
      (set! (.-length rb) (dec (.-length rb)))
      x)))

(defn- rb-unshift [rb x]
  (aset (.-arr rb) (.-head rb) x)
  (set! (.-head rb) (js-mod (inc (.-head rb)) (alength (.-arr rb))))
  (set! (.-length rb) (inc (.-length rb)))
  nil)

(defn- rb-resize [rb]
  (let [new-arr-size (* (alength (.-arr rb)) 2)
        new-arr (js/Array. new-arr-size)]
    (cond
      (< (.-tail rb) (.-head rb))
      (do (acopy (.-arr rb) (.-tail rb) new-arr 0 (.-length rb))
          (set! (.-tail rb) 0)
          (set! (.-head rb) (.-length rb))
          (set! (.-arr rb) new-arr))

      (> (.-tail rb) (.-head rb))
      (do (acopy (.-arr rb) (.-tail rb) new-arr 0 (- (alength (.-arr rb)) (.-tail rb)))
          (acopy (.-arr rb) 0 new-arr (- (alength (.-arr rb)) (.-tail rb)) (.-head rb))
          (set! (.-tail rb) 0)
          (set! (.-head rb) (.-length rb))
          (set! (.-arr rb) new-arr))

      (== (.-tail rb) (.-head rb))
      (do (set! (.-tail rb) 0)
          (set! (.-head rb) 0)
          (set! (.-arr rb) new-arr)))))

(defn rb-unbounded-unshift [rb x]
  (when (== (inc (.-length rb)) (alength (.-arr rb)))
    (rb-resize rb))
  (rb-unshift rb x))

(defn rb-cleanup [rb keep?]
  (dotimes [_ (.-length rb)]
    (let [v (rb-pop rb)]
      (when ^boolean (keep? v)
        (rb-unshift rb v)))))

(defn ring-buffer [n]
  (assert (> n 0) "Can't create a ring buffer of size 0")
  (RingBuffer. 0 0 0 (js/Array. n)))

(deftype FixedBuffer [buf n]
  Buffer
  (full? [_this]
    (>= (.-length buf) n))
  (remove! [_this]
    (rb-pop buf))
  (add!* [this itm]
    (rb-unbounded-unshift buf itm)
    this)
  (close-buf! [_this])
  ICounted
  (-count [_this]
    (.-length buf)))

(defn fixed-buffer [n]
  (FixedBuffer. (ring-buffer n) n))

(deftype DroppingBuffer [buf n]
  UnblockingBuffer
  Buffer
  (full? [_this]
    false)
  (remove! [_this]
    (rb-pop buf))
  (add!* [this itm]
    (when-not (== (.-length buf) n)
      (rb-unshift buf itm))
    this)
  (close-buf! [_this])
  ICounted
  (-count [_this]
    (.-length buf)))

(defn dropping-buffer [n]
  (DroppingBuffer. (ring-buffer n) n))

(deftype SlidingBuffer [buf n]
  UnblockingBuffer
  Buffer
  (full? [_this]
    false)
  (remove! [_this]
    (rb-pop buf))
  (add!* [this itm]
    (when (== (.-length buf) n)
      (pt/remove! this))
    (rb-unshift buf itm)
    this)
  (close-buf! [_this])
  ICounted
  (-count [_this]
    (.-length buf)))

(defn sliding-buffer [n]
  (SlidingBuffer. (ring-buffer n) n))

(defonce ^:private NO-VAL (js/Object.))
(defn- undelivered? [val]
  (identical? NO-VAL val))

(deftype PromiseBuffer [^:mutable val]
  UnblockingBuffer
  Buffer
  (full? [_]
    false)
  (remove! [_]
    val)
  (add!* [this itm]
    (when (undelivered? val)
      (set! val itm))
    this)
  (close-buf! [_]
    (when (undelivered? val)
      (set! val nil)))
  ICounted
  (-count [_]
    (if (undelivered? val) 0 1)))

(defn promise-buffer []
  (PromiseBuffer. NO-VAL))

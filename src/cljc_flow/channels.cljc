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

(ns cljc-flow.channels
  "A port of cljs.core.async.impl.channels. run is the port of run in
   cljs.core.async.impl.dispatch."
  (:require #_{:clj-kondo/ignore [:unused-referred-var]}
            ["./protocols.mjs" :as protocols
             :refer [WritePort WritePort_put_BANG_
                     ReadPort ReadPort_take_BANG_
                     Channel Channel_closed_QMARK_ Channel_close_BANG_]]
            ["./buffers.mjs" :as buffers]))

;; Upstream defers a batch of callbacks with goog.async.nextTick, a
;; macrotask. Because cljc-flow has no Closure dependency, run calls f in
;; a subsequent microtask. A handoff between two loops does not wait for
;; the event loop, because a microtask runs before the host takes its
;; next task. The loops give the host its turns through sliced in
;; cljc-flow.core.
(defn run [f]
  (js/queueMicrotask f))

(defn box [val]
  (reify IDeref
    (-deref [_] val)))

(deftype PutBox [handler val])

(defn- put-active? [box]
  (protocols/active? (.-handler box)))

;; A channel keeps its queued takes and its queued puts in two ring
;; buffers. An alts that completes on one port leaves an inactive handler
;; on each of its other ports. After MAX_DIRTY operations go into a queue,
;; the channel removes the inactive handlers from that queue. Without this
;; cleanup, inactive handlers fill the queue to MAX-QUEUE-SIZE.
(def ^:const MAX_DIRTY 64)

(defprotocol MMC
  (abort [this]))

(deftype ManyToManyChannel [takes ^:mutable dirty-takes puts ^:mutable dirty-puts buf ^:mutable closed add!]
  MMC
  ;; This is the body of upstream's cljs impl, which completes only the
  ;; first active queued put. Upstream's JVM impl completes each active
  ;; queued put with true. Here the callbacks of the other puts do not run.
  (abort [this]
    (loop []
      (let [putter (buffers/rb-pop puts)]
        (when-not (nil? putter)
          (let [put-handler (.-handler putter)]
            (if (protocols/active? put-handler)
              (let [put-cb (protocols/commit put-handler)]
                (run #(put-cb true)))
              (recur))))))
    (buffers/rb-cleanup puts (constantly false))
    (protocols/close! this))
  WritePort
  (put! [this val handler]
    (assert (not (nil? val)) "Can't put nil on a channel")
    (let [closed closed]
      (if (not (protocols/active? handler))
        (box (not closed))
        (if closed
          (do
            (protocols/commit handler)
            (box false))
          (if (and buf (not (protocols/full? buf)))
            (do
              (protocols/commit handler)
              (let [done? (reduced? (add! buf val))
                    take-cbs (loop [takers []]
                               (if (and (pos? (.-length takes)) (pos? (count buf)))
                                 (let [taker (buffers/rb-pop takes)]
                                   (if (protocols/active? taker)
                                     (let [ret (protocols/commit taker)
                                           val (protocols/remove! buf)]
                                       (recur (conj takers (fn [] (ret val)))))
                                     (recur takers)))
                                 takers))]
                (when done? (abort this))
                (when (seq take-cbs)
                  (doseq [f take-cbs]
                    (run f)))
                (box true)))
            (let [taker (loop []
                          (let [taker (buffers/rb-pop takes)]
                            (when taker
                              (if (protocols/active? taker)
                                taker
                                (recur)))))]
              (if taker
                (let [take-cb (protocols/commit taker)]
                  (protocols/commit handler)
                  (run (fn [] (take-cb val)))
                  (box true))
                (do
                  (if (> dirty-puts MAX_DIRTY)
                    (do (set! dirty-puts 0)
                        (buffers/rb-cleanup puts put-active?))
                    (set! dirty-puts (inc dirty-puts)))
                  (when (protocols/blockable? handler)
                    (assert (< (.-length puts) protocols/MAX-QUEUE-SIZE)
                            (str "No more than " protocols/MAX-QUEUE-SIZE
                                 " pending puts are allowed on a single channel."
                                 " Consider using a windowed buffer."))
                    (buffers/rb-unbounded-unshift puts (PutBox. handler val)))
                  nil))))))))
  ReadPort
  (take! [this handler]
    (if (not (protocols/active? handler))
      nil
      (if (and (not (nil? buf)) (pos? (count buf)))
        ;; This code does not call the callback that commit returns,
        ;; because the box carries the value to the caller.
        (when-let [_take-cb (protocols/commit handler)]
          (let [val (protocols/remove! buf)
                [done? cbs] (when (and (not (protocols/full? buf)) (pos? (.-length puts)))
                              (loop [cbs []]
                                (let [putter (buffers/rb-pop puts)
                                      put-handler (.-handler putter)
                                      val (.-val putter)
                                      cb (and (protocols/active? put-handler) (protocols/commit put-handler))
                                      cbs (if cb (conj cbs cb) cbs)
                                      done? (when cb (reduced? (add! buf val)))]
                                  (if (and (not done?) (not (protocols/full? buf)) (pos? (.-length puts)))
                                    (recur cbs)
                                    [done? cbs]))))]
            (when done?
              (abort this))
            (doseq [cb cbs]
              (run #(cb true)))
            (box val)))
        (let [putter (loop []
                       (let [putter (buffers/rb-pop puts)]
                         (when putter
                           (if (protocols/active? (.-handler putter))
                             putter
                             (recur)))))]
          (if putter
            (let [put-cb (protocols/commit (.-handler putter))]
              (protocols/commit handler)
              (run #(put-cb true))
              (box (.-val putter)))
            (if closed
              (do
                (when buf (add! buf))
                (if (and (protocols/active? handler) (protocols/commit handler))
                  (let [has-val (and buf (pos? (count buf)))
                        val (when has-val (protocols/remove! buf))]
                    (box val))
                  nil))
              (do
                (if (> dirty-takes MAX_DIRTY)
                  (do (set! dirty-takes 0)
                      (buffers/rb-cleanup takes protocols/active?))
                  (set! dirty-takes (inc dirty-takes)))
                (when (protocols/blockable? handler)
                  (assert (< (.-length takes) protocols/MAX-QUEUE-SIZE)
                          (str "No more than " protocols/MAX-QUEUE-SIZE
                               " pending takes are allowed on a single channel."))
                  (buffers/rb-unbounded-unshift takes handler))
                nil)))))))
  Channel
  (closed? [_] closed)
  (close! [_this]
    (if closed
      nil
      (do (set! closed true)
          (when (and buf (zero? (.-length puts)))
            (add! buf))
          (loop []
            (let [taker (buffers/rb-pop takes)]
              (when-not (nil? taker)
                (when (protocols/active? taker)
                  (let [take-cb (protocols/commit taker)
                        val (when (and buf (pos? (count buf))) (protocols/remove! buf))]
                    (run (fn [] (take-cb val)))))
                (recur))))
          (when buf (protocols/close-buf! buf))
          nil))))

(defn- ex-handler [ex]
  (.log js/console ex)
  nil)

(defn- handle [buf exh t]
  (let [else ((or exh ex-handler) t)]
    (if (nil? else)
      buf
      (protocols/add! buf else))))

(defn chan
  ([buf] (chan buf nil))
  ([buf xform] (chan buf xform nil))
  ([buf xform exh]
   (ManyToManyChannel. (buffers/ring-buffer 32) 0 (buffers/ring-buffer 32)
                       0 buf false
                       (let [add! (if xform (xform protocols/add!) protocols/add!)]
                         (fn
                           ([buf]
                            (try
                              (add! buf)
                              (catch :default t
                                (handle buf exh t))))
                           ([buf val]
                            (try
                              (add! buf val)
                              (catch :default t
                                (handle buf exh t)))))))))

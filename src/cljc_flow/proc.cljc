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

(ns cljc-flow.proc
  "A port of proc in clojure.core.async.flow.impl: the process loop that
   runs one step-fn."
  (:require ["./core.mjs" :as a]))

;; Upstream's ::flow/* keywords, written in full.
(def resume-transition :clojure.core.async.flow/resume)
(def pause-transition :clojure.core.async.flow/pause)
(def stop-transition :clojure.core.async.flow/stop)
(def report-out :clojure.core.async.flow/report)
(def error-out :clojure.core.async.flow/error)
(def cast-to :clojure.core.async.flow/cast)
(def ping-command :clojure.core.async.flow/ping)
(def ^:private casts-in :clojure.core.async.flow/casts)

(defn- ping-response [pid status state count ins outs]
  #:clojure.core.async.flow{:pid pid
                            :status status
                            :state state
                            :count count
                            :ins ins
                            :outs outs})

(defn- step-error [pid status state count cid msg ex]
  #:clojure.core.async.flow{:pid pid
                            :status status
                            :state state
                            :count count
                            :cid cid
                            :msg msg
                            :op :step
                            :ex ex})

(defn- loop-error [pid status state count ex]
  #:clojure.core.async.flow{:pid pid
                            :status status
                            :state state
                            :count count
                            :ex ex})

(defn- race-timeout
  "Return a promise that settles as `p` does, or rejects after
   `timeout-ms` if `p` did not settle. Clear the timer when `p` settles,
   because a completed step must leave no timer. The rejection is a
   js/Error, and ::flow/ex holds it, where upstream holds a
   TimeoutException."
  [p timeout-ms]
  (js/Promise.
   (fn [resolve reject]
     (let [timer (js/setTimeout
                  (fn []
                    (reject (js/Error. (str "cljc-flow: compute timeout after "
                                            timeout-ms "ms"))))
                  timeout-ms)
           settle (fn [f] (fn [x] (js/clearTimeout timer) (f x)))]
       (.then p (settle resolve) (settle reject))))))

(defn- transform-fn
  "Return the fn that the loop calls for each message.

   A :compute step has a timeout, as upstream has, because the loop must
   continue when the promise of a step does not settle. With an exec fn,
   the step runs as a job of that fn. All other steps run inline.

   If `step` throws in a job, the promise of the exec fn rejects with the
   thrown value, and ::flow/ex holds that value. Upstream holds an
   ExecutionException, with the thrown value as its cause."
  [step workload exec timeout-ms]
  (if (= workload :compute)
    (fn [state input msg]
      (race-timeout (if exec
                      (exec (fn [] (step state input msg)))
                      (js/Promise.resolve (step state input msg)))
                    timeout-ms))
    step))

;; Upstream's handle-command also checks ::flow/to, because its processes
;; read one shared control channel. cljc-flow makes one control channel for
;; each process.
(defn- apply-command
  [pong status cmd]
  (let [transition #:clojure.core.async.flow{:stop :exit, :resume :running, :pause :paused}
        {:clojure.core.async.flow/keys [command reply-chan]} cmd]
    (when (= command ping-command) (pong reply-chan))
    (or (transition command) status)))

(defn- handle-transition
  "when transition, returns maybe new state"
  [transition status nstatus state]
  (if (not= status nstatus)
    (transition state (case nstatus
                        :exit :clojure.core.async.flow/stop
                        :running :clojure.core.async.flow/resume
                        :paused :clojure.core.async.flow/pause))
    state))

(defn- on-control
  [step handle-command status state cmd]
  (let [status' (handle-command status cmd)]
    [status' (handle-transition step status status' state)]))

(defn- ^:async write-msgs!
  "Write each message of `msgs` to `ch`. Return [status state]. Each write
   is an alts with the control channel first, because a command has
   priority over data. A stop then gets to a process that is parked on a
   full channel."
  [{:keys [control-ch step]} handle-command status state ch msgs]
  (loop [msgs (seq msgs)
         status status
         state state]
    (if (or (nil? msgs) (= status :exit))
      [status state]
      (let [[v port] (await (a/alts-promise [control-ch [ch (first msgs)]]
                                            :priority true))]
        (if (identical? port control-ch)
          (let [[status' state'] (on-control step handle-command status state v)]
            (recur msgs status' state'))
          (recur (next msgs) status state))))))

(defn- ^:async send-outputs!
  [{:keys [outs write-chan cast!] :as ctx} handle-command status state outputs]
  (loop [pending (seq outputs)
         status status
         state state]
    (if (or (nil? pending) (= status :exit))
      [status state]
      (let [[out-id msgs] (first pending)]
        (if (and (vector? out-id) (= (first out-id) cast-to))
          (do (cast! (second out-id) msgs)
              (recur (next pending) status state))
          (if-let [ch (or (get outs out-id) (write-chan out-id))]
            (let [[status' state'] (await (write-msgs! ctx handle-command
                                                       status state ch msgs))]
              (recur (next pending) status' state'))
            (recur (next pending) status state)))))))

(defn- ^:async step-once
  "Transform one message and write the outputs. Return the next
   [status state count read-ins]. For a message from the casts channel,
   `cid` is ::flow/casts and `msg` is [signal-id m], as upstream has them.
   The transform gets signal-id and m. If the transform or a write throws,
   report on the error channel and keep the loop state. Then the process
   continues after one bad message."
  [{:keys [pid transform error-ch] :as ctx} handle-command status state count read-ins cid msg]
  (try
    (let [[state' outputs] (await (if (= cid casts-in)
                                    (transform state (first msg) (second msg))
                                    (transform state cid msg)))
          [status' state''] (await (send-outputs! ctx handle-command status state' outputs))]
      [status'
       state''
       (inc count)
       ;; A nil message shows that the input is closed. Remove the input
       ;; from the read set. If not, the loop reads nil from it again and
       ;; again.
       (if (some? msg) read-ins (dissoc read-ins cid))])
    (catch :default ex
      (await (a/put-promise error-ch (step-error pid status state (inc count)
                                                 cid msg ex)))
      [status state count read-ins])))

(defn- read-channels
  "Return the channels that a running loop reads. The control channel is
   first, because a :priority alts must read a command before data. A
   ::flow/input-filter in the state selects the inputs."
  [control-ch casts-ch ins state]
  (let [keep? (:clojure.core.async.flow/input-filter state)
        base (if casts-ch [control-ch casts-ch] [control-ch])]
    (reduce-kv (fn [acc cid ch]
                 (if (or (nil? keep?) (a/accepts? keep? cid)) (conj acc ch) acc))
               base
               ins)))

;; Upstream finds the cid in a map of channel -> cid. Because a squint map
;; changes a channel key into a string, channel-id searches the ins.
;; Because squint's = compares two channels by their fields, this ns
;; compares channels with identical?, where upstream uses =.
(defn- channel-id [ins ch]
  (first (keep (fn [[cid c]] (when (identical? c ch) cid)) ins)))

(defn- ^:async run-iteration
  "Do one pass of the process loop. When paused, wait for a command. When
   running, read one command or message, and transform a message. Return
   the next [status state count read-ins].

   If an error occurs outside the transform, for example in the transition
   arity, report on the error channel and keep the loop state."
  [{:keys [pid step control-ch casts-ch error-ch ins pouts ping-map-fn] :as ctx}
   status state count read-ins]
  (let [pong (fn [reply-ch]
               (a/put! reply-ch (ping-response pid status (ping-map-fn state)
                                               count ins pouts)))
        handle-command (partial apply-command pong)]
    (try
      (if (= status :paused)
        (let [cmd (await (a/take-promise control-ch))
              [status' state'] (on-control step handle-command status state cmd)]
          [status' state' count read-ins])
        (let [chans (read-channels control-ch casts-ch read-ins state)
              [msg port] (await (a/alts-promise chans :priority true))]
          (if (identical? port control-ch)
            (let [[status' state'] (on-control step handle-command status state msg)]
              [status' state' count read-ins])
            (let [cid (if (and casts-ch (identical? port casts-ch))
                        casts-in
                        (channel-id read-ins port))]
              (await (step-once ctx handle-command status state count read-ins
                                cid msg))))))
      (catch :default ex
        (await (a/put-promise error-ch (loop-error pid status state (inc count) ex)))
        [status state count read-ins]))))

(defn- ^:async run-loop [{:keys [ins] :as ctx} state]
  (loop [status :paused
         state state
         count 0
         read-ins ins]
    (when-not (= status :exit)
      (let [[status' state' count' read-ins']
            (await (run-iteration ctx status state count read-ins))]
        (recur status' state' count' read-ins')))))

(defn process
  "see lib ns for docs"
  [step {:keys [workload compute-timeout-ms] :or {compute-timeout-ms 5000}}]
  (let [{:keys [params ping-map-fn] :or {ping-map-fn identity} :as desc} (step)
        workload (or workload (:workload desc) :mixed)]
    (fn launcher
      ([] desc)
      ([{:keys [pid args ins outs control-ch casts-ch write-chan cast! execs]}]
       (assert (or (not params) args) "must provide :args if :params")
       (let [state (step args)
             ins (merge (or ins {}) (get state :clojure.core.async.flow/in-ports))
             outs (merge (or outs {}) (get state :clojure.core.async.flow/out-ports))]
         (run-loop {:pid pid
                    :step step
                    :transform (transform-fn step workload (:compute execs) compute-timeout-ms)
                    :ins ins
                    :outs outs
                    :pouts (dissoc outs error-out report-out)
                    :error-ch (get outs error-out)
                    :control-ch control-ch
                    :casts-ch casts-ch
                    :write-chan write-chan
                    :cast! cast!
                    :ping-map-fn ping-map-fn}
                   state)
         nil)))))

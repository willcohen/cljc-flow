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

(ns cljc-flow.core
  "A port of part of cljs.core.async to squint. The cljc-flow: notes in
   the docstrings give the differences from upstream. Because squint has
   no go macro, take-promise, put-promise and alts-promise replace <!, >!
   and alts!."
  (:refer-clojure :exclude [merge reduce into transduce])
  (:require #_{:clj-kondo/ignore [:unused-referred-var]}
            ["./protocols.mjs" :as protocols
             :refer [Handler Handler_active_QMARK_ Handler_blockable_QMARK_
                     Handler_commit]]
            ["./buffers.mjs" :as buffers]
            ["./channels.mjs" :as channels]))

(defn- fn-handler
  ([f] (fn-handler f true))
  ([f blockable]
   (reify
     Handler
     (active? [_] true)
     (blockable? [_] blockable)
     (commit [_] f))))

(defn accepts?
  "Return the result of `pred` on `x`. `pred` is a fn or a set, because
   squint cannot call a set that arrives as an argument."
  [pred x]
  (if (fn? pred) (pred x) (contains? pred x)))

(defn chan
  "Creates a channel with an optional buffer, an optional transducer (like (map f),
  (filter p) etc or a composition thereof), and an optional exception handler.
  If buf-or-n is a number, will create and use a fixed buffer of that size. If a
  transducer is supplied a buffer must be specified. ex-handler must be a
  fn of one argument - if an exception occurs during transformation it will be called
  with the thrown value as an argument, and any non-nil return value will be placed
  in the channel."
  ([] (chan nil))
  ([buf-or-n] (chan buf-or-n nil nil))
  ([buf-or-n xform] (chan buf-or-n xform nil))
  ([buf-or-n xform ex-handler]
   (let [buf-or-n (if (= buf-or-n 0)
                    nil
                    buf-or-n)]
     (when xform (assert buf-or-n "buffer must be supplied when transducer is"))
     (channels/chan (if (number? buf-or-n)
                      (buffers/fixed-buffer buf-or-n)
                      buf-or-n)
                    xform
                    ex-handler))))

(defn buffer
  "Returns a fixed buffer of size n. When full, puts will block/park."
  [n]
  (buffers/fixed-buffer n))

(defn dropping-buffer
  "Returns a buffer of size n. When full, puts will complete but
  val will be dropped (no transfer)."
  [n]
  (buffers/dropping-buffer n))

(defn sliding-buffer
  "Returns a buffer of size n. When full, puts will complete, and be
  buffered, but oldest elements in buffer will be dropped (not
  transferred)."
  [n]
  (buffers/sliding-buffer n))

(defn promise-chan
  "Creates a promise channel with an optional transducer, and an optional
  exception-handler. A promise channel can take exactly one value that consumers
  will receive. Once full, puts complete but val is dropped (no transfer).
  Consumers will block until either a value is placed in the channel or the
  channel is closed, then return the value (or nil) forever. See chan for the
  semantics of xform and ex-handler."
  ([] (promise-chan nil))
  ([xform] (promise-chan xform nil))
  ([xform ex-handler]
   (chan (buffers/promise-buffer) xform ex-handler)))

(defn close!
  "Closes a channel. The channel will no longer accept any puts (they
  will be ignored). Data in the channel remains available for taking, until
  exhausted, after which takes will return nil. If there are any
  pending takes, they will be dispatched with nil. Closing a closed
  channel is a no-op. Returns nil.

  Logically closing happens after all puts have been delivered. Therefore, any
  blocked or parked puts will remain blocked/parked until a taker releases them."
  [port]
  (protocols/close! port))

(defn timeout
  "Returns a channel that will close after msecs

  cljc-flow: each call makes a new channel. Upstream can give one channel
  to two timeouts that end less than 10 ms apart."
  [msecs]
  (let [ch (channels/chan nil)]
    (js/setTimeout (fn [] (protocols/close! ch)) msecs)
    ch))

(defn- nop [_])
(def ^:private fhnop (fn-handler nop))

(defn put!
  "Asynchronously puts a val into port, calling fn1 (if supplied) when
   complete. nil values are not allowed. Will throw if closed. If
   on-caller? (default true) is true, and the put is immediately
   accepted, will call fn1 on calling thread.  Returns nil.

   cljc-flow: put! returns false if port is closed, and true in all other
   cases, as the code of upstream does."
  ([port val]
   (if-let [ret (protocols/put! port val fhnop)]
     @ret
     true))
  ([port val fn1] (put! port val fn1 true))
  ([port val fn1 on-caller?]
   (if-let [retb (protocols/put! port val (fn-handler fn1))]
     (let [ret @retb]
       (if on-caller?
         (fn1 ret)
         (channels/run #(fn1 ret)))
       ret)
     true)))

(defn take!
  "Asynchronously takes a val from port, passing to fn1. Will pass nil
   if closed. If on-caller? (default true) is true, and value is
   immediately available, will call fn1 on calling thread.
   Returns nil."
  ([port fn1] (take! port fn1 true))
  ([port fn1 on-caller?]
   (let [ret (protocols/take! port (fn-handler fn1))]
     (when ret
       (let [val @ret]
         (if on-caller?
           (fn1 val)
           (channels/run #(fn1 val)))))
     nil)))

;; Each loop in cljc-flow awaits take-promise, put-promise or alts-promise,
;; and an await is a microtask. If a loop does not park, it keeps the
;; thread, and the host cannot run a timer, an I/O callback or a render.
;; To give the host its turns, the three fns wait for a macrotask when the
;; time is more than SLICE_MS after the last wait.
(def ^:private SLICE_MS 4)
(def ^:private ^:mutable last-macrotask 0)

(defn- macrotask
  "Return a promise that resolves in a subsequent macrotask. The fn sends
   a message through a MessageChannel, because a browser has no
   setImmediate. A setTimeout is slower, because a browser adds 4 ms to
   it after a few nested calls."
  []
  (js/Promise. (fn [resolve]
                 (let [mc (js/MessageChannel.)]
                   (set! (.-onmessage (.-port1 mc))
                         (fn [_]
                           (.close (.-port1 mc))
                           (resolve nil)))
                   (.postMessage (.-port2 mc) nil)))))

(defn- sliced
  "If the time is more than SLICE_MS after last-macrotask, set
   last-macrotask to the time, and return a promise that resolves to the
   value of `p` after a macrotask. If not, return `p`. All loops share
   last-macrotask."
  [p]
  (let [t (js/Date.now)]
    (if (> (- t last-macrotask) SLICE_MS)
      (do (set! last-macrotask t)
          (.then (macrotask) (fn [_] p)))
      p)))

(defn take-promise
  "Return a promise of the next value on `ch`. The promise resolves to nil
   if `ch` is closed and empty."
  [ch]
  (sliced (js/Promise. (fn [resolve] (take! ch resolve)))))

(defn put-promise
  "Put `val` on `ch`. Return a promise that resolves to true when the
   channel accepts the value, or to false if `ch` is closed."
  [ch val]
  (sliced (js/Promise. (fn [resolve] (put! ch val resolve)))))

(defn offer!
  "Puts a val into port if it's possible to do so immediately.
  nil values are not allowed. Never blocks. Returns true if offer succeeds."
  [port val]
  (let [ret (protocols/put! port val (fn-handler nop false))]
    (when ret @ret)))

(defn poll!
  "Takes a val from port if it's possible to do so immediately.
  Never blocks. Returns value if successful, nil otherwise."
  [port]
  (let [ret (protocols/take! port (fn-handler nop false))]
    (when ret @ret)))

;; Upstream shuffles with goog.array/shuffle. cljc-flow has no Closure
;; dependency.
(defn- random-array
  [n]
  (shuffle (range n)))

(defn- alt-flag []
  (let [flag (atom true)]
    (reify
      Handler
      (active? [_] @flag)
      (blockable? [_] true)
      (commit [_]
        (reset! flag nil)
        true))))

(defn- alt-handler [flag cb]
  (reify
    Handler
    (active? [_] (protocols/active? flag))
    (blockable? [_] true)
    (commit [_]
      (protocols/commit flag)
      cb)))

;; Because squint cannot call a vector, (nth port 1) replaces upstream's
;; (port 1).
(defn- do-alts
  "returns derefable [val port] if immediate, nil if enqueued"
  [fret ports opts]
  (assert (pos? (count ports)) "alts must have at least one channel operation")
  (let [flag (alt-flag)
        ports (vec ports) ;; ensure vector for indexed nth
        n (count ports)
        _ (loop [i 0] ;; check for invalid write op
            (when (< i n)
              (let [port (nth ports i)]
                (when (vector? port)
                  (assert (some? (nth port 1)) "can't put nil on channel")))
              (recur (inc i))))
        idxs (random-array n)
        priority (:priority opts)
        ret
        (loop [i 0]
          (when (< i n)
            (let [idx (if priority i (nth idxs i))
                  port (nth ports idx)
                  wport (when (vector? port) (nth port 0))
                  vbox (if wport
                         (let [val (nth port 1)]
                           (protocols/put! wport val (alt-handler flag #(fret [% wport]))))
                         (protocols/take! port (alt-handler flag #(fret [% port]))))]
              (if vbox
                (channels/box [@vbox (or wport port)])
                (recur (inc i))))))]
    (or
     ret
     (when (contains? opts :default)
       (when-let [_got (and (protocols/active? flag) (protocols/commit flag))]
         (channels/box [(:default opts) :default]))))))

(defn alts-promise
  "Return a promise of [val port] for the first of `ports` that completes.
   A vector port is a [channel value] put. All other ports are takes.

   The options are those of upstream's alts!. With :priority true, try the
   ports in the given sequence and not in a random sequence. With
   :default val, resolve to [val :default] if no port can complete
   immediately."
  [ports & {:as opts}]
  (let [p (js/Promise.withResolvers)]
    (sliced (if-let [ret (do-alts (.-resolve p) ports opts)]
              (js/Promise.resolve @ret)
              (.-promise p)))))

;; The taps of a mult are a js/Map of channel -> close?. A squint map
;; changes each key into a string, and each channel becomes the same key,
;; "[object Object]".

(defn untap
  "Disconnects a target channel from a mult"
  [mult ch]
  (.delete (:taps mult) ch)
  nil)

(defn untap-all
  "Disconnects all target channels from a mult"
  [mult]
  (.clear (:taps mult))
  nil)

(defn tap
  "Copies the mult source onto the supplied channel.

  By default the channel will be closed when the source closes,
  but can be determined by the close? parameter."
  ([mult ch] (tap mult ch true))
  ([mult ch close?]
   (.set (:taps mult) ch close?)
   ch))

(defn mult
  "Creates and returns a mult(iple) of the supplied channel. Channels
  containing copies of the channel can be created with 'tap', and
  detached with 'untap'.

  Each item is distributed to all taps in parallel and synchronously,
  i.e. each tap must accept before the next item is distributed. Use
  buffering/windowing to prevent slow taps from holding up the mult.

  Items received when there are no taps get dropped.

  If a tap puts to a closed channel, it will be removed from the mult.

  cljc-flow: mult returns a map. Give it to tap, untap and untap-all."
  [ch]
  (let [cs (js/Map.) ;;ch->close?
        m {:source ch :taps cs}
        dchan (chan 1)
        dctr (atom nil)
        done (fn [_] (when (zero? (swap! dctr dec))
                       (put! dchan true)))]
    ((fn ^:async copy []
       (loop []
         (let [val (await (take-promise ch))]
           (if (nil? val)
             (doseq [[c close?] (js/Array.from cs)]
               (when close? (close! c)))
             (let [chs (js/Array.from (.keys cs))]
               (reset! dctr (count chs))
               (doseq [c chs]
                 (when-not (put! c val done)
                   (untap m c)))
               ;;wait for all
               (when (seq chs)
                 (await (take-promise dchan)))
               (recur)))))))
    m))

(defn pipe
  "Takes elements from the from channel and supplies them to the to
   channel. By default, the to channel will be closed when the from
   channel closes, but can be determined by the close?  parameter. Will
   stop consuming the from channel if the to channel closes"
  ([from to] (pipe from to true))
  ([from to close?]
   ;; Only the loop is async. An async pipe returns a promise of `to`.
   ((fn ^:async pipe-loop []
      (loop []
        (let [v (await (take-promise from))]
          (if (nil? v)
            (when close? (close! to))
            (when (await (put-promise to v))
              (recur)))))))
   to))

(defn merge
  "Takes a collection of source channels and returns a channel which
  contains all values taken from them. The returned channel will be
  unbuffered by default, or a buf-or-n can be supplied. The channel
  will close after all the source channels have closed."
  ([chs] (merge chs nil))
  ([chs buf-or-n]
   (let [out (chan buf-or-n)]
     ;; Because squint's = compares two channels by their fields,
     ;; identical? replaces upstream's not=.
     ((fn ^:async merge-loop []
        (loop [cs (vec chs)]
          (if (pos? (count cs))
            (let [[v c] (await (alts-promise cs))]
              (if (nil? v)
                (recur (filterv #(not (identical? c %)) cs))
                (do (await (put-promise out v))
                    (recur cs))))
            (close! out)))))
     out)))

(defn split
  "Takes a predicate and a source channel and returns a vector of two
  channels, the first of which will contain the values for which the
  predicate returned true, the second those for which it returned
  false.

  The out channels will be unbuffered by default, or two buf-or-ns can
  be supplied. The channels will close after the source channel has
  closed."
  ([p ch] (split p ch nil nil))
  ([p ch t-buf-or-n f-buf-or-n]
   (let [tc (chan t-buf-or-n)
         fc (chan f-buf-or-n)]
     ((fn ^:async route []
        (loop []
          (let [v (await (take-promise ch))]
            (if (nil? v)
              (do (close! tc) (close! fc))
              (when (await (put-promise (if (accepts? p v) tc fc) v))
                (recur)))))))
     [tc fc])))

(defn- yield!
  "Put `v` on `ch` and close `ch`, as upstream's return-chan does with the
   value of a go block. A nil `v` only closes `ch`."
  [ch v]
  (when-not (nil? v)
    (put! ch v))
  (close! ch))

(defn onto-chan!
  "Puts the contents of coll into the supplied channel.

  By default the channel will be closed after the items are copied,
  but can be determined by the close? parameter.

  Returns a channel which will close after the items are copied."
  ([ch coll] (onto-chan! ch coll true))
  ([ch coll close?]
   (let [ret (chan 1)]
     ((fn ^:async put-loop []
        (yield! ret
                (loop [vs (seq coll)]
                  (if (and vs (await (put-promise ch (first vs))))
                    (recur (next vs))
                    (when close? (close! ch)))))))
     ret)))

(defn to-chan!
  "Creates and returns a channel which contains the contents of coll,
  closing when exhausted."
  [coll]
  (let [ch (chan (bounded-count 100 coll))]
    (onto-chan! ch coll)
    ch))

(defn reduce
  "f should be a function of 2 arguments. Returns a channel containing
  the single result of applying f to init and the first item from the
  channel, then applying f to that result and the 2nd item, etc. If
  the channel closes without yielding items, returns init and f is not
  called. ch must close before reduce produces a result."
  [f init ch]
  (let [result-ch (chan 1)]
    ((fn ^:async fold []
       (yield! result-ch
               (loop [ret init]
                 (let [v (await (take-promise ch))]
                   (if (nil? v)
                     ret
                     (let [ret' (f ret v)]
                       (if (reduced? ret')
                         @ret'
                         (recur ret')))))))))
    result-ch))

(defn into
  "Returns a channel containing the single (collection) result of the
  items taken from the channel conjoined to the supplied
  collection. ch must close before into produces a result."
  [coll ch]
  (reduce conj coll ch))

(defn transduce
  "async/reduces a channel with a transformation (xform f).
  Returns a channel containing the result.  ch must close before
  transduce produces a result."
  [xform f init ch]
  (let [f (xform f)
        result-ch (chan 1)]
    ((fn ^:async complete []
       (let [ret (await (take-promise (reduce f init ch)))]
         (yield! result-ch (f ret)))))
    result-ch))

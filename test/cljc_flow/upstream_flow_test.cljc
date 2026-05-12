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

(ns cljc-flow.upstream-flow-test
  "A port of clojure.core.async.flow-test of core.async 1.10.874-alpha3.
   The same source runs against clojure.core.async.flow on the JVM and
   against cljc-flow on squint.

   A deref of a future on the JVM becomes h/check, and the helpers are
   ^:async fns, with the await of the harness on the JVM."
  #?(:clj (:refer-clojure :exclude [await]))
  (:require
   #?(:clj [clojure.test :refer [deftest is testing]]
      :cljs [cljs.test :refer [deftest is testing]])
   #?(:clj [clojure.core.async.flow :as flow]
      :cljs ["../../out/cljc_flow/flow.mjs" :as flow])
   ;; On squint, ::flow/x takes its namespace from the module string.
   ;; ::fk/x is upstream's keyword on the two platforms. :as-alias loads
   ;; no module.
   #_{:clj-kondo/ignore [:duplicate-require]}
   [clojure.core.async.flow :as-alias fk]
   #?(:clj [cljc-flow.harness :as h :refer [await]]
      :cljs ["./harness.mjs" :as h])))

(deftest test-futurize
  (h/all
   [(testing "Happy path use of futurize"
      (let [in-es? (atom false)
            es (h/flagging-exec in-es?)]
        (h/check (h/all (map h/force-future
                             [((flow/futurize #(* % %) {:exec :mixed}) 4)
                              ((flow/futurize #(* % %)) 4)
                              ((flow/futurize #(* % %) {:exec es}) 4)]))
                 (fn [[mixed default via-es]]
                   (is (= 16 mixed))
                   (is (= 16 default))
                   (is (= 16 via-es))
                   (is @in-es?)))))
    (testing "ASYNC-275 regression: futurize Future instance propagates exceptions"
      (let [cause (ex-info "boom" {})
            fut   ((flow/futurize (fn [] (throw cause)) {:exec :mixed}))]
        (h/check (h/future-cause fut)
                 (fn [ex]
                   (is (= cause ex))))))]))

(defn minimal-step
  ([init-state] (minimal-step init-state {}))
  ([init-state desc]
   (fn
     ([] desc)
     ([_args] init-state)
     ([state _trans] state)
     ([state _in _msg] [state nil]))))

(defn ^:async ping-state-with [step-fn]
  (let [g (flow/create-flow {:procs {:p {:proc (flow/process step-fn)}}})]
    (try
      (flow/start g)
      (::fk/state (await (flow/ping-proc g :p)))
      (finally
        (await (flow/stop g))))))

(deftest test-ping-state-not-datafied
  (testing "ping-proc returns ::flow/state with nondata values unchanged"
    ;; Because squint has no Vars, the squint state has only the fn.
    (let [state-val #?(:clj {:a-var #'identity :a-fn inc}
                       :cljs {:a-fn inc})]
      (h/check (ping-state-with (minimal-step state-val))
               (fn [ping-state]
                 (is (= state-val ping-state) "state should be returned unchanged"))))))

(deftest test-ping-map-fn
  (testing ":ping-map-fn can redact sensitive keys from state"
    (h/check (ping-state-with (minimal-step {:visible 42 :hidden "secret"}
                                            {:ping-map-fn #(select-keys % [:visible])}))
             (fn [ping-state]
               (is (= {:visible 42} ping-state) "secret was not removed")))))

#?(:cljs (h/run-suite! "cljc-flow.upstream-flow-test"))

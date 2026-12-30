# Changelog

## [0.0.2] - 2026-12-29

### Changed

- Move `squint-cljs` to `peerDependencies` (`>=0.16.215`, dev `0.16.220`). Upgrade `squint-cljs` from `0.14` or `0.15` first.
- Update `playwright` to `^1.66.1` and `org.clojure/clojure` to `1.12.8`.

## [0.0.1] - 2026-09-25

The first release. cljc-flow ports `clojure.core.async.flow` of core.async 1.10.874-alpha3 to squint, and part of the channel API of core.async. The `cljc-flow:` notes in the docstrings give the differences from upstream.

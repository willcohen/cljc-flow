# Changelog

## [0.0.2] - 2026-12-01

### Added

- A weekly CI job runs the squint suites with the latest squint-cljs.

### Changed

- squint-cljs is a peer dependency, `>=0.16.215`, with no upper limit. A later squint release does not need a new cljc-flow release.
- The build uses squint-cljs 0.16.215, an exact devDependency.
- The JVM suites use Clojure 1.12.7, and CI runs them on Java 25.
- The Playwright devDependency is 1.65.

## [0.0.1] - 2026-09-25

The first release. cljc-flow ports `clojure.core.async.flow` of core.async 1.10.874-alpha3 to squint, and part of the channel API of core.async. The `cljc-flow:` notes in the docstrings give the differences from upstream.

# Large Repository Scalability Optimization Design

## Executive Summary

GitNexus fails to index large codebases (tested on Percona Server ~21K C++ files, ~1.5GB source; Linux kernel ~60K C/h files, ~1.26GB source) due to a combination of memory exhaustion, pathological synchronous algorithms, and uninterruptible CPU-bound computations.

This design document proposes a multi-pronged optimization strategy to enable GitNexus to reliably index repositories with 20K+ files and 1GB+ source code.

## Test Results Summary

| Attempt | Heap | Phases | Duration | Result |
|---------|------|--------|----------|--------|
| Percona #1 | 16 GB | All | ~47 min | GC thrashing, killed |
| Percona #2 | 24 GB | All | ~62 min | GC thrashing, killed |
| Percona #3 | 32 GB | All | ~62 min | GC thrashing, killed |
| Percona #4 | 48 GB | All | ~118 min | scopeResolution stuck, killed |
| Percona #5 | 48 GB | Skip graph + scopeResolution | ~36 min | Pipeline crash (env var bug) |

**Key insight**: The `crossFile` phase memory peak requires >32 GB for Percona. The `scopeResolution` phase has pathological performance on C++ (21K files). The `communities` phase uses a synchronous Leiden algorithm that cannot be interrupted by timeout.

## Problem Areas

1. **[Memory: crossFile Phase](01-memory-optimization.md)** — Builds all cross-file symbol relationships in memory, causing RSS peaks that exceed available heap and trigger GC thrashing.

2. **[Performance: scopeResolution Phase](02-scope-resolution-performance.md)** — C/C++ scope resolution performs millions of synchronous 7-step lookups and edge emissions with no progress visibility, appearing to hang indefinitely.

3. **[Reliability: communities Phase](03-communities-phase-reliability.md)** — `leiden.detailed()` from `graphology-communities-leiden` is CPU-bound synchronous code that `Promise.race` cannot interrupt.

4. **[Resilience: Pipeline Configuration](04-pipeline-resilience.md)** — Environment-variable-based phase skipping is inconsistent between `buildPhaseList()` and result extraction logic.

5. **[Observability: Progress Reporting](05-progress-reporting.md)** — Synchronous sub-phases within `scopeResolution` provide no intermediate progress updates, making it impossible to distinguish hang from slow progress.

## Recommended Implementation Priority

| Priority | Issue | Effort | Impact |
|----------|-------|--------|--------|
| P0 | Fix communities phase timeout | Small | Critical — prevents infinite hangs |
| P0 | Fix pipeline env var consistency | Small | Critical — prevents crashes |
| P1 | scopeResolution incremental/streaming | Medium | High — enables C++ indexing |
| P1 | crossFile memory streaming | Medium | High — reduces heap pressure |
| P2 | Heap calculation improvements | Small | Medium — better defaults |
| P2 | Progress reporting for sync phases | Small | Medium — better UX |

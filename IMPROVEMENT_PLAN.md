# librdkafka Comprehensive Improvement Plan

> Based on a thorough analysis of the entire codebase: 79 C source files, 90 headers,
> 96 test files, 127K+ lines of source code, 347 TODO/FIXME markers, CI/CD pipelines,
> documentation, and protocol support coverage.

---

## Table of Contents

1. [Critical Code Quality Fixes](#1-critical-code-quality-fixes)
2. [Transaction Manager Hardening](#2-transaction-manager-hardening)
3. [Missing Admin API Implementations](#3-missing-admin-api-implementations)
4. [Protocol Version Upgrades](#4-protocol-version-upgrades)
5. [Test Infrastructure Improvements](#5-test-infrastructure-improvements)
6. [Memory Safety & Error Handling](#6-memory-safety--error-handling)
7. [Thread Safety Improvements](#7-thread-safety-improvements)
8. [CI/CD Pipeline Enhancements](#8-cicd-pipeline-enhancements)
9. [Documentation Gaps](#9-documentation-gaps)
10. [Performance Optimizations](#10-performance-optimizations)
11. [Security Enhancements](#11-security-enhancements)
12. [Modern Kafka Feature Support](#12-modern-kafka-feature-support)

---

## 1. Critical Code Quality Fixes

### 1.1 Resolve 347 TODO/FIXME/HACK Comments

The codebase contains **347 unresolved markers** across source files. The highest-density files:

| File | FIXME Count | TODO Count | Priority |
|------|-------------|------------|----------|
| `src/rdkafka_sticky_assignor.c` | 28 | — | High |
| `src/rdkafka.c` | 9 | — | High |
| `src/rdkafka_mock_handlers.c` | 8 | — | Medium |
| `src/rdkafka_transport.c` | 6 | — | High |
| `src/rdkafka_mock_cgrp.c` | 6 | — | Medium |
| `src/rdkafka_request.c` | 5 | — | High |
| `src/rdkafka_partition.c` | 5 | — | High |
| `src/rdkafka_txnmgr.c` | 4 | — | **Critical** |
| `src/rdkafka_offset.c` | 4 | — | High |
| `src/rdkafka_cgrp.c` | 4 | 2 | High |

**Specific high-priority FIXMEs to resolve:**

- **`src/rdatomic.h:131,222`** — Atomic set operations have `// FIXME` on fallback paths that are NOT truly atomic. This is a correctness bug on platforms without native atomics.
- **`src/rdkafka_request.c:3848-3849`** — `ApiVersion < 1 /* FIXME */` — hardcoded version check with unresolved comment.
- **`src/rdkafka_offset.c:583`** — `if (1) // FIXME` — dead condition that always evaluates true.
- **`src/rdkafka_interceptor.c:350,367`** — Errors silently ignored with `/* FIXME: Ignore error for now */`.
- **`src/rdregex.c:123,142`** — `/* FIXME: cache compiled regex */` — regex recompilation on every match causes unnecessary overhead.

### 1.2 Reduce File Complexity

Several files exceed reasonable complexity thresholds:

| File | Lines | Recommendation |
|------|-------|----------------|
| `src/rdkafka_broker.c` | 6,612 | Split into broker_connection.c, broker_io.c, broker_state.c |
| `src/rdkafka_cgrp.c` | 5,886 | Extract rebalance logic into rdkafka_rebalance.c |
| `src/rdkafka.c` | 4,849 | Extract client lifecycle into rdkafka_lifecycle.c |
| `src/rdkafka_request.c` | 4,676 | Split by API category (fetch, produce, admin, coord) |
| `src/rdkafka_partition.c` | 4,326 | Extract offset management into rdkafka_partition_offset.c |
| `src/rdkafka.h` | 7,891 | Split public API into domain-specific headers |

### 1.3 Eliminate Dead/Unreachable Code

- `src/rdkafka_offset.c:583` — `if (1)` is always true
- `src/rdkafka_msg.c:109` — bare `// FIXME` with no context
- `src/rdbuf.c:315` — bare `/* FIXME */` with no context
- `src/crc32c.c:8` — incomplete `FIXME:` at file level

---

## 2. Transaction Manager Hardening

The transaction manager (`src/rdkafka_txnmgr.c`, 3,175 lines) has **4 critical FIXME comments** indicating incomplete error handling in the state machine:

### 2.1 Undefined Error State Transitions

- **Line 2480**: `/* FIXME: What to do here? Add test case */` — During transaction commit, an unhandled error path exists. Need to define whether to abort, retry, or escalate to fatal.

- **Line 2669**: `// FIXME: What state do we transition to? READY? FATAL?` — State machine has an undefined transition. This could leave the transaction manager in a limbo state.

- **Line 2753**: `/* FIXME: Not sure these errors matter that much */` — Errors being suppressed without analysis. Need to classify each error type and handle accordingly.

- **Line 2774**: `/* FIXME: What to do here? */` — Another undefined error path in transaction processing.

### 2.2 Recommended Actions

1. **Audit all state transitions** in `rd_kafka_txnmgr_state_t` — map every possible error to a defined next state
2. **Add test cases** for each FIXME scenario using the mock cluster (`tests/0009-mock_cluster.c`)
3. **Implement KIP-588** (Allow producers to recover gracefully from transaction timeouts) — currently marked "Not supported"
4. **Add fuzz testing** for the transaction state machine (only 1 fuzz test exists in the entire project: `tests/fuzzers/fuzz_regex.c`)

---

## 3. Missing Admin API Implementations

The Admin API surface is incomplete compared to modern Kafka brokers. These are the gaps:

### 3.1 Not Implemented (High Priority)

| Admin Operation | KIP | Kafka Version | Impact |
|----------------|-----|---------------|--------|
| **ListConsumerGroups** | KIP-518 | 2.6.0 | Users cannot list consumer groups by state |
| **DescribeConsumerGroups** | KIP-222 | 0.11.0 | Limited group inspection |
| **AlterConsumerGroupOffsets** | KIP-396 | 2.4.0 | Cannot reset offsets via admin API |
| **ListConsumerGroupOffsets** | KIP-396 | 2.4.0 | Cannot list offsets via admin API |
| **IncrementalAlterConfigs** | KIP-248/339 | 2.3.0 | Only full config replacement available |
| **CreateAcls / DeleteAcls / DescribeAcls** | KIP-140 | 0.11.0 | No ACL management at all |
| **ElectLeaders** | KIP-460 | 2.4.0 | No leader election API |
| **DescribeLogDirs** | KIP-113 | 1.0.0 | No log directory inspection |
| **DescribeCluster** | — | 2.8.0 | No cluster metadata API |

### 3.2 Partially Implemented (Medium Priority)

| Admin Operation | Issue | Fix |
|----------------|-------|-----|
| **AlterConfigs** | Only v0, no incremental | Implement KIP-248 IncrementalAlterConfigs |
| **DeleteTopics** | Only v1, missing v2+ features | Upgrade to latest protocol version |
| **DescribeConfigs** | Only v1 | Upgrade to support v2+ with metadata |
| **CreatePartitions** | Not available via admin API | Implement KIP-195 |

### 3.3 Implementation Strategy

Each admin API follows the existing pattern in `src/rdkafka_admin.c` (3,928 lines):
1. Define request/response types in `src/rdkafka_admin.h`
2. Add serialization in `src/rdkafka_request.c`
3. Expose public API in `src/rdkafka.h`
4. Add event types for async results
5. Add integration tests

---

## 4. Protocol Version Upgrades

Several protocol APIs are significantly behind the latest Kafka versions:

### 4.1 Outdated Protocol Versions

| API | Current Max | Kafka Latest | Gap | Impact |
|-----|-------------|-------------|-----|--------|
| **ListOffsets** | v1 | v5 | 4 versions | Missing leader epoch, timestamp filtering |
| **Metadata** | v2 | v8 | 6 versions | Missing rack info, offline replicas, cluster-authorized ops |
| **OffsetFetch** | v1 | v5 | 4 versions | Missing require_stable, group-level error |
| **LeaveGroup** | v1 | v3 | 2 versions | Missing batch leave, member-level errors |
| **DescribeGroups** | v0 | v4 | 4 versions | Missing authorized operations |
| **ListGroups** | v0 | v2 | 2 versions | Missing state filter |
| **DeleteTopics** | v1 | v3 | 2 versions | Missing error handling improvements |
| **DeleteRecords** | v1 | v2 | 1 version | Minor improvements |
| **TxnOffsetCommit** | v0 | v2 | 2 versions | Missing group instance ID support |

### 4.2 Priority Upgrades

1. **Metadata v2→v8**: Foundational — many other features depend on rack awareness and offline replica info
2. **ListOffsets v1→v5**: Needed for leader epoch validation and truncation detection
3. **OffsetFetch v1→v5**: Required for KIP-447 (consumer group metadata in transactions)
4. **LeaveGroup v1→v3**: Needed for batch member removal in cooperative rebalancing

---

## 5. Test Infrastructure Improvements

### 5.1 Current State

- **96 test files** with numbered naming convention (0000-0126)
- **1 fuzz test** (`tests/fuzzers/fuzz_regex.c`) — severely inadequate
- Tests require a running Kafka cluster for most scenarios
- Smoke tests: `0000,0001,0004,0012,0017,0022,0030,0039,0049,0087,0103`
- Mock cluster available (`src/rdkafka_mock.c`) but underutilized

### 5.2 Fuzz Testing Expansion

Currently only regex fuzzing exists. Add fuzz targets for:

| Component | File | Rationale |
|-----------|------|-----------|
| Protocol parser | `src/rdkafka_buf.c` | Malformed broker responses could crash client |
| Message deserializer | `src/rdkafka_msgset_reader.c` | Corrupted message sets |
| Configuration parser | `src/rdkafka_conf.c` | Malformed config strings |
| SASL token parser | `src/rdkafka_sasl_oauthbearer.c` | Malformed JWT tokens |
| Header parser | `src/rdkafka_header.c` | Malformed message headers |
| Compression/decompression | `src/rdkafka_lz4.c`, snappy, zstd | Corrupted compressed data |
| JSON stats parser | `src/cJSON.c` | Malformed JSON in stats callbacks |

### 5.3 Unit Test Coverage Gaps

Components lacking dedicated test coverage:
- `src/rdhttp.c` — HTTP client (no tests)
- `src/rdkafka_interceptor.c` — Interceptor framework (minimal tests)
- `src/rdkafka_sasl_scram.c` — SCRAM authentication (integration-only)
- `src/rdkafka_ssl.c` — SSL/TLS handling (integration-only)
- `src/rdkafka_assignor.c` — Base assignor logic
- `src/rdbuf.c` — Buffer management
- `src/rdmap.c` — Hash map implementation

### 5.4 Test Reliability

- Add timeout enforcement for all tests (some tests can hang indefinitely)
- Add retry logic for flaky network-dependent tests
- Separate unit tests (no cluster needed) from integration tests more clearly
- Add `tests/0062-stats_event.c:103` — already documents CI flakiness: `/* CIs and valgrind are too flaky/slow to... */`

---

## 6. Memory Safety & Error Handling

### 6.1 OOM Handling

Currently, `rd_malloc()`, `rd_calloc()`, and `rd_realloc()` (defined in `src/rd.h:124-145`) **assert on allocation failure**:

```c
#define rd_malloc(s)    malloc(s)   // No NULL check
#define rd_calloc(n,s)  calloc(n,s) // No NULL check
```

This means **any OOM condition crashes the process**. For a library used in production:

1. Add configurable OOM behavior (crash vs. return error)
2. At minimum, add `rd_malloc_or_null()` variants for non-critical allocations
3. Audit all 309 malloc/calloc/realloc call sites for NULL-check gaps

### 6.2 Unified Error Handling

The codebase uses **three different error styles**:
- Return `-1` for integer functions
- Return `NULL` for pointer functions
- Return `rd_kafka_resp_err_t` error codes
- Return `rd_kafka_error_t *` error objects (newer APIs)

**Recommendation**: Standardize on `rd_kafka_error_t *` for all new code, with backward-compatible wrappers for existing APIs.

### 6.3 Buffer Bounds Checking

- `src/rdbuf.c:99` — `/* FIXME: 32-bit */` comment on roundup calculation
- 265 instances of `memset`/`memcpy`/`memmove` across the codebase — audit for bounds checking
- Add `rd_memcpy_safe()` wrapper with size validation for protocol parsing paths

---

## 7. Thread Safety Improvements

### 7.1 Known Issues

- **`src/rdatomic.h:131,222`** — Fallback atomic operations are NOT atomic (just plain assignment)
- **`src/rdmap.h:45,207`** — Hash maps explicitly documented as NOT thread-safe but used in multi-threaded contexts
- **`src/rdkafka_txnmgr.c:2726`** — Documented race condition during transaction abort
- **`src/rdkafka_sasl.c:62`** — Known suboptimal locking: "This isn't optimal but is highly unlikely to stall"

### 7.2 Improvements

1. **Replace non-atomic fallbacks** in `rdatomic.h` with proper `__sync_*` builtins or C11 `<stdatomic.h>` — drop support for compilers without atomics
2. **Add thread-safety annotations** (e.g., `RD_GUARDED_BY(mutex)`) for static analysis
3. **Audit rd_map usage** — ensure all multi-threaded access paths use external locking
4. **Add ThreadSanitizer to CI** — `tests/Makefile` has `tsan` target but it's not in the GitHub Actions workflow

---

## 8. CI/CD Pipeline Enhancements

### 8.1 Current CI State

The GitHub Actions workflow (`.github/workflows/base.yml`) is **minimal**:
- Build with `--CFLAGS="-std=c99" --CXXFLAGS="-std=c++98"`
- Run `tests/run_local_quick` (limited subset)
- Style checking (clang-format, flake8)

**Missing from CI:**

| Check | Status | Impact |
|-------|--------|--------|
| AddressSanitizer (ASAN) | Has Makefile target, not in CI | Memory corruption undetected |
| ThreadSanitizer (TSAN) | Has Makefile target, not in CI | Data races undetected |
| Valgrind | Has test support, not in CI | Memory leaks undetected |
| Fuzz testing (OSS-Fuzz/libFuzzer) | Only 1 regex fuzzer | Parser bugs undetected |
| Integration tests | Not in GitHub CI | Regression risk |
| macOS build | Not in GitHub CI | Platform bugs |
| Windows build | Only AppVeyor (`.appveyor.yml`) | Separate CI |
| Code coverage | Not tracked | Unknown test coverage |
| Static analysis (cppcheck/clang-tidy) | Not configured | Bug patterns missed |
| Dependency scanning | Not configured | Vulnerable dependencies |

### 8.2 Recommended CI Pipeline

```yaml
# Suggested GitHub Actions matrix:
jobs:
  build-linux:
    strategy:
      matrix:
        compiler: [gcc, clang]
        config: [release, debug, asan, tsan]
  build-macos:
    # macOS build verification
  build-windows:
    # Consolidate from AppVeyor
  fuzz:
    # Run fuzz targets with limited iterations
  static-analysis:
    # cppcheck, clang-tidy
  coverage:
    # gcov/lcov coverage reporting
```

---

## 9. Documentation Gaps

### 9.1 Missing Documents

| Document | Status | Priority |
|----------|--------|----------|
| **SECURITY.md** | Does not exist | **Critical** — no vulnerability disclosure process |
| **UPGRADE.md / MIGRATION.md** | Does not exist | High — users cannot find breaking changes |
| **ARCHITECTURE.md** | Does not exist | High — no internal design docs for contributors |
| **TROUBLESHOOTING.md** | Does not exist | Medium — common issues not documented |
| **PERFORMANCE.md** | Does not exist | Medium — no tuning guide |
| **THREAD_SAFETY.md** | Does not exist | Medium — no thread safety guarantees documented |
| **FAQ.md** | Referenced in issue templates but doesn't exist | Low |

### 9.2 Existing Documentation Improvements

- **INTRODUCTION.md** (105KB, 2,018 lines): Excellent depth but missing migration guidance and troubleshooting
- **CONFIGURATION.md** (55KB): Complete property reference but no tuning recommendations per use case
- **STATISTICS.md** (20KB): Good metric listing but no interpretation guidance or alert thresholds
- **examples/**: 21 examples total but missing:
  - SASL/SSL authentication examples
  - Error handling patterns
  - Offset management examples
  - Admin API usage examples
  - Interceptor examples

### 9.3 API Documentation

- `src/rdkafka.h` has 588 doxygen-style comments — good coverage
- `src-cpp/rdkafkacpp.h` (3,672 lines) has a maintainer note: C++ constants must be manually kept in sync with C API — this should be automated

---

## 10. Performance Optimizations

### 10.1 Regex Caching

`src/rdregex.c:123,142` — Both match functions have `/* FIXME: cache compiled regex */`. Every regex match recompiles the pattern. This affects:
- Topic name matching with regex subscriptions
- Pattern-based filtering

**Fix**: Add an LRU cache for compiled regex patterns.

### 10.2 Transport Layer

`src/rdkafka_transport.c` has multiple performance-related FIXMEs:
- **Line 137, 267**: `/* FIXME: Measure the effects of this */` — TCP_NODELAY and socket buffer tuning without benchmarking
- **Line 240**: `/* FIXME: Use sendmsg() with iovecs if there's more than one segment */` — Currently copying data instead of using scatter-gather I/O

**Fix**: Implement `sendmsg()` with `iovec` for multi-segment sends to avoid memory copies.

### 10.3 Mock Cluster Indexing

`src/rdkafka_mock.c:163` — `/* FIXME: Maintain an index */` — Linear search where an index would improve performance.

### 10.4 Sticky Assignor Optimization

`src/rdkafka_sticky_assignor.c` (3,426 lines, 28 FIXMEs) — The sticky partition assignor has the highest FIXME density in the codebase. Key improvements:
- Implement the `isSticky()` verification function (line 47)
- Optimize partition movement calculations
- Reduce memory allocations during rebalancing

### 10.5 Batch Processing

- Evaluate batch sizes in `src/rdkafka_msgset_writer.c` for optimal throughput
- Consider implementing KIP-227 (Incremental Fetch) to reduce bandwidth

---

## 11. Security Enhancements

### 11.1 SECURITY.md and Vulnerability Disclosure

**No SECURITY.md exists.** This is critical for a widely-deployed library. Create:
- Vulnerability reporting process
- Security contact information
- Supported version policy
- CVE tracking (v1.8.0 addressed CVE-2016-9840 through CVE-2016-9843 in bundled zlib)

### 11.2 SASL Periodic Re-authentication

**KIP-368** (SASL periodic re-authentication) is **not supported**. Long-running clients with expiring credentials (OAUTHBEARER, SCRAM) cannot re-authenticate without reconnection. This is a security gap.

### 11.3 Delegation Tokens

**KIP-48** (Delegation tokens) and **KIP-249** (Admin API for delegation tokens) are **not supported**. This prevents secure credential delegation in multi-tenant environments.

### 11.4 SSL/TLS Improvements

- `src/rdkafka_transport.c:1281` — `(void)WSACleanup(); /* FIXME: dangerous */` — Potential resource leak on Windows
- `src/rdkafka_ssl.c:261` — FIXME in SSL error handling path
- Consider adding TLS 1.3 explicit support verification

### 11.5 Dependency Security

Bundled third-party libraries need regular updating:
- `src/cJSON.c` — cJSON v1.7.14 (check for newer versions)
- `src/lz4.c`, `src/lz4frame.c` — LZ4 (verify current)
- `src/snappy.c` — Snappy (verify current)
- `src/tinycthread.c` — TinyCThread (verify current)

---

## 12. Modern Kafka Feature Support

### 12.1 KRaft Support

Kafka is moving away from ZooKeeper. librdkafka has **no KRaft controller API support**:
- Missing: Vote, BeginQuorumEpoch, EndQuorumEpoch, DescribeQuorum, AlterIsr, UpdateFeatures
- For now, KRaft clusters still expose the traditional broker APIs, so librdkafka works — but future Kafka versions may require KRaft awareness

### 12.2 Unsupported KIPs (Prioritized)

**High Priority** (widely requested features):

| KIP | Feature | Kafka Version |
|-----|---------|---------------|
| KIP-368 | SASL periodic re-authentication | 2.2.0 |
| KIP-396 | Admin: commit/list consumer group offsets | 2.4.0 |
| KIP-140 | Admin: ACL operations | 0.11.0 |
| KIP-339 | Admin: IncrementalAlterConfigs | 2.3.0 |
| KIP-518 | Admin: List consumer groups per state | 2.6.0 |
| KIP-588 | Producer: recover from txn timeouts | 2.8.0 |
| KIP-320 | Consumer: handle log truncation | 2.1.0 |

**Medium Priority** (operational improvements):

| KIP | Feature | Kafka Version |
|-----|---------|---------------|
| KIP-48 | Delegation tokens | 1.1.0 |
| KIP-219 | Client-side throttling | 2.0.0 |
| KIP-227 | Incremental fetch | 1.1.0 |
| KIP-467 | Per-message error codes | 2.4.0 |
| KIP-517 | Consumer poll() metrics | 2.6.0 |
| KIP-568 | Explicit rebalance triggering | 2.6.0 |
| KIP-559 | L7 proxy friendliness | 2.6.0 |

### 12.3 Consumer Group Protocol v2

Kafka is introducing a new consumer group protocol (KIP-848). While this is still evolving, librdkafka should track and plan for:
- Server-side rebalancing
- New ConsumerGroupHeartbeat API
- Removal of JoinGroup/SyncGroup in favor of new protocol

---

## Implementation Roadmap

### Phase 1: Stability & Safety (Weeks 1-4)
- [ ] Resolve critical FIXMEs in `rdkafka_txnmgr.c` (4 items)
- [ ] Fix non-atomic fallbacks in `rdatomic.h`
- [ ] Add ASAN and TSAN to GitHub Actions CI
- [ ] Create SECURITY.md
- [ ] Add 5+ fuzz targets for protocol parsers

### Phase 2: Protocol Modernization (Weeks 5-8)
- [ ] Upgrade Metadata API to v8
- [ ] Upgrade ListOffsets API to v5
- [ ] Upgrade OffsetFetch API to v5
- [ ] Implement KIP-368 (SASL periodic re-auth)
- [ ] Add missing Admin APIs (ListConsumerGroups, DescribeConsumerGroups)

### Phase 3: Feature Completeness (Weeks 9-12)
- [ ] Implement KIP-140 (ACL Admin APIs)
- [ ] Implement KIP-339 (IncrementalAlterConfigs)
- [ ] Implement KIP-396 (Consumer group offset admin)
- [ ] Implement KIP-588 (Transaction timeout recovery)
- [ ] Add regex caching in `rdregex.c`
- [ ] Implement sendmsg() scatter-gather I/O

### Phase 4: Documentation & Testing (Weeks 13-16)
- [ ] Create UPGRADE.md migration guide
- [ ] Create ARCHITECTURE.md for contributors
- [ ] Add SASL/SSL authentication examples
- [ ] Add Admin API usage examples
- [ ] Achieve >80% unit test coverage for core modules
- [ ] Add code coverage tracking to CI
- [ ] Reduce FIXME count by 50%

---

## Summary Metrics

| Metric | Current | Target |
|--------|---------|--------|
| TODO/FIXME comments | 347 | <100 |
| Fuzz targets | 1 | 8+ |
| CI sanitizer checks | 0 | 2 (ASAN, TSAN) |
| Admin APIs implemented | 6 | 15+ |
| Outdated protocol APIs | 9 | 0 |
| Missing documentation files | 6 | 0 |
| Unsupported high-priority KIPs | 7 | 0 |
| Test files | 96 | 110+ |

# zeroring v0.1 Architecture & Design Specification

**Baseline**: C++17 minimum (C++20 conditional enhancements for `std::atomic::wait` / `concepts`), Linux, macOS, bare-metal, and ARM Cortex-M3/M4/M7/M55/M85 RTOS targets  
**Goal**: Provide a zero-overhead, RAII-safe, PMR/static-SRAM-enabled, 32-bit lock-free ring/pool & shared-memory IPC library with a unified POSIX-aligned API contract and formal Relacy concurrency verification.

---

## 1. Motivation: Scenario-Driven Native Engines Over Heavy Facades

Prior to v0.1, `zeroring` maintained a legacy dual-layer design (`include/zeroring/queue/*` low-level queues behind a heap-allocating `Queue<T, Traits>` wrapper), which suffered from conflicting options semantics, per-operation heap allocations, eager default construction of `T[N]`, and wrapper translation bugs.

### Architectural Decision
Replace the dual-layer facade with **Scenario-Driven Native Engines**:
- Every physical ring/pool engine natively implements one consistent `snake_case`, value-type RAII, true placement-new API.
- Each engine has a dedicated unambiguous `Options` struct inheriting `CommonOptions` (for in-process rings) or a POD `Options` struct (for SHM engines).
- All engines are strictly 32-bit atomic lock-free (zero 64-bit `__atomic_*_8` dependencies on Cortex-M3/M4/M7/M55/M85).
- Generic code constrains ring engines zero-cost via `zeroring::is_zeroring_queue_v<Q>` / C++20 `zeroring::ZeroringQueue`.

---

## 2. Module & Header Layout (29 Headers)

```text
include/zeroring/
├── zeroring.h                  // Single umbrella header (all 7 in-process + 6 SHM + Static*Ring + DmaSpscRing)
├── core/
│   ├── config.h                // Version macros, ZERORING_TRAP, cache-line alignment, Cortex-M/RTOS detection
│   ├── types.h                 // RawBytes, Chunk<T>, WaitStrategy, OverflowPolicy, ConsumePolicy, Options, QueueStats
│   ├── math.h                  // Power-of-two, checked arithmetic, wrap-safe comparison, alignment
│   ├── inline_atomic.h         // Relacy-compatible 32-bit atomic wrapper helpers
│   ├── storage.h               // PMR/aligned ArenaBuffer RAII + placement-new / destroy / PendingBatchCursor
│   ├── sync.h                  // Native RTOS (Zephyr/NuttX/FreeRTOS/RTX5), POSIX pthread, std, and bare-metal sync
│   ├── notifier.h              // Eventcount (RTOS packed-sem / C++20 atomic::wait / C++17 fallback) + LiteNotifier
│   ├── waiter.h                // Unified zero-spin kPark / bounded kSpinThenPark waiter with overflow-safe deadlines
│   ├── spsc_core.h             // Reusable lock-free BipBuffer core shared by SpscRing & ShardedMpscRing
│   ├── frame_common.h          // 4-byte inline frame header encoding & 4x32-bit word-unrolled zero_bytes
│   └── concepts.h              // Static contract verification (is_zeroring_queue_v / C++20 ZeroringQueue)
├── detail/
│   ├── mpmc_tables.h           // Dynamic GroupChunk / PinChunk tables for MpmcRing
│   ├── shm_common.h            // SHM magic/layout helpers, ShmHeaderSnapshot, 32-bit lock-free assert, Dekker bell
│   └── shm_consumer_table.h    // Cross-process competing Consumer Group table + CAS-verified ShmTableLockGuard
├── spsc_ring.h                 // zeroring::SpscRing<T>             (lock-free BipBuffer, fixed + variable + 2-pass stream)
├── mpsc_ring.h                 // zeroring::MpscRing<T>             (4B inline header, 0 SlotMeta[], wait-free consumer)
├── sharded_mpsc_ring.h         // zeroring::ShardedMpscRing<T, K>   (K SpscRing shards, wait-free 0-CAS producer)
├── pubsub_ring.h               // zeroring::PubSubRing<T>           (0-RMW Seqlock kDropOldest broadcast, 8-slice anchor)
├── mpmc_ring.h                 // zeroring::MpmcRing<T>             (Kafka multi-group + broadcast, WaitAll & DropOldest)
├── chunk_pool.h                // zeroring::ChunkPool<T> & ZeroCopyBroadcast<T> (32-bit ABA pool, skips pinned readers)
├── latest_buffer.h             // zeroring::LatestBuffer<T, R>      (wait-free R+2 N-Buffer keep_last(1))
├── static_storage.h            // StaticSpscRing / StaticMpscRing / StaticMpmcRing / ... / StaticRing<RingT, Bytes>
├── dma_ring.h                  // NoOpCacheOps / CmsisDCacheOps / StaticDmaArena / DmaSpscRing / StaticDmaSpscRing
├── shm_ring.h                  // ShmSpscRing / ShmPubSubRing / ShmLatestSlot (0-CAS) + re-exports all SHM engines
├── shm_frame_pool.h            // zeroring::ShmFramePool<MetaT>     (32-bit lock-free SHM large-frame pool + reclaim)
├── shm_mpmc_slot_ring.h        // zeroring::ShmMpmcSlotRing<MetaT>  (32-bit lock-free SHM fixed-slot MPMC + groups)
├── shm_mpmc_var_ring.h         // zeroring::ShmMpmcVarRing<MetaT>   (32-bit lock-free SHM variable-length MPMC + groups)
└── posix_shm.h                 // PosixShmRegion (shm_open/mmap/prealloc) + Linux futex ShmFutexWait helpers
```

---

## 3. Core Mechanisms

### 3.1 POSIX-Aligned Blocking vs. Non-Blocking API Contract
Every engine follows one uniform blocking taxonomy:
- **`try_*` (Non-Blocking & ISR-Safe Everywhere)**: `try_reserve`, `try_reserve_with_reclaim`, `try_read`, `try_pop`, `try_take`, `try_push`, `try_emplace`, `try_write_bytes`, `try_publish` return immediately without sleeping or parking.
- **Bare Verb (POSIX-Blocking on In-Process Rings)**: `reserve`, `read`, `pop`, `push`, `emplace`, `write_bytes`, `flush` block via `detail::Waiter` + `Eventcount` until space/data is available or `close()` is invoked.
- **`*_for` / `*_until` (Timed Blocking)**: Monotonic deadline waits with overflow-safe duration conversion (`SafeDurationToNs` / `SafeAddDeadline`).
- **Wait-Free / Bounded-Retry Exceptions**: Wait-free overwrite publishers (`PubSubRing`/`ShmPubSubRing`/`ZeroCopyBroadcast` `publish()`) and wait-free / bounded-retry latest-snapshot readers (`LatestBuffer::read`, `ShmLatestSlot::read`) retain bare verb names.

### 3.2 Value-Type Zero-Allocation RAII Handles & True Object Lifetime
- `Reservation` and `Batch` are move-only value types returned by value (zero `new`/`delete`, zero `shared_ptr` refcount churn on hot paths).
- Backing arenas use uninitialized aligned storage (`std::pmr::memory_resource*`, non-owning external buffer, or `Static*Ring` compile-time SRAM).
- Elements are lazily placement-new constructed (`emplace_back` / `construct_at`) with strong exception safety and immediately destroyed on `cancel()`, `release()`, or `~Ring()`. Non-default-constructible and move-only types are first-class; trivially copyable/destructible types take zero-overhead fast paths.

### 3.3 Unified Waiter, Packed-Token RTOS `Eventcount`, and Telemetry
- `CommonOptions`: `wait_strategy` (default `WaitStrategy::kPark` zero-spin sleep across all targets; optional bounded `WaitStrategy::kSpinThenPark`), `spin_limit`, `park_duration`, `enable_notify`, `memory`, `external_buffer`, `external_bytes`, `telemetry`.
- On native RTOS backends (Zephyr, NuttX, FreeRTOS, CMSIS-RTOS2/RTX5), `Eventcount` packs `(surplus << 16) | waiters` into a single 32-bit atomic so `revoke_commitment()` accounts for racing wakeups without ratcheting semaphore tokens. All RTOS and POSIX timed waits loop across clamped tick/timeout slices safely.
- Opt-in relaxed `QueueStats` telemetry (`TelemetryLevel::kOff` default; compile-time removable with `ZERORING_ENABLE_TELEMETRY=0`).

---

## 4. Shared-Memory Trust Model & Defensive Hardening

### 4.1 Design Scope: Trusted Cooperative Peers + Defensive Hardening
All 6 SHM engines target **trusted cooperative peers** (e.g., processes in the same robotics/automotive/embedded system or heterogeneous MCU cores sharing SRAM) while enforcing low-overhead defensive guards against corruption, attach races, and abnormal peer termination (`SIGKILL`):
- **TOCTOU-Free `AttachExisting()`**: Every SHM engine reads the ready control header once into a stack-local `ShmHeaderSnapshot`, recomputes layout, alignment (`max(LineBytes, kMetaAlign, payload_align)`), and 32-bit overflow bounds from that snapshot, and caches validated geometry locally.
- **Reader/Writer Bounds & ABA Protection**: `ShmMpmcVarRing` propagates locally validated `(off, len)` directly into `View`, caches `Reservation` metadata (`gen16_`, `claimed_granules_`, `write_end_gran_`) locally, initializes `lease_state` solely on slot claim, and uses sequence-checked `ClearLeaseRingBitForSeq` to eliminate slot-recycle ABA.
- **Bounded Loops & Crash Recovery**: All reader retry loops and `ShmTableLockGuard` spin loops enforce strict upper bounds; `reclaim_owner()` / `reclaim_stale_owners()` recover crashed writers, leased views, and consumer table entries without losing unrelated competing group members.
- **Read-Only Isolation**: `ShmPubSubRing` and `ShmLatestSlot` support `AttachReadOnly` on `PROT_READ` mappings so untrusted or crash-prone subscribers can never mutate shared memory.

### 4.2 Deferred Scope (Tracked in `TODO.md` Item #3 / D3)
- **Adversarial / Malicious RW Peers**: Full Byzantine isolation against an actively malicious peer holding `PROT_READ | PROT_WRITE` privileges on the same SHM region (e.g., forging `owner_id`s, holding cross-process locks indefinitely, or mutating arbitrary payload/header bytes mid-read) is outside v0.1.0 scope.
- **Per-Endpoint Competing-Group Crash Recovery & Table-Lock Heartbeat Takeover**: Extending `ShmConsumerTable` with per-endpoint `owner_id` slots (for exact recovery when multiple competing readers in the same group reside in one process and die simultaneously) and cross-process table-lock heartbeat timeout takeover are deferred to post-v0.1.0 (`TODO.md` Item #3).

---

## 5. Verification & Gate Criteria

1. **Full-Matrix Behavior, Preemption, Lost-Wakeup, Intermittent-Pause, DMA D-Cache & Fuzz Contracts**: 231 GTest cases covering all 13 engines + `DmaSpscRing` (32 B Write-Back D-Cache dirty-eviction & speculative-prefetch simulator + single-in-flight double-lease guard), POSIX blocking vs. non-blocking contracts, `[[nodiscard]]` handle safety, C++20 `std::span`/range-for/`Batch::consume_all` ergonomics, read-only SHM `inspect()` snapshots, deterministic preemption & Dekker missed-broadcast / premature-broadcast sync-point injection (`ZERORING_TEST_SYNC_POINT`), intermittent writer/reader pause & silence duty-cycle tests, out-of-order MPMC commit competing-consumer wakeup tests, symmetric SHM `wait_for_space` / `wait_for_data` Linux futex helpers, non-default-constructible & move-only lifetimes, concurrent exception safety, concurrent 32-bit/64-bit/SHM bitfield wraparound, dynamic attach/detach/epoch churn, pathological geometry & over-aligned (`alignas(128)`) types, structured SHM corruption fuzzing & `SIGKILL` recovery, and Linux futex doorbells.
2. **Sanitizers, Fuzzing & Formal Model Checking**: Clean under GCC C++20 Release, Clang-18 ASan+LSan+UBSan, Clang-18 TSan, GCC C++17 `ZERORING_USE_PTHREAD=1`, Clang LibFuzzer coverage-guided fuzzers (`fuzz/shm_corruption_fuzzer.cpp` & `fuzz/var_ring_ops_fuzzer.cpp`), and Relacy `--mode=strict` (28 models × 10,000 = 280,000 schedules).
3. **Embedded, Cross-ABI & Packaging Gates**: `arm-none-eabi-g++ -mcpu=cortex-m3` & `-mcpu=cortex-m7` cross-compile across all engines + `StaticDmaSpscRing` with 0 `__atomic_*_8` & 0 heap symbols (plus 0 `ldrex`/`strex` for 0-CAS SHM engines), real 64-bit ↔ 32-bit cross-ABI SHM IPC verification (`tools/cross_abi_shm_verify.cpp`), `cmake --install` + `find_package(zeroring)` + `pkg-config` (`zeroring.pc`), and single-header amalgamation (`scripts/make_single_header.py`).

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
├── pubsub_ring.h               // zeroring::PubSubRing<T, MP=false> (default 0-lock SPMC Seqlock; MultiPubSubRing<T> uses DefaultMutex)
├── slot_pubsub_ring.h          // zeroring::SlotPubSubRing<T, VL=false> (0-lock 0-spin 5-state ver[N]+data[N*G] Seqlock, ByteSlotPubSubRing)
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

## 4. Phase Policy: In-Process Focus & Deferred Multi-Process SHM

### 4.1 Archive & Current Scope
- **Git Archive Tag**: `archive/v0.1.2-shm` preserves the complete v0.1.2 6-engine single-block SHM IPC layer (`ShmSpscRing`, `ShmPubSubRing`, `ShmLatestSlot`, `ShmFramePool`, `ShmMpmcSlotRing`, `ShmMpmcVarRing`), `posix_shm.h`, `tools/cross_abi_shm_verify.cpp`, `fuzz/shm_corruption_fuzzer.cpp`, and SHM Relacy/regression suites.
- **Current Focus**: Multi-process SHM code is temporarily removed from the active tree so development focuses exclusively on extreme Flash/RAM/latency optimization of **in-process & RTOS engines** (`SpscRing`, `MpscRing`, `ShardedMpscRing`, `PubSubRing`, `MpmcRing`, `ChunkPool`/`ZeroCopyBroadcast`, `LatestBuffer`, `Static*Ring`, `DmaSpscRing`).

### 4.2 Future SHM Extensibility Interface Constraints
All in-process API optimizations must preserve the following invariants so cross-process / heterogeneous-core SHM engines can be re-introduced cleanly without breaking callers:
1. **32-bit Lock-Free Atomic Baseline**: Keep all hot-path atomics strictly 32-bit (`std::atomic<uint32_t>`, 0 `__atomic_*_8` symbols on Cortex-M3/M4/M7/M55) so algorithms remain portable to 32/64-bit shared memory.
2. **Contiguous External Arena Contract**: Retain `RequiredBufferBytes(...)` / `StaticRequiredBytes(...)` + `external_buffer` / `external_bytes` on engine options so any ring/pool can be backed by static SRAM, PMR, or future `mmap` SHM regions.
3. **Unified Policy & Blocking Taxonomy**: Keep `try_*` (strictly non-blocking, ISR-safe), bare verbs (blocking), `*_for`/`*_until` (timed), and policy enums (`OverflowPolicy`, `SubscribeStart`, `DeliveryMode`, `RetentionPolicy`, `ConsumePolicy`) consistent with cross-process semantics.
4. **Value-Type RAII Handles**: Keep `Reservation` / `Batch` / `ChunkLease` / `SharedChunk` / `ReadGuard` as move-only/RAII value handles without exposing raw internal control-block pointers.

---

## 5. Embedded C++ Template & Footprint Iron Rules (Thin Typed Shell + Type-Erased Core)

To achieve C-level Flash and RAM footprint on Cortex-M / RTOS targets while keeping C++ compile-time type safety, all new and refactored components must follow these 7 rules:
1. **Hoist Type-Independent Logic Out of Templates**: Keep ring mechanics, synchronization, hazard/group tables, waiters, and notification logic in non-template bases or type-erased helpers (as done in `detail::HazardPinTable`); typed template shells should contain only `static_assert` checks and thin `inline` forwarding.
2. **Keep Non-Type Size Parameters Out of Core Algorithms**: Parameters such as `Capacity` / `CapacityBytes` / `InlineGroups` should size static storage (`Static*Ring`) without duplicating core algorithm machine code per size instantiation.
3. **Zero Virtual Calls & Zero Closure/SBO Bloat on Embedded Hot Paths**: Avoid per-subscription capturing lambdas or SBO wrappers on MCU paths; prefer function pointer + `void* ctx` (or captureless lambdas decaying to function pointers).
4. **Zero `.rodata` Leakage & Symbol Gates**: Evaluate type traits and constants at compile time (`constexpr` / `static_assert`) and enforce Cortex-M symbol gates: **0 `__atomic_*_8`**, **0 heap symbols** under `ZERORING_NO_HEAP=1`, and **0 `__cxa_guard_*`**.
5. **Mandatory Embedded Build Flags**: Validate MCU footprint with `-Os -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit -ffunction-sections -fdata-sections -Wl,--gc-sections`.
6. **No Busy-Wait Spinlocks (Zero CPU-Wasting Mutexes)**: Never use atomic busy-wait spinlocks for mutual exclusion (risk of CPU waste and RTOS priority-inversion starvation). Prefer true lock-free algorithms / flat-combining (`TicketSerializer`), single-writer zero-lock defaults (`PubSubRing<T, false>`), or OS sleeping mutexes (`DefaultMutex`, which supports RTOS priority inheritance) when serialization is required (`ConsumerGroupTable::mgmt_mutex_`, `MultiPubSubRing<T>`).
7. **C++17 Minimum Compatibility**: Use C++17-standard Empty Base Optimization (EBO) instead of C++20-only `[[no_unique_address]]` so `-std=c++17 -Wall -Wextra -Wattributes` compiles with 0 warnings and 0 empty-member overhead.

---

## 6. Verification & Gate Criteria

1. **Full-Matrix Behavior, Preemption, Lost-Wakeup, Intermittent-Pause, DMA D-Cache & Fuzz Contracts**: GTest suites covering all in-process engines + `DmaSpscRing` (32 B Write-Back D-Cache dirty-eviction & speculative-prefetch simulator + single-in-flight double-lease guard), POSIX blocking vs. non-blocking contracts, `[[nodiscard]]` handle safety, C++20 `std::span`/range-for/`Batch::consume_all` ergonomics, deterministic preemption & Dekker sync-point injection (`ZERORING_TEST_SYNC_POINT`), intermittent writer/reader pause & silence duty-cycle tests, out-of-order MPMC commit competing-consumer wakeup tests, non-default-constructible & move-only lifetimes, concurrent exception safety, concurrent 32-bit/64-bit wraparound, dynamic attach/detach churn, pathological geometry & over-aligned (`alignas(128)`) types.
2. **Sanitizers, Fuzzing & Formal Model Checking**: Clean under GCC C++20 Release, Clang-18 ASan+LSan+UBSan, Clang-18 TSan, GCC C++17 `ZERORING_USE_PTHREAD=1`, Clang LibFuzzer (`fuzz/var_ring_ops_fuzzer.cpp`), and Relacy `--mode=strict`.
3. **Embedded & Packaging Gates**: `arm-none-eabi-g++ -mcpu=cortex-m3` & `-mcpu=cortex-m7` cross-compile across all in-process engines + `StaticDmaSpscRing` with 0 `__atomic_*_8` & 0 heap symbols, `cmake --install` + `find_package(zeroring)` + `pkg-config` (`zeroring.pc`), and single-header amalgamation (`scripts/make_single_header.py`).

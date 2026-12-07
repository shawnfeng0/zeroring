# Release Notes

## v0.1.0 (2026-12-04)

`zeroring v0.1.0` is the first consolidated pre-1.0 architecture milestone (APIs may continue to evolve prior to `1.0.0`). It replaces the legacy dual-layer `include/zeroring/queue/*` wrapper design with **7 native in-process ring/pool engines** + **6 single-block 32-bit lock-free shared-memory (SHM) IPC engines**, a **POSIX-aligned blocking vs. non-blocking API contract**, true C++ object lifetime management, value-type RAII handles, **native mutex-free RTOS semaphore `Eventcount` backends** verified on **Zephyr RTOS v3.7**, **Apache NuttX**, **FreeRTOS V11.1**, and **Keil RTX5 / CMSIS-RTOS2**, and **28 Relacy strict concurrency models**.

---

### Highlights

- **Single-Layer Scenario-Driven Native Engines (Zero Wrapper Overhead)**
  - Retired the legacy dual-layer `include/zeroring/queue/*` wrappers (`Queue<T, Traits>`, `mpmc_impl.h`, `spsc_lockfree_impl.h`, and mutex fallback).
  - Consolidated the public API under `include/zeroring/` (29 headers total, including the single umbrella header `<zeroring/zeroring.h>` and `ZERORING_VERSION_{MAJOR,MINOR,PATCH}`):
    - **7 In-Process Engines**:
      - `zeroring::SpscRing<T>` (`<zeroring/spsc_ring.h>`, `SpscOptions`) — Lock-free power-of-two BipBuffer unifying fixed, contiguous variable-size batch, and 2-pass wrap-splitting byte-stream SPSC transfers.
      - `zeroring::MpscRing<T>` (`<zeroring/mpsc_ring.h>`, `MpscOptions`) — Single byte arena with 4-byte inline atomic headers, release-zeroing, and Shrink-on-Commit / Cancel tail rewind (0 `SlotMeta[]` waste, 32-bit CAS producer, wait-free 0-CAS consumer).
      - `zeroring::ShardedMpscRing<T, MaxProducers>` (`<zeroring/sharded_mpsc_ring.h>`, `ShardedMpscOptions`) — Per-producer `SpscRing<T>` shards over a single arena (wait-free 0-CAS producer hot path).
      - `zeroring::PubSubRing<T>` (`<zeroring/pubsub_ring.h>`, `PubSubOptions`) — Wait-free 0-RMW Seqlock `kDropOldest` broadcast with 8-slice anchor resync, blocking `read`/`read_for`/`read_until`, and cumulative `dropped_bytes()`.
      - `zeroring::MpmcRing<T, InlineGroups>` (`<zeroring/mpmc_ring.h>`, `MpmcOptions`) — Unified Kafka-style competing Consumer Groups (`Consumer(ring, group_id)`) + dynamic broadcast `Subscriber`s over a single byte arena with 4-state inline headers (`FREE`/`DATA`/`SKIP`/`DATA_CONSUMED`), Shrink-on-Commit, mixed `kStrict`/`kBestEffort`, `kAtLeastOneConsumed`, `ConsumePolicy::kLatest`, `SubscribeStart::kLatestSample`, `kWaitAllReaders`, and two-watermark hazard-pinned `kDropOldest` eviction with `~T()` support.
      - `zeroring::ChunkPool<T>` & `zeroring::ZeroCopyBroadcast<T>` (`<zeroring/chunk_pool.h>`) — Lock-free 32-bit ABA-tagged chunk pool skipping reader-pinned chunks on overwrite with zero byte copies and blocking subscriber reads.
      - `zeroring::LatestBuffer<T, MaxReaders>` (`<zeroring/latest_buffer.h>`) — Wait-free `MaxReaders + 2` N-Buffer for `keep_last(1)` large snapshots.
    - **6 Single-Block 32-bit Lock-Free SHM IPC Engines** (`<zeroring/shm_ring.h>` + optional POSIX `<zeroring/posix_shm.h>`):
      - 0-CAS MCU/Linux engines: `ShmSpscRing<T>`, `ShmPubSubRing<T>` (`PROT_READ` reader-safe), `ShmLatestSlot<T>` (`PROT_READ` reader-safe).
      - 32-bit lock-free cross-process engines: `ShmFramePool<MetaT>`, `ShmMpmcSlotRing<MetaT>`, `ShmMpmcVarRing<MetaT>` with Kafka-style consumer groups, OS-agnostic `SIGKILL` owner reclamation (`reclaim_owner()` / `reclaim_stale_owners()`), and Linux futex doorbells.
    - **Zero-Heap Static SRAM & Write-Back D-Cache DMA Wrappers** (`<zeroring/static_storage.h>`, `<zeroring/dma_ring.h>`): `StaticSpscRing`, `StaticMpscRing`, `StaticMpmcRing`, `StaticShardedMpscRing`, `StaticPubSubRing`, `StaticChunkPool`, `StaticZeroCopyBroadcast`, generic `StaticRing<RingT, Bytes>`, and Cortex-M7/M55/M85 D-Cache-isolated `StaticDmaArena` / `DmaSpscRing` / `StaticDmaSpscRing` with pluggable `NoOpCacheOps` & `CmsisDCacheOps`.

- **POSIX-Aligned Blocking vs. Non-Blocking API Contract**
  - Unified naming across all 13 engines:
    - `try_*` (`try_reserve`, `try_reserve_with_reclaim`, `try_read`, `try_pop`, `try_take`, `try_push`, `try_emplace`, `try_write_bytes`, `try_publish`) is strictly **non-blocking and ISR-safe everywhere** (both in-process and SHM).
    - Bare verbs (`reserve`, `read`, `pop`, `push`, `emplace`, `write_bytes`, `flush`) are **POSIX-blocking** via `Waiter` + `Eventcount` on in-process rings.
    - `*_for` / `*_until` enforce overflow-safe monotonic deadlines.
    - Wait-free overwrite publishers (`publish()`) and wait-free / bounded-retry latest-snapshot readers (`LatestBuffer::read`, `ShmLatestSlot::read`) retain bare verb names.

- **Stack-Allocated Value-Type RAII Handles & True Object Lifetime**
  - `Reservation` and `Batch` are move-only value types returned by value — zero heap allocations (`new`/`delete`) and zero `shared_ptr` refcount churn on hot paths.
  - Uninitialized aligned storage via `std::pmr::memory_resource*`, non-owning external buffers, or `Static*Ring`; lazy placement-new construction (`emplace_back`/`construct_at`), strong exception safety, and immediate destruction on `cancel()`/`release()`/`~Ring()`.

- **ARM Cortex-M3/M4/M7/M55/M85 & Native RTOS Portability**
  - Native zero-mutex counting-semaphore `Eventcount` backends with packed `(surplus << 16) | waiters` token accounting (preventing `revoke_commitment()` token ratchet leaks), atomic lazy handle initialization, ISR-safe backoff/notify guards, and clamped timeout loops across **Zephyr RTOS v3.7**, **Apache NuttX**, **FreeRTOS V10/V11**, and **Keil RTX5 / CMSIS-RTOS2**, plus bare-metal (`ZERORING_NO_STD_THREADS=1`).
  - Automatic Cortex-M defaults (`ZERORING_SINGLE_CORE=1` when non-SMP, `kCacheLineSize=4`, `WaitStrategy::kPark`, `ZERORING_ENABLE_TELEMETRY=0`, `ZERORING_HAS_PMR=0`, `-fno-exceptions -fno-rtti`, 0 `__atomic_*_8` symbols, 0 heap symbols).

- **SHM Defensive Hardening & Crash Recovery**
  - Stack-snapshot `AttachExisting()` across all 6 SHM engines defeating header TOCTOU and recomputing full layout/alignment/overflow bounds.
  - Sequence-checked `ClearLeaseRingBitForSeq` in `ShmMpmcVarRing` eliminating slot-recycle ABA under high-contention ARM64 Release preemption, plus local validated `off`/`len` propagation and local `Reservation` metadata caching.
  - CAS-verified `ShmTableLockGuard`, Dekker `seq_cst` close/release handshakes in `ShmFramePool`/`ShmMpmcVarRing`, non-shrinking `PreallocateBackingPages`, `O_CREAT | O_EXCL` safe POSIX SHM creation, and 32-bit Linux `SYS_futex_time64` support.

---

### Verification Matrix

- **Host Linux (Ubuntu 24.04 aarch64)**:
  - GCC C++20 (`-O3 -Wall -Wextra -Wpedantic -Wshadow -Wconversion`): **231/231** CTest passed; 8×8 concurrency gate passed; all 10 examples executed; cross-process `shm_ipc_bench --pin` & `scenario_selection_bench --pin` verified; `cmake --install` + downstream `find_package(zeroring)` + `pkg-config` (`zeroring.pc`) + single-header amalgamation (`scripts/make_single_header.py`) verified; `-DZERORING_HAS_PMR=0 -DZERORING_ENABLE_TELEMETRY=0` and `-DZERORING_SINGLE_CORE=1` verified.
  - Clang 18 C++20 + ASan + LSan (`detect_leaks=1`) + UBSan: **231/231** CTest passed, zero leaks/UB; LibFuzzer (`shm_corruption_fuzzer` + `var_ring_ops_fuzzer`, 20,000+ runs each under ASan+UBSan) passed with zero crashes/UB.
  - Clang 18 C++20 + TSan: **231/231** CTest passed, zero data races & zero deadlocks.
  - Cross-ABI 64-bit ↔ 32-bit SHM IPC (`tools/cross_abi_shm_verify.cpp`, `aarch64` ↔ `arm-linux-gnueabihf` QEMU): all 6 SHM engines verified bidirectional 64→32 & 32→64 binary layout and payload compatibility.
  - GCC C++17 `ZERORING_USE_PTHREAD=1` Release: **231/231** CTest passed + 500× `ShmMpmcVarRing` multi-writer/reader & dead-owner reclaim stress + lost-wakeup, intermittent writer/reader pause & deadlock stress passed with zero hangs.
  - Relacy (`--mode=strict`, 28 models × 10,000 = 280,000 schedules): **28/28** passed (including `MpmcRing`, `PubSubRing`, `ChunkPool`, `LatestBuffer`, Host Vyukov `Eventcount`, RTOS `Eventcount`, `ShmDekkerWait` + futex doorbell, `ShmSpscRing`, `ShmPubSubRing`, `ShmLatestSlot`, `ShmFramePool`, `ShmMpmcSlotRing`, and `ShmMpmcVarRing` with bidirectional `wake_bell`/`space_bell` backpressure, mid-flight `cancel()` / `SIGKILL` crash reclamation, and multi-lap slot recycling).
- **ARM Cortex-M3 & Cortex-M7 Cross-Compile Audit (`arm-none-eabi-g++ -mcpu=cortex-m3/cortex-m7 -mthumb -fno-exceptions -fno-rtti -DZERORING_NO_HEAP=1`)**:
  - All 13 engines + `StaticDmaSpscRing` compiled via `<zeroring/zeroring.h>` with **0 `__atomic_*_8`** and **0 heap** symbols; 0-CAS SHM engines verified **0 `ldrex`/`strex`** and **0 `__atomic_*`**.
- **RTOS QEMU Cortex-M3 Verification**: Verified on Zephyr RTOS v3.7, Apache NuttX, FreeRTOS V11.1, and Keil RTX5 / CMSIS-RTOS2.

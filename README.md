# zeroring

`zeroring` is a header-only, zero-overhead C++17 (with C++20 enhancements) lock-free queue & IPC library built around **POSIX-aligned two-phase reservations (`try_reserve`/`reserve` + `commit`, `try_read`/`read` + `release`)** and **stack-allocated RAII handles**.

> **Start with just 4 core rings.** Because `zeroring` is strictly header-only, specialized zero-copy pools, cross-process SHM IPC, and Write-Back D-Cache DMA adapters cost **zero compile time and zero binary size** unless included.

## 10-Second Selection Guide (Core 4 In-Process Rings)

| Need | Engine | Header | Key Strength |
| :--- | :--- | :--- | :--- |
| **1 Producer → 1 Consumer** (or ISR ↔ Task) | `zeroring::SpscRing<T>` | `<zeroring/spsc_ring.h>` | 0-CAS BipBuffer: fixed, variable batch, or 2-pass byte stream |
| **N Producers → 1 Consumer** (async log / events) | `zeroring::MpscRing<T>` | `<zeroring/mpsc_ring.h>` | Single byte arena, 4 B inline header (0 `SlotMeta[]`), wait-free consumer |
| **N Producers → M Consumers** (work queue / Kafka groups) | `zeroring::MpmcRing<T>` | `<zeroring/mpmc_ring.h>` | Competing Consumer Groups + dynamic broadcast `Subscriber`s, `kWaitAll` & `kDropOldest` |
| **Real-time 1W → NR broadcast** (telemetry, never blocks writer) | `zeroring::PubSubRing<T>` | `<zeroring/pubsub_ring.h>` | Wait-free 0-RMW Seqlock `kDropOldest`, unlimited readers, `dropped_bytes()` |

Need **multi-megabyte zero-copy sharing**, **cross-process / multi-core SHM IPC**, or **Cortex-M7/M55 Write-Back D-Cache DMA**? See [Specialized, SHM & Embedded Layers](#specialized-shm--embedded-layers) below.

---

## Core Highlights

- **Zero-Overhead RAII Handles**: Move-only value-type `Reservation` / `Batch` handles — zero heap allocations and zero `shared_ptr` refcount churn on hot paths. Include individual headers or the single umbrella header `#include <zeroring/zeroring.h>` (`ZERORING_VERSION_{MAJOR,MINOR,PATCH}` = `0.1.0`).
- **True C++ Object Lifetime**: PMR-backed uninitialized aligned storage (`std::pmr::memory_resource*`), lazy placement-new (`emplace_back` / `construct_at`), strong exception safety, and immediate destruction on `cancel()` / `release()` / `~Ring()`. Non-default-constructible and move-only types are first-class; trivial types take zero-overhead fast paths.
- **POSIX-Aligned Blocking vs. Non-Blocking API Contract**:
  - **`try_*` (Non-Blocking & ISR-Safe Everywhere)**: `try_reserve`, `try_read`, `try_pop`, `try_take`, `try_push`, `try_emplace`, `try_write_bytes`, `try_publish` never block or sleep — safe in ISRs, event loops, and lock-free pipelines across both in-process and SHM engines.
  - **Bare Verb (POSIX-Blocking on In-Process Rings)**: `reserve`, `read`, `pop`, `push`, `emplace`, `write_bytes`, `flush` block via `Waiter` + `Eventcount` until space/data is ready or `close()` is called.
  - **`*_for` / `*_until` (Timed Blocking)**: Monotonic deadline waits with overflow-safe duration arithmetic.
  - **Wait-Free Exceptions**: Overwrite publishers (`PubSubRing`/`ShmPubSubRing`/`ZeroCopyBroadcast` `publish()`) and latest-snapshot readers (`LatestBuffer::read`, `ShmLatestSlot::read`) retain bare verb names.
- **Embedded-First & 32-bit Lock-Free**: Default `WaitStrategy::kPark` (zero-spin OS sleep), optional `kSpinThenPark`, opt-in `QueueStats` telemetry (`kOff` default), zero 64-bit `__atomic_*_8` dependencies on ARM Cortex-M3/M4/M7/M55/M85, and native zero-mutex semaphore `Eventcount` backends for **Zephyr v3.7**, **Apache NuttX**, **FreeRTOS V11.1**, and **Keil RTX5 / CMSIS-RTOS2**.

## Requirements

- C++17 compiler (GCC 7+, Clang 5+, AppleClang, or `arm-none-eabi-g++` 11+). C++20 automatically enables `std::atomic::wait`, `std::span` views, and `zeroring::ZeroringQueue` concepts.
- CMake 3.14+ (or drop in the generated single header).
- Platforms: Linux, macOS, bare-metal (`ZERORING_NO_STD_THREADS=1`), and ARM Cortex-M3/M4/M7/M55/M85 RTOSes (`-fno-exceptions -fno-rtti`). Windows/MSVC is currently deferred.

## Integration

### CMake (`find_package` or `FetchContent`)
```cmake
find_package(zeroring REQUIRED)
target_link_libraries(your_target PRIVATE zeroring::zeroring)
```

```cmake
include(FetchContent)
FetchContent_Declare(
    zeroring
    GIT_REPOSITORY https://github.com/ShawnFeng0/zeroring.git
    GIT_TAG main
)
FetchContent_MakeAvailable(zeroring)
target_link_libraries(your_target PRIVATE zeroring::zeroring)
```

### `pkg-config` or Single-Header Amalgamation
```bash
pkg-config --cflags --libs zeroring

# Or generate a standalone single header for non-CMake / MCU BSP drop-in:
python3 scripts/make_single_header.py -o build/zeroring_single.h
```

## Quick Start

```cpp
#include <iostream>
#include <string>
#include <thread>
#include <zeroring/mpmc_ring.h>

// Non-default-constructible, move-only message type
struct NetworkPacket {
    uint32_t sequence;
    std::string payload;

    NetworkPacket() = delete;
    NetworkPacket(uint32_t seq, std::string p) : sequence(seq), payload(std::move(p)) {}
};

int main() {
    zeroring::MpmcOptions options;
    options.capacity = 1024;

    using Ring = zeroring::MpmcRing<NetworkPacket>;
    auto ring = Ring::Create(options);

    std::thread producer([ring]() {
        Ring::Producer prod(ring);
        // reserve() blocks until space is ready or closed; use try_reserve() for non-blocking/ISR paths.
        if (auto res = prod.reserve(2)) {
            res.emplace_back(101u, "Hello World");
            res.emplace_back(102u, "Zero-Copy Data");
            res.commit(2);
        }
        ring->close();
    });

    std::thread consumer([ring]() {
        Ring::Consumer cons(ring);
        // read() blocks; read_for() enforces a deadline; try_read() is non-blocking.
        while (auto batch = cons.read_for(std::chrono::milliseconds(50))) {
            while (auto chunk = batch.next()) {
                for (size_t i = 0; i < chunk.size; ++i) {
                    std::cout << "Packet " << chunk.data[i].sequence
                              << ": " << chunk.data[i].payload << "\n";
                }
            }
            batch.release();
        }
    });

    producer.join();
    consumer.join();
    return 0;
}
```

---

## Specialized, SHM & Embedded Layers

Include these only when your workload specifically requires them.

### 1. Specialized In-Process Engines (Large Zero-Copy & High-Contention MPSC)

| Engine | Header | When to Reach for It |
| :--- | :--- | :--- |
| `ChunkPool<T>` / `ZeroCopyBroadcast<T>` | `<zeroring/chunk_pool.h>` | Large payloads (`4 KiB..16 MiB` frames/point-clouds): 32-bit ABA refcounted pool that skips reader-pinned chunks on overwrite with zero byte copies |
| `LatestBuffer<T, MaxReaders>` | `<zeroring/latest_buffer.h>` | `keep_last(1)` camera/sensor state snapshots: wait-free `MaxReaders + 2` N-Buffer with zero-copy `ReadGuard` |
| `ShardedMpscRing<T, MaxProducers>` | `<zeroring/sharded_mpsc_ring.h>` | Extreme multi-core MPSC write contention when per-producer shard RAM is acceptable and cross-thread FIFO order is not required (0-CAS wait-free producer) |

### 2. Cross-Process & Heterogeneous Multi-Core SHM IPC (`shm_ring.h` + `posix_shm.h`)

Pointer-free, 32/64-bit ABI-identical single-block shared-memory engines with pluggable `ShmDoorbell` (MCU Mailbox IRQ / Linux `futex` / `eventfd`) and zero-lock read-only `inspect()` diagnostics:

- **0-CAS Lightweight Engines** (verified 0 `LDREX`/`STREX`, 0 `__atomic_*`, 0 heap symbols on Cortex-M3):
  - `ShmSpscRing<T, LineBytes>`: 0-CAS BipBuffer SPSC with 2-pass stream helpers & Dekker doorbell.
  - `ShmPubSubRing<T, LineBytes>`: 0-CAS 1W-NR Seqlock `kDropOldest` broadcast (`AttachReadOnly` on `PROT_READ`, 100% immune to `SIGKILL` reader crashes).
  - `ShmLatestSlot<T, LineBytes>`: 0-CAS 1W-NR `keep_last(1)` snapshot (`AttachReadOnly` on `PROT_READ`).
- **32-bit Lock-Free Multi-Peer Engines** (with `SIGKILL` `reclaim_owner()` / `reclaim_stale_owners()` crash recovery):
  - `ShmFramePool<MetaT, LineBytes>` (`<zeroring/shm_frame_pool.h>`): Zero-copy large-frame pool skipping pinned readers.
  - `ShmMpmcSlotRing<MetaT, LineBytes>` (`<zeroring/shm_mpmc_slot_ring.h>`): Fixed-slot Seqlock MPMC + Kafka-style competing consumer groups.
  - `ShmMpmcVarRing<MetaT, LineBytes>` (`<zeroring/shm_mpmc_var_ring.h>`): Variable-length zero-copy byte-arena MPMC + Shrink-on-Commit + consumer groups.
- **Optional POSIX OS Helper** (`<zeroring/posix_shm.h>`, kept separate from MCU headers): `PosixShmRegion` (`O_CREAT | O_EXCL`, non-shrinking `posix_fallocate`/`F_PREALLOCATE`, `O_CLOEXEC | O_NOFOLLOW`, `OpenNamedReadOnly`) + Linux `futex` blocking helpers (`ShmPushBlocking`, `ShmPopFor`, `ShmPublishUntil`, `ShmTakeUntil`, etc., with 32-bit `SYS_futex_time64` support).

#### Shared-Memory Trust & Crash Recovery Model

All 6 SHM engines target **trusted cooperative peers** (e.g., processes in the same robotics/automotive/embedded system or MCU cores sharing SRAM) with **defensive attach, read, and crash-recovery hardening**:

- **Included**: Stack-snapshot `AttachExisting()` (defeating header TOCTOU and recomputing full layout/alignment/overflow bounds), local validated offset/length propagation in readers, bounded retry/lock loops, CAS-verified `ShmTableLockGuard`, sequence-checked `ClearLeaseRingBitForSeq` (eliminating slot-recycle ABA), `SIGKILL` owner reclamation, and `PROT_READ` read-only subscriber isolation (`ShmPubSubRing` / `ShmLatestSlot`).
- **Scope Boundary**: Full Byzantine isolation against **adversarial / malicious RW peers** sharing `PROT_READ | PROT_WRITE` access is out of scope — isolate untrusted peers via `PROT_READ` mappings or OS IPC boundaries. Deferred hardening items are tracked in `TODO.md`.

### 3. Embedded Static SRAM, RTOS Backends & Write-Back D-Cache DMA

On ARM Cortex-M and single-core RTOS targets, `zeroring` automatically selects SRAM-saving defaults (`kCacheLineSize = 4`, `ZERORING_SINGLE_CORE = 1`, `WaitStrategy::kPark`, `ZERORING_ENABLE_TELEMETRY = 0`, `ZERORING_HAS_PMR = 0`, `-fno-exceptions -fno-rtti`) and auto-detects native mutex-free semaphore `Eventcount` backends:

| RTOS Backend | Auto-Detected Macro | Native Primitives & ISR Safety | `SpscRing` CB | Preemptive Wakeup *(Cortex-M3 QEMU)* |
| :--- | :--- | :--- | ---: | ---: |
| **Keil RTX5 / CMSIS-RTOS2** | `ZERORING_USE_CMSIS_RTOS2` (`ZERORING_USE_RTX5`) | `osMutex` + `osSemaphore` (static CB, lazy pre-kernel init, auto ISR-safe) | **144 B** | **387 insns** (1.32× faster than `osMutex+osSem`) |
| **FreeRTOS V10/V11** | `ZERORING_USE_FREERTOS` | `StaticSemaphore_t` + auto `xPortIsInsideInterrupt()` -> `FromISR` | 256 B | **462 insns** (1.43× faster than `Mutex+xSem`) |
| **Apache NuttX** | `ZERORING_USE_NUTTX_SEM` | `sem_t(SEM_PRIO_NONE)` unified counting-sem Eventcount (ISR- & SMP-safe) | **128 B** | **570–655 insns** (beats `mqueue` 770 & `pthread_cond` 1618) |
| **Zephyr RTOS v3.7** | `ZERORING_USE_ZEPHYR` | `k_mutex` + `k_sem` + `k_uptime_ticks` (no `CONFIG_POSIX_API`, auto ISR-safe) | **136 B** | **638 insns** (2.99× faster than POSIX; beats `k_msgq`) |
| **Bare-Metal (No OS)** | `ZERORING_NO_STD_THREADS=1` | `BareMetalNullMutex` + `CpuRelax` | — | Polling / ISR-safe non-blocking |

- **Zero-Heap Static SRAM** (`<zeroring/static_storage.h>`): `StaticSpscRing`, `StaticMpscRing`, `StaticMpmcRing`, `StaticShardedMpscRing`, `StaticPubSubRing`, `StaticChunkPool`, `StaticZeroCopyBroadcast`, or generic `StaticRing<RingT, Bytes>` (links with **0** heap symbols under `-DZERORING_NO_HEAP=1`).
- **Write-Back D-Cache DMA Zero-Copy** (`<zeroring/dma_ring.h>`): `DmaSpscRing` / `StaticDmaSpscRing` for Cortex-M7/M55/M85 & SoCs — independent `kDmaCacheLineSize` (32 B default on Cortex-M while preserving `kCacheLineSize = 4`), control-block cache-line isolation, compile-time frame-size alignment checks, pluggable `NoOpCacheOps` / `CmsisDCacheOps`, and RAII RX (`clean_invalidate` + `invalidate`) / TX (`clean`) DMA leases.

```cpp
#include <zeroring/static_storage.h>

// Exact compile-time static SRAM — zero heap, zero shared_ptr, safe as global on all 4 RTOSes
static zeroring::StaticMpscRing<std::byte, 2048> g_log_ring;
static zeroring::StaticSpscRing<SensorFrame, 16> g_sensor_ring;

zeroring::MpscRing<std::byte>::Producer prod(g_log_ring);
zeroring::MpscRing<std::byte>::Consumer cons(g_log_ring);
```

---

## Building Tests, Examples & Benchmarks

```bash
cmake -S . -B build \
  -DZERORING_BUILD_TESTS=ON \
  -DZERORING_BUILD_EXAMPLES=ON \
  -DZERORING_BUILD_BENCHMARKS=ON
cmake --build build -j8

# Run all 231 tests
ctest --test-dir build --output-on-failure
```

Examples compiled in `build/examples/`:
- **`spsc_example`**: Minimal SPSC producer/consumer round-trip.
- **`native_rings_example`**: Core named ring engines (`SpscRing`, `MpscRing`, `ShardedMpscRing`, `MpmcRing`), PMR stack allocator, and generic `is_zeroring_queue_v` helper.
- **`async_logger_example`**: Multi-threaded variable-length async logger (`MpscRing<std::byte>`, in-place `snprintf` + partial `commit(actual_len)`).
- **`blackbox_flight_recorder_example`**: Multi-sink & pre-crash black-box recorder (`MpmcRing<std::byte>` + `OverflowPolicy::kDropOldest`).
- **`pubsub_broadcast_example`**: `PubSubRing<T>` 0-RMW Seqlock telemetry (`dropped_bytes` reporting) and `MpmcRing<T>` reliable zero-copy broadcast.
- **`zero_copy_media_pipeline_example`**: `ZeroCopyBroadcast` over `ChunkPool` + `LatestBuffer` keep-last(1) snapshots.
- **`kafka_consumer_groups_example`**: Hybrid Kafka-style competing Consumer Groups + independent audit `Subscriber` on one `MpmcRing`.
- **`embedded_static_sram_example`**: Zero-heap static SRAM integration template (`Static*Ring`, `-DZERORING_NO_HEAP=1 -fno-exceptions -fno-rtti` safe).
- **`shm_ipc_example`**: Single-block 0-CAS SHM IPC for both multi-core MCU shared SRAM and Linux `shm_open` + `fork()`.
- **`shm_inspect_example`**: Zero-lock read-only `inspect()` runtime diagnostics across all 6 SHM engines (including `AttachReadOnly` probes).

RTOS Cortex-M3 benchmark projects live under `bench/rtos_zephyr_bench/`, `bench/rtos_nuttx_bench/`, `bench/rtos_freertos_bench/`, and `bench/rtos_rtx5_bench/`.

## Running Relacy Model Checks (Optional)

```bash
cmake -S . -B build_relacy -DZERORING_BUILD_TESTS=ON -DZERORING_BUILD_RELACY=ON
cmake --build build_relacy -j4
./build_relacy/relacy/zeroring_relacy_models --mode=smoke
```

## Documentation & Performance History

- Release notes: `RELEASE_NOTES.md`
- Architecture design specification: `docs/v0_1_architecture_design_20261126.md`
- Interactive architecture & scenario guide: `docs/zeroring_interactive_guide.html`
- Benchmark guide & performance changelog: `bench/README.md`, `bench/PERFORMANCE_LOG.md`

## License

This project is open-source and available under the terms of the LICENSE file.

# zeroring

`zeroring` is a high-performance, lock-free queue library written in C++17. It provides SPSC and specialized MPMC queues for inter-thread communication.

## Features

- **Header-only**: Easy to integrate into any CMake project.
- **Lock-free**: High performance with minimal contention.
- **Multiple queue families**:
  - `zeroring::spsc::Mq<T>` for single-producer single-consumer workloads.
  - `zeroring::mpmc::SlotMq<T>` for fixed-slot, single-element messages in multi-producer multi-consumer workloads.
  - `zeroring::mpmc::VarSlotMq<T>` for variable-size payload reservations backed by one shared memory arena.
  - Queue families expose the same producer / consumer API: `Reserve*` (returns reservation handle), `Commit`, `Read*`, `Release`, `Flush`.
  - For ergonomic migration from traditional thread-safe queues, `Producer` now also exposes `Push` / `TryPush`, and `Consumer` exposes `Pop` / `TryPop` for one-element-at-a-time workflows.
- **Modern C++**: Requires C++17 or higher.
- **CMake package export**: Supports installation and `find_package(zeroring)`.
- **Built-in benchmark runner**: Compare throughput/latency across `SPSC` / `MPMC` under a fixed matrix.

## Requirements

- A compiler with C++17 support (GCC 7+ or Clang 5+).
- CMake 3.14 or higher (for building tests/examples).
- MSVC is not supported yet.

## Integration (CMake)

Since `zeroring` is a header-only library, you can install it system-wide or use `FetchContent` / `add_subdirectory`. When embedded as a dependency, tests and examples are disabled by default.

### Using `find_package` (Installed system-wide)
```cmake
find_package(zeroring REQUIRED)
target_link_libraries(your_target PRIVATE zeroring::zeroring)
```

### Using `FetchContent`
```cmake
include(FetchContent)
FetchContent_Declare(
    zeroring
    GIT_REPOSITORY https://github.com/<your-org>/zeroring.git
    GIT_TAG main
)
FetchContent_MakeAvailable(zeroring)

target_link_libraries(your_target PRIVATE zeroring::zeroring)
```

## Quick Start (SPSC Example)

```cpp
#include <iostream>
#include <thread>
#include <chrono>
#include <zeroring/queue/spsc_ring.h>

struct Message {
    int id;
    double value;
};

int main() {
    // Create an SPSC queue mapped to hold space for 1024 elements
    auto mq = zeroring::spsc::Mq<Message>::Create(1024);

    std::thread producer([mq]() {
        using Queue = zeroring::spsc::Mq<Message>;
        Queue::Producer prod(mq);
        for (int i = 0; i < 100; ++i) {
            auto reservation = prod.ReserveOrWait(1);
            reservation.data[0] = Message{i, i * 3.14};
            prod.Commit(reservation, 1);
        }
    });

    std::thread consumer([mq]() {
        using Queue = zeroring::spsc::Mq<Message>;
        Queue::Consumer cons(mq);
        int received = 0;
        while (received < 100) {
            auto packet = cons.ReadOrWait(std::chrono::milliseconds(100));
            if (!packet) {
                continue;
            }

            while (auto chunk = packet.next()) {
                for (size_t i = 0; i < chunk.size; ++i) {
                    std::cout << "Received id=" << chunk.data[i].id << "\n";
                    ++received;
                }
            }

            cons.Release(packet);
        }
    });

    producer.join();
    consumer.join();
    return 0;
}
```

The same calling pattern works for the MPMC queue families; in user code you usually only need to change the queue type alias:

```cpp
using Queue = zeroring::spsc::Mq<Message>;
// using Queue = zeroring::mpmc::SlotMq<Message>;  // best for one-message-per-reservation workloads
// using Queue = zeroring::mpmc::VarSlotMq<Message>;  // best for variable-size per reservation

using Producer = Queue::Producer;
using Consumer = Queue::Consumer;
```

For simple one-element-at-a-time code paths, you can also use the compatibility helpers instead of the two-phase reservation API:

```cpp
Queue::Producer producer(queue);
Queue::Consumer consumer(queue);

producer.Push(Message{1, 42.0});

Message msg{};
consumer.Pop(msg);
```

These helpers are still compatible with producers that reserve batches larger than `1`: `Pop` / `TryPop` drain those committed elements one-by-one in FIFO order, so migration code can mix a bulk `Reserve` / `Commit` producer with a simple single-message consumer loop.

### Choosing between `mpmc::SlotMq` and `mpmc::VarSlotMq`

- Use `zeroring::mpmc::SlotMq<T>` when you want a fixed-slot hot path (default is one `T` per slot).
- For `SlotMq`, use `CreateWithPayload(slot_count, payload_per_slot)` to raise the max reserve batch while keeping slot metadata capacity fixed by `slot_count`.
- `SlotMq::Reserve(size)` follows bipbuffer-style wrap semantics: if tail space is not enough for `size`, it publishes a discard gap and wraps so the returned payload pointer remains physically contiguous.
- Use `zeroring::mpmc::VarSlotMq<T>` when one reservation should map to one variable-size packet while payload and metadata share one arena (`payload` grows forward, metadata is indexed from tail to head).
- Both require `T` to be trivially copyable and keep the same producer / consumer calling pattern.

Practical selection guidance from the current benchmark set:

- Default to `zeroring::mpmc::SlotMq<T>` for fixed-size, one-message-per-reservation workloads.
  - In the general matrix (`ReserveOrWait(1)`), `SlotMq` is consistently faster than `VarSlotMq` across `16/64/256B` payloads and `4x1/4x4/8x8/16x16` contention levels.
  - `SlotMq` is also the safer choice when tail latency matters more than maximum aggregate throughput.
- Prefer `zeroring::mpmc::VarSlotMq<T>` when producers regularly reserve batches (`size >= 2`) or naturally emit bursty / packet-like payload groups.
  - In the dedicated `bench/varslot_compare` run, `VarSlotMq` starts to overtake `SlotMq` once reserve size reaches roughly `2~4`, especially under `4x4` and `8x8` contention.
  - This throughput advantage usually comes with a less predictable `p99` than `SlotMq`.
- A good rule of thumb:
  - `ReserveOrWait(1)` most of the time → `SlotMq`
  - frequent `ReserveOrWait(2..8)` bursts and throughput-first tuning → evaluate `VarSlotMq`

```cpp
using SlotQueue = zeroring::mpmc::SlotMq<Message>;
auto slotmq = SlotQueue::CreateWithPayload(1024, 8);  // up to 8 messages per reserve request

using VarQueue = zeroring::mpmc::VarSlotMq<Message>;
auto varmq = VarQueue::CreateWithLayout(1024, 4096);  // metadata entries + payload slots
```

### 32-bit architecture notes

The current queue families are designed to run without requiring 64-bit atomics, but they now enforce explicit 32-bit index-space limits at construction time.

- `zeroring::spsc::Mq<T>`
  - maximum capacity: `2^31` elements
- `zeroring::mpmc::SlotMq<T>`
  - maximum slot capacity: `2^30`
  - the tighter bound comes from the 32-bit `turn` encoding used for slot ownership/state transitions
- `zeroring::mpmc::VarSlotMq<T>`
  - maximum metadata capacity: `2^31`
  - maximum payload capacity: `2^31`

If a requested queue size exceeds the supported 32-bit range, construction now throws `std::overflow_error` instead of silently truncating or wrapping the capacity.

For large element types, `zeroring` also checks total allocation size (`capacity * sizeof(T)` and arena layout sums) and rejects configurations that overflow `size_t` on the current platform.

Local validation note:

- On modern macOS arm64 hosts, AppleClang does not provide a usable `-m32` target, so a real 32-bit build cannot be validated locally with the stock toolchain.
- Verified symptoms on this repository:
  - a direct `clang++ -m32` smoke link can fail with `ld: unknown/unsupported architecture name`
  - even when a CMake build appears to succeed, the produced binary may still be `Mach-O 64-bit executable arm64`
- On macOS arm64, always verify the output with `file` / `otool -hv` before treating a `-m32` build as a real 32-bit validation.
- For true 32-bit validation, use a toolchain that actually supports a 32-bit target ABI (for example Linux `i686`, ARMv7, or a dedicated cross-compiler/sysroot setup).

## Building Tests

```bash
mkdir build && cd build
cmake -DZERORING_BUILD_TESTS=ON -DZERORING_BUILD_EXAMPLES=ON ..
cmake --build .

# Run tests
ctest --output-on-failure
```

Example binaries are generated in `build/examples/`, including `spsc_example`, `mpmc_slot_example`, and `mpmc_varslot_example`.

## Running Relacy Model Checks (Optional)

`zeroring` ships an optional Relacy model-check target to sanity-check core lock-free queue invariants under bounded schedule exploration.

```bash
cmake -S . -B build_relacy \
  -DZERORING_BUILD_TESTS=ON \
  -DZERORING_BUILD_RELACY=ON
cmake --build build_relacy -j4
ctest --test-dir build_relacy -R zeroring_relacy_models_smoke --output-on-failure
ctest --test-dir build_relacy -R zeroring_relacy_models_strict --output-on-failure
```

`zeroring_relacy_models_smoke` is optimized for quick local checks.
`zeroring_relacy_models_strict` runs higher iteration/depth bounds for deeper exploration.

If `ZERORING_RELACY_PATH` is not provided (or invalid), CMake will auto-fetch Relacy via `FetchContent`.
You can override the fetch source with `ZERORING_RELACY_GIT_REPOSITORY` and `ZERORING_RELACY_GIT_TAG`.

The Relacy harness source is `relacy/relacy_queue_models.cpp`.

On macOS arm64, CMake applies a compatibility patch to Relacy's `relacy/platform.hpp` by default (`ZERORING_RELACY_PATCH_MACOS_ARM64_UCONTEXT=ON`) so `zeroring_relacy_models` can run locally.

## Running Benchmarks

```bash
cmake -S . -B build -DZERORING_BUILD_BENCHMARKS=ON
cmake --build build -j4
./build/bench/zeroring_bench --messages=50000 --csv=bench/results.csv
```

Benchmark details and options are documented in `bench/README.md`.
Performance history and update policy are tracked in `bench/PERFORMANCE_LOG.md`.

## Migration Guide (v1.x to v2.x)

**⚠️ Breaking API Change**

In version 2.x, we introduced `Reservation` handles to significantly reduce hot-path write contention. **The `Commit()` method now requires a `Reservation` object instead of a raw pointer.**

### Transition Example

**Old (v1.x):**
```cpp
// ❌ Deprecated
uint8_t* ptr = producer.ReserveOrWait(2);
Message* msgs = reinterpret_cast<Message*>(ptr);
msgs[0] = Message{1, 1.0};
msgs[1] = Message{2, 2.0};
producer.Commit(ptr, 2); // Pass raw pointer
```

**New (v2.x):**
```cpp
// ✅ Modern
auto reservation = producer.ReserveOrWait(2);
reservation.data[0] = Message{1, 1.0};
reservation.data[1] = Message{2, 2.0};
producer.Commit(reservation, 2); // Pass the reservation object
```

### Common Migration Errors

1. **Ignoring the return type of `Reserve*()` methods:**
   Previously, reserve methods returned a raw user buffer pointer (`T*` or `uint8_t*`). They now return `Reservation<T>`.
2. **Checking for validity:**
   Instead of `if (!ptr)`, check the reservation handle: `if (!reservation)`. To access the payload, use `reservation.data`.
3. **Re-using a reservation after Commit:**
   A `Reservation` object is internally consumed and reset when passed to `Commit(reservation, size)`. Reusing it will fail or cause undesired behavior.

## License

This project is open-source and available under the terms of the LICENSE file.

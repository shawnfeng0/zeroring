# zeroring

`zeroring` is a high-performance, lock-free queue library written in C++17. It provides SPSC and MPMC queues for inter-thread communication.

## Features

- **Header-only**: Easy to integrate into any CMake project.
- **Lock-free**: High performance with minimal contention.
- **Multiple queue families**:
  - `zeroring::spsc::Mq<T>` for single-producer single-consumer workloads.
  - `zeroring::mpmc::Mq<T>` for multi-producer multi-consumer workloads.
  - Both queue families expose the same producer / consumer API: `Reserve*` (returns reservation handle), `Commit`, `Read*`, `Release`, `Flush`.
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

The same calling pattern works for `MPMC`; in user code you usually only need to change the queue type alias:

```cpp
using Queue = zeroring::spsc::Mq<Message>;
// using Queue = zeroring::mpmc::Mq<Message>;

using Producer = Queue::Producer;
using Consumer = Queue::Consumer;
```

## Building Tests

```bash
mkdir build && cd build
cmake -DZERORING_BUILD_TESTS=ON -DZERORING_BUILD_EXAMPLES=ON ..
cmake --build .

# Run tests
ctest --output-on-failure
```

## Running Benchmarks

```bash
cmake -S . -B build -DZERORING_BUILD_BENCHMARKS=ON
cmake --build build -j4
./build/bench/zeroring_bench --messages=50000 --csv=bench/results.csv
```

Benchmark details and options are documented in `bench/README.md`.

## License

This project is open-source and available under the terms of the LICENSE file.

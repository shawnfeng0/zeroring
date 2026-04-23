# zeroring

`zeroring` is a high-performance, lock-free queue library written in C++17. It provides SPSC, MPSC, and MPMC queues for inter-thread communication.

## Features

- **Header-only**: Easy to integrate into any CMake project.
- **Lock-free**: High performance with minimal contention.
- **Multiple queue families**:
  - `zeroring::spsc::Mq<T>` for single-producer single-consumer workloads.
  - `zeroring::mpsc::Mq` for multi-producer single-consumer workloads.
  - `zeroring::mpmc::Mq` for multi-producer multi-consumer workloads.
- **Modern C++**: Requires C++17 or higher.
- **CMake package export**: Supports installation and `find_package(zeroring)`.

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
        zeroring::spsc::Producer<Message> prod(mq);
        for (int i = 0; i < 100; ++i) {
            Message* msg = prod.ReserveOrWait(1);
            msg->id = i;
            msg->value = i * 3.14;
            prod.Commit(msg, 1);
        }
    });

    std::thread consumer([mq]() {
        zeroring::spsc::Consumer<Message> cons(mq);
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

## Building Tests

```bash
mkdir build && cd build
cmake -DZERORING_BUILD_TESTS=ON -DZERORING_BUILD_EXAMPLES=ON ..
cmake --build .

# Run tests
ctest --output-on-failure
```

## License

This project is open-source and available under the terms of the LICENSE file.

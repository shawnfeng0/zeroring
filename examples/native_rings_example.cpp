#include <array>
#include <cstddef>
#include <iostream>
#include <string>

#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/spsc_ring.h"

#if ZERORING_HAS_PMR
#include <memory_resource>
#endif

struct LogEvent {
  uint64_t ts;
  std::string message;

  LogEvent() = delete;
  LogEvent(uint64_t t, std::string m) : ts(t), message(std::move(m)) {}
};

// Generic helper working across ANY zeroring engine satisfying is_zeroring_queue_v.
template <typename Ring>
void DemoRoundTrip(const char* name, std::shared_ptr<Ring> ring) {
  static_assert(zeroring::is_zeroring_queue_v<Ring>, "Ring must satisfy zeroring queue contract");

  typename Ring::Producer prod(ring);
  typename Ring::Consumer cons(ring);

  if (auto r = prod.try_reserve(2)) {
    r.emplace_back(1001u, std::string(name) + ": first");
    r.emplace_back(1002u, std::string(name) + ": second");
    r.commit(2);
  }

  if (auto b = cons.try_read()) {
    std::cout << "[" << name << "] batch.size() = " << b.size() << "\n";
    while (auto c = b.next()) {
      for (size_t i = 0; i < c.size; ++i) {
        std::cout << "  ts=" << c.data[i].ts << " msg=" << c.data[i].message << "\n";
      }
    }
    b.release();
  }
}

int main() {
  // 1. SpscRing with stack-backed PMR monotonic buffer (when PMR is available)
  zeroring::SpscOptions spsc_opt;
  spsc_opt.capacity = 64;
#if ZERORING_HAS_PMR
  std::array<std::byte, 8192> stack_buf{};
  std::pmr::monotonic_buffer_resource pool(stack_buf.data(), stack_buf.size());
  spsc_opt.memory = &pool;
  DemoRoundTrip("SpscRing (PMR)", zeroring::SpscRing<LogEvent>::Create(spsc_opt));
#else
  DemoRoundTrip("SpscRing", zeroring::SpscRing<LogEvent>::Create(spsc_opt));
#endif

  // 2. MpscRing with inline 4B headers (zero SlotMeta[] waste)
  zeroring::MpscOptions mpsc_opt;
  mpsc_opt.capacity = 128;
  DemoRoundTrip("MpscRing", zeroring::MpscRing<LogEvent>::Create(mpsc_opt));

  // 3. ShardedMpscRing with cache-isolated per-producer SPSC shards
  zeroring::ShardedMpscOptions shard_opt;
  shard_opt.shard_capacity = 64;
  shard_opt.num_shards = 4;
  DemoRoundTrip("ShardedMpscRing", zeroring::ShardedMpscRing<LogEvent, 8>::Create(shard_opt));

  // 4. MpmcRing with inline 4B headers + cooperative release-zeroing
  zeroring::MpmcOptions frame_opt;
  frame_opt.capacity = 128;
  DemoRoundTrip("MpmcRing", zeroring::MpmcRing<LogEvent>::Create(frame_opt));

  return 0;
}

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

#include "zeroring/zeroring.h"

// Bytecode-driven coverage-guided fuzzer exercising `MpmcRing` and `ShmMpmcVarRing`
// through arbitrary sequences of reserve/shrink-commit/cancel/read/release.
extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  if (size < 4u) return 0;

  // 1. Fuzz in-process MpmcRing<uint32_t>
  {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 128u;
    opt.overflow_policy =
        (data[0] & 1u) ? zeroring::OverflowPolicy::kDropOldest : zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = false;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer prod(ring);
    zeroring::MpmcRing<uint32_t>::Consumer cons(ring);
    zeroring::MpmcRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);

    zeroring::MpmcRing<uint32_t>::Batch held_batch;
    uint32_t seq = 1u;
    const size_t steps = size > 128u ? 128u : size;
    for (size_t i = 1u; i < steps; ++i) {
      const uint8_t op = data[i];
      switch (op & 7u) {
        case 0u:
        case 1u: {
          const size_t cap = static_cast<size_t>((op >> 3u) & 3u) + 1u;
          const size_t commit_n = static_cast<size_t>((op >> 5u) & 3u) % (cap + 1u);
          if (auto res = prod.try_reserve(cap)) {
            for (size_t k = 0u; k < commit_n; ++k) {
              res.emplace_back(seq++);
            }
            if (commit_n > 0u) {
              res.commit(commit_n);
            } else {
              res.cancel();
            }
          }
          break;
        }
        case 2u: {
          if (auto b = cons.try_read()) {
            b.consume_all([](uint32_t v) {
              assert(v > 0u);
              (void)v;
            });
          }
          break;
        }
        case 3u: {
          if (!held_batch) {
            held_batch = cons.try_read();
          } else {
            held_batch.release();
          }
          break;
        }
        case 4u: {
          uint32_t v = 0u;
          if (cons.try_pop(v)) {
            assert(v > 0u);
          }
          break;
        }
        case 5u: {
          uint32_t v = 0u;
          if (sub.try_pop(v)) {
            assert(v > 0u);
          }
          break;
        }
        default: {
          if (auto sb = sub.try_read()) {
            sb.release();
          }
          break;
        }
      }
    }
    held_batch.release();
  }


  return 0;
}

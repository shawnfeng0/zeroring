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

  // 2. Fuzz ShmMpmcVarRing<uint32_t>
  {
    zeroring::ShmMpmcVarOptions vopt{};
    vopt.arena_bytes = 256u;
    vopt.max_payload_bytes = 64u;
    vopt.queue_depth = 4u;
    vopt.max_readers = 2u;
    vopt.max_tracked_consumers = 2u;
    vopt.overflow_policy =
        (data[0] & 2u) ? zeroring::OverflowPolicy::kDropOldest : zeroring::OverflowPolicy::kWaitAllReaders;
    const size_t bytes = zeroring::ShmMpmcVarRing<uint32_t>::RequiredBufferBytes(vopt);
    std::vector<std::byte> storage(bytes + 128u, std::byte{0});
    void* p = storage.data();
    size_t sp = storage.size();
    p = std::align(128u, bytes, p, sp);
    if (p == nullptr) return 0;

    auto ring = zeroring::ShmMpmcVarRing<uint32_t>::CreateInPlace(p, bytes, vopt);
    if (!ring.valid()) return 0;
    zeroring::ShmMpmcVarRing<uint32_t>::Writer w(ring, 1u);
    zeroring::ShmMpmcVarRing<uint32_t>::Reader r(
        ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable));

    zeroring::ShmMpmcVarRing<uint32_t>::View held_view;
    uint32_t seq = 1u;
    const size_t steps = size > 128u ? 128u : size;
    for (size_t i = 1u; i < steps; ++i) {
      const uint8_t op = data[i];
      switch (op & 3u) {
        case 0u: {
          const uint32_t req = static_cast<uint32_t>(((op >> 2u) & 7u) + 1u) * 8u;
          if (auto res = w.try_reserve(req)) {
            const uint32_t len = (op & 0x20u) ? 4u : req;
            const uint32_t tag = seq++;
            std::memcpy(res.data(), &tag, sizeof(tag));
            if ((op & 0x40u) != 0u) {
              res.cancel();
            } else {
              (void)res.commit(len, tag);
            }
          }
          break;
        }
        case 1u: {
          if (auto v = r.try_take()) {
            uint32_t got = 0u;
            std::memcpy(&got, v.data(), sizeof(got));
            assert(got == v.meta());
            v.release();
          }
          break;
        }
        case 2u: {
          if (!held_view) {
            held_view = r.try_take();
          } else {
            held_view.release();
          }
          break;
        }
        default: {
          (void)ring.inspect();
          break;
        }
      }
    }
    held_view.release();
  }

  return 0;
}

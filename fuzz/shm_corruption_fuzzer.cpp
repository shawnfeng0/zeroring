#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

#include "zeroring/shm_ring.h"

namespace {

struct AlignedFuzzBuf {
  std::vector<std::byte> storage;
  void* ptr{nullptr};
  size_t bytes{0u};

  explicit AlignedFuzzBuf(size_t n) : storage(n + 128u, std::byte{0}), bytes(n) {
    void* p = storage.data();
    size_t sp = storage.size();
    ptr = std::align(128u, n, p, sp);
  }
};

void ApplyMutations(std::byte* dst, size_t dst_len, const uint8_t* data, size_t size, bool seed_first) noexcept {
  if (!seed_first) {
    const size_t copy_n = std::min(dst_len, size);
    if (copy_n > 0u) std::memcpy(dst, data, copy_n);
    return;
  }
  // Interpret pairs (offset_hi, offset_lo, xor_val) to surgically mutate a valid SHM image.
  for (size_t i = 0u; i + 2u < size; i += 3u) {
    const size_t off = (static_cast<size_t>(data[i]) << 8u | static_cast<size_t>(data[i + 1u])) % dst_len;
    dst[off] ^= static_cast<std::byte>(data[i + 2u]);
  }
}

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  if (size < 2u) return 0;

  const uint8_t engine = data[0] % 6u;
  const bool seed_valid = ((data[0] >> 4u) & 1u) != 0u;
  const uint8_t* body = data + 1u;
  const size_t body_len = size - 1u;

  switch (engine) {
    case 0u: {
      const size_t bytes = zeroring::ShmSpscRing<uint32_t>::RequiredBufferBytes(8u);
      AlignedFuzzBuf buf(bytes);
      if (seed_valid) {
        auto r = zeroring::ShmSpscRing<uint32_t>::CreateInPlace(buf.ptr, buf.bytes, 8u);
        zeroring::ShmSpscRing<uint32_t>::Producer p(r);
        (void)p.try_push(1u);
      }
      ApplyMutations(static_cast<std::byte*>(buf.ptr), buf.bytes, body, body_len, seed_valid);
      auto ring = zeroring::ShmSpscRing<uint32_t>::AttachExisting(buf.ptr, buf.bytes);
      if (ring.valid()) {
        (void)ring.inspect();
        zeroring::ShmSpscRing<uint32_t>::Consumer c(ring);
        uint32_t out = 0u;
        (void)c.try_pop(out);
      }
      break;
    }
    case 1u: {
      const size_t bytes = zeroring::ShmPubSubRing<uint32_t>::RequiredBufferBytes(128u);
      AlignedFuzzBuf buf(bytes);
      if (seed_valid) {
        auto r = zeroring::ShmPubSubRing<uint32_t>::CreateInPlace(buf.ptr, buf.bytes, 128u);
        zeroring::ShmPubSubRing<uint32_t>::Publisher pub(r);
        (void)pub.publish(7u);
      }
      ApplyMutations(static_cast<std::byte*>(buf.ptr), buf.bytes, body, body_len, seed_valid);
      auto ring = zeroring::ShmPubSubRing<uint32_t>::AttachReadOnly(buf.ptr, buf.bytes);
      if (ring.valid()) {
        (void)ring.inspect();
        zeroring::ShmPubSubRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);
        uint32_t out[8]{};
        (void)sub.try_read(out, 8u);
      }
      break;
    }
    case 2u: {
      const size_t bytes = zeroring::ShmLatestSlot<uint32_t>::RequiredBufferBytes();
      AlignedFuzzBuf buf(bytes);
      if (seed_valid) {
        auto r = zeroring::ShmLatestSlot<uint32_t>::CreateInPlace(buf.ptr, buf.bytes);
        r.write(99u);
      }
      ApplyMutations(static_cast<std::byte*>(buf.ptr), buf.bytes, body, body_len, seed_valid);
      auto slot = zeroring::ShmLatestSlot<uint32_t>::AttachReadOnly(buf.ptr, buf.bytes);
      if (slot.valid()) {
        (void)slot.inspect();
        uint32_t out = 0u;
        (void)slot.try_read(out);
      }
      break;
    }
    case 3u: {
      zeroring::ShmFramePoolOptions opt{64u, 4u, 64u, 2u};
      const size_t bytes = zeroring::ShmFramePool<uint32_t>::RequiredBufferBytes(opt);
      AlignedFuzzBuf buf(bytes);
      if (seed_valid) {
        auto pool = zeroring::ShmFramePool<uint32_t>::CreateInPlace(buf.ptr, buf.bytes, opt);
        zeroring::ShmFramePool<uint32_t>::Writer w(pool, 1u);
        const uint32_t v = 11u;
        (void)w.try_publish(&v, sizeof(v), 11u);
      }
      ApplyMutations(static_cast<std::byte*>(buf.ptr), buf.bytes, body, body_len, seed_valid);
      auto pool = zeroring::ShmFramePool<uint32_t>::AttachExisting(buf.ptr, buf.bytes);
      if (pool.valid()) {
        (void)pool.inspect();
        zeroring::ShmFramePool<uint32_t>::Reader r(pool, zeroring::SubscribeStart::kOldestAvailable);
        if (auto view = r.try_take()) {
          view.release();
        }
        (void)pool.reclaim_owner(1u);
      }
      break;
    }
    case 4u: {
      zeroring::ShmMpmcSlotOptions opt{};
      opt.payload_size = 16u;
      opt.queue_depth = 4u;
      opt.max_tracked_consumers = 4u;
      const size_t bytes = zeroring::ShmMpmcSlotRing<uint32_t>::RequiredBufferBytes(opt);
      AlignedFuzzBuf buf(bytes);
      if (seed_valid) {
        auto r = zeroring::ShmMpmcSlotRing<uint32_t>::CreateInPlace(buf.ptr, buf.bytes, opt);
        zeroring::ShmMpmcSlotRing<uint32_t>::Writer w(r, 1u);
        const uint32_t p[4] = {1u, 2u, 3u, 4u};
        (void)w.try_publish(p, 1u);
      }
      ApplyMutations(static_cast<std::byte*>(buf.ptr), buf.bytes, body, body_len, seed_valid);
      auto ring = zeroring::ShmMpmcSlotRing<uint32_t>::AttachExisting(buf.ptr, buf.bytes);
      if (ring.valid()) {
        (void)ring.inspect();
        zeroring::ShmMpmcSlotRing<uint32_t>::Reader r(
            ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable));
        uint32_t out[4]{};
        (void)r.try_take(out);
        (void)ring.reclaim_owner(1u);
      }
      break;
    }
    default: {
      zeroring::ShmMpmcVarOptions opt{};
      opt.arena_bytes = 256u;
      opt.max_payload_bytes = 64u;
      opt.queue_depth = 4u;
      opt.max_readers = 2u;
      opt.max_tracked_consumers = 2u;
      const size_t bytes = zeroring::ShmMpmcVarRing<uint32_t>::RequiredBufferBytes(opt);
      AlignedFuzzBuf buf(bytes);
      if (seed_valid) {
        auto r = zeroring::ShmMpmcVarRing<uint32_t>::CreateInPlace(buf.ptr, buf.bytes, opt);
        zeroring::ShmMpmcVarRing<uint32_t>::Writer w(r, 1u);
        const uint32_t p = 55u;
        (void)w.try_publish(&p, sizeof(p), 55u);
      }
      ApplyMutations(static_cast<std::byte*>(buf.ptr), buf.bytes, body, body_len, seed_valid);
      auto ring = zeroring::ShmMpmcVarRing<uint32_t>::AttachExisting(buf.ptr, buf.bytes);
      if (ring.valid()) {
        (void)ring.inspect();
        zeroring::ShmMpmcVarRing<uint32_t>::Reader r(
            ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable));
        if (auto v = r.try_take()) {
          v.release();
        }
        (void)ring.reclaim_owner(1u);
      }
      break;
    }
  }
  return 0;
}

#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <vector>

#include "zeroring/shm_ring.h"

namespace {

struct AlignedShmBlock {
  std::vector<std::byte> storage;
  void* ptr{nullptr};
  size_t bytes{0u};

  explicit AlignedShmBlock(size_t n) : storage(n + 128u, std::byte{0}), bytes(n) {
    void* p = storage.data();
    size_t sp = storage.size();
    ptr = std::align(128u, n, p, sp);
  }
};

}  // namespace

// Demonstrates zero-lock read-only `inspect()` runtime diagnostics across all 6 SHM engines
// (suitable for `uorb top` / `iceoryx introspection`-style monitoring tools on live SHM regions).
int main() {
  // 1. ShmSpscRing
  {
    const size_t bytes = zeroring::ShmSpscRing<uint32_t>::RequiredBufferBytes(16u);
    AlignedShmBlock mem(bytes);
    auto ring = zeroring::ShmSpscRing<uint32_t>::CreateInPlace(mem.ptr, mem.bytes, 16u);
    if (!ring.valid()) return 1;
    zeroring::ShmSpscRing<uint32_t>::Producer prod(ring);
    if (!prod.try_push(10u) || !prod.try_push(20u) || !prod.try_push(30u)) return 1;

    const auto snap = ring.inspect();
    std::cout << "[ShmSpscRing] capacity=" << snap.capacity << " readable=" << snap.readable
              << " free=" << snap.free_approx << " closed=" << snap.closed << "\n";
  }

  // 2. ShmPubSubRing (AttachReadOnly probe)
  {
    const size_t bytes = zeroring::ShmPubSubRing<uint32_t>::RequiredBufferBytes(256u);
    AlignedShmBlock mem(bytes);
    auto rw = zeroring::ShmPubSubRing<uint32_t>::CreateInPlace(mem.ptr, mem.bytes, 256u);
    auto ro = zeroring::ShmPubSubRing<uint32_t>::AttachReadOnly(mem.ptr, mem.bytes);
    if (!rw.valid() || !ro.valid()) return 1;
    zeroring::ShmPubSubRing<uint32_t>::Publisher pub(rw);
    if (!pub.publish(101u) || !pub.publish(102u)) return 1;

    const auto snap = ro.inspect();
    std::cout << "[ShmPubSubRing] read_only=" << snap.read_only << " cap_bytes=" << snap.capacity_bytes
              << " claim_units=" << snap.claim_units << "\n";
  }

  // 3. ShmLatestSlot (AttachReadOnly probe)
  {
    const size_t bytes = zeroring::ShmLatestSlot<uint32_t>::RequiredBufferBytes();
    AlignedShmBlock mem(bytes);
    auto rw = zeroring::ShmLatestSlot<uint32_t>::CreateInPlace(mem.ptr, mem.bytes);
    auto ro = zeroring::ShmLatestSlot<uint32_t>::AttachReadOnly(mem.ptr, mem.bytes);
    if (!rw.valid() || !ro.valid()) return 1;
    rw.write(777u);

    const auto snap = ro.inspect();
    std::cout << "[ShmLatestSlot] read_only=" << snap.read_only << " has_value=" << snap.has_value
              << " published_seq=" << snap.published_seq << "\n";
  }

  // 4. ShmFramePool
  {
    zeroring::ShmFramePoolOptions opt{64u, 4u, 64u, 2u};
    const size_t bytes = zeroring::ShmFramePool<uint32_t>::RequiredBufferBytes(opt);
    AlignedShmBlock mem(bytes);
    auto pool = zeroring::ShmFramePool<uint32_t>::CreateInPlace(mem.ptr, mem.bytes, opt);
    if (!pool.valid()) return 1;
    zeroring::ShmFramePool<uint32_t>::Writer w(pool, 1u);
    zeroring::ShmFramePool<uint32_t>::Reader r(pool, zeroring::SubscribeStart::kOldestAvailable);
    const uint32_t frame = 42u;
    if (!w.try_publish(&frame, sizeof(frame), 1u)) return 1;
    auto pinned = r.try_take();
    auto inflight = w.try_reserve();

    const auto snap = pool.inspect();
    std::cout << "[ShmFramePool] published=" << snap.published_count << " pinned_slots=" << snap.pinned_slots
              << " writing_slots=" << snap.writing_slots << " writers=" << snap.active_writers
              << " readers=" << snap.active_readers << "\n";
    inflight.cancel();
    pinned.release();
  }

  // 5. ShmMpmcSlotRing
  {
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 16u;
    opt.queue_depth = 4u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    const size_t bytes = zeroring::ShmMpmcSlotRing<uint32_t>::RequiredBufferBytes(opt);
    AlignedShmBlock mem(bytes);
    auto ring = zeroring::ShmMpmcSlotRing<uint32_t>::CreateInPlace(mem.ptr, mem.bytes, opt);
    if (!ring.valid()) return 1;
    zeroring::ShmMpmcSlotRing<uint32_t>::Writer w(ring, 1u);
    zeroring::ShmMpmcSlotRing<uint32_t>::Reader r(
        ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                         zeroring::DeliveryMode::kStrict));
    const uint32_t payload[4] = {1u, 2u, 3u, 4u};
    if (!w.try_publish(payload, 1u)) return 1;

    const auto snap = ring.inspect();
    std::cout << "[ShmMpmcSlotRing] published=" << snap.published_count
              << " strict_groups=" << snap.strict_consumer_groups << " write_seq=" << snap.write_seq
              << " floor_seq=" << snap.floor_seq << "\n";
  }

  // 6. ShmMpmcVarRing
  {
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 256u;
    opt.max_payload_bytes = 64u;
    opt.queue_depth = 4u;
    const size_t bytes = zeroring::ShmMpmcVarRing<uint32_t>::RequiredBufferBytes(opt);
    AlignedShmBlock mem(bytes);
    auto ring = zeroring::ShmMpmcVarRing<uint32_t>::CreateInPlace(mem.ptr, mem.bytes, opt);
    if (!ring.valid()) return 1;
    zeroring::ShmMpmcVarRing<uint32_t>::Writer w(ring, 1u);
    zeroring::ShmMpmcVarRing<uint32_t>::Reader r(
        ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable));
    const uint32_t payload = 99u;
    if (!w.try_publish(&payload, sizeof(payload), 9u)) return 1;
    auto view = r.try_take();

    const auto snap = ring.inspect();
    std::cout << "[ShmMpmcVarRing] published=" << snap.published_count << " used_granules=" << snap.used_granules << "/"
              << snap.arena_granules << " pinned_slots=" << snap.pinned_slots << "\n";
    view.release();
  }

  return 0;
}

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#if defined(__unix__) || defined(__APPLE__)
#include <pthread.h>
#include <unistd.h>
#endif

#include "wrap_test_hook.h"
#include "zeroring/posix_shm.h"
#include "zeroring/shm_frame_pool.h"
#include "zeroring/shm_mpmc_slot_ring.h"
#include "zeroring/shm_mpmc_var_ring.h"
#include "zeroring/shm_ring.h"

namespace {

using namespace std::chrono_literals;
using zeroring::ConsumePolicy;
using zeroring::DeliveryMode;
using zeroring::OverflowPolicy;
using zeroring::RetentionPolicy;
using zeroring::ShmFramePool;
using zeroring::ShmFramePoolOptions;
using zeroring::ShmLatestSlot;
using zeroring::ShmMpmcReaderOptions;
using zeroring::ShmMpmcSlotOptions;
using zeroring::ShmMpmcSlotRing;
using zeroring::ShmMpmcVarOptions;
using zeroring::ShmMpmcVarRing;
using zeroring::ShmPubSubRing;
using zeroring::ShmSpscRing;
using zeroring::ShmTakeStatus;
using zeroring::SubscribeStart;
using zeroring::detail::ShmHeader;
using zeroring::detail::WrapTestHook;

struct AlignedShmBuffer {
  explicit AlignedShmBuffer(size_t bytes) : raw(bytes + 128u, std::byte{0}) {
    auto addr = reinterpret_cast<uintptr_t>(raw.data());
    auto aligned = (addr + 63u) & ~uintptr_t{63u};
    ptr = reinterpret_cast<void*>(aligned);
    size = bytes;
  }
  std::vector<std::byte> raw;
  void* ptr{nullptr};
  size_t size{0u};
};

// -----------------------------------------------------------------------------
// 1. Forged 64->32 Truncation OOB Rejection (CRITICAL-1)
// -----------------------------------------------------------------------------
TEST(ShmRegressionTest, ShmSpscAndPubSubForged64To32TruncationRejected) {
  // Craft a valid ShmSpscRing<uint32_t>, then forge `capacity = (1u << 30)`
  // so `capacity * sizeof(uint32_t) == 4 GiB` wraps to `0` in 32-bit arithmetic.
  const size_t real_bytes = ShmSpscRing<uint32_t>::RequiredBufferBytes(16u);
  ASSERT_GE(real_bytes, 192u);
  AlignedShmBuffer buf(real_bytes);
  auto ring = ShmSpscRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, 16u);
  ASSERT_TRUE(ring.valid());

  auto* hdr = reinterpret_cast<ShmHeader*>(buf.ptr);
  hdr->capacity = uint32_t{1u} << 30u;  // 1<<30 * 4 == 0x100000000 (wraps to 0 in uint32_t)
  hdr->total_bytes = static_cast<uint32_t>(real_bytes);
  hdr->checksum = hdr->expected_checksum();

  auto attached = ShmSpscRing<uint32_t>::AttachExisting(buf.ptr, buf.size);
  ASSERT_FALSE(attached.valid());

  // Same 64->32 overflow forgery check for ShmPubSubRing<uint32_t>.
  const size_t ps_bytes = ShmPubSubRing<uint32_t>::RequiredBufferBytes(1024u);
  AlignedShmBuffer ps_buf(ps_bytes);
  auto ps = ShmPubSubRing<uint32_t>::CreateInPlace(ps_buf.ptr, ps_buf.size, 1024u);
  ASSERT_TRUE(ps.valid());
  auto* ps_hdr = reinterpret_cast<ShmHeader*>(ps_buf.ptr);
  ps_hdr->capacity = uint32_t{1u} << 31u;  // huge capacity with tiny total_bytes
  ps_hdr->total_bytes = static_cast<uint32_t>(ps_bytes);
  ps_hdr->checksum = ps_hdr->expected_checksum();

  auto ps_attached = ShmPubSubRing<uint32_t>::AttachExisting(ps_buf.ptr, ps_buf.size);
  ASSERT_FALSE(ps_attached.valid());
}

// -----------------------------------------------------------------------------
// 2. ShmSpscRing commit(0), cancel(), byte/pod helpers, active-lease wait guard, close()
// -----------------------------------------------------------------------------
TEST(ShmRegressionTest, ShmSpscRingCommitZeroCancelPodHelpersAndActiveLeaseGuards) {
  const size_t bytes = ShmSpscRing<std::byte>::RequiredBufferBytes(256u);
  AlignedShmBuffer buf(bytes);
  auto ring = ShmSpscRing<std::byte>::CreateInPlace(buf.ptr, buf.size, 256u);
  ASSERT_TRUE(ring.valid());

  ShmSpscRing<std::byte>::Producer prod(ring);
  ShmSpscRing<std::byte>::Consumer cons(ring);
  ASSERT_TRUE(prod.valid());
  ASSERT_TRUE(cons.valid());

  // commit(0) and cancel() must leave ring empty and release active lease.
  {
    auto res = prod.try_reserve(64u);
    ASSERT_TRUE(static_cast<bool>(res));
    // While reserve_active_ is true, wait_for_space must return false immediately (no livelock).
    ASSERT_FALSE(prod.wait_for_space(1u, [](std::atomic<uint32_t>*, uint32_t) noexcept { return true; }));
    ASSERT_TRUE(res.commit(0u));
    ASSERT_FALSE(static_cast<bool>(res));
  }
  ASSERT_TRUE(ring.empty());

  {
    auto res = prod.try_reserve(32u);
    ASSERT_TRUE(static_cast<bool>(res));
    res.cancel();
    ASSERT_FALSE(static_cast<bool>(res));
  }
  ASSERT_TRUE(ring.empty());

  // try_write_bytes & try_write_pod
  struct PodSample {
    uint32_t a;
    uint32_t b;
  };
  const PodSample sent{0xCAFEBABEu, 0x12345678u};
  ASSERT_TRUE(prod.try_write_pod(sent));
  const uint8_t raw_bytes[4] = {1u, 2u, 3u, 4u};
  ASSERT_TRUE(prod.try_write_bytes(raw_bytes, sizeof(raw_bytes)));

  {
    auto view = cons.try_read();
    ASSERT_TRUE(static_cast<bool>(view));
    // While read_active_ is true, wait_for_data must return false immediately.
    ASSERT_FALSE(cons.wait_for_data([](std::atomic<uint32_t>*, uint32_t) noexcept { return true; }));
    auto ch = view.next();
    ASSERT_GE(ch.size, sizeof(PodSample) + sizeof(raw_bytes));
    PodSample got{};
    std::memcpy(&got, ch.data, sizeof(PodSample));
    ASSERT_EQ(got.a, sent.a);
    ASSERT_EQ(got.b, sent.b);
    ASSERT_EQ(std::memcmp(ch.data + sizeof(PodSample), raw_bytes, sizeof(raw_bytes)), 0);
    view.release();
  }
  ASSERT_TRUE(ring.empty());

#if defined(__linux__)
  // close() must wake consumer blocked in ShmPopBlocking via release-ordered bell increment.
  const size_t u32_bytes = ShmSpscRing<uint32_t>::RequiredBufferBytes(16u);
  AlignedShmBuffer u32_buf(u32_bytes);
  auto u32_ring = ShmSpscRing<uint32_t>::CreateInPlace(u32_buf.ptr, u32_buf.size, 16u);
  ASSERT_TRUE(u32_ring.valid());
  ShmSpscRing<uint32_t>::Consumer u32_cons(u32_ring);

  std::atomic<bool> started{false};
  std::atomic<bool> exited{false};
  std::thread t([&]() {
    started.store(true, std::memory_order_release);
    uint32_t v = 0u;
    const bool ok = zeroring::ShmPopBlocking(u32_cons, v);
    ASSERT_FALSE(ok);
    exited.store(true, std::memory_order_release);
  });
  while (!started.load(std::memory_order_acquire)) std::this_thread::yield();
  std::this_thread::sleep_for(10ms);
  u32_ring.close();
  zeroring::ShmFutexWake(u32_ring.cons_wake_bell());
  t.join();
  ASSERT_TRUE(exited.load(std::memory_order_acquire));
#endif
}

// -----------------------------------------------------------------------------
// 3. ShmPubSubRing Huge Wrapped Frame Zero False dropped_bytes & Moved-Ring Safety
// -----------------------------------------------------------------------------
TEST(ShmRegressionTest, ShmPubSubRingHugeWrapZeroFalseDroppedBytesAndMovedRingSafe) {
  const size_t cap = 512u;
  const size_t bytes = ShmPubSubRing<uint8_t>::RequiredBufferBytes(cap);
  AlignedShmBuffer buf(bytes);
  auto ring = ShmPubSubRing<uint8_t>::CreateInPlace(buf.ptr, buf.size, cap);
  ASSERT_TRUE(ring.valid());

  ShmPubSubRing<uint8_t>::Publisher pub(ring);
  ShmPubSubRing<uint8_t>::Subscriber sub(ring, SubscribeStart::kOldestAvailable);
  ASSERT_TRUE(pub.valid());
  ASSERT_TRUE(sub.valid());

  // First publish a medium frame (~200B) so cursor sits past midpoint, then consume it.
  std::vector<uint8_t> first(200u, 0x11u);
  ASSERT_TRUE(pub.try_write_bytes(first.data(), first.size()));
  std::vector<uint8_t> out(512u, 0u);
  auto r1 = sub.try_read(out.data(), out.size());
  ASSERT_TRUE(r1);
  ASSERT_EQ(r1.count, first.size());
  ASSERT_EQ(r1.dropped_bytes, 0u);

  // Now publish a huge frame (> cap / 2 = 256B -> 320B) that MUST emit a SKIP to wrap to 0.
  // Reader has NOT been lapped; dropped_bytes MUST be 0!
  std::vector<uint8_t> huge(320u, 0xA5u);
  ASSERT_TRUE(pub.try_write_bytes(huge.data(), huge.size()));
  ASSERT_TRUE(sub.has_data());
  auto r2 = sub.try_read(out.data(), out.size());
  ASSERT_TRUE(r2);
  ASSERT_EQ(r2.count, huge.size());
  ASSERT_EQ(r2.dropped_bytes, 0u);
  ASSERT_EQ(out[0], 0xA5u);
  ASSERT_EQ(out[319], 0xA5u);
  ASSERT_FALSE(sub.has_data());

  // Moved-from ShmPubSubRing must safely reject bell queries & new endpoints.
  auto moved = std::move(ring);
  ASSERT_TRUE(moved.valid());
  ASSERT_FALSE(ring.valid());
  ASSERT_EQ(ring.wake_bell(), nullptr);
  ShmPubSubRing<uint8_t>::Publisher bad_pub(ring);
  ShmPubSubRing<uint8_t>::Subscriber bad_sub(ring);
  ASSERT_FALSE(bad_pub.valid());
  ASSERT_FALSE(bad_sub.valid());
}

// -----------------------------------------------------------------------------
// 4. ShmLatestSlot Odd-Parity Recovery (HIGH-1), Seq Wrap, Close, ReadOnly, NonDefaultT
// -----------------------------------------------------------------------------
struct NonDefaultPod {
  uint32_t id;
  uint64_t ts;
  NonDefaultPod() = delete;
  constexpr NonDefaultPod(uint32_t i, uint64_t t) noexcept : id(i), ts(t) {}
};
static_assert(std::is_trivially_copyable_v<NonDefaultPod>);

TEST(ShmRegressionTest, ShmLatestSlotOddParityRecoverySeqWrapCloseReadOnlyAndNonDefaultT) {
  const size_t bytes = ShmLatestSlot<uint64_t>::RequiredBufferBytes();
  AlignedShmBuffer buf(bytes);
  auto slot = ShmLatestSlot<uint64_t>::CreateInPlace(buf.ptr, buf.size);
  ASSERT_TRUE(slot.valid());

  // HIGH-1: Simulate a writer SIGKILLed mid-write leaving seq odd (5).
  WrapTestHook::seed_shm_latest(slot, 5u);
  ASSERT_FALSE(slot.has_value());

  // Restarted writer attaches and writes: MUST repair odd parity to even and make sample readable.
  auto restarted = ShmLatestSlot<uint64_t>::AttachExisting(buf.ptr, buf.size);
  ASSERT_TRUE(restarted.valid());
  restarted.write(0xDEADBEEFULL);
  ASSERT_TRUE(slot.has_value());
  uint64_t out = 0u;
  uint32_t seq = 0u;
  ASSERT_TRUE(slot.try_read(out, &seq));
  ASSERT_EQ(out, 0xDEADBEEFULL);
  ASSERT_NE(seq, 0u);

  // Verify seq wraparound: raw seq 0xFFFFFFFEu -> odd 0xFFFFFFFFu -> even wrapped to 2u -> published_seq == 1u!
  WrapTestHook::seed_shm_latest(slot, 0xFFFFFFFEu);
  slot.write(777ULL);
  uint32_t wrapped_seq = 0u;
  ASSERT_TRUE(slot.try_read(out, &wrapped_seq));
  ASSERT_EQ(out, 777ULL);
  ASSERT_EQ(wrapped_seq, 1u);

  // AttachReadOnly + wait_for_update + close() unblocking.
  auto ro = ShmLatestSlot<uint64_t>::AttachReadOnly(buf.ptr, buf.size);
  ASSERT_TRUE(ro.valid());
  ASSERT_TRUE(ro.is_read_only());
  ro.write(999ULL);  // Read-only write is a no-op!
  uint64_t ro_out = 0u;
  uint32_t ro_seq = 0u;
  ASSERT_TRUE(ro.try_read(ro_out, &ro_seq));
  ASSERT_EQ(ro_out, 777ULL);
  ASSERT_EQ(ro_seq, 1u);

#if defined(__linux__)
  std::atomic<bool> waiter_started{false};
  std::atomic<bool> waiter_ret{true};
  std::thread wt([&]() {
    waiter_started.store(true, std::memory_order_release);
    const bool updated = ro.wait_for_update(ro_seq, zeroring::MakeShmFutexWaiterForever());
    waiter_ret.store(updated, std::memory_order_release);
  });
  while (!waiter_started.load(std::memory_order_acquire)) std::this_thread::yield();
  std::this_thread::sleep_for(10ms);
  slot.close(zeroring::MakeShmFutexDoorbell(slot.wake_bell()));
  ASSERT_TRUE(slot.is_closed());
  ASSERT_TRUE(ro.is_closed());
  wt.join();
  ASSERT_FALSE(waiter_ret.load(std::memory_order_acquire));
#endif

  // Non-default-constructible trivially-copyable T compiles and round-trips cleanly.
  const size_t nd_bytes = ShmLatestSlot<NonDefaultPod>::RequiredBufferBytes();
  AlignedShmBuffer nd_buf(nd_bytes);
  auto nd_slot = ShmLatestSlot<NonDefaultPod>::CreateInPlace(nd_buf.ptr, nd_buf.size);
  ASSERT_TRUE(nd_slot.valid());
  nd_slot.write(NonDefaultPod{42u, 99999ULL});
  NonDefaultPod nd_out{0u, 0ULL};
  ASSERT_TRUE(nd_slot.try_read(nd_out));
  ASSERT_EQ(nd_out.id, 42u);
  ASSERT_EQ(nd_out.ts, 99999ULL);
}

// -----------------------------------------------------------------------------
// 5. ShmFramePool CRITICAL-2 Zero Spurious Drop, kOldestAvailable After Wrap,
//    slot_count == 2 Pigeonhole, commit_full(), Cross-Thread View Release
// -----------------------------------------------------------------------------
TEST(ShmRegressionTest, ShmFramePoolZeroSpuriousDropWrapOldestPigeonholeCommitFullAndCrossThread) {
  ShmFramePoolOptions opt{};
  opt.slot_count = 8u;
  opt.frame_bytes = 64u;
  opt.max_readers = 8u;

  const size_t bytes = ShmFramePool<uint32_t>::RequiredBufferBytes(opt);
  AlignedShmBuffer buf(bytes);
  auto pool = ShmFramePool<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt);
  ASSERT_TRUE(pool.valid());

  // CRITICAL-2: Uncontended 1W-1R concurrent stress MUST observe dropped_frames() == 0!
  ShmFramePool<uint32_t>::Writer writer(pool);
  ShmFramePool<uint32_t>::Reader reader(pool, SubscribeStart::kOldestAvailable);
  ASSERT_TRUE(writer.valid());
  ASSERT_TRUE(reader.valid());

  constexpr uint32_t kStressFrames = 4000u;
  std::atomic<uint32_t> consumed{0u};
  std::thread prod_t([&]() {
    for (uint32_t i = 0u; i < kStressFrames; ++i) {
      while (i - consumed.load(std::memory_order_acquire) >= 4u) {
        std::this_thread::yield();
      }
      auto res = writer.try_reserve();
      ASSERT_TRUE(res.valid());
      std::memcpy(res.data(), &i, sizeof(i));
      ASSERT_TRUE(res.commit(sizeof(i), i));
    }
  });

  uint32_t expected = 0u;
  while (expected < kStressFrames) {
    if (auto view = reader.try_take()) {
      ASSERT_EQ(view.size(), sizeof(uint32_t));
      uint32_t payload = 0u;
      std::memcpy(&payload, view.data(), sizeof(payload));
      ASSERT_EQ(payload, expected);
      ASSERT_EQ(view.meta(), expected);
      view.release();
      ++expected;
      consumed.store(expected, std::memory_order_release);
    } else {
      std::this_thread::yield();
    }
  }
  prod_t.join();
  ASSERT_EQ(reader.dropped_frames(), 0u);

  // kOldestAvailable after wrap (4000 >> slot_count 8) MUST find oldest live slot with 0 drops.
  ShmFramePool<uint32_t>::Reader late_oldest(pool, SubscribeStart::kOldestAvailable);
  ASSERT_TRUE(late_oldest.valid());
  auto v_old = late_oldest.try_take();
  ASSERT_TRUE(v_old.valid());
  ASSERT_EQ(late_oldest.dropped_frames(), 0u);
  ASSERT_GE(v_old.meta(), kStressFrames - opt.slot_count);
  v_old.release();

  // Cross-thread View::release() while Reader::close() runs.
  auto v_xthread = late_oldest.try_take();
  ASSERT_TRUE(v_xthread.valid());
  std::thread releaser([v = std::move(v_xthread)]() mutable {
    std::this_thread::sleep_for(5ms);
    v.release();
  });
  late_oldest.close();
  ASSERT_FALSE(late_oldest.valid());
  releaser.join();

  // slot_count == 2 pigeonhole exhaustion + commit_full().
  ShmFramePoolOptions min_opt{};
  min_opt.slot_count = 2u;
  min_opt.frame_bytes = 32u;
  min_opt.max_readers = 4u;
  AlignedShmBuffer min_buf(ShmFramePool<uint32_t>::RequiredBufferBytes(min_opt));
  auto min_pool = ShmFramePool<uint32_t>::CreateInPlace(min_buf.ptr, min_buf.size, min_opt);
  ASSERT_TRUE(min_pool.valid());
  ShmFramePool<uint32_t>::Writer mw(min_pool);
  ShmFramePool<uint32_t>::Reader mr(min_pool, SubscribeStart::kOldestAvailable);

  {
    auto r = mw.try_reserve();
    ASSERT_TRUE(r.valid());
    std::memset(r.data(), 0x5Au, r.capacity());
    ASSERT_TRUE(r.commit_full(10u));
  }
  auto pinned_v = mr.try_take();
  ASSERT_TRUE(pinned_v.valid());
  ASSERT_EQ(pinned_v.size(), 32u);
  ASSERT_EQ(pinned_v.meta(), 10u);

  // Publish 2nd frame into the other slot and pin it too; now ALL 2 slots are pinned by readers!
  {
    auto r = mw.try_reserve();
    ASSERT_TRUE(r.valid());
    ASSERT_TRUE(r.commit_full(11u));
  }
  auto pinned_v2 = mr.try_take();
  ASSERT_TRUE(pinned_v2.valid());
  ASSERT_EQ(pinned_v2.meta(), 11u);
  // Both slots are actively pinned -> try_reserve MUST fail cleanly.
  {
    auto r = mw.try_reserve();
    ASSERT_FALSE(r.valid());
  }
  // Release one pinned view -> slot becomes free immediately.
  pinned_v.release();
  {
    auto r = mw.try_reserve();
    ASSERT_TRUE(r.valid());
    ASSERT_TRUE(r.commit_full(12u));
  }
  pinned_v2.release();
}

// -----------------------------------------------------------------------------
// 6. Multi-Member Competing Group Crash + Inflight Recovery (CRITICAL-3a & CRITICAL-3b)
// -----------------------------------------------------------------------------
template <typename RingT, typename PublishFn, typename TakeFn>
void RunCompetingGroupCrashAndInflightMatrix(RingT& ring, PublishFn&& pub_one, TakeFn&& take_one) {
  constexpr uint32_t kGroup = 77u;
  typename RingT::Reader r1(ring, ShmMpmcReaderOptions::Group(kGroup, SubscribeStart::kOldestAvailable,
                                                              DeliveryMode::kStrict, ConsumePolicy::kSequential,
                                                              /*owner_id=*/1001u));
  typename RingT::Reader r2(ring, ShmMpmcReaderOptions::Group(kGroup, SubscribeStart::kOldestAvailable,
                                                              DeliveryMode::kStrict, ConsumePolicy::kSequential,
                                                              /*owner_id=*/1002u));
  typename RingT::Reader r3(ring, ShmMpmcReaderOptions::Group(kGroup, SubscribeStart::kOldestAvailable,
                                                              DeliveryMode::kStrict, ConsumePolicy::kSequential,
                                                              /*owner_id=*/1003u));
  ASSERT_TRUE(r1.valid());
  ASSERT_TRUE(r2.valid());
  ASSERT_TRUE(r3.valid());

  // Fill 4 items.
  for (uint32_t i = 0u; i < 4u; ++i) {
    ASSERT_TRUE(pub_one(i + 100u));
  }

  // r1 reads 1 item normally.
  uint32_t got = 0u;
  ASSERT_TRUE(take_one(r1, got));
  ASSERT_EQ(got, 100u);

  // Case A: Non-primary member 1002 dies mid-ShmConsumerInflightGuard!
  ASSERT_TRUE(WrapTestHook::inject_shm_group_inflight_leak(ring, kGroup, /*delta_inflight=*/1u, /*lag_safe_by=*/1u));

  const uint32_t rec_a = ring.reclaim_stale_owners([](uint32_t oid) noexcept { return oid == 1002u; });
  ASSERT_GE(rec_a, 1u);

  uint32_t members = 0u, inflight = 0u, claim = 0u, safe = 0u;
  ASSERT_TRUE(WrapTestHook::read_shm_group_state(ring, kGroup, members, inflight, claim, safe));
  ASSERT_EQ(members, 2u);   // r1 and r3 remain!
  ASSERT_EQ(inflight, 0u);  // Leaked inflight recovered!
  ASSERT_EQ(safe, claim);   // safe_seq caught up to claim_seq!

  // Live member r3 takes item 101; inflight MUST stay 0 (no underflow!).
  ASSERT_TRUE(take_one(r3, got));
  ASSERT_EQ(got, 101u);
  ASSERT_TRUE(WrapTestHook::read_shm_group_state(ring, kGroup, members, inflight, claim, safe));
  ASSERT_EQ(inflight, 0u);
  ASSERT_EQ(safe, claim);

  // Case B: Primary owner 1001 dies! Group MUST survive with member 1003 promoted.
  const uint32_t rec_b = ring.reclaim_stale_owners([](uint32_t oid) noexcept { return oid == 1001u; });
  ASSERT_GE(rec_b, 1u);
  ASSERT_TRUE(WrapTestHook::read_shm_group_state(ring, kGroup, members, inflight, claim, safe));
  ASSERT_EQ(members, 1u);

  // Surviving member r3 reads remaining items 102 and 103.
  ASSERT_TRUE(take_one(r3, got));
  ASSERT_EQ(got, 102u);
  ASSERT_TRUE(take_one(r3, got));
  ASSERT_EQ(got, 103u);

  // Case C: Last member 1003 dies! Group MUST become free.
  const uint32_t rec_c = ring.reclaim_stale_owners([](uint32_t oid) noexcept { return oid == 1003u; });
  ASSERT_GE(rec_c, 1u);
  ASSERT_FALSE(WrapTestHook::read_shm_group_state(ring, kGroup, members, inflight, claim, safe));
}

TEST(ShmRegressionTest, ShmMpmcSlotAndVarMultiMemberCompetingGroupCrashAndInflightRecovery) {
  // 1) ShmMpmcSlotRing
  {
    ShmMpmcSlotOptions opt{};
    opt.queue_depth = 8u;
    opt.payload_size = 16u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    AlignedShmBuffer buf(ShmMpmcSlotRing<uint32_t>::RequiredBufferBytes(opt));
    auto ring = ShmMpmcSlotRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt);
    ASSERT_TRUE(ring.valid());
    ShmMpmcSlotRing<uint32_t>::Writer writer(ring);
    ASSERT_TRUE(writer.valid());

    RunCompetingGroupCrashAndInflightMatrix(
        ring,
        [&](uint32_t v) {
          uint32_t tmp[4] = {v, 0u, 0u, 0u};
          return writer.try_publish(tmp, v);
        },
        [&](auto& rdr, uint32_t& out_v) {
          uint32_t tmp[4] = {};
          if (!rdr.try_take(tmp)) return false;
          out_v = tmp[0];
          return true;
        });
  }

  // 2) ShmMpmcVarRing
  {
    ShmMpmcVarOptions opt{};
    opt.arena_bytes = 4096u;
    opt.queue_depth = 16u;
    opt.max_payload_bytes = 256u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    AlignedShmBuffer buf(ShmMpmcVarRing<uint32_t>::RequiredBufferBytes(opt));
    auto ring = ShmMpmcVarRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt);
    ASSERT_TRUE(ring.valid());
    ShmMpmcVarRing<uint32_t>::Writer writer(ring);
    ASSERT_TRUE(writer.valid());

    RunCompetingGroupCrashAndInflightMatrix(
        ring, [&](uint32_t v) { return writer.try_publish(&v, sizeof(v), v); },
        [&](auto& rdr, uint32_t& out_v) {
          auto view = rdr.try_take();
          if (!view.valid()) return false;
          std::memcpy(&out_v, view.data(), sizeof(out_v));
          view.release();
          return true;
        });
  }
}

// -----------------------------------------------------------------------------
// 7. All *_with_reclaim APIs + Stuck kShmSlotWriting Guard (No Orphan Seq Holes)
// -----------------------------------------------------------------------------
TEST(ShmRegressionTest, ShmMpmcSlotAndVarWithReclaimApisAndWritingSlotGuard) {
  constexpr uint32_t kDeadOwner = 0xDEAD0001u;
  auto is_dead = [](uint32_t oid) noexcept { return oid == kDeadOwner; };

  // ShmMpmcSlotRing
  {
    ShmMpmcSlotOptions opt{};
    opt.queue_depth = 4u;
    opt.payload_size = 16u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    AlignedShmBuffer buf(ShmMpmcSlotRing<uint32_t>::RequiredBufferBytes(opt));
    auto ring = ShmMpmcSlotRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt);
    ASSERT_TRUE(ring.valid());

    // Poison table_lock with dead 32-bit owner_id (high bit set: 0xDEAD0001u!) -> bind_with_reclaim MUST recover.
    WrapTestHook::poison_shm_mpmc_slot_table_lock(ring, kDeadOwner);
    ShmMpmcSlotRing<uint32_t>::Reader rdr;
    ASSERT_TRUE(rdr.bind_with_reclaim(
        ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kOldestAvailable, DeliveryMode::kStrict), is_dead));
    ASSERT_TRUE(rdr.valid());

    ShmMpmcSlotRing<uint32_t>::Writer w(ring);
    uint32_t payload[4] = {11u, 0u, 0u, 0u};
    ASSERT_TRUE(w.try_publish_with_reclaim(payload, is_dead, 11u));
    {
      auto res = w.try_reserve_with_reclaim(is_dead);
      ASSERT_TRUE(res.valid());
      uint32_t p2[4] = {22u, 0u, 0u, 0u};
      std::memcpy(res.data(), p2, sizeof(p2));
      ASSERT_TRUE(res.commit(22u));
    }

    // Poison next slot (seq 2) as stuck kShmSlotWriting: has_space() MUST return false (prevents orphan hole).
    WrapTestHook::poison_shm_mpmc_slot_writing(ring, 2u);
    ASSERT_FALSE(w.has_space());
    uint32_t p3[4] = {33u, 0u, 0u, 0u};
    ASSERT_FALSE(w.try_publish(p3, 33u));

    uint32_t out[4] = {};
    ShmMpmcSlotRing<uint32_t>::SampleInfo info{};
    ShmTakeStatus st = ShmTakeStatus::kEmpty;
    ASSERT_TRUE(rdr.try_take_with_reclaim(out, is_dead, &info, &st));
    ASSERT_EQ(st, ShmTakeStatus::kOk);
    ASSERT_EQ(out[0], 11u);
    ASSERT_TRUE(rdr.try_take_with_reclaim(out, is_dead, &info, &st));
    ASSERT_EQ(out[0], 22u);
  }

  // ShmMpmcVarRing
  {
    ShmMpmcVarOptions opt{};
    opt.arena_bytes = 2048u;
    opt.queue_depth = 8u;
    opt.max_payload_bytes = 128u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    AlignedShmBuffer buf(ShmMpmcVarRing<uint32_t>::RequiredBufferBytes(opt));
    auto ring = ShmMpmcVarRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt);
    ASSERT_TRUE(ring.valid());

    // Poison table_lock with dead 32-bit owner_id (high bit set).
    WrapTestHook::poison_shm_mpmc_var_table_lock(ring, kDeadOwner);
    ShmMpmcVarRing<uint32_t>::Reader rdr;
    ASSERT_TRUE(rdr.bind_with_reclaim(
        ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kOldestAvailable, DeliveryMode::kStrict), is_dead));
    ASSERT_TRUE(rdr.valid());

    ShmMpmcVarRing<uint32_t>::Writer w(ring);
    const uint32_t v1 = 55u;
    ASSERT_TRUE(w.try_publish_with_reclaim(&v1, sizeof(v1), is_dead, 55u));
    {
      auto res = w.try_reserve_with_reclaim(sizeof(uint32_t), is_dead);
      ASSERT_TRUE(res.valid());
      const uint32_t v2 = 66u;
      std::memcpy(res.data(), &v2, sizeof(v2));
      ASSERT_TRUE(res.commit(sizeof(v2), 66u));
    }

    ShmTakeStatus st = ShmTakeStatus::kEmpty;
    auto view1 = rdr.try_take_with_reclaim(is_dead, &st);
    ASSERT_TRUE(view1.valid());
    ASSERT_EQ(st, ShmTakeStatus::kOk);
    ASSERT_EQ(view1.meta(), 55u);
    view1.release();

    auto view2 = rdr.try_take_with_reclaim(is_dead, &st);
    ASSERT_TRUE(view2.valid());
    ASSERT_EQ(view2.meta(), 66u);
    view2.release();
  }
}

// -----------------------------------------------------------------------------
// 8. HIGH-3 Late kTail Wakeup, cancel() Space Wakeup, HIGH-2 VarRing kDropOldest has_space()
// -----------------------------------------------------------------------------
#if defined(__linux__)
TEST(ShmRegressionTest, ShmMpmcLateTailWakeupCancelWakeupAndVarDropOldestNoLivelock) {
  // (A) ShmMpmcSlotRing: Full ring (drop_when_no_readers=false) + blocked writer + late kTail strict reader (HIGH-3).
  {
    ShmMpmcSlotOptions opt{};
    opt.queue_depth = 4u;
    opt.payload_size = 8u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    opt.drop_when_no_readers = false;
    AlignedShmBuffer buf(ShmMpmcSlotRing<uint32_t>::RequiredBufferBytes(opt));
    auto ring = ShmMpmcSlotRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt);
    ASSERT_TRUE(ring.valid());

    ShmMpmcSlotRing<uint32_t>::Writer w(ring, 0u, zeroring::MakeShmFutexDoorbell(ring.wake_bell()));
    uint64_t val = 1u;
    for (uint32_t i = 0u; i < 4u; ++i) {
      ASSERT_TRUE(w.try_publish(&val, i));
      ++val;
    }
    ASSERT_FALSE(w.has_space());

    std::atomic<bool> writer_done{false};
    std::thread wt([&]() {
      uint64_t v5 = 5u;
      const bool ok = zeroring::ShmPublishFor(w, &v5, 1000ms, 5u);
      ASSERT_TRUE(ok);
      writer_done.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(15ms);
    ASSERT_FALSE(writer_done.load(std::memory_order_acquire));

    // Late kTail strict reader attaches with space_doorbell -> MUST advance floor_seq & wake blocked writer!
    ShmMpmcSlotRing<uint32_t>::Reader late_tail(
        ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kTail, DeliveryMode::kStrict, ConsumePolicy::kSequential,
                                               0u, zeroring::MakeShmFutexDoorbell(ring.space_bell())));
    ASSERT_TRUE(late_tail.valid());
    wt.join();
    ASSERT_TRUE(writer_done.load(std::memory_order_acquire));

    // Reservation::cancel() + reader draining discarded slot wakes blocked writer via space_bell.
    uint64_t dummy = 0u;
    while (late_tail.try_take(&dummy)) {
    }
    for (uint32_t i = 0u; i < 3u; ++i) ASSERT_TRUE(w.try_publish(&val, i));
    auto held_res = w.try_reserve();
    ASSERT_TRUE(held_res.valid());
    ShmMpmcSlotRing<uint32_t>::Writer w2(ring);
    ASSERT_FALSE(w2.has_space());

    std::atomic<bool> w2_done{false};
    std::thread wt2([&]() {
      auto r = zeroring::ShmReserveFor(w2, 1000ms);
      ASSERT_TRUE(r.valid());
      r.cancel();
      w2_done.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(15ms);
    ASSERT_FALSE(w2_done.load(std::memory_order_acquire));
    held_res.cancel();
    while (late_tail.try_take(&dummy)) {
    }
    wt2.join();
    ASSERT_TRUE(w2_done.load(std::memory_order_acquire));
  }

  // (B) ShmMpmcVarRing: HIGH-3 late kTail wakeup.
  {
    ShmMpmcVarOptions opt{};
    opt.arena_bytes = 512u;
    opt.queue_depth = 4u;
    opt.max_payload_bytes = 128u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    opt.drop_when_no_readers = false;
    AlignedShmBuffer buf(ShmMpmcVarRing<uint32_t>::RequiredBufferBytes(opt));
    auto ring = ShmMpmcVarRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt);
    ASSERT_TRUE(ring.valid());

    ShmMpmcVarRing<uint32_t>::Writer w(ring, 0u, zeroring::MakeShmFutexDoorbell(ring.wake_bell()));
    std::vector<uint8_t> chunk(100u, 0x33u);
    for (uint32_t i = 0u; i < 4u; ++i) {
      ASSERT_TRUE(w.try_publish(chunk.data(), static_cast<uint32_t>(chunk.size()), i));
    }
    ASSERT_FALSE(w.has_space(100u));

    std::atomic<bool> writer_done{false};
    std::thread wt([&]() {
      const bool ok = zeroring::ShmPublishFor(w, chunk.data(), chunk.size(), 1000ms, 99u);
      ASSERT_TRUE(ok);
      writer_done.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(15ms);
    ASSERT_FALSE(writer_done.load(std::memory_order_acquire));

    ShmMpmcVarRing<uint32_t>::Reader late_tail(
        ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kTail, DeliveryMode::kStrict, ConsumePolicy::kSequential,
                                               0u, zeroring::MakeShmFutexDoorbell(ring.space_bell())));
    ASSERT_TRUE(late_tail.valid());
    wt.join();
    ASSERT_TRUE(writer_done.load(std::memory_order_acquire));
  }

  // HIGH-2: ShmMpmcVarRing kDropOldest with strict reader holding floor_seq -> has_space() MUST return false!
  {
    ShmMpmcVarOptions opt{};
    opt.arena_bytes = 512u;
    opt.queue_depth = 4u;
    opt.max_payload_bytes = 128u;
    opt.overflow_policy = OverflowPolicy::kDropOldest;
    AlignedShmBuffer buf(ShmMpmcVarRing<uint32_t>::RequiredBufferBytes(opt));
    auto ring = ShmMpmcVarRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt);
    ASSERT_TRUE(ring.valid());

    ShmMpmcVarRing<uint32_t>::Reader strict_r(
        ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                               ConsumePolicy::kSequential, 0u,
                                               zeroring::MakeShmFutexDoorbell(ring.space_bell())));
    ASSERT_TRUE(strict_r.valid());

    ShmMpmcVarRing<uint32_t>::Writer w(ring);
    std::vector<uint8_t> chunk(100u, 0x77u);
    for (uint32_t i = 0u; i < 4u; ++i) {
      ASSERT_TRUE(w.try_publish(chunk.data(), static_cast<uint32_t>(chunk.size()), i));
    }
    // Strict reader has NOT read seq 0 -> eviction is blocked -> has_space() MUST be false!
    ASSERT_FALSE(w.has_space(100u));

    // ShmPublishFor must time out cleanly (no CPU livelock!), and then unblock once strict_r consumes.
    ASSERT_FALSE(zeroring::ShmPublishFor(w, chunk.data(), chunk.size(), 10ms, 5u));

    std::atomic<bool> unblocked{false};
    std::thread wt([&]() {
      const bool ok = zeroring::ShmPublishFor(w, chunk.data(), chunk.size(), 1000ms, 5u);
      ASSERT_TRUE(ok);
      unblocked.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(15ms);
    ASSERT_FALSE(unblocked.load(std::memory_order_acquire));

    auto v = strict_r.try_take();
    ASSERT_TRUE(v.valid());
    v.release();
    wt.join();
    ASSERT_TRUE(unblocked.load(std::memory_order_acquire));
  }
}
#endif

// -----------------------------------------------------------------------------
// 9. Epoch 0xFFFFFFFF -> 1 Rollover, Preserved wake_bell Rebind
// -----------------------------------------------------------------------------
TEST(ShmRegressionTest, ShmEpochRolloverAndTailReaderTransparentRebind) {
  // ShmMpmcSlotRing: 0xFFFFFFFE -> 0xFFFFFFFF -> 1 (never 0) + kTail reader rebind via has_data().
  {
    ShmMpmcSlotOptions opt{};
    opt.queue_depth = 8u;
    opt.payload_size = 8u;
    AlignedShmBuffer buf(ShmMpmcSlotRing<uint32_t>::RequiredBufferBytes(opt));
    auto r1 = ShmMpmcSlotRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt, /*bump_epoch_if_existing=*/true);
    ASSERT_TRUE(r1.valid());
    WrapTestHook::seed_shm_mpmc_slot_epoch(r1, 0xFFFFFFFEu);

    auto r2 = ShmMpmcSlotRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt, /*bump_epoch_if_existing=*/true);
    ASSERT_TRUE(r2.valid());
    ASSERT_EQ(r2.epoch(), 0xFFFFFFFFu);

    ShmMpmcSlotRing<uint32_t>::Reader tail_rdr(
        r2, ShmMpmcReaderOptions::Standalone(SubscribeStart::kTail, DeliveryMode::kBestEffort));
    ASSERT_TRUE(tail_rdr.valid());

    auto r3 = ShmMpmcSlotRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt, /*bump_epoch_if_existing=*/true);
    ASSERT_TRUE(r3.valid());
    ASSERT_EQ(r3.epoch(), 1u);

    ShmMpmcSlotRing<uint32_t>::Writer w3(r3);
    uint64_t val = 0x11223344ULL;
    ASSERT_TRUE(w3.try_publish(&val, 7u));
    // kTail reader sees new epoch transparently on has_data() + try_take()!
    ASSERT_TRUE(tail_rdr.has_data());
    uint64_t out = 0u;
    ShmMpmcSlotRing<uint32_t>::SampleInfo info{};
    ASSERT_TRUE(tail_rdr.try_take(&out, &info));
    ASSERT_EQ(out, val);
    ASSERT_EQ(info.meta, 7u);
  }

  // ShmMpmcVarRing: 0xFFFFFFFF -> 1 rollover + kTail rebind.
  {
    ShmMpmcVarOptions opt{};
    opt.arena_bytes = 1024u;
    opt.queue_depth = 8u;
    opt.max_payload_bytes = 64u;
    AlignedShmBuffer buf(ShmMpmcVarRing<uint32_t>::RequiredBufferBytes(opt));
    auto r1 = ShmMpmcVarRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt, /*bump_epoch_if_existing=*/true);
    ASSERT_TRUE(r1.valid());
    WrapTestHook::seed_shm_mpmc_var_epoch(r1, 0xFFFFFFFFu);
    ShmMpmcVarRing<uint32_t>::Reader tail_rdr(
        r1, ShmMpmcReaderOptions::Standalone(SubscribeStart::kTail, DeliveryMode::kBestEffort));
    ASSERT_TRUE(tail_rdr.valid());

    auto r2 = ShmMpmcVarRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt, /*bump_epoch_if_existing=*/true);
    ASSERT_TRUE(r2.valid());
    ASSERT_EQ(r2.epoch(), 1u);

    ShmMpmcVarRing<uint32_t>::Writer w2(r2);
    const uint32_t payload = 98765u;
    ASSERT_TRUE(w2.try_publish(&payload, sizeof(payload), 88u));
    ASSERT_TRUE(tail_rdr.has_data());
    auto v = tail_rdr.try_take();
    ASSERT_TRUE(v.valid());
    ASSERT_EQ(v.meta(), 88u);
    v.release();
  }

  // ShmFramePool: 0xFFFFFFFF -> 1 rollover + kTail rebind.
  {
    ShmFramePoolOptions opt{};
    opt.slot_count = 4u;
    opt.frame_bytes = 32u;
    opt.max_readers = 4u;
    AlignedShmBuffer buf(ShmFramePool<uint32_t>::RequiredBufferBytes(opt));
    auto p1 = ShmFramePool<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt, /*bump_epoch_if_existing=*/true);
    ASSERT_TRUE(p1.valid());
    WrapTestHook::seed_shm_frame_pool_epoch(p1, 0xFFFFFFFFu);
    ShmFramePool<uint32_t>::Reader tail_rdr(p1, SubscribeStart::kTail);
    ASSERT_TRUE(tail_rdr.valid());

    auto p2 = ShmFramePool<uint32_t>::CreateInPlace(buf.ptr, buf.size, opt, /*bump_epoch_if_existing=*/true);
    ASSERT_TRUE(p2.valid());
    ASSERT_EQ(p2.epoch(), 1u);

    ShmFramePool<uint32_t>::Writer w2(p2);
    auto res = w2.try_reserve();
    ASSERT_TRUE(res.valid());
    ASSERT_TRUE(res.commit(8u, 42u));
    ASSERT_TRUE(tail_rdr.has_data());
    auto v = tail_rdr.try_take();
    ASSERT_TRUE(v.valid());
    ASSERT_EQ(v.meta(), 42u);
    v.release();
  }
}

// -----------------------------------------------------------------------------
// 10. POSIX SHM Helpers (Blocking / Until / EINTR / Invalid Args / Region Lifecycle)
// -----------------------------------------------------------------------------
#if defined(__linux__)
static std::atomic<int> g_sigusr1_count{0};
static void HandleSigusr1(int) noexcept { g_sigusr1_count.fetch_add(1, std::memory_order_relaxed); }

TEST(ShmRegressionTest, PosixShmBlockingUntilEintrInvalidArgsAndRegionLifecycle) {
  // 1) PosixShmRegion invalid args, move semantics, double close, and EEXIST non-unlink preservation.
  ASSERT_FALSE(zeroring::PosixShmRegion::CreateNamed(nullptr, 4096u).valid());
  ASSERT_FALSE(zeroring::PosixShmRegion::CreateNamed("", 4096u).valid());
  ASSERT_FALSE(zeroring::PosixShmRegion::CreateNamed("/zr_zero_size", 0u).valid());

  const std::string shm_name = "/zr_reg_test_" + std::to_string(static_cast<long>(::getpid()));
  ::shm_unlink(shm_name.c_str());

  auto reg1 = zeroring::PosixShmRegion::CreateNamed(shm_name.c_str(), 4096u, /*unlink_on_destroy=*/true);
  ASSERT_TRUE(reg1.valid());
  ASSERT_EQ(reg1.size(), 4096u);
  *static_cast<uint32_t*>(reg1.data()) = 0xABCD1234u;

  // Second CreateNamed on EEXIST with unlink_on_destroy=true MUST NOT unlink reg1's pre-existing object!
  {
    auto reg_existing = zeroring::PosixShmRegion::CreateNamed(shm_name.c_str(), 4096u, /*unlink_on_destroy=*/true);
    ASSERT_TRUE(reg_existing.valid());
    ASSERT_EQ(*static_cast<uint32_t*>(reg_existing.data()), 0xABCD1234u);
    auto moved_ctor = std::move(reg_existing);
    ASSERT_TRUE(moved_ctor.valid());
    ASSERT_FALSE(reg_existing.valid());
    zeroring::PosixShmRegion moved_assign;
    moved_assign = std::move(moved_ctor);
    ASSERT_TRUE(moved_assign.valid());
    moved_assign.close();
    moved_assign.close();  // idempotent double close
    ASSERT_FALSE(moved_assign.valid());
  }
  // Pre-existing SHM object MUST still exist after reg_existing closed!
  {
    auto ro = zeroring::PosixShmRegion::OpenNamedReadOnly(shm_name.c_str(), 4096u);
    ASSERT_TRUE(ro.valid());
    ASSERT_TRUE(ro.is_read_only());
    ASSERT_EQ(ro.data(), nullptr);  // Non-const data() is safely null on read-only mapping!
    ASSERT_NE(ro.const_data(), nullptr);
    ASSERT_EQ(*static_cast<const uint32_t*>(ro.const_data()), 0xABCD1234u);
  }
  reg1.close();
  // Now reg1 (the actual creator) unlinked it -> OpenNamed must fail.
  ASSERT_FALSE(zeroring::PosixShmRegion::OpenNamed(shm_name.c_str(), 4096u).valid());

  // 2) ShmTakeBlocking / ShmTakeUntil / ShmReadBlocking / ShmPublishBlocking / ShmReserveBlocking
  //    must return immediately on invalid arguments or handles (zero livelock!).
  {
    ShmMpmcSlotRing<uint32_t>::Reader invalid_slot_rdr;
    ShmMpmcSlotRing<uint32_t>::Writer invalid_slot_w;
    uint32_t dummy = 0u;
    ShmTakeStatus st = ShmTakeStatus::kEmpty;
    ASSERT_FALSE(zeroring::ShmTakeBlocking(invalid_slot_rdr, &dummy, nullptr, &st));
    ASSERT_NE(st, ShmTakeStatus::kEmpty);
    ASSERT_FALSE(zeroring::ShmPublishBlocking(invalid_slot_w, &dummy));
    ASSERT_FALSE(zeroring::ShmReserveBlocking(invalid_slot_w).valid());

    ShmMpmcVarRing<uint32_t>::Reader invalid_var_rdr;
    ShmMpmcVarRing<uint32_t>::Writer invalid_var_w;
    ASSERT_FALSE(zeroring::ShmTakeBlocking(invalid_var_rdr, &st).valid());
    ASSERT_FALSE(zeroring::ShmPublishBlocking(invalid_var_w, &dummy, sizeof(dummy)));
    ASSERT_FALSE(zeroring::ShmReserveBlocking(invalid_var_w, uint32_t{16u}).valid());

    ShmPubSubRing<uint32_t> empty_ps;
    ShmPubSubRing<uint32_t>::Subscriber invalid_sub(empty_ps);
    ASSERT_FALSE(zeroring::ShmReadBlocking(invalid_sub, &dummy, 1u));

    // Valid slot ring with nullptr dst -> kInvalid must break immediately!
    ShmMpmcSlotOptions sopt{};
    sopt.queue_depth = 4u;
    sopt.payload_size = 8u;
    AlignedShmBuffer sbuf(ShmMpmcSlotRing<uint32_t>::RequiredBufferBytes(sopt));
    auto sring = ShmMpmcSlotRing<uint32_t>::CreateInPlace(sbuf.ptr, sbuf.size, sopt);
    ASSERT_TRUE(sring.valid());
    ShmMpmcSlotRing<uint32_t>::Reader sr(sring);
    ShmMpmcSlotRing<uint32_t>::Writer sw(sring, 0u, zeroring::MakeShmFutexDoorbell(sring.wake_bell()));
    ASSERT_FALSE(zeroring::ShmTakeBlocking(sr, nullptr, nullptr, &st));
    ASSERT_EQ(st, ShmTakeStatus::kInvalid);
    ASSERT_FALSE(zeroring::ShmPublishBlocking(sw, nullptr));

    // Happy-path ShmTakeUntil + ShmTakeBlocking + ShmReserveUntil + ShmPublishUntil
    const auto soon = std::chrono::steady_clock::now() + 5ms;
    ASSERT_FALSE(zeroring::ShmTakeUntil(sr, &dummy, soon));
    uint64_t val = 0xFEEDFACEULL;
    ASSERT_TRUE(zeroring::ShmPublishUntil(sw, &val, std::chrono::steady_clock::now() + 50ms, 1u));
    uint64_t got = 0u;
    ASSERT_TRUE(zeroring::ShmTakeBlocking(sr, &got));
    ASSERT_EQ(got, val);

    auto sres = zeroring::ShmReserveUntil(sw, std::chrono::steady_clock::now() + 50ms);
    ASSERT_TRUE(sres.valid());
    sres.cancel();
  }

  // 3) ShmPushBlocking / ShmPopUntil / ShmReadUntil happy paths.
  {
    AlignedShmBuffer buf(ShmSpscRing<uint32_t>::RequiredBufferBytes(4u));
    auto ring = ShmSpscRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, 4u);
    ShmSpscRing<uint32_t>::Producer p(ring, zeroring::MakeShmFutexDoorbell(ring.cons_wake_bell()));
    ShmSpscRing<uint32_t>::Consumer c(ring, zeroring::MakeShmFutexDoorbell(ring.prod_wake_bell()));
    ASSERT_TRUE(zeroring::ShmPushBlocking(p, 123u));
    uint32_t out = 0u;
    ASSERT_TRUE(zeroring::ShmPopUntil(c, out, std::chrono::steady_clock::now() + 50ms));
    ASSERT_EQ(out, 123u);
    ASSERT_FALSE(zeroring::ShmPopUntil(c, out, std::chrono::steady_clock::now() + 5ms));
  }
  {
    AlignedShmBuffer buf(ShmPubSubRing<uint32_t>::RequiredBufferBytes(256u));
    auto ring = ShmPubSubRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, 256u);
    ShmPubSubRing<uint32_t>::Publisher pub(ring, zeroring::MakeShmFutexDoorbell(ring.wake_bell()));
    ShmPubSubRing<uint32_t>::Subscriber sub(ring, SubscribeStart::kOldestAvailable);
    uint32_t out[4] = {};
    ASSERT_FALSE(zeroring::ShmReadUntil(sub, out, 4u, std::chrono::steady_clock::now() + 5ms));
    ASSERT_TRUE(pub.publish(555u));
    auto res = zeroring::ShmReadBlocking(sub, out, 4u);
    ASSERT_TRUE(res);
    ASSERT_EQ(res.count, 1u);
    ASSERT_EQ(out[0], 555u);
  }

  // 4) EINTR via SIGUSR1 during ShmFutexWait preserves monotonic remaining timeout.
  {
    struct sigaction sa {};
    struct sigaction old_sa {};
    sa.sa_handler = &HandleSigusr1;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;  // Intentionally no SA_RESTART so futex syscall returns EINTR.
    ASSERT_EQ(::sigaction(SIGUSR1, &sa, &old_sa), 0);

    g_sigusr1_count.store(0, std::memory_order_relaxed);
    std::atomic<uint32_t> bell{0u};
    const pthread_t waiter_tid = ::pthread_self();

    std::thread signaler([waiter_tid]() {
      std::this_thread::sleep_for(15ms);
      ::pthread_kill(waiter_tid, SIGUSR1);
      std::this_thread::sleep_for(15ms);
      ::pthread_kill(waiter_tid, SIGUSR1);
    });

    const auto t0 = std::chrono::steady_clock::now();
    const bool woke = zeroring::ShmFutexWait(&bell, 0u, 80ms);
    const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::steady_clock::now() - t0)
                                .count();
    signaler.join();
    ::sigaction(SIGUSR1, &old_sa, nullptr);

    ASSERT_FALSE(woke);
    ASSERT_GE(g_sigusr1_count.load(std::memory_order_relaxed), 1);
    // Must not return prematurely at 15ms (first EINTR) and must not reset timeout past ~500ms.
    ASSERT_GE(elapsed_ms, 65);
    ASSERT_LT(elapsed_ms, 500);
  }
}
#endif

}  // namespace

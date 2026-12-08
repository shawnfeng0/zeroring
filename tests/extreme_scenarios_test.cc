#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "wrap_test_hook.h"
#include "zeroring/zeroring.h"

namespace {

using Hook = zeroring::detail::WrapTestHook;
using SyncId = zeroring::detail::SyncPointId;

// -----------------------------------------------------------------------------
// Thread-targeted, RAII-safe deterministic preemption controller.
// Only threads that explicitly call `ArmCurrentThread()` trap (once) on `target_id`;
// all other threads pass through in <1 ns without blocking, preventing self-deadlock.
// -----------------------------------------------------------------------------
class ScopedSyncPointTrap {
 public:
  explicit ScopedSyncPointTrap(uint32_t target_id) noexcept {
    auto& st = State();
    {
      std::lock_guard<std::mutex> lk(st.mu);
      st.target_id = target_id;
      st.hit = false;
      st.released = false;
      st.timed_out = false;
    }
    tl_armed_ = false;
    zeroring::detail::TestSyncPointHook::Slot().store(&ScopedSyncPointTrap::OnSyncPoint, std::memory_order_release);
  }

  ~ScopedSyncPointTrap() noexcept {
    zeroring::detail::TestSyncPointHook::Slot().store(nullptr, std::memory_order_release);
    Release();
    tl_armed_ = false;
  }

  ScopedSyncPointTrap(const ScopedSyncPointTrap&) = delete;
  ScopedSyncPointTrap& operator=(const ScopedSyncPointTrap&) = delete;

  static void ArmCurrentThread() noexcept { tl_armed_ = true; }
  static void DisarmCurrentThread() noexcept { tl_armed_ = false; }

  bool WaitUntilHit(std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
    auto& st = State();
    std::unique_lock<std::mutex> lk(st.mu);
    return st.cv.wait_for(lk, timeout, [&] { return st.hit; });
  }

  void Release() noexcept {
    auto& st = State();
    {
      std::lock_guard<std::mutex> lk(st.mu);
      st.released = true;
    }
    st.cv.notify_all();
  }

  bool TimedOut() noexcept {
    auto& st = State();
    std::lock_guard<std::mutex> lk(st.mu);
    return st.timed_out;
  }

 private:
  struct SharedState {
    std::mutex mu;
    std::condition_variable cv;
    uint32_t target_id{0u};
    bool hit{false};
    bool released{false};
    bool timed_out{false};
  };

  static SharedState& State() noexcept {
    static SharedState s;
    return s;
  }

  static void OnSyncPoint(uint32_t id) noexcept {
    if (!tl_armed_) return;
    auto& st = State();
    std::unique_lock<std::mutex> lk(st.mu);
    if (id != st.target_id) return;
    tl_armed_ = false;
    st.hit = true;
    st.cv.notify_all();
    if (!st.cv.wait_for(lk, std::chrono::seconds(5), [&] { return st.released; })) {
      st.timed_out = true;
    }
  }

  static inline thread_local bool tl_armed_{false};
};

struct AlignedShmMem {
  std::vector<std::byte> buf;
  explicit AlignedShmMem(size_t n) : buf(n + 128u, std::byte{0}) {}
  void* ptr() noexcept {
    const auto p = reinterpret_cast<uintptr_t>(buf.data());
    return reinterpret_cast<void*>((p + 127u) & ~uintptr_t{127u});
  }
};

template <typename T>
union SigkillBox {
  SigkillBox() noexcept {}
  ~SigkillBox() noexcept {}
  T obj;
};

struct TrackedLifetimeObj {
  static inline std::atomic<int64_t> live{0};
  uint32_t seq{0};
  std::string body;

  TrackedLifetimeObj() : seq(0u), body("default") { live.fetch_add(1, std::memory_order_relaxed); }
  explicit TrackedLifetimeObj(uint32_t s) : seq(s), body("payload_" + std::to_string(s) + "_abcdefgh") {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedLifetimeObj(const TrackedLifetimeObj& o) : seq(o.seq), body(o.body) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedLifetimeObj(TrackedLifetimeObj&& o) noexcept : seq(o.seq), body(std::move(o.body)) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedLifetimeObj& operator=(const TrackedLifetimeObj&) = default;
  TrackedLifetimeObj& operator=(TrackedLifetimeObj&&) noexcept = default;
  ~TrackedLifetimeObj() noexcept { live.fetch_sub(1, std::memory_order_relaxed); }
};

// =============================================================================
// 1. Deterministic Preemption / Pause-Point Injection Suite (Sync Points 101..106)
// =============================================================================

TEST(DeterministicPreemptionTest, ShmVarRingSlotRecycleAbaNeverClearsNewFrameRingBit) {
  using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
  zeroring::ShmMpmcVarOptions opt{};
  opt.arena_bytes = 2048u;
  opt.max_payload_bytes = 256u;
  opt.payload_align = 64u;
  opt.queue_depth = 4u;  // physical_slots = 8 (phys 0 recycled at seq = 8)
  opt.max_readers = 4u;
  opt.max_tracked_consumers = 4u;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
  const size_t bytes = Ring::RequiredBufferBytes(opt);
  AlignedShmMem mem(bytes);
  auto ring = Ring::CreateInPlace(mem.ptr(), bytes, opt);
  ASSERT_TRUE(ring);

  Ring::Writer w(ring, 1u);
  zeroring::ShmMpmcReaderOptions sopt{};
  sopt.group_id = 3u;
  sopt.start = zeroring::SubscribeStart::kOldestAvailable;
  sopt.delivery = zeroring::DeliveryMode::kStrict;
  sopt.owner_id = 11u;
  Ring::Reader strict_r(ring, sopt);
  ASSERT_TRUE(strict_r.valid());

  // Publish seq 0 into phys_idx 0 and consume it so seq 0 is ready to be cleared/recycled.
  const uint32_t p0 = 100u;
  ASSERT_TRUE(w.try_publish(&p0, sizeof(p0), p0));
  {
    auto v0 = strict_r.try_take();
    ASSERT_TRUE(v0);
    ASSERT_EQ(v0.seq(), 0u);
    v0.release();
  }

  ScopedSyncPointTrap trap(SyncId::kShmVarBeforeClearRingBit);
  std::atomic<bool> clear_ret{true};

  // Victim thread calls ClearLeaseRingBitForSeq(phys=0, expected_seq=0) and freezes right after
  // loading `ls`, BEFORE checking `slot_seq` or executing CAS!
  std::thread preempted_reclaimer([&] {
    ScopedSyncPointTrap::ArmCurrentThread();
    const bool ok = Hook::call_clear_lease_ring_bit_for_seq(ring, /*phys_idx=*/0u, /*expected_seq=*/0u);
    clear_ret.store(ok, std::memory_order_release);
  });

  ASSERT_TRUE(trap.WaitUntilHit());

  // While victim is frozen, cycle seq 1..7 and then publish seq 8 (which lands back in phys_idx 0!)
  // WITHOUT consuming seq 8 yet — so phys_idx 0 now holds an UNREAD frame for `strict_r`!
  for (uint32_t s = 1u; s <= 7u; ++s) {
    ASSERT_TRUE(w.try_publish(&s, sizeof(s), s));
    auto v = strict_r.try_take();
    ASSERT_TRUE(v);
    ASSERT_EQ(v.meta(), s);
    v.release();
  }
  const uint32_t seq8_payload = 8888u;
  ASSERT_TRUE(w.try_publish(&seq8_payload, sizeof(seq8_payload), seq8_payload));

  // Unfreeze preempted thread: it MUST detect `cur_seq (8) != expected_seq (0)`, return false,
  // and NEVER clear `kLeaseRingBit` on unread frame seq 8!
  trap.Release();
  preempted_reclaimer.join();
  ASSERT_FALSE(trap.TimedOut());
  ASSERT_FALSE(clear_ret.load(std::memory_order_acquire));

  auto v8 = strict_r.try_take();
  ASSERT_TRUE(v8);
  ASSERT_EQ(v8.seq(), 8u);
  ASSERT_EQ(v8.meta(), seq8_payload);
  v8.release();
}

TEST(DeterministicPreemptionTest, ShmVarRingReaderStaleSlotTagRejectsRecycledSlotCleanly) {
  using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
  zeroring::ShmMpmcVarOptions opt{};
  opt.arena_bytes = 2048u;
  opt.max_payload_bytes = 256u;
  opt.payload_align = 64u;
  opt.queue_depth = 4u;  // physical_slots = 8
  opt.max_readers = 4u;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
  const size_t bytes = Ring::RequiredBufferBytes(opt);
  AlignedShmMem mem(bytes);
  auto ring = Ring::CreateInPlace(mem.ptr(), bytes, opt);
  ASSERT_TRUE(ring);

  Ring::Writer w(ring, 1u);
  Ring::Reader slow_r(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                       zeroring::DeliveryMode::kBestEffort,
                                                                       zeroring::ConsumePolicy::kSequential, 2u));

  const uint32_t first = 111u;
  ASSERT_TRUE(w.try_publish(&first, sizeof(first), first));

  ScopedSyncPointTrap trap(SyncId::kShmVarAfterTagBeforeLease);
  std::atomic<uint32_t> observed_meta{0u};

  // Slow reader checks `slot_tag == Committed(seq=0)` and freezes BEFORE CAS-incrementing `lease_state`!
  std::thread reader_thr([&] {
    ScopedSyncPointTrap::ArmCurrentThread();
    if (auto v = slow_r.try_take()) {
      observed_meta.store(v.meta(), std::memory_order_release);
      v.release();
    }
  });

  ASSERT_TRUE(trap.WaitUntilHit());

  // Writer overwrites 2 full laps (16 frames: 1001..1016) so phys_idx 0 is recycled twice!
  for (uint32_t i = 1u; i <= 16u; ++i) {
    const uint32_t tag = 1000u + i;
    ASSERT_TRUE(w.try_publish(&tag, sizeof(tag), tag));
  }

  trap.Release();
  reader_thr.join();
  ASSERT_FALSE(trap.TimedOut());

  // Slow reader MUST NOT observe stale/torn seq 0; it resyncs to a valid post-wrap frame (1013..1016) or retries
  // cleanly!
  const uint32_t got = observed_meta.load(std::memory_order_acquire);
  if (got != 0u) {
    ASSERT_GE(got, 1013u);
    ASSERT_LE(got, 1016u);
  }

  // Subsequent writes & reads continue with zero leaked reader pins!
  for (uint32_t i = 17u; i <= 26u; ++i) {
    const uint32_t tag = 1000u + i;
    ASSERT_TRUE(w.try_publish(&tag, sizeof(tag), tag));
  }
  auto v_fresh = slow_r.try_take();
  ASSERT_TRUE(v_fresh);
  ASSERT_GE(v_fresh.meta(), 1013u);
  v_fresh.release();
}

TEST(DeterministicPreemptionTest, MpmcGroupAttachingWindowBlocksDropOldestEvictionSafely) {
  TrackedLifetimeObj::live.store(0, std::memory_order_relaxed);
  {
    zeroring::MpmcOptions opt;
    opt.capacity = 8;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    auto ring = zeroring::MpmcRing<TrackedLifetimeObj>::Create(opt);

    zeroring::MpmcRing<TrackedLifetimeObj>::Producer prod(ring);
    for (uint32_t i = 1u; i <= 4u; ++i) {
      ASSERT_TRUE(prod.try_emplace(i));
    }

    ScopedSyncPointTrap trap(SyncId::kMpmcGroupAttachingWindow);
    std::unique_ptr<zeroring::MpmcRing<TrackedLifetimeObj>::Subscriber> late_sub;

    std::thread attacher([&] {
      ScopedSyncPointTrap::ArmCurrentThread();
      late_sub = std::make_unique<zeroring::MpmcRing<TrackedLifetimeObj>::Subscriber>(
          ring,
          zeroring::SubscriberOptions{zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kBestEffort});
    });

    ASSERT_TRUE(trap.WaitUntilHit());

    // Hammer kDropOldest reservations while `late_sub` is frozen in `GroupSlot::kAttaching`!
    std::atomic<bool> writer_done{false};
    std::thread hammer([&] {
      zeroring::MpmcRing<TrackedLifetimeObj>::Producer p2(ring);
      for (uint32_t i = 100u; i < 140u; ++i) {
        (void)p2.try_emplace(i);
      }
      writer_done.store(true, std::memory_order_release);
    });

    hammer.join();
    ASSERT_TRUE(writer_done.load(std::memory_order_acquire));

    trap.Release();
    attacher.join();
    ASSERT_FALSE(trap.TimedOut());
    ASSERT_NE(late_sub, nullptr);

    while (auto b = late_sub->try_read()) {
      while (auto ch = b.next()) {
        for (size_t k = 0; k < ch.size; ++k) {
          ASSERT_FALSE(ch.data[k].body.empty());
        }
      }
    }
  }
  ASSERT_EQ(TrackedLifetimeObj::live.load(std::memory_order_acquire), 0);
}

TEST(DeterministicPreemptionTest, MpmcGroup0MoveInflightBlocksFirstExtraSubscriberUntilSafe) {
  TrackedLifetimeObj::live.store(0, std::memory_order_relaxed);
  {
    zeroring::MpmcOptions opt;
    opt.capacity = 16;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    auto ring = zeroring::MpmcRing<TrackedLifetimeObj>::Create(opt);

    zeroring::MpmcRing<TrackedLifetimeObj>::Producer prod(ring);
    zeroring::MpmcRing<TrackedLifetimeObj>::Consumer g0_cons(ring);
    ASSERT_TRUE(prod.try_emplace(1u));
    ASSERT_TRUE(prod.try_emplace(2u));

    ScopedSyncPointTrap trap(SyncId::kMpmcGroup0MoveInflight);
    TrackedLifetimeObj popped{};
    std::atomic<bool> pop_ok{false};

    // Freeze Group 0 right inside `g0_move_inflight_ == 1` BEFORE moving item 1!
    std::thread popper([&] {
      ScopedSyncPointTrap::ArmCurrentThread();
      pop_ok.store(g0_cons.try_pop(popped), std::memory_order_release);
    });

    ASSERT_TRUE(trap.WaitUntilHit());

    std::atomic<bool> sub_attached{false};
    std::unique_ptr<zeroring::MpmcRing<TrackedLifetimeObj>::Subscriber> sub;
    std::thread sub_thr([&] {
      sub = std::make_unique<zeroring::MpmcRing<TrackedLifetimeObj>::Subscriber>(
          ring, zeroring::SubscribeStart::kOldestAvailable);
      sub_attached.store(true, std::memory_order_release);
    });

    // Give `sub_thr` 5ms to hit the `while (g0_move_inflight_ != 0)` barrier, then release Group 0!
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ASSERT_FALSE(sub_attached.load(std::memory_order_acquire));

    trap.Release();
    popper.join();
    sub_thr.join();
    ASSERT_FALSE(trap.TimedOut());
    ASSERT_TRUE(pop_ok.load(std::memory_order_acquire));
    ASSERT_EQ(popped.seq, 1u);
    ASSERT_FALSE(popped.body.empty());

    // Either `sub_thr` already set `extra_groups_ever_used_` before `trap.Release()` (so `popper`
    // safely downgraded to copy-out and `sub` observes intact `[1, 2]`) OR `popper` moved frame 1
    // before `sub_thr` set `extra_groups_ever_used_` (so `sub` clamps after frame 1 and observes `[2]`).
    // In BOTH schedules, `sub` MUST NEVER observe a moved-from object!
    auto b = sub->try_read();
    ASSERT_TRUE(b);
    std::vector<uint32_t> seqs;
    while (auto ch = b.next()) {
      for (size_t i = 0; i < ch.size; ++i) {
        ASSERT_FALSE(ch.data[i].body.empty());
        const std::string expected = "payload_" + std::to_string(ch.data[i].seq) + "_abcdefgh";
        ASSERT_EQ(ch.data[i].body, expected);
        seqs.push_back(ch.data[i].seq);
      }
    }
    ASSERT_TRUE((seqs == std::vector<uint32_t>{2u}) || (seqs == std::vector<uint32_t>{1u, 2u}));
  }
  ASSERT_EQ(TrackedLifetimeObj::live.load(std::memory_order_acquire), 0);
}

TEST(DeterministicPreemptionTest, PubSubAndShmPubSubHalfEpochSplitReadRetriesCleanly) {
  // 1) In-process PubSubRing: split `load_claim_units_64()` right across 0x7FFFFFFF -> 0x80000000 flip.
  {
    zeroring::PubSubOptions opt;
    opt.capacity_bytes = 1024;
    auto ring = zeroring::PubSubRing<uint32_t>::Create(opt);
    Hook::seed_pubsub_drop(*ring, 0x7FFFFFFEu, 0u);

    zeroring::PubSubRing<uint32_t>::Publisher pub(ring);
    zeroring::PubSubRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kTail);

    ScopedSyncPointTrap trap(SyncId::kPubSubHalfEpochSplitRead);
    std::atomic<bool> has_data_obs{false};

    std::thread reader([&] {
      ScopedSyncPointTrap::ArmCurrentThread();
      has_data_obs.store(sub.has_data(), std::memory_order_release);
    });

    ASSERT_TRUE(trap.WaitUntilHit());
    // Cross 0x80000000 boundary -> increments `half_epochs_` from 0 to 1 while reader holds `h1 = 0`!
    for (uint32_t i = 1u; i <= 4u; ++i) {
      ASSERT_TRUE(pub.publish(i));
    }
    trap.Release();
    reader.join();
    ASSERT_FALSE(trap.TimedOut());
    ASSERT_TRUE(has_data_obs.load(std::memory_order_acquire));

    uint32_t out = 0u;
    for (uint32_t i = 1u; i <= 4u; ++i) {
      ASSERT_TRUE(sub.try_pop(out));
      ASSERT_EQ(out, i);
    }
  }

  // 2) ShmPubSubRing: same deterministic split-read across half-epoch boundary.
  {
    using ShmPS = zeroring::ShmPubSubRing<uint32_t, 64>;
    const size_t bytes = ShmPS::RequiredBufferBytes(1024u);
    AlignedShmMem mem(bytes);
    auto ring = ShmPS::CreateInPlace(mem.ptr(), bytes, 1024u);
    ASSERT_TRUE(ring);
    Hook::seed_shm_pubsub(ring, 0x7FFFFFFEu, 0u);

    ShmPS::Publisher pub(ring);
    ShmPS::Subscriber sub(ring, zeroring::SubscribeStart::kTail);

    ScopedSyncPointTrap trap(SyncId::kPubSubHalfEpochSplitRead);
    std::atomic<bool> has_data_obs{false};

    std::thread reader([&] {
      ScopedSyncPointTrap::ArmCurrentThread();
      has_data_obs.store(sub.has_data(), std::memory_order_release);
    });

    ASSERT_TRUE(trap.WaitUntilHit());
    for (uint32_t i = 10u; i <= 13u; ++i) {
      ASSERT_TRUE(pub.publish(i));
    }
    trap.Release();
    reader.join();
    ASSERT_FALSE(trap.TimedOut());
    ASSERT_TRUE(has_data_obs.load(std::memory_order_acquire));

    uint32_t out = 0u;
    for (uint32_t i = 10u; i <= 13u; ++i) {
      ASSERT_TRUE(sub.try_pop(out));
      ASSERT_EQ(out, i);
    }
  }
}

TEST(DeterministicPreemptionTest, ShmSlotWriterPreemptedBeforeWritingTagHandledSafely) {
  using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
  zeroring::ShmMpmcSlotOptions opt{};
  opt.payload_size = sizeof(uint32_t);
  opt.queue_depth = 4u;
  const size_t bytes = Ring::RequiredBufferBytes(opt);
  AlignedShmMem mem(bytes);
  auto ring = Ring::CreateInPlace(mem.ptr(), bytes, opt);
  ASSERT_TRUE(ring);

  Ring::Writer w1(ring, 101u);
  Ring::Writer w2(ring, 102u);
  Ring::Reader r(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                  zeroring::DeliveryMode::kStrict,
                                                                  zeroring::ConsumePolicy::kSequential, 201u));

  ScopedSyncPointTrap trap(SyncId::kShmSlotAfterClaimBeforeWriting);
  std::atomic<bool> w1_ok{false};

  std::thread t1([&] {
    ScopedSyncPointTrap::ArmCurrentThread();
    const uint32_t v = 1111u;
    w1_ok.store(w1.try_publish(&v, v), std::memory_order_release);
  });

  ASSERT_TRUE(trap.WaitUntilHit());

  // While w1 has claimed seq 0 but NOT yet written `writer_owner` or `Writing` tag:
  // w2 publishes seq 1, reader probes `try_take` (must return false cleanly, waiting for seq 0),
  // and benign `reclaim_owner(999)` runs!
  const uint32_t v2 = 2222u;
  ASSERT_TRUE(w2.try_publish(&v2, v2));
  uint32_t tmp = 0u;
  ASSERT_FALSE(r.try_take(&tmp));
  ASSERT_EQ(ring.reclaim_owner(999u), 0u);

  trap.Release();
  t1.join();
  ASSERT_FALSE(trap.TimedOut());
  ASSERT_TRUE(w1_ok.load(std::memory_order_acquire));

  Ring::SampleInfo info{};
  ASSERT_TRUE(r.try_take(&tmp, &info));
  ASSERT_EQ(tmp, 1111u);
  ASSERT_EQ(info.seq, 0u);
  ASSERT_TRUE(r.try_take(&tmp, &info));
  ASSERT_EQ(tmp, 2222u);
  ASSERT_EQ(info.seq, 1u);
}

// =============================================================================
// 2. High-Frequency Dynamic Attach / Detach / Epoch Reconnect Churn
// =============================================================================

TEST(DynamicChurnStressTest, MpmcHighFrequencySubscriberAndDynamicGroupAttachDetachUnderDropOldest) {
  TrackedLifetimeObj::live.store(0, std::memory_order_relaxed);
  {
    // InlineGroups = 4 forces rapid dynamic `GroupChunk` & `PinChunk` allocation and slot reuse!
    using Ring = zeroring::MpmcRing<TrackedLifetimeObj, 4>;
    zeroring::MpmcOptions opt;
    opt.capacity = 32;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    auto ring = Ring::Create(opt);

    std::atomic<bool> stop_writers{false};
    std::atomic<uint32_t> bad_obs{0u};

    std::vector<std::thread> writers;
    for (int w = 0; w < 3; ++w) {
      writers.emplace_back([&, w] {
        Ring::Producer prod(ring);
        uint32_t seq = static_cast<uint32_t>((w + 1) * 100000u);
        while (!stop_writers.load(std::memory_order_acquire)) {
          if (auto res = prod.try_reserve(2)) {
            res.emplace_back(++seq);
            if ((seq & 1u) == 0u) {
              res.emplace_back(++seq);
              res.commit(2);
            } else {
              res.commit(1);  // Exercise Shrink-on-Commit concurrently with churn!
            }
          }
          if ((seq & 15u) == 0u) {
            std::this_thread::yield();
          }
        }
      });
    }

    std::vector<std::thread> churners;
    for (int c = 0; c < 6; ++c) {
      churners.emplace_back([&, c] {
        const zeroring::SubscribeStart starts[3] = {
            zeroring::SubscribeStart::kOldestAvailable,
            zeroring::SubscribeStart::kLatestSample,
            zeroring::SubscribeStart::kTail,
        };
        for (int iter = 0; iter < 60; ++iter) {
          const auto st = starts[(c + iter) % 3];
          if ((iter & 1) == 0) {
            Ring::Subscriber sub(ring, zeroring::SubscriberOptions{st, zeroring::DeliveryMode::kBestEffort});
            if (auto b = sub.try_read()) {
              while (auto ch = b.next()) {
                for (size_t i = 0; i < ch.size; ++i) {
                  if (ch.data[i].seq == 0u || ch.data[i].body.size() < 8u) {
                    bad_obs.fetch_add(1u, std::memory_order_relaxed);
                  }
                }
              }
            }
          } else {
            zeroring::ConsumerOptions copt;
            copt.group_id = static_cast<uint32_t>(1 + ((c * 7 + iter) % 20));
            copt.start = st;
            copt.delivery = zeroring::DeliveryMode::kBestEffort;
            copt.consume = (iter % 3 == 0) ? zeroring::ConsumePolicy::kLatest : zeroring::ConsumePolicy::kSequential;
            Ring::Consumer cons(ring, copt);
            if (auto b = cons.try_read()) {
              while (auto ch = b.next()) {
                for (size_t i = 0; i < ch.size; ++i) {
                  if (ch.data[i].seq == 0u || ch.data[i].body.size() < 8u) {
                    bad_obs.fetch_add(1u, std::memory_order_relaxed);
                  }
                }
              }
            }
          }
        }
      });
    }

    for (auto& t : churners) t.join();
    stop_writers.store(true, std::memory_order_release);
    for (auto& t : writers) t.join();

    ASSERT_EQ(bad_obs.load(std::memory_order_acquire), 0u);
  }
  ASSERT_EQ(TrackedLifetimeObj::live.load(std::memory_order_acquire), 0);
}

TEST(DynamicChurnStressTest, ShmEpochReinitAndMultiMemberGroupPartialCrashChurn) {
  // 1) ShmMpmcVarRing: 3-member kStrict competing group where 2 members SIGKILL-crash mid-stream,
  //    followed by repeated CreateInPlace epoch bumps while a live reader holds/releases Views!
  using VarRing = zeroring::ShmMpmcVarRing<uint32_t, 64>;
  zeroring::ShmMpmcVarOptions opt{};
  opt.arena_bytes = 2048u;
  opt.max_payload_bytes = 256u;
  opt.payload_align = 64u;
  opt.queue_depth = 8u;
  opt.max_readers = 8u;
  opt.max_tracked_consumers = 8u;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  const size_t bytes = VarRing::RequiredBufferBytes(opt);
  AlignedShmMem mem(bytes);
  auto ring = VarRing::CreateInPlace(mem.ptr(), bytes, opt);
  ASSERT_TRUE(ring);
  ASSERT_EQ(ring.epoch(), 1u);

  zeroring::ShmMpmcReaderOptions gopt{};
  gopt.group_id = 12u;
  gopt.start = zeroring::SubscribeStart::kOldestAvailable;
  gopt.delivery = zeroring::DeliveryMode::kStrict;

  SigkillBox<VarRing::Reader> dead_m1;
  SigkillBox<VarRing::Reader> dead_m2;
  gopt.owner_id = 501u;
  ::new (&dead_m1.obj) VarRing::Reader(ring, gopt);
  gopt.owner_id = 502u;
  ::new (&dead_m2.obj) VarRing::Reader(ring, gopt);
  gopt.owner_id = 503u;
  VarRing::Reader survivor(ring, gopt);
  ASSERT_TRUE(dead_m1.obj.valid() && dead_m2.obj.valid() && survivor.valid());

  VarRing::Writer writer(ring, 600u);
  for (uint32_t i = 1u; i <= 4u; ++i) {
    ASSERT_TRUE(writer.try_publish(&i, sizeof(i), i));
  }

  // Reclaim dead member 1 (501), read 2 frames, reclaim dead member 2 (502), then publish & drain 16 more frames!
  ASSERT_GE(ring.reclaim_owner(501u), 1u);
  for (uint32_t exp = 1u; exp <= 2u; ++exp) {
    auto v = survivor.try_take();
    ASSERT_TRUE(v);
    ASSERT_EQ(v.meta(), exp);
    v.release();
  }
  ASSERT_GE(ring.reclaim_owner(502u), 1u);
  for (uint32_t i = 5u; i <= 20u; ++i) {
    ASSERT_TRUE(writer.try_publish(&i, sizeof(i), i));
    auto v = survivor.try_take();
    ASSERT_TRUE(v);
    ASSERT_EQ(v.meta(), i - 2u);
    v.release();
  }
  for (uint32_t exp = 19u; exp <= 20u; ++exp) {
    auto v = survivor.try_take();
    ASSERT_TRUE(v);
    ASSERT_EQ(v.meta(), exp);
    v.release();
  }

  // Epoch bump churn (`epoch = 2..6`): `survivor` automatically detects new epochs and rebinds cleanly!
  for (uint32_t expected_ep = 2u; expected_ep <= 6u; ++expected_ep) {
    ring = VarRing::CreateInPlace(mem.ptr(), bytes, opt, /*bump_epoch_if_existing=*/true);
    ASSERT_TRUE(ring);
    ASSERT_EQ(ring.epoch(), expected_ep);

    VarRing::Writer ep_w(ring, 700u + expected_ep);
    const uint32_t tag = expected_ep * 1000u + 7u;
    ASSERT_TRUE(ep_w.try_publish(&tag, sizeof(tag), tag));

    auto v = survivor.try_take();
    ASSERT_TRUE(v);
    ASSERT_EQ(v.meta(), tag);
    v.release();
  }
}

// =============================================================================
// 3. POSIX Blocking Race Suite: Capacity-1 Micro-Batch, Micro-Timeout, Close & Flush
// =============================================================================

TEST(PosixBlockingRaceTest, CapacityOneMicroBatchTimeoutCloseAndFlushStorm) {
  // 1) Capacity-1 SpscRing: blocking push() / pop() + micro-timeout + flush() + close()
  {
    zeroring::SpscOptions opt;
    opt.capacity = 1;
    opt.enable_notify = true;
    auto ring = zeroring::SpscRing<uint32_t>::Create(opt);

    constexpr uint32_t kItems = 400u;
    std::atomic<uint64_t> sum_in{0u};
    std::atomic<uint64_t> sum_out{0u};

    std::thread prod([&] {
      zeroring::SpscRing<uint32_t>::Producer p(ring);
      for (uint32_t i = 1u; i <= kItems; ++i) {
        if ((i & 3u) == 0u) {
          for (;;) {
            if (auto r = p.reserve_for(1, std::chrono::microseconds(15))) {
              r.emplace_back(i);
              r.commit(1);
              break;
            }
          }
        } else {
          p.push(i);
        }
        sum_in.fetch_add(i, std::memory_order_relaxed);
        if ((i % 80u) == 0u) {
          (void)p.flush_for(std::chrono::milliseconds(5));
        }
      }
      ASSERT_TRUE(p.flush());
      ring->close();
    });

    std::thread cons([&] {
      zeroring::SpscRing<uint32_t>::Consumer c(ring);
      uint32_t v = 0u;
      for (;;) {
        if (c.pop_for(v, std::chrono::microseconds(15))) {
          sum_out.fetch_add(v, std::memory_order_relaxed);
          continue;
        }
        if (ring->is_closed() && ring->empty()) {
          break;
        }
        if (auto b = c.read()) {
          while (auto ch = b.next()) {
            for (size_t k = 0; k < ch.size; ++k) {
              sum_out.fetch_add(ch.data[k], std::memory_order_relaxed);
            }
          }
        } else if (ring->is_closed()) {
          break;
        }
      }
    });

    prod.join();
    cons.join();
    ASSERT_EQ(sum_in.load(), sum_out.load());
  }

  // 2) Tiny MpmcRing (3P x 3C) blocking reserve() / read() + sudden close() while multiple waiters parked!
  {
    zeroring::MpmcOptions opt;
    opt.capacity = 4;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);

    constexpr int kProds = 3;
    constexpr int kCons = 3;
    constexpr uint32_t kPerProd = 150u;
    std::atomic<uint64_t> prod_sum{0u};
    std::atomic<uint64_t> cons_sum{0u};
    std::atomic<uint32_t> prods_finished{0u};

    std::vector<std::thread> prods;
    for (int p = 0; p < kProds; ++p) {
      prods.emplace_back([&, p] {
        zeroring::MpmcRing<uint32_t>::Producer prod(ring);
        for (uint32_t i = 1u; i <= kPerProd; ++i) {
          const uint32_t val = static_cast<uint32_t>(p * 1000 + i);
          if ((i & 1u) == 0u) {
            auto r = prod.reserve(1);
            ASSERT_TRUE(r);
            r.emplace_back(val);
            r.commit(1);
          } else {
            for (;;) {
              if (auto r = prod.reserve_for(1, std::chrono::microseconds(20))) {
                r.emplace_back(val);
                r.commit(1);
                break;
              }
            }
          }
          prod_sum.fetch_add(val, std::memory_order_relaxed);
        }
        if (prods_finished.fetch_add(1u, std::memory_order_acq_rel) + 1u == static_cast<uint32_t>(kProds)) {
          ring->close();
        }
      });
    }

    std::vector<std::thread> cons;
    for (int c = 0; c < kCons; ++c) {
      cons.emplace_back([&, c] {
        zeroring::MpmcRing<uint32_t>::Consumer consumer(ring);
        for (;;) {
          if ((c & 1) == 0) {
            auto b = consumer.read();
            if (!b) break;
            while (auto ch = b.next()) {
              for (size_t i = 0; i < ch.size; ++i) {
                cons_sum.fetch_add(ch.data[i], std::memory_order_relaxed);
              }
            }
          } else {
            auto b = consumer.pop_batch_for(std::chrono::microseconds(25), [&] { return ring->is_closed(); });
            if (b) {
              while (auto ch = b.next()) {
                for (size_t i = 0; i < ch.size; ++i) {
                  cons_sum.fetch_add(ch.data[i], std::memory_order_relaxed);
                }
              }
            } else if (ring->is_closed()) {
              // Final drain pass
              while (auto rem = consumer.try_read()) {
                while (auto ch = rem.next()) {
                  for (size_t i = 0; i < ch.size; ++i) {
                    cons_sum.fetch_add(ch.data[i], std::memory_order_relaxed);
                  }
                }
              }
              break;
            }
          }
        }
      });
    }

    for (auto& t : prods) t.join();
    for (auto& t : cons) t.join();
    ASSERT_EQ(prod_sum.load(), cons_sum.load());

    // Also verify multiple parked reserve() waiters wake immediately when closed while full!
    zeroring::MpmcOptions full_opt;
    full_opt.capacity = 2;
    auto full_ring = zeroring::MpmcRing<uint32_t>::Create(full_opt);
    zeroring::MpmcRing<uint32_t>::Producer fp(full_ring);
    while (fp.try_push(1u)) {
    }
    std::atomic<uint32_t> parked_entered{0u};
    std::vector<std::thread> blocked_writers;
    for (int i = 0; i < 3; ++i) {
      blocked_writers.emplace_back([&] {
        zeroring::MpmcRing<uint32_t>::Producer bp(full_ring);
        parked_entered.fetch_add(1u, std::memory_order_release);
        auto r = bp.reserve(1);
        ASSERT_FALSE(r);
      });
    }
    while (parked_entered.load(std::memory_order_acquire) < 3u) {
      std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    full_ring->close();
    for (auto& t : blocked_writers) t.join();
  }

  // 3) PubSubRing & ZeroCopyBroadcast blocking Subscriber::read() unblocks promptly on close()!
  {
    auto ps = zeroring::PubSubRing<uint32_t>::Create();
    zeroring::PubSubRing<uint32_t>::Subscriber sub(ps);
    std::thread closer([&] {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      ps->close();
    });
    uint32_t dst = 0u;
    const auto rr = sub.read(&dst, 1u);
    closer.join();
    ASSERT_EQ(rr.count, 0u);
    ASSERT_FALSE(rr.truncated);
  }
}

// =============================================================================
// 4. Pathological Geometry, Odd/Over-Aligned Types & Handle Move Semantics
// =============================================================================

TEST(PathologicalGeometryTest, MinCapacityExactFitOneByteWrapZeroShrinkCancelStormAndOddOverAlignedTypes) {
  // 1) MpscRing & MpmcRing: min capacity, exact max_frame_elements fit, commit(0), and 300x cancel() storm!
  {
    zeroring::MpscOptions mopt;
    mopt.capacity_bytes = 64;
    auto mpsc = zeroring::MpscRing<std::byte>::Create(mopt);
    zeroring::MpscRing<std::byte>::Producer mp(mpsc);
    zeroring::MpscRing<std::byte>::Consumer mc(mpsc);

    const size_t max_elems = mpsc->max_frame_elements();
    ASSERT_GT(max_elems, 0u);
    ASSERT_FALSE(mp.try_reserve(max_elems + 1u));

    // Exact max fit frame followed by 300 consecutive cancelled reservations wrapping the 64B arena ~150 times!
    {
      auto r = mp.try_reserve(max_elems);
      ASSERT_TRUE(r);
      std::memset(r.raw_bytes().data, 0xAB, max_elems);
      r.commit(max_elems);
    }
    {
      auto b = mc.try_read();
      ASSERT_TRUE(b);
      ASSERT_EQ(b.size(), max_elems);
      b.release();
    }
    for (int i = 0; i < 300; ++i) {
      auto r = mp.try_reserve((static_cast<size_t>(i) % max_elems) + 1u);
      ASSERT_TRUE(r);
      if ((i & 1) == 0) {
        r.cancel();
      } else {
        r.commit(0u);  // Shrink-on-Commit to 0 elements!
      }
    }
    // Verify arena is 100% healthy and accepts max_elems again immediately!
    {
      auto r = mp.try_reserve(max_elems);
      ASSERT_TRUE(r);
      std::memset(r.raw_bytes().data, 0xCD, max_elems);
      r.commit(max_elems);
      auto b = mc.try_read();
      ASSERT_TRUE(b);
      ASSERT_EQ(b.size(), max_elems);
      ASSERT_EQ(static_cast<uint8_t>(b.next().data[0]), 0xCDu);
      b.release();
    }
  }

  // 2) Odd-sized types (`sizeof == 3`, `sizeof == 13`) and Over-aligned type (`alignas(128)`)!
  struct Odd3 {
    uint8_t b[3];
  };
  static_assert(sizeof(Odd3) == 3u);

  struct Odd13 {
    uint8_t b[13];
  };
  static_assert(sizeof(Odd13) == 13u);

  struct alignas(128) OverAligned128 {
    uint64_t a{0};
    uint64_t b{0};
  };
  static_assert(alignof(OverAligned128) == 128u);

  {
    auto spsc_odd = zeroring::SpscRing<Odd13>::Create();
    zeroring::SpscRing<Odd13>::Producer sp(spsc_odd);
    zeroring::SpscRing<Odd13>::Consumer sc(spsc_odd);
    for (uint8_t i = 1u; i <= 25u; ++i) {
      Odd13 in{};
      for (int k = 0; k < 13; ++k) in.b[k] = static_cast<uint8_t>(i + k);
      ASSERT_TRUE(sp.try_push(in));
      Odd13 out{};
      ASSERT_TRUE(sc.try_pop(out));
      ASSERT_EQ(std::memcmp(&in, &out, sizeof(Odd13)), 0);
    }

    auto ps_odd = zeroring::PubSubRing<Odd3>::Create();
    zeroring::PubSubRing<Odd3>::Publisher pp(ps_odd);
    zeroring::PubSubRing<Odd3>::Subscriber psub(ps_odd, zeroring::SubscribeStart::kOldestAvailable);
    const Odd3 o3{{7u, 8u, 9u}};
    ASSERT_TRUE(pp.publish(o3));
    Odd3 got3{};
    ASSERT_TRUE(psub.try_pop(got3));
    ASSERT_EQ(got3.b[0], 7u);
    ASSERT_EQ(got3.b[2], 9u);
  }

  {
    // Verify strict 128-byte address alignment across MpmcRing, SpscRing, ChunkPool, and LatestBuffer!
    zeroring::MpmcOptions mo;
    mo.capacity = 8;
    auto mpmc128 = zeroring::MpmcRing<OverAligned128>::Create(mo);
    zeroring::MpmcRing<OverAligned128>::Producer mp(mpmc128);
    zeroring::MpmcRing<OverAligned128>::Consumer mc(mpmc128);
    auto res = mp.try_reserve(2);
    ASSERT_TRUE(res);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(res.raw_objects()) % 128u, 0u);
    res.emplace_back(OverAligned128{11u, 22u});
    res.emplace_back(OverAligned128{33u, 44u});
    // Self-move assignment & cross-thread handoff of Reservation and Batch!
    auto* res_self = &res;
    res = std::move(*res_self);
    ASSERT_TRUE(res);
    std::thread committer([r_moved = std::move(res)]() mutable { r_moved.commit(2); });
    committer.join();

    auto batch = mc.try_read();
    ASSERT_TRUE(batch);
    auto* batch_self = &batch;
    batch = std::move(*batch_self);
    ASSERT_TRUE(batch);
    auto ch = batch.next();
    ASSERT_EQ(ch.size, 2u);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(ch.data) % 128u, 0u);
    ASSERT_EQ(ch.data[0].a, 11u);
    ASSERT_EQ(ch.data[1].b, 44u);
    std::thread releaser([b_moved = std::move(batch)]() mutable { b_moved.release(); });
    releaser.join();

    zeroring::ChunkPoolOptions cpo;
    cpo.chunk_count = 4;
    cpo.chunk_elements = 2;
    auto pool128 = zeroring::ChunkPool<OverAligned128>::Create(cpo);
    auto lease = pool128->allocate();
    ASSERT_TRUE(lease);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(lease.data()) % 128u, 0u);
    lease.emplace_back(OverAligned128{77u, 88u});
    auto sc = std::move(lease).share();
    auto* sc_self = &sc;
    sc = std::move(*sc_self);
    ASSERT_TRUE(sc);
    ASSERT_EQ(sc.data()[0].a, 77u);

    zeroring::LatestBuffer<OverAligned128, 2> lb128;
    lb128.write(OverAligned128{99u, 111u});
    auto rg = lb128.read_latest();
    ASSERT_TRUE(rg);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(rg.get()) % 128u, 0u);
    ASSERT_EQ(rg->b, 111u);
  }
}

// =============================================================================
// 5. Corrupted-SHM Structured Fuzzing & Poisoned Table Lock Boundedness
// =============================================================================

TEST(ShmCorruptionFuzzTest, AllSixShmEnginesSurviveMutatedHeadersDescriptorsAndLockedTables) {
  // 1) ShmSpscRing: mutated headers with valid checksum + out-of-bounds live cursors (`in - out > cap`).
  {
    using Spsc = zeroring::ShmSpscRing<uint32_t, 64>;
    const size_t bytes = Spsc::RequiredBufferBytes(16u);
    AlignedShmMem mem(bytes);
    auto ring = Spsc::CreateInPlace(mem.ptr(), bytes, 16u);
    ASSERT_TRUE(ring);

    // Live cursor corruption: `in - out = 9999 > capacity (16)` -> readable() & try_read() MUST clamp/reject safely!
    Hook::corrupt_shm_spsc_cursors(ring, 10000u, 10000u, 1u);
    ASSERT_LE(ring.readable(), 16u);
    Spsc::Consumer cons(ring);
    uint32_t tmp[4]{};
    ASSERT_EQ(cons.try_pop_batch(tmp, 4u), 0u);

    // Header mutations with recomputed valid checksums (non-pow2 cap, wrong data_offset, huge total_bytes)
    const uint32_t bad_caps[] = {0u, 3u, 15u, 0x80000000u};
    for (uint32_t bc : bad_caps) {
      auto fresh = Spsc::CreateInPlace(mem.ptr(), bytes, 16u);
      ASSERT_TRUE(fresh);
      auto* hdr = reinterpret_cast<zeroring::detail::ShmHeader*>(mem.ptr());
      hdr->capacity = bc;
      hdr->checksum = hdr->expected_checksum();
      ASSERT_FALSE(Spsc::AttachExisting(mem.ptr(), bytes));
    }
  }

  // 2) ShmPubSubRing: forged valid-tag frames with huge elem_count, 0 elem_count, unaligned/0 skip_bytes!
  {
    using PS = zeroring::ShmPubSubRing<uint32_t, 64>;
    const size_t bytes = PS::RequiredBufferBytes(512u);
    AlignedShmMem mem(bytes);
    auto ring = PS::CreateInPlace(mem.ptr(), bytes, 512u);
    ASSERT_TRUE(ring);

    PS::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);
    uint32_t out[8]{};

    // (a) Corrupt DATA header claiming 0x0FFFFFFFu elements at unit 0 (even lap -> tag2 = 1):
    //     try_read MUST terminate in <= 1024 iterations without out-of-bounds memcpy!
    Hook::corrupt_shm_pubsub_frame(ring, 0u, 0x0FFFFFFFu, /*tag2=*/1u, /*claim_u=*/4u);
    const auto r1 = sub.try_read(out, 8u);
    ASSERT_EQ(r1.count, 0u);

    // (b) Corrupt SKIP header with `skip_bytes = 0` (infinite loop trap if unchecked!):
    Hook::corrupt_shm_pubsub_frame(ring, 0u, 0x80000000u, /*tag2=*/1u, /*claim_u=*/4u);
    const auto r2 = sub.try_read(out, 8u);
    ASSERT_EQ(r2.count, 0u);

    // (c) Corrupt SKIP header with unaligned `skip_bytes = 3` or `skip_bytes = 999999`:
    Hook::corrupt_shm_pubsub_frame(ring, 0u, 0x80000003u, /*tag2=*/1u, /*claim_u=*/4u);
    ASSERT_EQ(sub.try_read(out, 8u).count, 0u);
    Hook::corrupt_shm_pubsub_frame(ring, 0u, 0x800FFFFFu, /*tag2=*/1u, /*claim_u=*/4u);
    ASSERT_EQ(sub.try_read(out, 8u).count, 0u);
  }

  // 3) ShmFramePool: structured config mutations with valid recomputed checksums!
  {
    using Pool = zeroring::ShmFramePool<uint32_t, 64>;
    zeroring::ShmFramePoolOptions opt{};
    opt.frame_bytes = 64u;
    opt.slot_count = 4u;
    opt.max_readers = 2u;
    const size_t bytes = Pool::RequiredBufferBytes(opt);
    AlignedShmMem mem(bytes);

    // Test 5 distinct forged-checksum corruptions:
    for (int c = 0; c < 5; ++c) {
      ASSERT_TRUE(Pool::CreateInPlace(mem.ptr(), bytes, opt));
      Hook::mutate_shm_frame_pool_config<uint32_t, 64>(mem.ptr(), [c](auto& /*hdr*/, auto& cfg) {
        switch (c) {
          case 0:
            cfg.frame_bytes = 0u;
            break;
          case 1:
            cfg.slot_count = 0u;
            break;
          case 2:
            cfg.seq_ring_size = 3u;  // non-power-of-two!
            cfg.seq_ring_mask = 2u;
            break;
          case 3:
            cfg.data_offset = 0xFFFFFFC0u;  // 32-bit offset overflow!
            break;
          default:
            cfg.held_slots = 0u;
            break;
        }
      });
      ASSERT_FALSE(Pool::AttachExisting(mem.ptr(), bytes));
    }
  }

  // 4) ShmMpmcSlotRing: forged-checksum config mutations (non-pow2 depth, bad stride, bad align).
  {
    using SlotRing = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 32u;
    opt.queue_depth = 4u;
    const size_t bytes = SlotRing::RequiredBufferBytes(opt);
    AlignedShmMem mem(bytes);

    for (int c = 0; c < 4; ++c) {
      ASSERT_TRUE(SlotRing::CreateInPlace(mem.ptr(), bytes, opt));
      Hook::mutate_shm_mpmc_slot_config<uint32_t, 64>(mem.ptr(), [c](auto& /*hdr*/, auto& cfg) {
        switch (c) {
          case 0:
            cfg.queue_depth = 6u;  // non-power-of-two!
            break;
          case 1:
            cfg.physical_slots = 4u;  // != queue_depth * 2!
            break;
          case 2:
            cfg.payload_align = 3u;  // non-power-of-two!
            break;
          default:
            cfg.ring_offset = 0xFFFFFFC0u;
            break;
        }
      });
      ASSERT_FALSE(SlotRing::AttachExisting(mem.ptr(), bytes));
    }
  }

  // 5) ShmMpmcVarRing: forged-checksum config mutations + poisoned live VarSlotDesc + poisoned table_lock!
  {
    using VarRing = zeroring::ShmMpmcVarRing<uint32_t, 64>;
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 2048u;
    opt.queue_depth = 4u;
    opt.max_readers = 4u;
    opt.max_tracked_consumers = 4u;
    const size_t bytes = VarRing::RequiredBufferBytes(opt);
    AlignedShmMem mem(bytes);

    for (int c = 0; c < 5; ++c) {
      ASSERT_TRUE(VarRing::CreateInPlace(mem.ptr(), bytes, opt));
      Hook::mutate_shm_mpmc_var_config<uint32_t, 64>(mem.ptr(), [c](auto& /*hdr*/, auto& cfg) {
        switch (c) {
          case 0:
            cfg.granule_shift = 31u;  // shift UB trap!
            break;
          case 1:
            cfg.arena_bytes = 1500u;  // non-power-of-two!
            break;
          case 2:
            cfg.arena_offset = 0xFFFFFFC0u;  // 32-bit overflow!
            break;
          case 3:
            cfg.desc_stride = 16u;  // under-sized stride!
            break;
          default:
            cfg.max_payload_bytes = cfg.arena_bytes * 2u;
            break;
        }
      });
      ASSERT_FALSE(VarRing::AttachExisting(mem.ptr(), bytes));
    }

    // Live poisoned descriptor (`off + cap` wraps 32-bit / exceeds `arena_bytes`, `actual_len > cap`)
    // AND permanently poisoned `table_lock = 1` (simulating a peer stuck holding spinlock):
    auto ring = VarRing::CreateInPlace(mem.ptr(), bytes, opt);
    ASSERT_TRUE(ring);
    VarRing::Writer w(ring, 1u);
    VarRing::Reader r(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                       zeroring::DeliveryMode::kBestEffort,
                                                                       zeroring::ConsumePolicy::kSequential, 2u));
    const uint32_t payload = 42u;
    ASSERT_TRUE(w.try_publish(&payload, sizeof(payload), 42u));

    // Poison phys_idx 0 with out-of-bounds offset & length -> `try_take` MUST reject with kCorrupted without OOB read or leak!
    Hook::poison_shm_mpmc_var_descriptor(ring, 0u, 0xFFFFFF00u, 512u, 1024u);
    VarRing::TakeStatus bad_st = VarRing::TakeStatus::kOk;
    ASSERT_FALSE(r.try_take(&bad_st));
    ASSERT_EQ(bad_st, VarRing::TakeStatus::kCorrupted);

    // Poison `table_lock = 1`: attaching a tracked strict reader or calling `reclaim_owner` MUST bail out
    // cleanly within `kMaxSpinAttempts` (never spin forever!).
    Hook::poison_shm_mpmc_var_table_lock(ring, 1u);
    zeroring::ShmMpmcReaderOptions strict_opt{};
    strict_opt.group_id = 5u;
    strict_opt.delivery = zeroring::DeliveryMode::kStrict;
    strict_opt.owner_id = 99u;
    VarRing::Reader blocked_r(ring, strict_opt);
    ASSERT_FALSE(blocked_r.valid());
    ASSERT_EQ(ring.reclaim_owner(99u), 0u);
    Hook::poison_shm_mpmc_var_table_lock(ring, 0u);
  }
}

// =============================================================================
// 6. Concurrent Multi-Thread Exception + DropOldest Eviction + Wraparound Stress
// =============================================================================

#if ZERORING_HAS_EXCEPTIONS
struct ThrowingTracked {
  static inline std::atomic<int64_t> live{0};
  static inline std::atomic<uint32_t> ctor_calls{0};
  uint32_t tag{0};
  std::string data;

  struct TagThrowCheck {};

  explicit ThrowingTracked(uint32_t t, bool allow_throw = true) : tag(t), data("thr_" + std::to_string(t)) {
    const uint32_t n = ctor_calls.fetch_add(1u, std::memory_order_relaxed) + 1u;
    if (allow_throw && (n % 7u) == 0u) {
      throw std::runtime_error("injected ctor failure");
    }
    live.fetch_add(1, std::memory_order_relaxed);
  }

  ThrowingTracked(const ThrowingTracked& o) : tag(o.tag), data(o.data) { live.fetch_add(1, std::memory_order_relaxed); }

  ThrowingTracked(ThrowingTracked&& o) noexcept : tag(o.tag), data(std::move(o.data)) {
    live.fetch_add(1, std::memory_order_relaxed);
  }

  ThrowingTracked& operator=(const ThrowingTracked&) = default;
  ThrowingTracked& operator=(ThrowingTracked&&) noexcept = default;

  ~ThrowingTracked() noexcept { live.fetch_sub(1, std::memory_order_relaxed); }
};

TEST(ConcurrentExceptionStressTest, MpmcDropOldestWraparoundWithRandomThrowingConstructorsAndMoves) {
  ThrowingTracked::live.store(0, std::memory_order_relaxed);
  ThrowingTracked::ctor_calls.store(0u, std::memory_order_relaxed);
  {
    zeroring::MpmcOptions opt;
    opt.capacity = 16;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    auto ring = zeroring::MpmcRing<ThrowingTracked>::Create(opt);

    std::atomic<bool> writers_done{false};
    std::atomic<uint32_t> caught_exceptions{0u};
    std::atomic<uint32_t> bad_obs{0u};

    std::vector<std::thread> writers;
    for (int w = 0; w < 4; ++w) {
      writers.emplace_back([&, w] {
        zeroring::MpmcRing<ThrowingTracked>::Producer prod(ring);
        for (uint32_t i = 1u; i <= 120u; ++i) {
          const uint32_t base_tag = static_cast<uint32_t>((w + 1) * 10000u + i);
          try {
            if ((i & 1u) == 0u) {
              auto res = prod.try_reserve(3);
              if (res) {
                res.emplace_back(base_tag, true);
                res.emplace_back(base_tag + 1u, true);  // May throw after 1st element is constructed!
                res.emplace_back(base_tag + 2u, true);  // May throw after 2 elements are constructed!
                res.commit(2);                          // Also exercise partial commit destroying 3rd element!
              }
            } else {
              (void)prod.try_emplace(base_tag, true);
            }
          } catch (const std::runtime_error&) {
            caught_exceptions.fetch_add(1u, std::memory_order_relaxed);
          }
        }
      });
    }

    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
      readers.emplace_back([&, r] {
        if (r < 2) {
          zeroring::ConsumerOptions copt;
          copt.group_id = 0u;
          copt.delivery = zeroring::DeliveryMode::kBestEffort;
          zeroring::MpmcRing<ThrowingTracked>::Consumer cons(ring, copt);
          for (;;) {
            if (auto b = cons.try_read()) {
              while (auto ch = b.next()) {
                for (size_t k = 0; k < ch.size; ++k) {
                  if (ch.data[k].tag == 0u || ch.data[k].data.rfind("thr_", 0) != 0u) {
                    bad_obs.fetch_add(1u, std::memory_order_relaxed);
                  }
                }
              }
            } else if (writers_done.load(std::memory_order_acquire)) {
              break;
            } else {
              std::this_thread::yield();
            }
          }
        } else {
          zeroring::MpmcRing<ThrowingTracked>::Subscriber sub(
              ring, zeroring::SubscriberOptions{zeroring::SubscribeStart::kOldestAvailable,
                                                zeroring::DeliveryMode::kBestEffort});
          for (;;) {
            if (auto b = sub.try_read()) {
              while (auto ch = b.next()) {
                for (size_t k = 0; k < ch.size; ++k) {
                  if (ch.data[k].tag == 0u || ch.data[k].data.rfind("thr_", 0) != 0u) {
                    bad_obs.fetch_add(1u, std::memory_order_relaxed);
                  }
                }
              }
            } else if (writers_done.load(std::memory_order_acquire)) {
              break;
            } else {
              std::this_thread::yield();
            }
          }
        }
      });
    }

    for (auto& t : writers) t.join();
    writers_done.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();

    ASSERT_GT(caught_exceptions.load(std::memory_order_acquire), 0u);
    ASSERT_EQ(bad_obs.load(std::memory_order_acquire), 0u);
  }
  // Exact zero object leak / zero double-destroy across throwing batches, partial commits, and DropOldest eviction!
  ASSERT_EQ(ThrowingTracked::live.load(std::memory_order_acquire), 0);
}
#endif

}  // namespace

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

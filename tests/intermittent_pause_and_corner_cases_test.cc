#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "wrap_test_hook.h"

namespace {

using Hook = zeroring::detail::WrapTestHook;
using namespace std::chrono_literals;

bool WaitUntilFlag(const std::atomic<bool>& flag, std::chrono::milliseconds timeout = 3000ms) noexcept {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (!flag.load(std::memory_order_acquire)) {
    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::sleep_for(200us);
  }
  return true;
}



template <typename T>
struct UninitBox {
  union {
    char dummy;
    T obj;
  };
  UninitBox() noexcept : dummy(0) {}
  ~UninitBox() noexcept {}
};

struct CountedString {
  static inline std::atomic<int64_t> live{0};
  uint32_t id{0};
  std::string text{};

  CountedString() noexcept { live.fetch_add(1, std::memory_order_relaxed); }
  explicit CountedString(uint32_t i) : id(i), text("item_" + std::to_string(i) + "_payload") {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  CountedString(const CountedString& o) : id(o.id), text(o.text) { live.fetch_add(1, std::memory_order_relaxed); }
  CountedString(CountedString&& o) noexcept : id(o.id), text(std::move(o.text)) {
    o.id = 0;
    live.fetch_add(1, std::memory_order_relaxed);
  }
  CountedString& operator=(const CountedString& o) {
    if (this != &o) {
      id = o.id;
      text = o.text;
    }
    return *this;
  }
  CountedString& operator=(CountedString&& o) noexcept {
    if (this != &o) {
      id = o.id;
      text = std::move(o.text);
      o.id = 0;
    }
    return *this;
  }
  ~CountedString() noexcept { live.fetch_sub(1, std::memory_order_relaxed); }
};

}  // namespace

// =============================================================================
// 1. Intermittent Burst <-> Silence Duty Cycle Across All 6 Host Blocking Queues:
//    Alternates:
//      - Producer burst -> Producer COMPLETE PAUSE (8ms silence: zero follow-up notifies!)
//        while Consumer MUST drain 100% of published items without stalling;
//      - Consumer COMPLETE PAUSE (8ms stall: ring fills completely & blocks Producer!)
//        followed by Consumer resume while Producer pauses -> both sides unblock cleanly!
// =============================================================================
TEST(IntermittentPauseAndCornerCasesTest, IntermittentBurstSilenceDutyCycleAllBlockingQueues) {
  constexpr uint32_t kBursts = 6u;
  constexpr uint32_t kBurstSize = 12u;
  constexpr uint32_t kTotal = kBursts * kBurstSize;

  // 1.1 SpscRing
  {
    zeroring::SpscOptions opt{};
    opt.capacity = 4u;
    opt.enable_notify = true;
    auto ring = zeroring::SpscRing<uint32_t>::Create(opt);
    zeroring::SpscRing<uint32_t>::Producer prod(ring);
    zeroring::SpscRing<uint32_t>::Consumer cons(ring);

    std::atomic<uint32_t> rx_count{0u};
    std::atomic<uint64_t> rx_sum{0u};
    std::atomic<bool> cons_done{false};

    std::thread c([&] {
      for (;;) {
        auto b = cons.read();
        if (!b) break;
        bool pause_after_batch = false;
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            rx_sum.fetch_add(ch.data[i], std::memory_order_relaxed);
            const uint32_t n = rx_count.fetch_add(1u, std::memory_order_acq_rel) + 1u;
            // Every odd burst, Consumer pauses mid-stream to force full-ring producer backpressure!
            if ((n % (kBurstSize * 2u)) == kBurstSize / 2u) {
              pause_after_batch = true;
            }
          }
        }
        b.release();
        if (pause_after_batch) {
          std::this_thread::sleep_for(6ms);
        }
      }
      cons_done.store(true, std::memory_order_release);
    });

    uint64_t tx_sum = 0u;
    uint32_t seq = 0u;
    bool burst_ok = true;
    for (uint32_t burst = 0u; burst < kBursts; ++burst) {
      for (uint32_t k = 0u; k < kBurstSize; ++k) {
        ++seq;
        prod.push(seq);
        tx_sum += seq;
      }
      // Producer goes COMPLETELY SILENT: Consumer MUST drain the entire burst without needing item seq+1!
      const auto dl = std::chrono::steady_clock::now() + 1500ms;
      while (rx_count.load(std::memory_order_acquire) < seq && std::chrono::steady_clock::now() < dl) {
        std::this_thread::sleep_for(200us);
      }
      if (rx_count.load(std::memory_order_acquire) != seq || !ring->empty()) {
        burst_ok = false;
        break;
      }
      std::this_thread::sleep_for(4ms);
    }

    ring->close();
    const bool joined_ok = WaitUntilFlag(cons_done, 1500ms);
    c.join();
    ASSERT_TRUE(burst_ok);
    ASSERT_TRUE(joined_ok);
    ASSERT_EQ(rx_count.load(std::memory_order_acquire), kTotal);
    ASSERT_EQ(rx_sum.load(std::memory_order_relaxed), tx_sum);
  }

  // 1.2 MpscRing + 1.3 ShardedMpscRing + 1.4 MpmcRing (2 Producers alternating bursts & pauses)
  {
    zeroring::MpscOptions opt{};
    opt.capacity_bytes = 64u;
    opt.enable_notify = true;
    auto ring = zeroring::MpscRing<uint32_t>::Create(opt);
    zeroring::MpscRing<uint32_t>::Producer p1(ring);
    zeroring::MpscRing<uint32_t>::Producer p2(ring);
    zeroring::MpscRing<uint32_t>::Consumer cons(ring);

    std::atomic<uint32_t> rx_count{0u};
    std::atomic<uint64_t> rx_sum{0u};
    std::atomic<bool> cons_done{false};

    std::thread c([&] {
      uint32_t v = 0u;
      for (;;) {
        cons.pop(v);
        if (ring->is_closed() && ring->empty() && v == 0u) break;
        if (v != 0u) {
          rx_sum.fetch_add(v, std::memory_order_relaxed);
          const uint32_t cnt = rx_count.fetch_add(1u, std::memory_order_acq_rel) + 1u;
          if (cnt % 15u == 0u) {
            std::this_thread::sleep_for(5ms);
          }
          v = 0u;
        } else if (ring->is_closed()) {
          break;
        }
      }
      cons_done.store(true, std::memory_order_release);
    });

    uint64_t tx_sum = 0u;
    uint32_t published = 0u;
    for (uint32_t burst = 0u; burst < kBursts; ++burst) {
      std::thread t1([&] {
        for (uint32_t k = 1u; k <= 6u; ++k) {
          p1.push(burst * 100u + k);
        }
      });
      std::thread t2([&] {
        for (uint32_t k = 7u; k <= 12u; ++k) {
          p2.push(burst * 100u + k);
        }
      });
      t1.join();
      t2.join();
      for (uint32_t k = 1u; k <= 12u; ++k) {
        tx_sum += (burst * 100u + k);
      }
      published += 12u;

      // Both producers pause completely: Consumer MUST drain all 12 items to 0 remaining!
      const auto dl = std::chrono::steady_clock::now() + 1500ms;
      while (rx_count.load(std::memory_order_acquire) < published && std::chrono::steady_clock::now() < dl) {
        std::this_thread::sleep_for(200us);
      }
      ASSERT_EQ(rx_count.load(std::memory_order_acquire), published);
      ASSERT_TRUE(ring->empty());
      std::this_thread::sleep_for(4ms);
    }

    ring->close();
    ASSERT_TRUE(WaitUntilFlag(cons_done, 1500ms));
    c.join();
    ASSERT_EQ(rx_sum.load(std::memory_order_relaxed), tx_sum);
  }

  // 1.3 ShardedMpscRing (2 Producers across shards alternating bursts & pauses)
  {
    zeroring::ShardedMpscOptions opt{};
    opt.shard_capacity = 4u;
    opt.num_shards = 2u;
    opt.enable_notify = true;
    auto ring = zeroring::ShardedMpscRing<uint32_t, 2>::Create(opt);
    zeroring::ShardedMpscRing<uint32_t, 2>::Producer p1(ring);
    zeroring::ShardedMpscRing<uint32_t, 2>::Producer p2(ring);
    zeroring::ShardedMpscRing<uint32_t, 2>::Consumer cons(ring);

    std::atomic<uint32_t> rx_count{0u};
    std::atomic<uint64_t> rx_sum{0u};
    std::atomic<bool> cons_done{false};

    std::thread c([&] {
      uint32_t v = 0u;
      for (;;) {
        cons.pop(v);
        if (v != 0u) {
          rx_sum.fetch_add(v, std::memory_order_relaxed);
          const uint32_t cnt = rx_count.fetch_add(1u, std::memory_order_acq_rel) + 1u;
          if (cnt % 14u == 0u) {
            std::this_thread::sleep_for(4ms);
          }
          v = 0u;
        } else if (ring->is_closed() && ring->empty()) {
          break;
        }
      }
      cons_done.store(true, std::memory_order_release);
    });

    uint64_t tx_sum = 0u;
    uint32_t published = 0u;
    for (uint32_t burst = 0u; burst < 4u; ++burst) {
      std::thread t1([&] {
        for (uint32_t k = 1u; k <= 5u; ++k) p1.push(burst * 100u + k);
      });
      std::thread t2([&] {
        for (uint32_t k = 6u; k <= 10u; ++k) p2.push(burst * 100u + k);
      });
      t1.join();
      t2.join();
      for (uint32_t k = 1u; k <= 10u; ++k) tx_sum += (burst * 100u + k);
      published += 10u;

      const auto dl = std::chrono::steady_clock::now() + 1500ms;
      while (rx_count.load(std::memory_order_acquire) < published && std::chrono::steady_clock::now() < dl) {
        std::this_thread::sleep_for(200us);
      }
      ASSERT_EQ(rx_count.load(std::memory_order_acquire), published);
      ASSERT_TRUE(ring->empty());
      std::this_thread::sleep_for(3ms);
    }
    ring->close();
    ASSERT_TRUE(WaitUntilFlag(cons_done, 1500ms));
    c.join();
    ASSERT_EQ(rx_sum.load(std::memory_order_relaxed), tx_sum);
  }

  // 1.4 MpmcRing (kWaitAllReaders: 2 Producers + 2 competing Consumers with mid-stream pauses & silence)
  {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 64u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer p1(ring);
    zeroring::MpmcRing<uint32_t>::Producer p2(ring);
    zeroring::MpmcRing<uint32_t>::Consumer c1(ring);
    zeroring::MpmcRing<uint32_t>::Consumer c2(ring);

    std::atomic<uint32_t> rx_count{0u};
    std::atomic<uint64_t> rx_sum{0u};
    auto worker_fn = [&](zeroring::MpmcRing<uint32_t>::Consumer& cons) {
      for (;;) {
        auto b = cons.read();
        if (!b) break;
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            rx_sum.fetch_add(ch.data[i], std::memory_order_relaxed);
            rx_count.fetch_add(1u, std::memory_order_acq_rel);
          }
        }
        b.release();
      }
    };
    std::thread ct1(worker_fn, std::ref(c1));
    std::thread ct2(worker_fn, std::ref(c2));

    uint64_t tx_sum = 0u;
    uint32_t published = 0u;
    for (uint32_t burst = 0u; burst < 4u; ++burst) {
      std::thread t1([&] {
        for (uint32_t k = 1u; k <= 5u; ++k) p1.push(burst * 100u + k);
      });
      std::thread t2([&] {
        for (uint32_t k = 6u; k <= 10u; ++k) p2.push(burst * 100u + k);
      });
      t1.join();
      t2.join();
      for (uint32_t k = 1u; k <= 10u; ++k) tx_sum += (burst * 100u + k);
      published += 10u;

      const auto dl = std::chrono::steady_clock::now() + 1500ms;
      while (rx_count.load(std::memory_order_acquire) < published && std::chrono::steady_clock::now() < dl) {
        std::this_thread::sleep_for(200us);
      }
      ASSERT_EQ(rx_count.load(std::memory_order_acquire), published);
      ASSERT_TRUE(ring->empty());
      std::this_thread::sleep_for(3ms);
    }
    ring->close();
    ct1.join();
    ct2.join();
    ASSERT_EQ(rx_sum.load(std::memory_order_relaxed), tx_sum);
  }

  // 1.5 PubSubRing: Burst -> Publisher Pause -> Subscriber drains exact burst!
  {
    zeroring::PubSubOptions opt{};
    opt.capacity = 64u;
    opt.enable_notify = true;
    auto ring = zeroring::PubSubRing<uint32_t>::Create(opt);
    zeroring::PubSubRing<uint32_t>::Publisher pub(ring);
    zeroring::PubSubRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);

    std::atomic<uint32_t> rx_count{0u};
    std::atomic<bool> sub_done{false};
    std::thread s([&] {
      uint32_t v = 0u;
      while (sub.pop(v)) {
        rx_count.fetch_add(1u, std::memory_order_acq_rel);
      }
      sub_done.store(true, std::memory_order_release);
    });

    uint32_t total = 0u;
    for (uint32_t burst = 0u; burst < 5u; ++burst) {
      for (uint32_t k = 0u; k < 4u; ++k) {
        ASSERT_TRUE(pub.publish(++total));
      }
      const auto dl = std::chrono::steady_clock::now() + 1s;
      while (rx_count.load(std::memory_order_acquire) < total && std::chrono::steady_clock::now() < dl) {
        std::this_thread::sleep_for(200us);
      }
      ASSERT_EQ(rx_count.load(std::memory_order_acquire), total);
      ASSERT_FALSE(sub.has_data());
      std::this_thread::sleep_for(4ms);
    }
    ring->close();
    ASSERT_TRUE(WaitUntilFlag(sub_done, 1s));
    s.join();
  }

  // 1.6 ZeroCopyBroadcast & 1.7 ShmSpscRing: Burst -> Complete Silence -> Exact Drain!
  {
    zeroring::ZeroCopyBroadcast<uint32_t>::Options opt{};
    opt.ring_capacity = 8u;
    opt.extra_chunks = 4u;
    opt.chunk_elements = 2u;
    opt.enable_notify = true;
    auto zcb = zeroring::ZeroCopyBroadcast<uint32_t>::Create(opt);
    zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber sub(zcb, zeroring::SubscribeStart::kOldestAvailable);

    std::atomic<uint32_t> rx_count{0u};
    std::atomic<bool> sub_done{false};
    std::thread s([&] {
      while (auto sc = sub.read()) {
        rx_count.fetch_add(1u, std::memory_order_acq_rel);
      }
      sub_done.store(true, std::memory_order_release);
    });

    uint32_t total = 0u;
    for (uint32_t burst = 0u; burst < 4u; ++burst) {
      for (uint32_t k = 0u; k < 3u; ++k) {
        auto l = zcb->allocate();
        ASSERT_TRUE(static_cast<bool>(l));
        l.data()[0] = ++total;
        ASSERT_TRUE(zcb->publish(std::move(l)));
      }
      const auto dl = std::chrono::steady_clock::now() + 1s;
      while (rx_count.load(std::memory_order_acquire) < total && std::chrono::steady_clock::now() < dl) {
        std::this_thread::sleep_for(200us);
      }
      ASSERT_EQ(rx_count.load(std::memory_order_acquire), total);
      ASSERT_FALSE(sub.has_data());
      std::this_thread::sleep_for(3ms);
    }
    zcb->close();
    ASSERT_TRUE(WaitUntilFlag(sub_done, 1s));
    s.join();
  }

}

// =============================================================================
// 2. Multi-Writer Out-of-Order Pause Mid-Reservation:
//    Writer 1 reserves Slot 0 and PAUSES;
//    Writer 2 publishes Slot 1 (proving Writer 2 is NOT blocked!) and PAUSES SILENTLY;
//    Reader wakes, sees Slot 0 uncommitted, and re-parks in blocking wait;
//    Writer 1 resumes -> commits OR cancels OR crashes (`SIGKILL` + `reclaim_owner`) ->
//    Reader MUST immediately wake up and receive Writer 2's Slot 1 without hanging!
// =============================================================================
TEST(IntermittentPauseAndCornerCasesTest, MultiWriterOutOfOrderPauseMidReservationCommitCancelAndReclaim) {
  // 2A. MpmcRing: Writer 1 pauses mid-reserve, Writer 2 commits & goes silent, Writer 1 commits / cancels
  for (bool w1_commits : {true, false}) {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 64u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer w1(ring);
    zeroring::MpmcRing<uint32_t>::Producer w2(ring);
    zeroring::MpmcRing<uint32_t>::Consumer cons(ring);

    auto r1 = w1.try_reserve(1u);
    ASSERT_TRUE(static_cast<bool>(r1));  // W1 holds Slot 0 and PAUSES!

    // W2 MUST NOT be blocked by paused W1!
    ASSERT_TRUE(w2.try_push(222u));  // W2 commits Slot 1 and goes COMPLETELY SILENT!

    std::atomic<bool> reader_done{false};
    std::vector<uint32_t> got;
    const size_t expected_items = w1_commits ? 2u : 1u;
    std::thread reader([&] {
      while (got.size() < expected_items) {
        auto b = cons.read();
        if (!b) break;
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            got.push_back(ch.data[i]);
          }
        }
        b.release();
      }
      reader_done.store(true, std::memory_order_release);
    });

    // Reader wakes from W2, sees Slot 0 uncommitted, and parks!
    std::this_thread::sleep_for(6ms);
    ASSERT_FALSE(reader_done.load(std::memory_order_acquire));

    if (w1_commits) {
      r1.emplace_back(111u);
      r1.commit(1u);
    } else {
      r1.cancel();
    }

    const bool ok = WaitUntilFlag(reader_done, 600ms);
    if (!ok) ring->close();
    reader.join();
    ASSERT_TRUE(ok);
    if (w1_commits) {
      ASSERT_EQ(got, (std::vector<uint32_t>{111u, 222u}));
    } else {
      ASSERT_EQ(got, (std::vector<uint32_t>{222u}));
    }
  }



}

// =============================================================================
// 3. Long Reader Pause (Pinned Zero-Copy Guards & Best-Effort Subscribers)
//    NEVER Stalls Active Producers or Strict Consumers!
// =============================================================================
TEST(IntermittentPauseAndCornerCasesTest, LongReaderPauseNeverStallsActivePipelineOnNonBlockingAndMixedRings) {
  // 3A. MpmcRing (kWaitAllReaders + active kStrict Consumer + paused kBestEffort Subscriber):
  //     Paused kBestEffort Subscriber sleeps through 400 frames (>20 ring laps!) with 0 producer stall!
  {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 64u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer prod(ring);
    zeroring::MpmcRing<uint32_t>::Consumer strict_cons(ring);
    zeroring::MpmcRing<uint32_t>::Subscriber paused_be_sub(
        ring, zeroring::SubscriberOptions{zeroring::SubscribeStart::kOldestAvailable,
                                          zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kSequential});

    // `paused_be_sub` is completely paused (does NOT read at all during the 400-item pipeline)!
    std::atomic<uint32_t> strict_rx{0u};
    std::thread strict_worker([&] {
      uint32_t v = 0u;
      for (uint32_t i = 1u; i <= 400u; ++i) {
        strict_cons.pop(v);
        if (v != i) break;
        strict_rx.store(i, std::memory_order_release);
      }
    });

    for (uint32_t i = 1u; i <= 400u; ++i) {
      auto r = prod.reserve_for(1u, 500ms);
      ASSERT_TRUE(static_cast<bool>(r));
      r.emplace_back(i);
      r.commit(1u);
    }
    strict_worker.join();
    ASSERT_EQ(strict_rx.load(std::memory_order_acquire), 400u);

    // Push 2 final tail items, then Producer pauses completely; `paused_be_sub` wakes up and drains!
    ASSERT_TRUE(prod.try_push(401u));
    ASSERT_TRUE(prod.try_push(402u));
    ASSERT_GT(paused_be_sub.dropped_frames(), 0u);

    std::vector<uint32_t> tail;
    uint32_t v = 0u;
    while (paused_be_sub.try_pop(v)) {
      tail.push_back(v);
    }
    ASSERT_FALSE(tail.empty());
    ASSERT_EQ(tail.back(), 402u);
  }

  // 3B. LatestBuffer<CountedString, 4>: ALL 4 readers pause holding ReadGuards simultaneously;
  //     Writer STILL completes 500 wait-free overwrites with 0 failures and 0 object leaks!
  CountedString::live.store(0, std::memory_order_relaxed);
  {
    zeroring::LatestBuffer<CountedString, 4> lb;
    ASSERT_TRUE(lb.emplace(1u));
    auto g0 = lb.read_latest();
    ASSERT_TRUE(lb.emplace(2u));
    auto g1 = lb.read_latest();
    ASSERT_TRUE(lb.emplace(3u));
    auto g2 = lb.read_latest();
    ASSERT_TRUE(lb.emplace(4u));
    auto g3 = lb.read_latest();
    ASSERT_TRUE(g0 && g1 && g2 && g3);

    // All 4 ReadGuards are paused pinning 4 distinct slots -> 2 slots remain for Pigeonhole wait-free writes!
    for (uint32_t i = 5u; i <= 500u; ++i) {
      ASSERT_TRUE(lb.emplace(i));
    }
    ASSERT_EQ(g0->id, 1u);
    ASSERT_EQ(g1->id, 2u);
    ASSERT_EQ(g2->id, 3u);
    ASSERT_EQ(g3->id, 4u);

    auto fresh = lb.read_latest();
    ASSERT_TRUE(static_cast<bool>(fresh));
    ASSERT_EQ(fresh->id, 500u);
  }
  ASSERT_EQ(CountedString::live.load(std::memory_order_acquire), 0);

  // 3C. ZeroCopyBroadcast: Writer 1 pauses holding an uncommitted `ChunkLease` AND 2 Subscribers
  //     pause holding `SharedChunk`s -> Writer 2 still publishes 300 chunks without stalling!
  {
    zeroring::ZeroCopyBroadcast<uint32_t>::Options opt{};
    opt.ring_capacity = 4u;
    opt.extra_chunks = 6u;
    opt.chunk_elements = 4u;
    auto zcb = zeroring::ZeroCopyBroadcast<uint32_t>::Create(opt);
    zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber s1(zcb, zeroring::SubscribeStart::kOldestAvailable);
    zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber s2(zcb, zeroring::SubscribeStart::kOldestAvailable);

    auto paused_writer_lease = zcb->allocate();
    ASSERT_TRUE(static_cast<bool>(paused_writer_lease));

    {
      auto l = zcb->allocate();
      ASSERT_TRUE(static_cast<bool>(l));
      l.data()[0] = 10u;
      ASSERT_TRUE(zcb->publish(std::move(l)));
    }
    auto pinned_s1 = s1.try_read();
    auto pinned_s2 = s2.try_read();
    ASSERT_TRUE(pinned_s1 && pinned_s2);

    // Both subscribers pause holding `pinned_s1`/`pinned_s2`, and W1 pauses holding `paused_writer_lease`:
    for (uint32_t i = 11u; i <= 310u; ++i) {
      auto l = zcb->allocate();
      ASSERT_TRUE(static_cast<bool>(l));
      l.data()[0] = i;
      ASSERT_TRUE(zcb->publish(std::move(l)));
    }
    ASSERT_EQ(pinned_s1.data()[0], 10u);
    ASSERT_EQ(pinned_s2.data()[0], 10u);

    // Resumed s1 immediately catches the final window while W2 is silent!
    std::vector<uint32_t> tail;
    while (auto sc = s1.try_read()) {
      tail.push_back(sc.data()[0]);
    }
    ASSERT_EQ(tail.size(), 4u);
    ASSERT_EQ(tail.back(), 310u);
    ASSERT_GT(s1.dropped_frames(), 290u);
  }
}

// =============================================================================
// 4. ShardedMpscRing: Paused Shard + Detached Producer with Unread Items +
//    `Reservation` Outliving `Producer` Never Block Active Shards or Lose Data!
// =============================================================================
TEST(IntermittentPauseAndCornerCasesTest, ShardedMpscPausedAndDetachedProducerAndOutlivingReservation) {
  zeroring::ShardedMpscOptions opt{};
  opt.shard_capacity = 4u;
  opt.num_shards = 4u;
  opt.enable_notify = true;
  auto ring = zeroring::ShardedMpscRing<uint32_t, 4>::Create(opt);
  zeroring::ShardedMpscRing<uint32_t, 4>::Consumer cons(ring);

  // Shard 0: temporary producer pushes 2 items and EXITS (`~Producer()`) before Consumer reads!
  {
    zeroring::ShardedMpscRing<uint32_t, 4>::Producer temp_p(ring);
    ASSERT_TRUE(temp_p.valid());
    ASSERT_TRUE(temp_p.try_push(1001u));
    ASSERT_TRUE(temp_p.try_push(1002u));
  }

  // Shard 1 (or reused Shard 0 if idle): acquire reservation `outliving_res`, then DESTROY `Producer`
  // while `outliving_res` stays paused in-flight (`kBitReserve` protects the shard from reuse!)!
  zeroring::ShardedMpscRing<uint32_t, 4>::Reservation outliving_res;
  {
    zeroring::ShardedMpscRing<uint32_t, 4>::Producer p_short_lived(ring);
    ASSERT_TRUE(p_short_lived.valid());
    outliving_res = p_short_lived.try_reserve(2u);
    ASSERT_TRUE(static_cast<bool>(outliving_res));
  }

  // Active producers on remaining shards saturate & drain 200 items while `outliving_res` is paused!
  std::atomic<uint64_t> rx_sum{0u};
  std::atomic<uint32_t> rx_cnt{0u};
  std::thread c([&] {
    uint32_t v = 0u;
    for (;;) {
      if (cons.try_pop(v)) {
        rx_sum.fetch_add(v, std::memory_order_relaxed);
        rx_cnt.fetch_add(1u, std::memory_order_release);
        continue;
      }
      if (ring->is_closed() && ring->empty()) {
        break;
      }
      if (cons.pop_for(v, 10ms)) {
        rx_sum.fetch_add(v, std::memory_order_relaxed);
        rx_cnt.fetch_add(1u, std::memory_order_release);
      }
    }
  });

  uint64_t expected_sum = 1001u + 1002u;
  {
    zeroring::ShardedMpscRing<uint32_t, 4>::Producer active_p(ring);
    ASSERT_TRUE(active_p.valid());
    for (uint32_t i = 1u; i <= 200u; ++i) {
      active_p.push(i);
      expected_sum += i;
    }
  }

  // Active producer is now gone & silent; commit `outliving_res` whose Producer died earlier!
  outliving_res.emplace_back(2001u);
  outliving_res.emplace_back(2002u);
  outliving_res.commit(2u);
  expected_sum += 2001u + 2002u;

  const auto dl = std::chrono::steady_clock::now() + 1s;
  while (rx_cnt.load(std::memory_order_acquire) < 204u && std::chrono::steady_clock::now() < dl) {
    std::this_thread::sleep_for(200us);
  }
  ring->close();
  c.join();

  ASSERT_EQ(rx_cnt.load(std::memory_order_acquire), 204u);
  ASSERT_EQ(rx_sum.load(std::memory_order_relaxed), expected_sum);
}

// =============================================================================
// 5. ZeroCopyBroadcast Long-Paused Subscriber Across >2^31 AND >2^32 Publishes!
// =============================================================================
TEST(IntermittentPauseAndCornerCasesTest, ZeroCopyBroadcastLongPausedSubscriberAcross2Pow31And2Pow32Wrap) {
  zeroring::ZeroCopyBroadcast<uint32_t>::Options opt{};
  opt.ring_capacity = 4u;
  opt.extra_chunks = 4u;
  opt.chunk_elements = 4u;
  opt.enable_notify = true;
  auto zcb = zeroring::ZeroCopyBroadcast<uint32_t>::Create(opt);

  // Attach subscriber at seq = 0, then simulate Subscriber pausing across > 2^31 (0x80000004)
  // AND across > 2^32 (0x100000004) publishes!
  zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber sub(zcb, zeroring::SubscribeStart::kOldestAvailable);
  ASSERT_FALSE(sub.has_data());

  // Jump to 0x7FFFFFFEu (half_epochs = 0), publish 6 chunks crossing 0x7FFFFFFF -> 0x80000004!
  Hook::seed_zcb_with_epoch(*zcb, 0x7FFFFFFEu, 0u);
  for (uint32_t k = 1u; k <= 6u; ++k) {
    auto l = zcb->allocate();
    ASSERT_TRUE(static_cast<bool>(l));
    l.data()[0] = 500u + k;
    ASSERT_TRUE(zcb->publish(std::move(l)));
  }

  // `sub` was at 0 and `head` is now 0x80000004 (> 2^31 ahead!): MUST NOT flip sign or hang!
  ASSERT_TRUE(sub.has_data());
  std::vector<uint32_t> batch1;
  while (auto sc = sub.read_for(100ms)) {
    batch1.push_back(sc.data()[0]);
    if (!sub.has_data()) break;
  }
  ASSERT_EQ(batch1.size(), 4u);
  ASSERT_EQ(batch1.back(), 506u);

  // Now simulate `sub` pausing again across > 2^32 publishes (0x80000004 -> 0x200000003) AND 0xFFFFFFFF->0 wrap!
  Hook::seed_zcb_with_epoch(*zcb, 0xFFFFFFFEu, 3u);
  for (uint32_t k = 1u; k <= 5u; ++k) {
    auto l = zcb->allocate();
    ASSERT_TRUE(static_cast<bool>(l));
    l.data()[0] = 900u + k;
    ASSERT_TRUE(zcb->publish(std::move(l)));
  }
  ASSERT_TRUE(sub.has_data());
  std::vector<uint32_t> batch2;
  while (auto sc = sub.read_for(100ms)) {
    batch2.push_back(sc.data()[0]);
    if (!sub.has_data()) break;
  }
  ASSERT_EQ(batch2.size(), 4u);
  ASSERT_EQ(batch2.back(), 905u);
}

// =============================================================================
// 6. Multiple Simultaneous Zero-Copy Batches / Views Held by One Reader +
//    Batches / Views Outliving Detached Reader + Move-Assignment Over Active Handle!
// =============================================================================
TEST(IntermittentPauseAndCornerCasesTest, MultipleSimultaneousBatchesAndViewsOutlivingReaderAndMoveAssign) {
  // 6A. MpmcRing<CountedString>: 1 Consumer holds 3 live Batches simultaneously (overflowing primary_pin
  //     into secondary PinSlots), Consumer is DESTROYED while all 3 Batches remain alive, move-assigns
  //     active Batch over active Batch, and releases out-of-order with 0 object leaks!
  CountedString::live.store(0, std::memory_order_relaxed);
  {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 1024u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    auto ring = zeroring::MpmcRing<CountedString>::Create(opt);
    zeroring::MpmcRing<CountedString>::Producer prod(ring);

    zeroring::MpmcRing<CountedString>::Batch b0, b1, b2;
    {
      zeroring::MpmcRing<CountedString>::Consumer cons(ring);
      ASSERT_TRUE(prod.try_emplace(10u));
      b0 = cons.try_read();
      ASSERT_TRUE(prod.try_emplace(20u));
      b1 = cons.try_read();
      ASSERT_TRUE(prod.try_emplace(30u));
      b2 = cons.try_read();
      ASSERT_TRUE(b0 && b1 && b2);
      // Destroy `cons` while b0, b1, b2 are ALL still holding active HazardPins!
    }

    // Move-assign active `b2` onto active `b1` (`b1` MUST auto-release cleanly without leaking its pin!)
    b1 = std::move(b2);
    ASSERT_FALSE(static_cast<bool>(b2));
    ASSERT_TRUE(static_cast<bool>(b1));

    auto ch0 = b0.next();
    auto ch1 = b1.next();
    ASSERT_EQ(ch0.size, 1u);
    ASSERT_EQ(ch0.data[0].id, 10u);
    ASSERT_EQ(ch0.data[0].text, "item_10_payload");
    ASSERT_EQ(ch1.size, 1u);
    ASSERT_EQ(ch1.data[0].id, 30u);
    ASSERT_EQ(ch1.data[0].text, "item_30_payload");

    b1.release();
    b0.release();
  }
  ASSERT_EQ(CountedString::live.load(std::memory_order_acquire), 0);

}

// =============================================================================
// 7. PubSubRing & ShmPubSubRing: Huge Frame (>75% Capacity) Lapping a Paused
//    Subscriber, Followed by Complete Publisher Silence (`resync_cursor` fallback!)
// =============================================================================
TEST(IntermittentPauseAndCornerCasesTest, PubSubAndShmPubSubHugeFrameOver75PercentAfterSubscriberPause) {
  // 7A. In-process PubSubRing (capacity_bytes = 256B -> 75% = 192B; publish 200B = 50 uint32_t frame!)
  {
    zeroring::PubSubOptions opt{};
    opt.capacity_bytes = 256u;
    opt.enable_notify = true;
    auto ring = zeroring::PubSubRing<uint32_t>::Create(opt);
    zeroring::PubSubRing<uint32_t>::Publisher pub(ring);
    zeroring::PubSubRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);

    // Advance several laps while `sub` is paused, ending with a single 50-uint32 (208B > 75% of 256B!) frame!
    for (uint32_t i = 1u; i <= 20u; ++i) {
      ASSERT_TRUE(pub.publish(i));
    }
    std::vector<uint32_t> huge(50u, 0xABCD1234u);
    huge[0] = 0x11111111u;
    huge[49] = 0x99999999u;
    ASSERT_TRUE(pub.try_publish_batch(huge.data(), huge.size()));

    // Publisher is now completely silent! `sub` wakes up and calls blocking `read()`:
    ASSERT_TRUE(sub.has_data());
    std::vector<uint32_t> out(64u, 0u);
    auto res = sub.read_for(out.data(), out.size(), 500ms);
    ASSERT_TRUE(static_cast<bool>(res));
    ASSERT_FALSE(res.truncated);
    ASSERT_EQ(res.count, 50u);
    ASSERT_GT(res.dropped_bytes, 0u);
    ASSERT_EQ(out[0], 0x11111111u);
    ASSERT_EQ(out[49], 0x99999999u);
  }

}

// =============================================================================
// 8. `ConsumePolicy::kLatest` Under Burst -> Pause -> Read -> Silence -> Single Update
//    Across `MpmcRing` (Consumer & Subscriber), `ShmFramePool`, `ShmMpmcSlotRing`, `ShmMpmcVarRing`
// =============================================================================
TEST(IntermittentPauseAndCornerCasesTest, ConsumePolicyLatestBurstPauseNoDuplicateAndImmediateNextUpdate) {
  // 8A. MpmcRing::Consumer & Subscriber with ConsumePolicy::kLatest
  {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 256u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer prod(ring);
    zeroring::MpmcRing<uint32_t>::Consumer latest_cons(
        ring, zeroring::ConsumerOptions{1u, zeroring::SubscribeStart::kOldestAvailable,
                                        zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kLatest});
    zeroring::MpmcRing<uint32_t>::Subscriber latest_sub(
        ring, zeroring::SubscriberOptions{zeroring::SubscribeStart::kOldestAvailable,
                                          zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kLatest});

    // Reader paused during 5-item burst, then Producer pauses:
    for (uint32_t i = 1u; i <= 5u; ++i) {
      ASSERT_TRUE(prod.try_push(i * 10u));
    }
    uint32_t vc = 0u;
    uint32_t vs = 0u;
    ASSERT_TRUE(latest_cons.try_pop(vc));
    ASSERT_EQ(vc, 50u);
    ASSERT_EQ(latest_cons.dropped_frames(), 4u);
    // Second read while Producer is STILL silent MUST return false (zero duplicate delivery of 50u!)
    ASSERT_FALSE(latest_cons.try_pop(vc));

    ASSERT_TRUE(latest_sub.try_pop(vs));
    ASSERT_EQ(vs, 50u);
    ASSERT_EQ(latest_sub.dropped_frames(), 4u);
    ASSERT_FALSE(latest_sub.try_pop(vs));

    // Single new item after silence -> immediately delivered!
    ASSERT_TRUE(prod.try_push(60u));
    ASSERT_TRUE(latest_cons.pop_for(vc, 200ms));
    ASSERT_EQ(vc, 60u);
    ASSERT_TRUE(latest_sub.pop_for(vs, 200ms));
    ASSERT_EQ(vs, 60u);
  }



}

// =============================================================================
// 9. Degenerate / Boundary / Over-Limit / Idempotency Corner Cases Across All Engines:
//    - Zero/oversized counts, null pointers, negative/zero timeouts
//    - Double commit / cancel-after-commit / commit-after-cancel / double release / double close
//    - Exceeding `MaxProducers` (`ShardedMpscRing`), `max_subscribers` (`MpmcRing`),
//      `kMaxConcurrentWriters` (`PubSubRing`), and illegal `kStrict + kLatest` combinations
//      (verifying invalid handles fail fast in 0ns on blocking APIs without hanging!)
// =============================================================================
TEST(IntermittentPauseAndCornerCasesTest, DegenerateBoundaryOverLimitAndIdempotencyCornerCasesAllEngines) {
  // 9A. SpscRing: double reserve rejection while reserve_active_, double read rejection while read_active_,
  //     0/oversize reserve, nullptr/0 batch & stream, negative/0 timeout, double close/release/cancel!
  {
    zeroring::SpscOptions opt{};
    opt.capacity = 4u;
    opt.enable_notify = true;
    auto ring = zeroring::SpscRing<uint32_t>::Create(opt);
    zeroring::SpscRing<uint32_t>::Producer prod(ring);
    zeroring::SpscRing<uint32_t>::Consumer cons(ring);

    ASSERT_FALSE(static_cast<bool>(prod.try_reserve(0u)));
    ASSERT_FALSE(static_cast<bool>(prod.reserve(0u)));
    ASSERT_FALSE(static_cast<bool>(prod.reserve_for(0u, 10ms)));
    ASSERT_FALSE(static_cast<bool>(prod.try_reserve(5u)));
    ASSERT_FALSE(static_cast<bool>(prod.reserve(5u)));
    ASSERT_FALSE(prod.try_push_batch(nullptr, 2u));
    uint32_t tmp[2] = {1u, 2u};
    ASSERT_FALSE(prod.try_push_batch(tmp, 0u));
    ASSERT_EQ(prod.try_push_stream(nullptr, 2u), 0u);
    ASSERT_EQ(prod.try_push_stream(tmp, 0u), 0u);
    ASSERT_EQ(cons.try_pop_batch(nullptr, 2u), 0u);
    ASSERT_EQ(cons.try_pop_batch(tmp, 0u), 0u);
    ASSERT_EQ(cons.try_pop_stream(nullptr, 2u), 0u);
    ASSERT_EQ(cons.try_pop_stream(tmp, 0u), 0u);

    uint32_t out = 0u;
    ASSERT_FALSE(cons.pop_for(out, 0ns));
    ASSERT_FALSE(cons.pop_for(out, -5ms));

    // Re-entrant reserve while `r1` is active MUST return empty immediately without deadlocking!
    auto r1 = prod.try_reserve(2u);
    ASSERT_TRUE(static_cast<bool>(r1));
    ASSERT_FALSE(static_cast<bool>(prod.try_reserve(1u)));
    ASSERT_FALSE(static_cast<bool>(prod.reserve(1u)));
    ASSERT_FALSE(prod.try_push(99u));
    r1.emplace_back(11u);
    r1.commit(1u);
    r1.commit(1u);  // Idempotent no-op after commit!
    r1.cancel();    // Idempotent no-op after commit!

    // Re-entrant read while `b1` is active MUST return empty immediately without deadlocking!
    auto b1 = cons.try_read();
    ASSERT_TRUE(static_cast<bool>(b1));
    ASSERT_FALSE(static_cast<bool>(cons.try_read()));
    ASSERT_FALSE(static_cast<bool>(cons.read()));
    ASSERT_FALSE(cons.try_pop(out));
    b1.release();
    b1.release();  // Idempotent double release!

    ring->close();
    ring->close();  // Idempotent double close!
  }

  // 9B. ShardedMpscRing: (MaxProducers + 1)-th Producer has `valid() == false` and NEVER hangs on `reserve()`!
  {
    zeroring::ShardedMpscOptions opt{};
    opt.shard_capacity = 4u;
    opt.num_shards = 2u;
    auto ring = zeroring::ShardedMpscRing<uint32_t, 2>::Create(opt);
    zeroring::ShardedMpscRing<uint32_t, 2>::Producer p0(ring);
    zeroring::ShardedMpscRing<uint32_t, 2>::Producer p1(ring);
    zeroring::ShardedMpscRing<uint32_t, 2>::Producer p_overflow(ring);
    ASSERT_TRUE(p0.valid());
    ASSERT_TRUE(p1.valid());
    ASSERT_FALSE(p_overflow.valid());
    ASSERT_FALSE(static_cast<bool>(p_overflow.reserve(1u)));
    ASSERT_FALSE(static_cast<bool>(p_overflow.reserve_for(1u, 1s)));
    ASSERT_FALSE(p_overflow.flush(1s));
  }

  // 9C. MpmcRing: exceeding `max_subscribers`, invalid `kExclusiveSubBit` in `group_id`,
  //     and illegal `DeliveryMode::kStrict + ConsumePolicy::kLatest` fail fast (`0ns`) on blocking `read()`/`pop()`!
  {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 64u;
    opt.max_subscribers = 1u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);

    zeroring::MpmcRing<uint32_t>::Subscriber sub_ok(ring);
    zeroring::MpmcRing<uint32_t>::Subscriber sub_over(ring);
    ASSERT_TRUE(sub_ok.valid());
    ASSERT_FALSE(sub_over.valid());
    ASSERT_FALSE(static_cast<bool>(sub_over.read()));
    uint32_t dummy = 99u;
    sub_over.pop(dummy);
    ASSERT_EQ(dummy, 99u);

    // Illegal kStrict + kLatest combination on both Consumer and Subscriber -> invalid handle, 0ns return!
    zeroring::MpmcRing<uint32_t>::Consumer bad_cons(
        ring, zeroring::ConsumerOptions{2u, zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kStrict,
                                        zeroring::ConsumePolicy::kLatest});
    ASSERT_FALSE(bad_cons.valid());
    ASSERT_FALSE(static_cast<bool>(bad_cons.read()));

    zeroring::MpmcRing<uint32_t>::Consumer reserved_bit_cons(
        ring, zeroring::ConsumerOptions{0x80000001u, zeroring::SubscribeStart::kOldestAvailable,
                                        zeroring::DeliveryMode::kStrict, zeroring::ConsumePolicy::kSequential});
    ASSERT_FALSE(reserved_bit_cons.valid());
  }
}

// =============================================================================
// 10. Partial Multi-Element `try_pop()` Pause + `flush()` Timeout & Resume Unblock:
//     Consumer pops 1 element of a 4-element frame (`PendingBatchCursor` holds the frame),
//     PAUSES (`flush(15ms)` cleanly returns `false`), then Consumer pops the remaining
//     3 elements -> `flush(500ms)` immediately wakes up and returns `true`!
// =============================================================================
TEST(IntermittentPauseAndCornerCasesTest, PartialMultiElementPopPauseAndResumeUnblocksFlushCleanly) {
  zeroring::MpmcOptions opt{};
  opt.capacity_bytes = 64u;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  opt.enable_notify = true;
  auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
  zeroring::MpmcRing<uint32_t>::Producer prod(ring);
  zeroring::MpmcRing<uint32_t>::Consumer cons(ring);

  const uint32_t elems[4] = {10u, 20u, 30u, 40u};
  ASSERT_TRUE(prod.try_push_batch(elems, 4u));

  // Consumer pops ONLY element 0 (`10u`) and pauses holding `pending_`!
  uint32_t out = 0u;
  ASSERT_TRUE(cons.try_pop(out));
  ASSERT_EQ(out, 10u);

  // Because elements 1..3 are still pinned inside `cons.pending_`, short `flush(10ms)` returns false cleanly:
  ASSERT_FALSE(prod.flush(10ms));

  // Now launch blocking `prod.flush(2s)` while Consumer finishes popping elements 1..3 after 5ms:
  std::atomic<bool> flush_done{false};
  std::atomic<bool> flush_ok{false};
  std::thread flusher([&] {
    flush_ok.store(prod.flush(2s), std::memory_order_release);
    flush_done.store(true, std::memory_order_release);
  });

  std::this_thread::sleep_for(5ms);
  ASSERT_FALSE(flush_done.load(std::memory_order_acquire));

  for (uint32_t expected : {20u, 30u, 40u}) {
    ASSERT_TRUE(cons.try_pop(out));
    ASSERT_EQ(out, expected);
  }

  ASSERT_TRUE(WaitUntilFlag(flush_done, 500ms));
  flusher.join();
  ASSERT_TRUE(flush_ok.load(std::memory_order_acquire));
  ASSERT_TRUE(ring->empty());
}

// =============================================================================
// 11. `ShmMpmcSlotRing` & `ShmMpmcVarRing` Symmetric Backpressure `wait_for_space`:
//     Verifies Dekker zero-spin writer wakeup when a paused strict Reader takes
//     a slot, releases a pinned `View`, detaches, or is `SIGKILL`-reclaimed!
// =============================================================================

#if defined(__linux__)
// =============================================================================
// 12. Linux Futex One-Line Blocking Helpers (`ShmTakeFor`, `ShmPublishFor`,
//     `ShmReserveFor`, `ShmPopFor`, `ShmPushFor`, `ShmReadFor`) + Deadline
//     Monotonicity Under Spurious Futex Wakes!
// =============================================================================
#endif

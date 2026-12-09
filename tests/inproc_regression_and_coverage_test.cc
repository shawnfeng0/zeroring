#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <thread>
#include <vector>

#include "wrap_test_hook.h"
#include "zeroring/chunk_pool.h"
#include "zeroring/core/notifier.h"
#include "zeroring/dma_ring.h"
#include "zeroring/latest_buffer.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/pubsub_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/spsc_ring.h"
#include "zeroring/static_storage.h"

namespace {

using namespace std::chrono_literals;
using zeroring::ChunkPool;
using zeroring::ChunkPoolOptions;
using zeroring::ConsumePolicy;
using zeroring::ConsumerOptions;
using zeroring::DeliveryMode;
using zeroring::DmaSpscRing;
using zeroring::LatestBuffer;
using zeroring::LiteNotifier;
using zeroring::MpmcOptions;
using zeroring::MpmcRing;
using zeroring::MpscOptions;
using zeroring::MpscRing;
using zeroring::OverflowPolicy;
using zeroring::PubSubOptions;
using zeroring::PubSubRing;
using zeroring::ShardedMpscOptions;
using zeroring::ShardedMpscRing;
using zeroring::SpscOptions;
using zeroring::SpscRing;
using zeroring::StaticDmaArena;
using zeroring::StaticMpmcRing;
using zeroring::SubscribeStart;
using zeroring::SubscriberOptions;
using zeroring::WaitStrategy;
using zeroring::ZeroCopyBroadcast;
using zeroring::ZeroCopyBroadcastOptions;
using zeroring::detail::Eventcount;
using zeroring::detail::WrapTestHook;

// -----------------------------------------------------------------------------
// 1. MpscRing Idle Producer Across 32-Bit Wraparound (No Stale cached_read_pos_ ABA)
// -----------------------------------------------------------------------------
TEST(InprocRegressionTest, MpscRingIdleProducerAcrossUint32WraparoundNoStaleCacheAba) {
  MpscOptions opt{};
  opt.capacity_bytes = 256u;
  auto ring = MpscRing<uint32_t>::Create(opt);
  ASSERT_NE(ring, nullptr);

  // Seed near uint32_t wraparound so active producer crosses 0xFFFFFFFF -> 0 multiple times
  // while `idle_prod` remains completely idle.
  WrapTestHook::seed_mpsc_frame(*ring, 0xFFFFFFC0u);
  MpscRing<uint32_t>::Producer idle_prod(ring);
  MpscRing<uint32_t>::Producer active_prod(ring);
  MpscRing<uint32_t>::Consumer cons(ring);

  // Touch idle_prod once before wraparound.
  ASSERT_TRUE(idle_prod.try_push(1u));
  uint32_t out = 0u;
  ASSERT_TRUE(cons.try_pop(out));
  ASSERT_EQ(out, 1u);

  // Active producer & consumer advance > 256B across 0xFFFFFFFF -> 0 boundary.
  for (uint32_t i = 0u; i < 64u; ++i) {
    ASSERT_TRUE(active_prod.try_push(100u + i));
    ASSERT_TRUE(cons.try_pop(out));
    ASSERT_EQ(out, 100u + i);
  }
  ASSERT_LT(WrapTestHook::mpsc_frame_write_pos(*ring), 0x80000000u);

  // Idle producer resumes after rollover and pushes without false-empty/false-full ABA.
  for (uint32_t i = 0u; i < 16u; ++i) {
    ASSERT_TRUE(idle_prod.try_push(1000u + i));
    ASSERT_TRUE(cons.try_pop(out));
    ASSERT_EQ(out, 1000u + i);
  }
}

// -----------------------------------------------------------------------------
// 2. DmaSpscRing Concurrent RX/TX Stress, Capacity == 2, Wraparound, Re-Attach
// -----------------------------------------------------------------------------
struct alignas(64) TestDmaFrame {
  uint32_t seq{0u};
  uint32_t magic{0u};
  uint8_t pad[56]{};
};
static_assert(sizeof(TestDmaFrame) == 64u);

TEST(InprocRegressionTest, DmaSpscRingConcurrentRxTxStressWraparoundMinCapAndReattach) {
  constexpr uint32_t kFrames = 20000u;

  // (A) Minimal capacity == 2 concurrent RX DMA -> CPU stress (tests release ordering of head_/prod_active_).
  {
    StaticDmaArena<TestDmaFrame, 2u, 64u> arena;
    DmaSpscRing<TestDmaFrame, zeroring::NoOpCacheOps, 64u> ring(arena.data(), arena.capacity());
    ASSERT_TRUE(ring.valid());
    ASSERT_EQ(ring.capacity(), 2u);

    std::thread rx_dma([&]() {
      for (uint32_t i = 1u; i <= kFrames; ++i) {
        for (;;) {
          if (auto lease = ring.try_acquire_rx_dma()) {
            lease.data()->seq = i;
            lease.data()->magic = i ^ 0xA5A55A5Au;
            lease.commit();
            break;
          }
          std::this_thread::yield();
        }
      }
    });

    for (uint32_t i = 1u; i <= kFrames; ++i) {
      for (;;) {
        if (auto lease = ring.try_read_rx()) {
          ASSERT_EQ(lease.data()->seq, i);
          ASSERT_EQ(lease.data()->magic, i ^ 0xA5A55A5Au);
          lease.release();
          break;
        }
        std::this_thread::yield();
      }
    }
    rx_dma.join();
    ASSERT_TRUE(ring.empty());
  }

  // (B) Minimal capacity == 2 concurrent CPU -> TX DMA stress + uint32_t wraparound + re-attach.
  {
    StaticDmaArena<TestDmaFrame, 2u, 64u> arena1;
    StaticDmaArena<TestDmaFrame, 4u, 64u> arena2;
    DmaSpscRing<TestDmaFrame, zeroring::NoOpCacheOps, 64u> ring(arena1.data(), arena1.capacity());
    ASSERT_TRUE(ring.valid());
    WrapTestHook::seed_dma_spsc(ring, 0xFFFFFFFCu);

    std::thread tx_dma([&]() {
      for (uint32_t i = 1u; i <= kFrames; ++i) {
        for (;;) {
          if (auto lease = ring.try_acquire_tx_dma()) {
            ASSERT_EQ(lease.data()->seq, i);
            ASSERT_EQ(lease.data()->magic, i ^ 0x55AA1234u);
            lease.release();
            break;
          }
          std::this_thread::yield();
        }
      }
    });

    for (uint32_t i = 1u; i <= kFrames; ++i) {
      for (;;) {
        if (auto lease = ring.try_reserve_tx()) {
          lease.data()->seq = i;
          lease.data()->magic = i ^ 0x55AA1234u;
          lease.commit();
          break;
        }
        std::this_thread::yield();
      }
    }
    tx_dma.join();
    ASSERT_TRUE(ring.empty());
    ASSERT_LT(WrapTestHook::dma_spsc_head(ring), 0x80000000u);  // Crossed 0xFFFFFFFF -> 0 cleanly!

    // Re-attach to arena2 resets cursors and capacity cleanly.
    ASSERT_TRUE(ring.attach(arena2.data(), arena2.capacity()));
    ASSERT_EQ(ring.capacity(), 4u);
    ASSERT_TRUE(ring.empty());
    ASSERT_EQ(WrapTestHook::dma_spsc_head(ring), 0u);
    auto r = ring.try_reserve_tx();
    ASSERT_TRUE(r.valid());
    r.data()->seq = 42u;
    r.commit();
    auto d = ring.try_acquire_tx_dma();
    ASSERT_TRUE(d.valid());
    ASSERT_EQ(d.data()->seq, 42u);
    d.release();
  }
}

// -----------------------------------------------------------------------------
// 3. PubSubRing & ZeroCopyBroadcast Subscriber Move Safety (No UAF), Huge Wrap,
//    and > kMaxConcurrentWriters Stress
// -----------------------------------------------------------------------------
TEST(InprocRegressionTest, PubSubAndZcbSubscriberMoveNoUafHugeWrapAndManyWriters) {
  // (A) PubSubRing::Subscriber move ctor + move assign + destroy source + read (caught by ASan if UAF).
  {
    PubSubOptions opt{};
    opt.capacity_bytes = 512u;
    auto ring = PubSubRing<uint8_t>::Create(opt);
    ASSERT_NE(ring, nullptr);
    PubSubRing<uint8_t>::Publisher pub(ring);

    PubSubRing<uint8_t>::Subscriber moved_sub(ring, SubscribeStart::kTail);
    {
      PubSubRing<uint8_t>::Subscriber src_sub(ring, SubscribeStart::kOldestAvailable);
      auto tmp_sub = std::move(src_sub);
      moved_sub = std::move(tmp_sub);
    }  // src_sub & tmp_sub destroyed here — must NOT touch raw_ or detach moved_sub!

    // Huge wrapped frame > capacity/2: dropped_bytes MUST be 0!
    std::vector<uint8_t> first(200u, 0x11u);
    ASSERT_TRUE(pub.try_publish_batch(first.data(), first.size()));
    std::vector<uint8_t> out(512u, 0u);
    auto r1 = moved_sub.try_read(out.data(), out.size());
    ASSERT_TRUE(r1);
    ASSERT_EQ(r1.count, 200u);
    ASSERT_EQ(r1.dropped_bytes, 0u);

    std::vector<uint8_t> huge(320u, 0xCCu);
    ASSERT_TRUE(pub.try_publish_batch(huge.data(), huge.size()));
    ASSERT_TRUE(moved_sub.has_data());
    auto r2 = moved_sub.try_read(out.data(), out.size());
    ASSERT_TRUE(r2);
    ASSERT_EQ(r2.count, 320u);
    ASSERT_EQ(r2.dropped_bytes, 0u);
    ASSERT_EQ(out[0], 0xCCu);
    ASSERT_EQ(out[319], 0xCCu);
    ASSERT_FALSE(moved_sub.has_data());
  }

  // (B) zeroring::MultiPubSubRing (12 writers concurrently hammering small arena via DefaultMutex).
  {
    PubSubOptions opt{};
    opt.capacity_bytes = 1024u;
    auto ring = zeroring::MultiPubSubRing<uint32_t>::Create(opt);
    ASSERT_NE(ring, nullptr);
    zeroring::MultiPubSubRing<uint32_t>::Subscriber sub(ring, SubscribeStart::kOldestAvailable);

    constexpr int kWriters = 12;
    constexpr uint32_t kPerWriter = 500u;
    std::atomic<bool> done{false};
    std::vector<std::thread> writers;
    writers.reserve(kWriters);
    for (int w = 0; w < kWriters; ++w) {
      writers.emplace_back([&, w]() {
        zeroring::MultiPubSubRing<uint32_t>::Publisher p(ring);
        for (uint32_t i = 0u; i < kPerWriter; ++i) {
          uint32_t payload[2] = {static_cast<uint32_t>(w), i};
          ASSERT_TRUE(p.try_publish_batch(payload, 2u));
        }
      });
    }

    uint32_t got_frames = 0u;
    uint32_t buf[8] = {};
    std::thread reader([&]() {
      while (!done.load(std::memory_order_acquire) || sub.has_data()) {
        auto res = sub.try_read(buf, 8u);
        if (res) {
          ASSERT_EQ(res.count, 2u);
          ASSERT_LT(buf[0], static_cast<uint32_t>(kWriters));
          ASSERT_LT(buf[1], kPerWriter);
          ++got_frames;
        } else {
          std::this_thread::yield();
        }
      }
    });
    for (auto& t : writers) t.join();
    done.store(true, std::memory_order_release);
    reader.join();
    ASSERT_GT(got_frames, 0u);
  }

  // (C) ZeroCopyBroadcast::Subscriber move ctor + move assign + destroy source + read (no UAF).
  {
    ZeroCopyBroadcastOptions opt{};
    opt.ring_capacity = 8u;
    opt.extra_chunks = 8u;
    opt.chunk_elements = 16u;
    auto zcb = ZeroCopyBroadcast<uint32_t>::Create(opt);
    ASSERT_NE(zcb, nullptr);

    ZeroCopyBroadcast<uint32_t>::Subscriber moved_sub(zcb, SubscribeStart::kTail);
    {
      ZeroCopyBroadcast<uint32_t>::Subscriber src_sub(zcb, SubscribeStart::kOldestAvailable);
      auto tmp_sub = std::move(src_sub);
      moved_sub = std::move(tmp_sub);
    }
    auto lease = zcb->allocate();
    ASSERT_TRUE(lease);
    lease.data()[0] = 0x13579BDFu;
    lease.set_size(1u);
    ASSERT_TRUE(zcb->publish(std::move(lease)));

    auto chunk = moved_sub.try_read();
    ASSERT_TRUE(chunk);
    ASSERT_EQ(chunk.size(), 1u);
    ASSERT_EQ(chunk.data()[0], 0x13579BDFu);
  }
}

// -----------------------------------------------------------------------------
// 4. ZeroCopyBroadcast Multi-Writer Out-Of-Order (writers > ring_cap) & ChunkPool ABA Stress
// -----------------------------------------------------------------------------
TEST(InprocRegressionTest, ZeroCopyBroadcastMultiWriterOutOfOrderAndChunkPoolAbaStress) {
  // (A) ZeroCopyBroadcast with 8 writers > ring_capacity (4) — verifies stale overwrite guard.
  {
    ZeroCopyBroadcastOptions opt{};
    opt.ring_capacity = 4u;  // Deliberately smaller than writer count!
    opt.extra_chunks = 28u;
    opt.chunk_elements = 4u;
    auto zcb = ZeroCopyBroadcast<uint32_t>::Create(opt);
    ASSERT_NE(zcb, nullptr);

    ZeroCopyBroadcast<uint32_t>::Subscriber sub(zcb, SubscribeStart::kOldestAvailable);
    constexpr int kWriters = 8;
    constexpr uint32_t kPerWriter = 1000u;
    std::atomic<bool> done{false};
    std::vector<std::thread> writers;
    writers.reserve(kWriters);
    for (int w = 0; w < kWriters; ++w) {
      writers.emplace_back([&, w]() {
        for (uint32_t i = 0u; i < kPerWriter; ++i) {
          for (;;) {
            if (auto lease = zcb->allocate()) {
              lease.data()[0] = static_cast<uint32_t>(w);
              lease.data()[1] = i;
              lease.set_size(2u);
              ASSERT_TRUE(zcb->publish(std::move(lease)));
              break;
            }
            std::this_thread::yield();
          }
        }
      });
    }

    uint64_t read_cnt = 0u;
    std::thread reader([&]() {
      while (!done.load(std::memory_order_acquire)) {
        if (auto c = sub.try_read()) {
          ASSERT_EQ(c.size(), 2u);
          ASSERT_LT(c.data()[0], static_cast<uint32_t>(kWriters));
          ASSERT_LT(c.data()[1], kPerWriter);
          ++read_cnt;
        } else {
          std::this_thread::yield();
        }
      }
      while (auto c = sub.try_read()) {
        ASSERT_EQ(c.size(), 2u);
        ++read_cnt;
      }
    });
    for (auto& t : writers) t.join();
    done.store(true, std::memory_order_release);
    reader.join();
    ASSERT_GT(read_cnt, 0u);
  }

  // (B) ChunkPool direct multi-threaded ABA stress + ChunkLease::set_size + invalid options.
  {
    ChunkPoolOptions bad{};
    bad.chunk_count = 0u;
    bad.chunk_elements = 16u;
    ASSERT_THROW((void)ChunkPool<uint32_t>::Create(bad), std::invalid_argument);
    bad.chunk_count = ChunkPool<uint32_t>::kMaxChunks + 1u;
    ASSERT_THROW((void)ChunkPool<uint32_t>::Create(bad), std::invalid_argument);
    bad.chunk_count = 4u;
    bad.payload_alignment = 3u;
    ASSERT_THROW((void)ChunkPool<uint32_t>::Create(bad), std::invalid_argument);

    ChunkPoolOptions opt{};
    opt.chunk_count = 8u;
    opt.chunk_elements = 16u;
    auto pool = ChunkPool<uint32_t>::Create(opt);
    ASSERT_NE(pool, nullptr);

    // ChunkLease::set_size clamping check
    {
      auto l = pool->allocate();
      ASSERT_TRUE(l);
      l.set_size(100u);  // Clamps to chunk_elements (16)
      ASSERT_EQ(l.size(), 16u);
      l.set_size(5u);
      ASSERT_EQ(l.size(), 5u);
    }

    constexpr int kThreads = 6;
    constexpr int kIters = 5000;
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
      workers.emplace_back([&, t]() {
        for (int i = 0; i < kIters; ++i) {
          auto l = pool->allocate();
          if (l) {
            l.data()[0] = static_cast<uint32_t>(t);
            l.set_size(1u);
            auto shared = std::move(l).share();
            auto shared_copy = shared;
            ASSERT_EQ(shared_copy.data()[0], static_cast<uint32_t>(t));
          } else {
            std::this_thread::yield();
          }
        }
      });
    }
    for (auto& t : workers) t.join();
    // All 8 chunks must be back in the pool!
    std::vector<ChunkPool<uint32_t>::ChunkLease> held;
    for (size_t i = 0; i < opt.chunk_count; ++i) {
      auto l = pool->allocate();
      ASSERT_TRUE(l);
      held.push_back(std::move(l));
    }
    ASSERT_FALSE(pool->allocate());
  }
}

// -----------------------------------------------------------------------------
// 5. LatestBuffer Multi-Writer Monotonicity, MaxReaders==1 Self-Reassign & Lease Edges
// -----------------------------------------------------------------------------
struct CountedPayload {
  static inline std::atomic<int> live{0};
  uint32_t writer{0u};
  uint32_t seq{0u};
  CountedPayload(uint32_t w, uint32_t s) : writer(w), seq(s) { live.fetch_add(1, std::memory_order_relaxed); }
  CountedPayload(const CountedPayload& o) : writer(o.writer), seq(o.seq) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  ~CountedPayload() { live.fetch_sub(1, std::memory_order_relaxed); }
};

TEST(InprocRegressionTest, LatestBufferMultiWriterMonotonicMaxReadersOneSelfReassignAndLeaseEdges) {
  CountedPayload::live.store(0, std::memory_order_relaxed);

  // (A) Double emplace() on a single WriteLease + uninitialized publish() safety.
  {
    auto lb = LatestBuffer<CountedPayload, 2>::Create();
    {
      auto lease = lb->acquire_write();
      ASSERT_TRUE(lease);
      lease.emplace(1u, 10u);
      ASSERT_EQ(CountedPayload::live.load(std::memory_order_relaxed), 1);
      lease.emplace(1u, 20u);  // Must destroy previous object before constructing new one!
      ASSERT_EQ(CountedPayload::live.load(std::memory_order_relaxed), 1);
      lease.publish();
    }
    {
      auto g = lb->read_latest();
      ASSERT_TRUE(g);
      ASSERT_EQ(g->seq, 20u);
    }
    // Uninitialized publish() must cancel safely and NOT overwrite latest sample!
    {
      auto lease = lb->acquire_write();
      ASSERT_TRUE(lease);
      lease.publish();
    }
    {
      auto g = lb->read_latest();
      ASSERT_TRUE(g);
      ASSERT_EQ(g->seq, 20u);
    }
  }
  ASSERT_EQ(CountedPayload::live.load(std::memory_order_relaxed), 0);

  // (B) Multi-writer (4W) + 2R concurrent monotonic sequence stress (modular tag16 CAS fix).
  {
    auto lb = LatestBuffer<uint64_t, 4>::Create();
    constexpr int kWriters = 4;
    constexpr uint32_t kIters = 8000u;
    std::atomic<bool> done{false};

    std::vector<std::thread> writers;
    for (int w = 0; w < kWriters; ++w) {
      writers.emplace_back([&, w]() {
        for (uint32_t i = 0u; i < kIters; ++i) {
          const uint64_t v = (static_cast<uint64_t>(w) << 32u) | i;
          while (!lb->write(v)) {
            std::this_thread::yield();
          }
        }
      });
    }

    std::vector<std::thread> readers;
    for (int r = 0; r < 2; ++r) {
      readers.emplace_back([&]() {
        uint32_t prev_seq = 0u;
        bool has_prev = false;
        while (!done.load(std::memory_order_acquire)) {
          if (auto g = lb->read_latest()) {
            if (has_prev) {
              // Modular monotonic non-decreasing sequence (no stale writer regression!).
              ASSERT_LE(static_cast<int32_t>(prev_seq - g.sequence()), 0);
            }
            prev_seq = g.sequence();
            has_prev = true;
          }
        }
      });
    }
    for (auto& t : writers) t.join();
    done.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();
  }

  // (C) MaxReaders == 1 with continuous `g = lb->read_latest()` self-reassignment:
  //     During `g = lb->read_latest()`, old `g` and the rvalue temporary briefly pin 2 slots simultaneously
  //     (temporarily exceeding MaxReaders=1). Under normal scheduling `acquire_write()` absorbs this via
  //     its bounded spin; under heavy OS preemption (e.g. TSan on 2 cores), retrying promptly succeeds
  //     with zero deadlock and zero corruption.
  {
    auto lb = LatestBuffer<uint32_t, 1>::Create();
    ASSERT_TRUE(lb->write(0u));
    std::atomic<bool> stop{false};
    std::atomic<uint32_t> reader_invalid{0u};
    std::thread reader([&]() {
      LatestBuffer<uint32_t, 1>::ReadGuard g;
      while (!stop.load(std::memory_order_acquire)) {
        g = lb->read_latest();
        if (!g) {
          reader_invalid.fetch_add(1u, std::memory_order_relaxed);
          break;
        }
      }
    });
    bool all_written = true;
    for (uint32_t i = 1u; i <= 20000u; ++i) {
      bool ok = false;
      for (uint32_t retry = 0u; retry < 1000u; ++retry) {
        if (lb->write(i)) {
          ok = true;
          break;
        }
        std::this_thread::yield();
      }
      if (!ok) {
        all_written = false;
        break;
      }
    }
    stop.store(true, std::memory_order_release);
    reader.join();
    ASSERT_TRUE(all_written);
    ASSERT_EQ(reader_invalid.load(std::memory_order_acquire), 0u);
    auto final_g = lb->read_latest();
    ASSERT_TRUE(final_g);
    ASSERT_EQ(*final_g, 20000u);
  }
}

// -----------------------------------------------------------------------------
// 6. SpscRing & ShardedMpscRing Active-Batch pop()/pop_for() Non-Deadlock
// -----------------------------------------------------------------------------
TEST(InprocRegressionTest, SpscAndShardedMpscActiveBatchPopReturnsImmediatelyNoDeadlock) {
  // SpscRing
  {
    SpscOptions opt{};
    opt.capacity = 8u;
    auto ring = SpscRing<uint32_t>::Create(opt);
    SpscRing<uint32_t>::Producer p(ring);
    SpscRing<uint32_t>::Consumer c(ring);
    ASSERT_TRUE(p.try_push(1u));
    auto active_batch = c.try_read();
    ASSERT_TRUE(active_batch);
    ASSERT_TRUE(p.try_push(2u));

    uint32_t v = 0u;
    ASSERT_FALSE(c.pop_for(v, 500ms));
    c.pop(v);  // Must return immediately without deadlocking!
    active_batch.release();
    ASSERT_TRUE(c.try_pop(v));
    ASSERT_EQ(v, 2u);
  }

  // ShardedMpscRing
  {
    ShardedMpscOptions opt{};
    opt.shard_capacity = 8u;
    opt.num_shards = 2u;
    auto ring = ShardedMpscRing<uint32_t, 4>::Create(opt);
    ShardedMpscRing<uint32_t, 4>::Producer p(ring);
    ShardedMpscRing<uint32_t, 4>::Consumer c(ring);
    ASSERT_TRUE(p.try_push(10u));
    auto active_batch = c.try_read();
    ASSERT_TRUE(active_batch);
    ASSERT_TRUE(p.try_push(20u));

    uint32_t v = 0u;
    ASSERT_FALSE(c.pop_for(v, 500ms));
    c.pop(v);  // Must return immediately without deadlocking!
    active_batch.release();
    ASSERT_TRUE(c.try_pop(v));
    ASSERT_EQ(v, 20u);
  }
}

// -----------------------------------------------------------------------------
// 7. MpmcRing Fixes: Move-Only Pop No Deadlock, StaticMpmcRing Pin Exhaustion,
//    empty() After Non-G0 Drain, kLatest Exact dropped_bytes, drop_when_no_readers,
//    and Group 0 0->1 Re-Attach Drop Reset
// -----------------------------------------------------------------------------
TEST(InprocRegressionTest, MpmcRingMoveOnlyStaticPinEmptyKLatestDropNoReadersAndG0Reattach) {
  // (A) Move-only T: extra-group pop()/pop_for() exits immediately, AND parked G0 pop() wakes on extra attach!
  {
    MpmcOptions opt{};
    opt.capacity_bytes = 256u;
    auto ring = MpmcRing<std::unique_ptr<int>>::Create(opt);
    MpmcRing<std::unique_ptr<int>>::Consumer g0(ring);
    std::atomic<bool> g0_started{false};
    std::atomic<bool> g0_exited{false};
    std::thread t_g0([&]() {
      g0_started.store(true, std::memory_order_release);
      std::unique_ptr<int> out;
      g0.pop(out);  // Parked waiting for data; attaching g1 must wake & unblock it!
      ASSERT_EQ(out, nullptr);
      g0_exited.store(true, std::memory_order_release);
    });
    while (!g0_started.load(std::memory_order_acquire)) std::this_thread::yield();
    std::this_thread::sleep_for(10ms);

    ConsumerOptions g1_opt{};
    g1_opt.group_id = 1u;
    MpmcRing<std::unique_ptr<int>>::Consumer g1(ring, g1_opt);
    ASSERT_TRUE(g1.valid());
    t_g0.join();
    ASSERT_TRUE(g0_exited.load(std::memory_order_acquire));

    std::unique_ptr<int> out;
    ASSERT_FALSE(g1.pop_for(out, 500ms));
    g1.pop(out);  // Returns immediately!
  }

  // (B) StaticMpmcRing HazardPinTable exhaustion wakeup via BasicBatch::release().
  {
    MpmcOptions opt{};
    opt.enable_notify = true;
    StaticMpmcRing<uint32_t, 4096u, 8u> sring(opt);
    MpmcRing<uint32_t, 8u>::Producer prod(sring.ring());
    MpmcRing<uint32_t, 8u>::Consumer c1(sring.ring());
    MpmcRing<uint32_t, 8u>::Consumer c2(sring.ring());

    // Occupy c2's primary pin with 1 batch, then push 1 item per batch on c1 until
    // all inline HazardPinTable slots are exhausted while an unread item remains in the ring.
    ASSERT_TRUE(prod.try_push(0u));
    auto c2_held = c2.try_read();
    ASSERT_TRUE(c2_held);

    std::vector<MpmcRing<uint32_t, 8u>::Batch> held;
    for (uint32_t i = 1u; i < 64u; ++i) {
      ASSERT_TRUE(prod.try_push(i));
      auto b = c1.try_read();
      if (!b) break;  // Pin table exhausted while item `i` remains unread!
      held.push_back(std::move(b));
    }
    ASSERT_GT(held.size(), 1u);
    ASSERT_FALSE(sring->empty());
    ASSERT_FALSE(c2.try_read());

    // c2 blocks in read_for(); releasing one batch in held MUST wake c2 via prod_notifier_.notify_all()!
    std::atomic<bool> c2_done{false};
    std::thread t_c2([&]() {
      auto b = c2.read_for(1000ms);
      ASSERT_TRUE(b);
      b.release();
      c2_done.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(15ms);
    ASSERT_FALSE(c2_done.load(std::memory_order_acquire));
    held.back().release();
    t_c2.join();
    ASSERT_TRUE(c2_done.load(std::memory_order_acquire));
    c2_held.release();
    held.clear();
  }

  // (C) MpmcRing::empty() after non-Group-0 drain (active_groups == 0).
  {
    MpmcOptions opt{};
    opt.capacity_bytes = 256u;
    auto ring = MpmcRing<uint32_t>::Create(opt);
    MpmcRing<uint32_t>::Producer p(ring);
    {
      ConsumerOptions copt{};
      copt.group_id = 5u;
      copt.start = SubscribeStart::kOldestAvailable;
      MpmcRing<uint32_t>::Consumer c5(ring, copt);
      ASSERT_TRUE(p.try_push(42u));
      ASSERT_FALSE(ring->empty());
      uint32_t v = 0u;
      ASSERT_TRUE(c5.try_pop(v));
      ASSERT_EQ(v, 42u);
    }  // c5 detaches -> active_groups == 0, Group 0 was never attached (cons_pos == 0 != wp).
    ASSERT_EQ(ring->active_groups(), 0u);
    ASSERT_TRUE(ring->empty());
  }

  // (D) ConsumePolicy::kLatest exact dropped_bytes across SKIP frame (Consumer + Subscriber copy-out & zero-copy).
  {
    MpmcOptions opt{};
    opt.capacity_bytes = 256u;
    opt.overflow_policy = OverflowPolicy::kDropOldest;
    auto ring = MpmcRing<uint8_t>::Create(opt);
    MpmcRing<uint8_t>::Producer p(ring);

    ConsumerOptions copt{};
    copt.group_id = 1u;
    copt.delivery = DeliveryMode::kBestEffort;
    copt.consume = ConsumePolicy::kLatest;
    copt.start = SubscribeStart::kOldestAvailable;
    MpmcRing<uint8_t>::Consumer cons_latest(ring, copt);

    SubscriberOptions sopt{};
    sopt.delivery = DeliveryMode::kBestEffort;
    sopt.consume = ConsumePolicy::kLatest;
    sopt.start = SubscribeStart::kOldestAvailable;
    MpmcRing<uint8_t>::Subscriber sub_copy(ring, sopt);
    MpmcRing<uint8_t>::Subscriber sub_zc(ring, sopt);

    // Advance write_pos_ past midpoint (160B), drain all 3 readers so cursor is at ~168B.
    std::vector<uint8_t> pad(160u, 0x11u);
    ASSERT_TRUE(p.try_push_batch(pad.data(), pad.size()));
    {
      auto b = cons_latest.try_read();
      ASSERT_TRUE(b);
    }
    std::vector<uint8_t> out(256u, 0u);
    ASSERT_TRUE(sub_copy.try_read(out.data(), out.size()));
    {
      auto sb = sub_zc.try_read();
      ASSERT_TRUE(sb);
    }

    // Now publish 1 frame (120B) that MUST emit a SKIP to wrap to 0!
    // Zero data frames were skipped -> dropped_frames == 0 AND dropped_bytes == 0!
    std::vector<uint8_t> wrapped(120u, 0x22u);
    ASSERT_TRUE(p.try_push_batch(wrapped.data(), wrapped.size()));

    {
      auto b = cons_latest.try_read();
      ASSERT_TRUE(b);
      ASSERT_EQ(b.size(), 120u);
      ASSERT_EQ(cons_latest.dropped_frames(), 0u);
      ASSERT_EQ(cons_latest.dropped_bytes(), 0u);
    }
    {
      auto rr = sub_copy.try_read(out.data(), out.size());
      ASSERT_TRUE(rr);
      ASSERT_EQ(rr.count, 120u);
      ASSERT_EQ(rr.dropped_bytes, 0u);
      ASSERT_EQ(sub_copy.dropped_frames(), 0u);
      ASSERT_EQ(sub_copy.dropped_bytes(), 0u);
    }
    {
      auto sb = sub_zc.try_read();
      ASSERT_TRUE(sb);
      ASSERT_EQ(sb.size(), 120u);
      ASSERT_EQ(sub_zc.dropped_frames(), 0u);
      ASSERT_EQ(sub_zc.dropped_bytes(), 0u);
    }
  }

  // (E) drop_when_no_readers = true + kWaitAllReaders: multi-producer stress + huge wrap > cap/2.
  {
    MpmcOptions opt{};
    opt.capacity_bytes = 512u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    opt.drop_when_no_readers = true;
    auto ring = MpmcRing<uint8_t>::Create(opt);
    ASSERT_EQ(ring->active_groups(), 0u);

    MpmcRing<uint8_t>::Producer p(ring);
    std::vector<uint8_t> huge(320u, 0x5Au);
    for (int i = 0; i < 20; ++i) {
      ASSERT_TRUE(p.try_push_batch(huge.data(), huge.size()));
    }

    // Multi-producer concurrent stress with zero readers (uses reserve_for so a peer's
    // in-flight uncommitted frame at release_pos_ wakes us cleanly via cons_notifier_).
    constexpr int kProds = 4;
    std::vector<std::thread> threads;
    for (int t = 0; t < kProds; ++t) {
      threads.emplace_back([&]() {
        MpmcRing<uint8_t>::Producer tp(ring);
        std::vector<uint8_t> msg(48u, 0x77u);
        for (int i = 0; i < 500; ++i) {
          auto res = tp.reserve_for(msg.size(), 500ms);
          ASSERT_TRUE(res);
          std::memcpy(res.raw_objects(), msg.data(), msg.size());
          res.commit(msg.size());
        }
      });
    }
    for (auto& t : threads) t.join();
  }

  // (F) Group 0 0 -> 1 re-attach resets dropped_frames / dropped_bytes to 0.
  {
    MpmcOptions opt{};
    opt.capacity_bytes = 128u;
    opt.overflow_policy = OverflowPolicy::kDropOldest;
    auto ring = MpmcRing<uint32_t>::Create(opt);
    MpmcRing<uint32_t>::Producer p(ring);
    {
      MpmcRing<uint32_t>::Consumer g0_first(ring);
      for (uint32_t i = 0u; i < 64u; ++i) {
        ASSERT_TRUE(p.try_push(i));
      }
      ASSERT_GT(g0_first.dropped_frames(), 0u);
      ASSERT_GT(g0_first.dropped_bytes(), 0u);
    }  // Group 0 member count drops 1 -> 0.

    MpmcRing<uint32_t>::Consumer g0_reattached(ring);
    ASSERT_EQ(g0_reattached.dropped_frames(), 0u);
    ASSERT_EQ(g0_reattached.dropped_bytes(), 0u);
  }
}

// -----------------------------------------------------------------------------
// 8. Notifier notify_one(), reserve_until / read_until, WaitStrategy Modes
// -----------------------------------------------------------------------------
TEST(InprocRegressionTest, NotifierNotifyOneDeadlinesAndWaitStrategies) {
  // Eventcount::notify_one() & LiteNotifier::notify_one()
  {
    Eventcount ec;
    std::atomic<bool> ready{false};
    std::thread wt([&]() {
      const bool ok = ec.wait_for(1000ms, [&]() noexcept { return ready.load(std::memory_order_acquire); });
      ASSERT_TRUE(ok);
    });
    std::this_thread::sleep_for(10ms);
    ready.store(true, std::memory_order_release);
    ec.notify_one();
    wt.join();
  }
  {
    LiteNotifier ln;
    std::atomic<bool> ready{false};
    std::thread wt([&]() {
      const bool ok = ln.wait_for(1000ms, [&]() noexcept { return ready.load(std::memory_order_acquire); });
      ASSERT_TRUE(ok);
    });
    std::this_thread::sleep_for(10ms);
    ready.store(true, std::memory_order_release);
    ln.notify_one();
    wt.join();
  }

  // SpscRing reserve_until / read_until + WaitStrategy::kPark & kSpinThenPark
  for (WaitStrategy ws : {WaitStrategy::kPark, WaitStrategy::kSpinThenPark}) {
    SpscOptions opt{};
    opt.capacity = 4u;
    opt.wait_strategy = ws;
    opt.spin_limit = 64u;
    auto ring = SpscRing<uint32_t>::Create(opt);
    SpscRing<uint32_t>::Producer p(ring);
    SpscRing<uint32_t>::Consumer c(ring);

    // Empty read_until times out cleanly.
    ASSERT_FALSE(c.read_until(std::chrono::steady_clock::now() + 5ms));

    // Fill ring -> reserve_until times out cleanly.
    for (uint32_t i = 0u; i < 4u; ++i) ASSERT_TRUE(p.try_push(i));
    ASSERT_FALSE(p.reserve_until(1u, std::chrono::steady_clock::now() + 5ms));

    // Concurrent unblock via read_until + reserve_until.
    std::thread consumer_t([&]() {
      std::this_thread::sleep_for(10ms);
      auto b = c.read_until(std::chrono::steady_clock::now() + 500ms);
      ASSERT_TRUE(b);
      b.release();
    });
    auto res = p.reserve_until(1u, std::chrono::steady_clock::now() + 500ms);
    ASSERT_TRUE(res);
    res.emplace_back(999u);
    res.commit(1u);
    consumer_t.join();
  }

  // MpmcRing reserve_until / Subscriber::read_until
  {
    MpmcOptions opt{};
    opt.capacity_bytes = 256u;
    opt.wait_strategy = WaitStrategy::kSpinThenPark;
    auto ring = MpmcRing<uint32_t>::Create(opt);
    MpmcRing<uint32_t>::Producer p(ring);
    MpmcRing<uint32_t>::Subscriber sub(ring, SubscribeStart::kOldestAvailable);

    uint32_t out[4] = {};
    ASSERT_FALSE(sub.read_until(out, 4u, std::chrono::steady_clock::now() + 5ms));
    auto res = p.reserve_until(1u, std::chrono::steady_clock::now() + 50ms);
    ASSERT_TRUE(res);
    res.emplace_back(777u);
    res.commit(1u);
    auto rr = sub.read_until(out, 4u, std::chrono::steady_clock::now() + 50ms);
    ASSERT_TRUE(rr);
    ASSERT_EQ(rr.count, 1u);
    ASSERT_EQ(out[0], 777u);
  }
}

// -----------------------------------------------------------------------------
// 9. Consumer Throwing Assignment, Eventcount Throwing Predicate & SpscStream Pass-2 Throw
// -----------------------------------------------------------------------------
#if ZERORING_HAS_EXCEPTIONS
struct ThrowOnAssign {
  static inline std::atomic<int> live{0};
  static inline std::atomic<int> fail_on_assign_countdown{-1};
  static inline std::atomic<int> fail_on_copy_ctor_countdown{-1};
  int value{0};

  ThrowOnAssign() noexcept : value(0) { live.fetch_add(1, std::memory_order_relaxed); }
  explicit ThrowOnAssign(int v) noexcept : value(v) { live.fetch_add(1, std::memory_order_relaxed); }

  ThrowOnAssign(const ThrowOnAssign& o) : value(o.value) {
    if (fail_on_copy_ctor_countdown.load(std::memory_order_relaxed) > 0 &&
        fail_on_copy_ctor_countdown.fetch_sub(1, std::memory_order_relaxed) == 1) {
      throw std::runtime_error("copy_ctor boom");
    }
    live.fetch_add(1, std::memory_order_relaxed);
  }

  ThrowOnAssign(ThrowOnAssign&& o) noexcept : value(o.value) {
    o.value = -1;
    live.fetch_add(1, std::memory_order_relaxed);
  }

  ThrowOnAssign& operator=(const ThrowOnAssign& o) {
    if (fail_on_assign_countdown.load(std::memory_order_relaxed) > 0 &&
        fail_on_assign_countdown.fetch_sub(1, std::memory_order_relaxed) == 1) {
      throw std::runtime_error("copy_assign boom");
    }
    value = o.value;
    return *this;
  }

  ThrowOnAssign& operator=(ThrowOnAssign&& o) {
    if (fail_on_assign_countdown.load(std::memory_order_relaxed) > 0 &&
        fail_on_assign_countdown.fetch_sub(1, std::memory_order_relaxed) == 1) {
      throw std::runtime_error("move_assign boom");
    }
    value = o.value;
    o.value = -1;
    return *this;
  }

  ~ThrowOnAssign() noexcept { live.fetch_sub(1, std::memory_order_relaxed); }
};

TEST(InprocRegressionTest, ConsumerThrowingAssignEventcountThrowingPredAndSpscStreamPass2Throw) {
  ThrowOnAssign::live.store(0, std::memory_order_relaxed);
  ThrowOnAssign::fail_on_assign_countdown.store(-1, std::memory_order_relaxed);
  ThrowOnAssign::fail_on_copy_ctor_countdown.store(-1, std::memory_order_relaxed);

  // (A) SpscRing try_pop / pop_for / try_pop_bulk partial-throw: ZERO terminate, ZERO double-destroy!
  {
    SpscOptions opt{};
    opt.capacity = 8u;
    auto ring = SpscRing<ThrowOnAssign>::Create(opt);
    SpscRing<ThrowOnAssign>::Producer p(ring);
    SpscRing<ThrowOnAssign>::Consumer c(ring);

    for (int i = 1; i <= 5; ++i) {
      ASSERT_TRUE(p.try_emplace(i));
    }

    // Throw on 3rd assignment inside try_pop_bulk (items 1 and 2 already moved & destroyed!).
    ThrowOnAssign dst[5];
    ThrowOnAssign::fail_on_assign_countdown.store(3, std::memory_order_relaxed);
    ASSERT_THROW((void)c.try_pop_batch(dst, 5u), std::runtime_error);
    ThrowOnAssign::fail_on_assign_countdown.store(-1, std::memory_order_relaxed);

    // Items 1 & 2 MUST have been advanced past (no double-destroy on ring destruction),
    // and item 3 MUST be the next item popped!
    ThrowOnAssign next_item;
    ASSERT_TRUE(c.try_pop(next_item));
    ASSERT_EQ(next_item.value, 3);

    // Single try_pop & pop_for throw propagation (no std::terminate).
    ThrowOnAssign::fail_on_assign_countdown.store(1, std::memory_order_relaxed);
    ASSERT_THROW((void)c.pop_for(next_item, 10ms), std::runtime_error);
    ThrowOnAssign::fail_on_assign_countdown.store(-1, std::memory_order_relaxed);
  }
  ASSERT_EQ(ThrowOnAssign::live.load(std::memory_order_relaxed), 0);

  // (B) SpscRing::Producer::try_push_stream() Pass-2 constructor throw rollback across wraparound!
  {
    SpscOptions opt{};
    opt.capacity = 8u;
    auto ring = SpscRing<ThrowOnAssign>::Create(opt);
    SpscRing<ThrowOnAssign>::Producer p(ring);
    SpscRing<ThrowOnAssign>::Consumer c(ring);

    // Advance in_/out_ to index 6 so a 4-item stream splits 2 (Pass 1: [6,8)) + 2 (Pass 2: [0,2)).
    for (int i = 0; i < 6; ++i) {
      ASSERT_TRUE(p.try_emplace(i));
      ThrowOnAssign tmp;
      ASSERT_TRUE(c.try_pop(tmp));
    }
    const uint32_t in_before = WrapTestHook::spsc_in(*ring);
    ThrowOnAssign src[4] = {ThrowOnAssign(10), ThrowOnAssign(20), ThrowOnAssign(30), ThrowOnAssign(40)};
    // Fail on 4th copy constructor (2nd element of Pass 2!).
    ThrowOnAssign::fail_on_copy_ctor_countdown.store(4, std::memory_order_relaxed);
    ASSERT_THROW((void)p.try_push_stream(src, 4u), std::runtime_error);
    ThrowOnAssign::fail_on_copy_ctor_countdown.store(-1, std::memory_order_relaxed);

    // Pass 1 (2 items: 10, 20) was committed and notified via on_partial_throw; Pass 2 (index 0) rolled back cleanly!
    ASSERT_EQ(WrapTestHook::spsc_in(*ring), in_before + 2u);
    ThrowOnAssign popped;
    ASSERT_TRUE(c.try_pop(popped));
    ASSERT_EQ(popped.value, 10);
    ASSERT_TRUE(c.try_pop(popped));
    ASSERT_EQ(popped.value, 20);
    ASSERT_TRUE(ring->empty());
  }
  ASSERT_EQ(ThrowOnAssign::live.load(std::memory_order_relaxed), 0);

  // (C) MpscRing::Consumer::try_pop & pop_for throw propagation.
  {
    MpscOptions opt{};
    opt.capacity_bytes = 512u;
    auto ring = MpscRing<ThrowOnAssign>::Create(opt);
    MpscRing<ThrowOnAssign>::Producer p(ring);
    MpscRing<ThrowOnAssign>::Consumer c(ring);
    ASSERT_TRUE(p.try_emplace(101));
    ASSERT_TRUE(p.try_emplace(102));

    ThrowOnAssign out;
    ThrowOnAssign::fail_on_assign_countdown.store(1, std::memory_order_relaxed);
    ASSERT_THROW((void)c.try_pop(out), std::runtime_error);
    ThrowOnAssign::fail_on_assign_countdown.store(-1, std::memory_order_relaxed);

    // Pending cursor did NOT skip the item that threw -> retry succeeds with 101, then 102!
    ASSERT_TRUE(c.try_pop(out));
    ASSERT_EQ(out.value, 101);
    ASSERT_TRUE(c.try_pop(out));
    ASSERT_EQ(out.value, 102);
  }
  ASSERT_EQ(ThrowOnAssign::live.load(std::memory_order_relaxed), 0);

  // (D) MpmcRing Consumer (G0MoveGuard + DirectPinGuard) & Subscriber (SubPinGuard) throw safety!
  {
    MpmcOptions opt{};
    opt.capacity_bytes = 512u;
    auto ring = MpmcRing<ThrowOnAssign>::Create(opt);
    MpmcRing<ThrowOnAssign>::Producer p(ring);
    MpmcRing<ThrowOnAssign>::Consumer g0(ring);

    ASSERT_TRUE(p.try_emplace(201));
    ThrowOnAssign out;
    ThrowOnAssign::fail_on_assign_countdown.store(1, std::memory_order_relaxed);
    ASSERT_THROW((void)g0.try_pop(out), std::runtime_error);
    ThrowOnAssign::fail_on_assign_countdown.store(-1, std::memory_order_relaxed);

    // If G0MoveGuard leaked `g0_move_inflight_`, attaching an extra subscriber would spin FOREVER!
    MpmcRing<ThrowOnAssign>::Subscriber sub(ring, SubscribeStart::kOldestAvailable);
    ASSERT_TRUE(sub.valid());

    // Push frame for subscriber, throw mid-try_read(dst, n), verify SubPinGuard released pin & frame stays readable!
    ASSERT_TRUE(p.try_emplace(301));
    ThrowOnAssign sub_dst[2];
    ThrowOnAssign::fail_on_assign_countdown.store(1, std::memory_order_relaxed);
    ASSERT_THROW((void)sub.try_read(sub_dst, 2u), std::runtime_error);
    ThrowOnAssign::fail_on_assign_countdown.store(-1, std::memory_order_relaxed);

    auto rr = sub.try_read(sub_dst, 2u);
    ASSERT_TRUE(rr);
    ASSERT_EQ(rr.count, 1u);
    ASSERT_EQ(sub_dst[0].value, 301);

    // Verify ring reclaims cleanly without leaked pins (fill & drain multiple cycles).
    for (int i = 0; i < 40; ++i) {
      ASSERT_TRUE(p.try_emplace(400 + i));
      ASSERT_TRUE(g0.try_pop(out));
      ASSERT_TRUE(sub.try_read(sub_dst, 2u));
    }
  }
  ASSERT_EQ(ThrowOnAssign::live.load(std::memory_order_relaxed), 0);

  // (E) Eventcount::wait_for throwing predicate MUST NOT leak `waiters_`!
  {
    LiteNotifier ln;
    ASSERT_EQ(WrapTestHook::notifier_waiters(ln), 0u);
    int calls = 0;
    ASSERT_THROW((void)ln.wait_for(50ms,
                                   [&]() -> bool {
                                     if (++calls == 2) throw std::runtime_error("pred boom");
                                     return false;
                                   }),
                 std::runtime_error);
    ASSERT_EQ(WrapTestHook::notifier_waiters(ln), 0u);
  }
}
#endif

}  // namespace

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "wrap_test_hook.h"

namespace {

using Hook = zeroring::detail::WrapTestHook;

struct TrackedWrapObj {
  static inline std::atomic<int> live{0};
  uint32_t id{0};
  std::string payload;

  TrackedWrapObj() noexcept { live.fetch_add(1, std::memory_order_relaxed); }
  explicit TrackedWrapObj(uint32_t v) : id(v), payload("item_" + std::to_string(v)) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedWrapObj(const TrackedWrapObj& o) : id(o.id), payload(o.payload) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedWrapObj(TrackedWrapObj&& o) noexcept : id(o.id), payload(std::move(o.payload)) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedWrapObj& operator=(const TrackedWrapObj&) = default;
  TrackedWrapObj& operator=(TrackedWrapObj&&) noexcept = default;
  ~TrackedWrapObj() noexcept { live.fetch_sub(1, std::memory_order_relaxed); }
};

TEST(Uint32WraparoundTest, SpscRingCrossesSignedAndUnsignedBoundariesAndFullCapWrap) {
  const uint32_t kStarts[] = {0x7FFFFFE4u, 0xFFFFFFE4u, 0xFFFFFFF8u};
  for (uint32_t base : kStarts) {
    // 1. Single-thread contiguous reserve/commit/empty-wrap + partial commit across wrap boundary
    {
      zeroring::SpscOptions opt;
      opt.capacity = 32;
      auto ring = zeroring::SpscRing<uint32_t>::Create(opt);
      Hook::seed_spsc(*ring, base);

      zeroring::SpscRing<uint32_t>::Producer prod(ring);
      zeroring::SpscRing<uint32_t>::Consumer cons(ring);

      uint32_t next_val = 1u;
      for (int round = 0; round < 12; ++round) {
        // Alternate small pushes and full-capacity contiguous empty-wrap reservations!
        const size_t n = (round % 3 == 0) ? 32u : static_cast<size_t>((round % 7) + 5);
        auto res = prod.try_reserve(n);
        ASSERT_TRUE(res) << "base=0x" << std::hex << base << " round=" << std::dec << round;
        for (size_t i = 0; i < n; ++i) {
          res.emplace_back(next_val + static_cast<uint32_t>(i));
        }
        res.commit(n);

        uint32_t got = 0;
        auto batch = cons.try_read();
        ASSERT_TRUE(batch);
        while (auto ch = batch.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            ASSERT_EQ(ch.data[i], next_val + got);
            ++got;
          }
        }
        batch.release();
        ASSERT_EQ(got, n);
        next_val += static_cast<uint32_t>(n);
      }

      // Prove cursor truly wrapped past boundary!
      const uint32_t end_in = Hook::spsc_in(*ring);
      if (base >= 0xFFFFFF00u) {
        ASSERT_LT(end_in, 0x00001000u);
      } else {
        ASSERT_GT(end_in, 0x80000000u);
      }
    }

    // 2. Concurrent 1P1C crossing UINT32_MAX with non-trivial objects (zero leaks)
    TrackedWrapObj::live.store(0);
    {
      zeroring::SpscOptions opt;
      opt.capacity = 64;
      opt.enable_notify = true;
      auto ring = zeroring::SpscRing<TrackedWrapObj>::Create(opt);
      Hook::seed_spsc(*ring, base);

      constexpr uint32_t kTotal = 4000u;
      std::thread pt([&] {
        zeroring::SpscRing<TrackedWrapObj>::Producer prod(ring);
        for (uint32_t i = 0; i < kTotal; ++i) {
          while (!prod.try_emplace(i)) {
            std::this_thread::yield();
          }
        }
      });
      std::thread ct([&] {
        zeroring::SpscRing<TrackedWrapObj>::Consumer cons(ring);
        uint32_t expected = 0;
        while (expected < kTotal) {
          if (auto b = cons.read_for(std::chrono::milliseconds(50))) {
            while (auto ch = b.next()) {
              for (size_t i = 0; i < ch.size; ++i) {
                ASSERT_EQ(ch.data[i].id, expected);
                ++expected;
              }
            }
          }
        }
        ASSERT_EQ(expected, kTotal);
      });
      pt.join();
      ct.join();
    }
    ASSERT_EQ(TrackedWrapObj::live.load(), 0);
  }
}

TEST(Uint32WraparoundTest, ShardedMpscRingCrossesUint32MaxConcurrently) {
  const uint32_t kStarts[] = {0x7FFFFFE0u, 0xFFFFFFE0u};
  for (uint32_t base : kStarts) {
    zeroring::ShardedMpscOptions opt;
    opt.shard_capacity = 32;
    opt.num_shards = 4;
    opt.enable_notify = true;
    using Ring = zeroring::ShardedMpscRing<uint32_t, 4>;
    auto ring = Ring::Create(opt);
    Hook::seed_sharded(*ring, base);

    constexpr uint32_t kPerProd = 1000u;
    constexpr uint32_t kProds = 4u;
    std::vector<std::thread> prods;
    for (uint32_t p = 0; p < kProds; ++p) {
      prods.emplace_back([&, p] {
        Ring::Producer prod(ring);
        for (uint32_t i = 1; i <= kPerProd; ++i) {
          while (!prod.try_push(i)) {
            std::this_thread::yield();
          }
        }
      });
    }

    uint64_t sum = 0;
    uint32_t got = 0;
    Ring::Consumer cons(ring);
    while (got < kPerProd * kProds) {
      if (auto b = cons.read_for(std::chrono::milliseconds(50))) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            sum += ch.data[i];
            ++got;
          }
        }
      }
    }
    for (auto& t : prods) t.join();
    ASSERT_EQ(got, kPerProd * kProds);
    ASSERT_EQ(sum, static_cast<uint64_t>(kProds) * kPerProd * (kPerProd + 1u) / 2u);
  }
}

TEST(Uint32WraparoundTest, MpscRingVariableBytesAndNonTrivialCrossUint32Max) {
  const uint32_t kStarts[] = {0x7FFFFF80u, 0xFFFFFF80u, 0xFFFFFFE0u};
  for (uint32_t base : kStarts) {
    // 1. Variable-length byte stream (forces wrap SKIP + word-zeroing right across UINT32_MAX)
    {
      zeroring::MpscOptions opt;
      opt.capacity_bytes = 256;
      opt.enable_notify = true;
      auto ring = zeroring::MpscRing<std::byte>::Create(opt);
      Hook::seed_mpsc_frame(*ring, base);

      constexpr uint32_t kProds = 3u;
      constexpr uint32_t kPerProd = 200u;
      std::vector<std::thread> prods;
      for (uint32_t p = 0; p < kProds; ++p) {
        prods.emplace_back([&, p] {
          zeroring::MpscRing<std::byte>::Producer prod(ring);
          for (uint32_t i = 0; i < kPerProd; ++i) {
            const size_t len = 1u + ((p * 17u + i * 13u) % 61u);
            std::string msg(len, static_cast<char>('A' + ((p + i) % 26u)));
            while (!prod.try_write_bytes(msg.data(), msg.size())) {
              std::this_thread::yield();
            }
          }
        });
      }

      zeroring::MpscRing<std::byte>::Consumer cons(ring);
      uint32_t got = 0;
      while (got < kProds * kPerProd) {
        if (auto b = cons.read_for(std::chrono::milliseconds(50))) {
          while (auto ch = b.next()) {
            ASSERT_GT(ch.size, 0u);
            const char c0 = static_cast<char>(ch.data[0]);
            for (size_t i = 0; i < ch.size; ++i) {
              ASSERT_EQ(static_cast<char>(ch.data[i]), c0);
            }
            ++got;
          }
        }
      }
      for (auto& t : prods) t.join();
      ASSERT_EQ(got, kProds * kPerProd);
      if (base >= 0xFFFFFF00u) {
        ASSERT_LT(Hook::mpsc_frame_write_pos(*ring), 0x00100000u);
      } else {
        ASSERT_GT(Hook::mpsc_frame_write_pos(*ring), 0x80000000u);
      }
    }

    // 2. Non-trivial objects across UINT32_MAX (zero leaks)
    TrackedWrapObj::live.store(0);
    {
      zeroring::MpscOptions opt;
      opt.capacity_bytes = 1024;
      auto ring = zeroring::MpscRing<TrackedWrapObj>::Create(opt);
      Hook::seed_mpsc_frame(*ring, base);
      zeroring::MpscRing<TrackedWrapObj>::Producer prod(ring);
      zeroring::MpscRing<TrackedWrapObj>::Consumer cons(ring);
      for (uint32_t i = 1; i <= 80u; ++i) {
        ASSERT_TRUE(prod.try_emplace(i));
        auto b = cons.try_read();
        ASSERT_TRUE(b);
        auto ch = b.next();
        ASSERT_TRUE(ch);
        ASSERT_EQ(ch.data[0].id, i);
        b.release();
      }
    }
    ASSERT_EQ(TrackedWrapObj::live.load(), 0);
  }
}

TEST(Uint32WraparoundTest, MpmcRingWaitAllDropOldestKafkaAndPinAtZeroCrossUint32Max) {
  const uint32_t kStarts[] = {0x7FFFFF80u, 0xFFFFFF80u, 0xFFFFFFF0u};
  for (uint32_t base : kStarts) {
    // 1. WaitAllReaders with 2 Kafka consumer groups + 1 independent subscriber + pin right across 0x00000000!
    TrackedWrapObj::live.store(0);
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 512;
      opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
      auto ring = zeroring::MpmcRing<TrackedWrapObj>::Create(opt);
      Hook::seed_mpmc_frame(*ring, base);

      zeroring::MpmcRing<TrackedWrapObj>::Producer prod(ring);
      zeroring::MpmcRing<TrackedWrapObj>::Consumer g0(ring, 0);
      zeroring::MpmcRing<TrackedWrapObj>::Consumer g1(ring, 1);
      zeroring::MpmcRing<TrackedWrapObj>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);

      uint64_t sum_g0 = 0, sum_g1 = 0, sum_sub = 0;
      uint32_t cnt_g0 = 0, cnt_g1 = 0, cnt_sub = 0;
      constexpr uint32_t kN = 120u;

      for (uint32_t i = 1; i <= kN; ++i) {
        while (!prod.try_emplace(i)) {
          if (auto b = g0.try_read()) {
            while (auto ch = b.next()) {
              for (size_t k = 0; k < ch.size; ++k) {
                sum_g0 += ch.data[k].id;
                ++cnt_g0;
              }
            }
          }
          if (auto b = g1.try_read()) {
            while (auto ch = b.next()) {
              for (size_t k = 0; k < ch.size; ++k) {
                sum_g1 += ch.data[k].id;
                ++cnt_g1;
              }
            }
          }
          if (auto b = sub.try_read()) {
            while (auto ch = b.next()) {
              for (size_t k = 0; k < ch.size; ++k) {
                sum_sub += ch.data[k].id;
                ++cnt_sub;
              }
            }
          }
        }
        // Hold an active hazard pin on g0 right across the 0xFFFFFFFF -> 0x00000000 transition!
        if (i == 1u || i == 2u) {
          auto pinned = g0.try_read();
          ASSERT_TRUE(pinned);
          while (auto ch = pinned.next()) {
            for (size_t k = 0; k < ch.size; ++k) {
              sum_g0 += ch.data[k].id;
              ++cnt_g0;
            }
          }
          // Push another frame while `pinned` is still alive, then release `pinned`.
          if (i < kN) {
            ++i;
            ASSERT_TRUE(prod.try_emplace(i));
          }
          pinned.release();
        }
      }

      // Final drain
      while (auto b = g0.try_read()) {
        while (auto ch = b.next()) {
          for (size_t k = 0; k < ch.size; ++k) {
            sum_g0 += ch.data[k].id;
            ++cnt_g0;
          }
        }
      }
      while (auto b = g1.try_read()) {
        while (auto ch = b.next()) {
          for (size_t k = 0; k < ch.size; ++k) {
            sum_g1 += ch.data[k].id;
            ++cnt_g1;
          }
        }
      }
      while (auto b = sub.try_read()) {
        while (auto ch = b.next()) {
          for (size_t k = 0; k < ch.size; ++k) {
            sum_sub += ch.data[k].id;
            ++cnt_sub;
          }
        }
      }

      const uint64_t exp_sum = static_cast<uint64_t>(kN) * (kN + 1u) / 2u;
      ASSERT_EQ(cnt_g0, kN);
      ASSERT_EQ(cnt_g1, kN);
      ASSERT_EQ(cnt_sub, kN);
      ASSERT_EQ(sum_g0, exp_sum);
      ASSERT_EQ(sum_g1, exp_sum);
      ASSERT_EQ(sum_sub, exp_sum);
      if (base >= 0xFFFFFF00u) {
        ASSERT_LT(Hook::mpmc_frame_write_pos(*ring), 0x00100000u);
      } else {
        ASSERT_GT(Hook::mpmc_frame_write_pos(*ring), 0x80000000u);
      }
    }
    ASSERT_EQ(TrackedWrapObj::live.load(), 0);

    // 2. kDropOldest non-trivial eviction + active pin across UINT32_MAX (zero leaks, no corruption!)
    TrackedWrapObj::live.store(0);
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 512;
      opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
      auto ring = zeroring::MpmcRing<TrackedWrapObj>::Create(opt);
      Hook::seed_mpmc_frame(*ring, base);

      zeroring::MpmcRing<TrackedWrapObj>::Producer prod(ring);
      zeroring::MpmcRing<TrackedWrapObj>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);
      ASSERT_TRUE(prod.try_emplace(1000u));
      auto pinned = sub.try_read();
      ASSERT_TRUE(pinned);
      auto pch = pinned.next();
      ASSERT_TRUE(pch);
      ASSERT_EQ(pch.data[0].id, 1000u);

      // Flood across UINT32_MAX while `pinned` pins the pre-wrap frame (later releases and catches up!)
      uint32_t pushed = 0;
      for (uint32_t i = 1; i <= 100u; ++i) {
        if (prod.try_emplace(1000u + i)) {
          ++pushed;
        }
      }
      ASSERT_EQ(pch.data[0].id, 1000u);
      ASSERT_EQ(pch.data[0].payload, "item_1000");
      pinned.release();

      // Now flood freely across UINT32_MAX and confirm eviction + read stay strictly monotonic
      for (uint32_t i = 1; i <= 100u; ++i) {
        ASSERT_TRUE(prod.try_emplace(2000u + i));
      }
      uint32_t prev = 0;
      uint32_t got = 0;
      while (auto b = sub.try_read()) {
        while (auto ch = b.next()) {
          for (size_t k = 0; k < ch.size; ++k) {
            ASSERT_GT(ch.data[k].id, prev);
            prev = ch.data[k].id;
            ++got;
          }
        }
      }
      ASSERT_GT(got, 0u);
      ASSERT_EQ(prev, 2100u);
    }
    ASSERT_EQ(TrackedWrapObj::live.load(), 0);
  }
}

TEST(Uint32WraparoundTest, PubSubDropOldestSynthesized64BitCursorAndAnchorsCrossUint32Max) {
  // Test both half-epoch flips:
  //   - 0x7FFFFFF0u (half_epochs 0 -> 1, crossing 0x7FFFFFFF -> 0x80000000)
  //   - 0xFFFFFFF0u (half_epochs 1 -> 2, crossing 0xFFFFFFFF -> 0x00000000)
  struct Case {
    uint32_t base_u;
    uint32_t half_epochs;
  };
  const Case kCases[] = {
      {0x7FFFFFE8u, 0u},
      {0xFFFFFFE8u, 1u},
      {0xFFFFFFF8u, 1u},
  };

  for (const auto& tc : kCases) {
    zeroring::PubSubOptions opt;
    opt.capacity_bytes = 256;
    using Ring = zeroring::PubSubRing<uint32_t>;
    auto ring = Ring::Create(opt);
    Hook::seed_pubsub_drop(*ring, tc.base_u, tc.half_epochs);

    const uint64_t start64 = Hook::pubsub_drop_claim64(*ring);
    Ring::Publisher pub(ring);
    Ring::Subscriber fast_sub(ring, zeroring::SubscribeStart::kTail);
    Ring::Subscriber slow_sub(ring, zeroring::SubscribeStart::kTail);

    // 1. Sequential read across exact 32-bit flip without overwrite
    for (uint32_t i = 1; i <= 40u; ++i) {
      ASSERT_TRUE(pub.publish(i));
      uint32_t out = 0;
      auto res = fast_sub.try_read(&out, 1);
      ASSERT_TRUE(res) << "base_u=0x" << std::hex << tc.base_u << " i=" << std::dec << i;
      ASSERT_EQ(out, i);
      ASSERT_EQ(res.dropped_bytes, 0u);
    }

    const uint64_t mid64 = Hook::pubsub_drop_claim64(*ring);
    ASSERT_GT(mid64, start64);
    if (tc.base_u >= 0xFFFFFF00u) {
      ASSERT_GE(mid64, uint64_t{1} << 32);
    } else {
      ASSERT_GE(mid64, uint64_t{1} << 31);
    }

    // 2. Slow subscriber was left behind BEFORE the 32-bit wrap; now flood and force anchor resync!
    for (uint32_t i = 41u; i <= 120u; ++i) {
      ASSERT_TRUE(pub.publish(i));
    }

    uint32_t prev = 0;
    uint64_t total_drop = 0;
    uint32_t slow_got = 0;
    while (true) {
      uint32_t out = 0;
      auto res = slow_sub.try_read(&out, 1);
      if (!res) break;
      total_drop += res.dropped_bytes;
      ASSERT_GT(out, prev);
      prev = out;
      ++slow_got;
    }
    ASSERT_GT(total_drop, 0u);
    ASSERT_GT(slow_got, 0u);
    ASSERT_EQ(prev, 120u);

    // 3. Late subscriber attaching with kOldestAvailable AFTER the 32-bit wrap replays valid frames
    Ring::Subscriber late_sub(ring, zeroring::SubscribeStart::kOldestAvailable);
    uint32_t late_prev = 0;
    uint32_t late_got = 0;
    while (true) {
      uint32_t out = 0;
      auto res = late_sub.try_read(&out, 1);
      if (!res) break;
      ASSERT_GT(out, late_prev);
      late_prev = out;
      ++late_got;
    }
    ASSERT_GT(late_got, 0u);
    ASSERT_EQ(late_prev, 120u);
  }
}

TEST(Uint32WraparoundTest, ChunkPoolZeroCopyBroadcastAndLatestBufferWrapAbaAndSequences) {
  // 1. ChunkPool: 16-bit ABA tag (0xFFFE -> 0x0000+) AND 32-bit generation (0xFFFFFFFE -> 0x00000000+)
  {
    zeroring::ChunkPoolOptions opt;
    opt.chunk_count = 4;
    opt.chunk_elements = 1;
    zeroring::ChunkPool<uint32_t> pool(opt);
    Hook::seed_chunk_pool(pool, 0xFFFEu, 0xFFFFFFFEu);

    auto l1 = pool.allocate();
    ASSERT_TRUE(l1);
    l1.emplace_back(111u);
    auto s1 = std::move(l1).share();
    const auto stale_tok = s1.token();
    ASSERT_EQ(stale_tok.generation, 0xFFFFFFFFu);

    // Valid token while pinned
    auto dup = pool.try_acquire_shared(stale_tok);
    ASSERT_TRUE(dup);
    ASSERT_EQ(*dup, 111u);
    dup.reset();
    s1.reset();  // Last ref dropped -> generation wraps 0xFFFFFFFF -> 0x00000000!

    // Stale token from 0xFFFFFFFF MUST fail after recycle wrap to 0x00000000!
    ASSERT_FALSE(pool.try_acquire_shared(stale_tok));

    // Re-allocate across 16-bit ABA tag wrap (0xFFFF -> 0x0000 -> 0x0001) & generation wrap (0 -> 1 -> ...)
    for (uint32_t i = 0; i < 20u; ++i) {
      auto l = pool.allocate();
      ASSERT_TRUE(l);
      l.emplace_back(200u + i);
      auto s = std::move(l).share();
      auto ok = pool.try_acquire_shared(s.token());
      ASSERT_TRUE(ok);
      ASSERT_EQ(*ok, 200u + i);
      ASSERT_FALSE(pool.try_acquire_shared(stale_tok));
    }
    ASSERT_EQ(pool.available_chunks(), 4u);
  }

  // 2. ZeroCopyBroadcast: claim_seq_ & pub_seq_ crossing 0x7FFFFFFF->0x80000000 and 0xFFFFFFFF->0x00000000
  const uint32_t kSeqStarts[] = {0x7FFFFFFAu, 0xFFFFFFFAu};
  for (uint32_t base_seq : kSeqStarts) {
    zeroring::ZeroCopyBroadcast<uint32_t>::Options opt;
    opt.ring_capacity = 4;
    opt.extra_chunks = 4;
    opt.chunk_elements = 1;
    zeroring::ZeroCopyBroadcast<uint32_t> zcb(opt);
    Hook::seed_zcb(zcb, base_seq);

    zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber fast_sub(zcb, zeroring::SubscribeStart::kTail);
    zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber slow_sub(zcb, zeroring::SubscribeStart::kTail);

    for (uint32_t i = 1; i <= 12u; ++i) {
      auto l = zcb.allocate();
      ASSERT_TRUE(l);
      l.emplace_back(i);
      ASSERT_TRUE(zcb.publish(std::move(l)));
      uint64_t dropped = 0;
      auto got = fast_sub.try_read(&dropped);
      ASSERT_TRUE(got);
      ASSERT_EQ(*got, i);
      ASSERT_EQ(dropped, 0u);
    }

    if (base_seq >= 0xFFFFFF00u) {
      ASSERT_LT(Hook::zcb_pub_seq(zcb), 0x00000100u);
    } else {
      ASSERT_GT(Hook::zcb_pub_seq(zcb), 0x80000000u);
    }

    // Slow subscriber catches up across the 32-bit sequence wrap!
    uint64_t slow_drop = 0;
    auto slow_got = slow_sub.try_read(&slow_drop);
    ASSERT_TRUE(slow_got);
    ASSERT_GT(slow_drop, 0u);
    ASSERT_GE(*slow_got, 9u);

    // Late kOldestAvailable subscriber after wrap replays the last 4 frames [9..12]
    zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber late_sub(zcb, zeroring::SubscribeStart::kOldestAvailable);
    uint32_t expected = 9u;
    while (auto g = late_sub.try_read()) {
      ASSERT_EQ(*g, expected);
      ++expected;
    }
    ASSERT_EQ(expected, 13u);
  }

  // 3. LatestBuffer: 16-bit tag + 32-bit sequence crossing 0x7FFFFFFF->0x80000000 and 0xFFFFFFFF->0x00000000
  const uint32_t kLbStarts[] = {0x7FFFFFF8u, 0xFFFFFFF8u};
  for (uint32_t base_seq : kLbStarts) {
    TrackedWrapObj::live.store(0);
    {
      zeroring::LatestBuffer<TrackedWrapObj, 3> lb;
      Hook::seed_latest(lb, base_seq);

      for (uint32_t i = 1; i <= 20u; ++i) {
        lb.emplace(i);
        auto g = lb.read_latest();
        ASSERT_TRUE(g);
        ASSERT_EQ(g->id, i);
        ASSERT_EQ(g.sequence(), static_cast<uint32_t>(base_seq + i));
      }
    }
    ASSERT_EQ(TrackedWrapObj::live.load(), 0);
  }
}

TEST(Uint32WraparoundTest, ConcurrentPubSubDropOldestAndMpmcFrameRolloverStress) {
  // 1. Concurrent 2-writer + 2-reader PubSubRing<kDropOldest> crossing 0x7FFFFFFF->0x80000000 & 0xFFFFFFFF->0x00000000
  //    Directly hammers the lock-free 2x32-bit half_epochs_ + claim_units_ 64-bit synthesis under TSan!
  struct PubSubCase {
    uint32_t base_u;
    uint32_t half_epochs;
  };
  const PubSubCase kPsCases[] = {{0x7FFFFFE8u, 0u}, {0xFFFFFFE8u, 1u}};
  for (const auto& tc : kPsCases) {
    zeroring::PubSubOptions opt;
    opt.capacity_bytes = 512;
    using Ring = zeroring::PubSubRing<uint64_t>;
    auto ring = Ring::Create(opt);
    Hook::seed_pubsub_drop(*ring, tc.base_u, tc.half_epochs);

    std::atomic<bool> done{false};
    std::atomic<uint32_t> read_ok{0};
    constexpr uint32_t kPerWriter = 1500u;

    std::vector<std::thread> readers;
    for (int r = 0; r < 2; ++r) {
      readers.emplace_back([&] {
        Ring::Subscriber sub(ring, zeroring::SubscribeStart::kTail);
        uint32_t local_ok = 0;
        uint64_t prev_by_w[2]{0, 0};
        while (!done.load(std::memory_order_acquire)) {
          uint64_t val = 0;
          if (sub.try_read(&val, 1)) {
            const uint32_t wid = static_cast<uint32_t>(val >> 32u);
            const uint32_t seq = static_cast<uint32_t>(val & 0xFFFFFFFFu);
            ASSERT_LT(wid, 2u);
            ASSERT_GT(seq, prev_by_w[wid]);
            prev_by_w[wid] = seq;
            ++local_ok;
          } else {
            std::this_thread::yield();
          }
        }
        read_ok.fetch_add(local_ok, std::memory_order_relaxed);
      });
    }

    std::vector<std::thread> writers;
    for (uint32_t w = 0; w < 2u; ++w) {
      writers.emplace_back([&, w] {
        Ring::Publisher pub(ring);
        for (uint32_t i = 1; i <= kPerWriter; ++i) {
          ASSERT_TRUE(pub.publish((static_cast<uint64_t>(w) << 32u) | i));
        }
      });
    }
    for (auto& t : writers) t.join();
    done.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();

    const uint64_t end64 = Hook::pubsub_drop_claim64(*ring);
    if (tc.base_u >= 0xFFFFFF00u) {
      ASSERT_GE(end64, uint64_t{1} << 32);
    } else {
      ASSERT_GE(end64, uint64_t{1} << 31);
    }
  }

  // 2. Concurrent 2P + 2 competing Consumers + 1 Subscriber on MpmcRing crossing 0xFFFFFFFF -> 0x00000000
  TrackedWrapObj::live.store(0);
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<TrackedWrapObj>::Create(opt);
    Hook::seed_mpmc_frame(*ring, 0xFFFFFF80u);

    constexpr uint32_t kProds = 2u;
    constexpr uint32_t kPerProd = 400u;
    constexpr uint32_t kTotal = kProds * kPerProd;
    std::atomic<uint32_t> cons_cnt{0};
    std::atomic<uint64_t> cons_sum{0};
    std::atomic<uint32_t> sub_cnt{0};
    std::atomic<uint64_t> sub_sum{0};

    // Attach subscriber before producers start so it sees all kTotal frames across 0xFFFFFFFF -> 0x00000000.
    zeroring::MpmcRing<TrackedWrapObj>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);
    std::thread sub_t([&] {
      while (sub_cnt.load(std::memory_order_acquire) < kTotal) {
        if (auto b = sub.read_for(std::chrono::milliseconds(20))) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              sub_sum.fetch_add(ch.data[i].id, std::memory_order_relaxed);
              sub_cnt.fetch_add(1u, std::memory_order_release);
            }
          }
        }
      }
    });

    std::atomic<uint32_t> cons_ready{0};
    std::vector<std::thread> workers;
    for (uint32_t c = 0; c < 2u; ++c) {
      workers.emplace_back([&] {
        zeroring::MpmcRing<TrackedWrapObj>::Consumer cons(ring, 0);
        cons_ready.fetch_add(1u, std::memory_order_release);
        while (cons_cnt.load(std::memory_order_acquire) < kTotal) {
          if (auto b = cons.read_for(std::chrono::milliseconds(10))) {
            uint32_t n = 0;
            uint64_t s = 0;
            while (auto ch = b.next()) {
              for (size_t i = 0; i < ch.size; ++i) {
                s += ch.data[i].id;
                ++n;
              }
            }
            b.release();
            cons_sum.fetch_add(s, std::memory_order_relaxed);
            cons_cnt.fetch_add(n, std::memory_order_release);
          }
        }
      });
    }
    // Wait until Group 0 consumers attach before producing, otherwise `sub` alone can reclaim early frames.
    while (cons_ready.load(std::memory_order_acquire) < 2u) {
      std::this_thread::yield();
    }
    for (uint32_t p = 0; p < kProds; ++p) {
      workers.emplace_back([&] {
        zeroring::MpmcRing<TrackedWrapObj>::Producer prod(ring);
        for (uint32_t i = 1; i <= kPerProd; ++i) {
          while (!prod.try_emplace(i)) {
            std::this_thread::yield();
          }
        }
      });
    }

    for (auto& t : workers) t.join();
    sub_t.join();
    const uint64_t exp_sum = static_cast<uint64_t>(kProds) * kPerProd * (kPerProd + 1u) / 2u;
    ASSERT_EQ(cons_cnt.load(), kTotal);
    ASSERT_EQ(cons_sum.load(), exp_sum);
    ASSERT_EQ(sub_cnt.load(), kTotal);
    ASSERT_EQ(sub_sum.load(), exp_sum);
    ASSERT_LT(Hook::mpmc_frame_write_pos(*ring), 0x00100000u);
  }
  ASSERT_EQ(TrackedWrapObj::live.load(), 0);
}

TEST(Uint32WraparoundTest, MpmcRingMixedStrictBestEffortRetentionAndLatestCrossUint32Max) {
  TrackedWrapObj::live.store(0);
  {
    using Ring = zeroring::MpmcRing<TrackedWrapObj, 4>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 512;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;
    opt.enable_notify = true;
    auto ring = Ring::Create(opt);
    Hook::seed_mpmc_frame(*ring, 0xFFFFFF80u);

    zeroring::SubscriberOptions strict_opt{zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kStrict,
                                           zeroring::ConsumePolicy::kSequential};
    zeroring::SubscriberOptions be_opt{zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kBestEffort,
                                       zeroring::ConsumePolicy::kSequential};
    zeroring::SubscriberOptions latest_opt{zeroring::SubscribeStart::kOldestAvailable,
                                           zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kLatest};
    Ring::Subscriber sub_strict(ring, strict_opt);
    Ring::Subscriber sub_be_slow(ring, be_opt);
    Ring::Subscriber sub_latest(ring, latest_opt);
    ASSERT_TRUE(sub_strict.valid() && sub_be_slow.valid() && sub_latest.valid());

    constexpr uint32_t kTotal = 200u;
    Ring::Publisher pub(ring);

    // Push & drain strict across 0xFFFFFFFF -> 0x00000000 while sub_be_slow lags and sub_latest jumps!
    uint32_t latest_prev = 0u;
    for (uint32_t i = 1u; i <= kTotal; ++i) {
      ASSERT_TRUE(pub.try_emplace(i));
      TrackedWrapObj m{};
      ASSERT_TRUE(sub_strict.try_read(&m, 1));
      ASSERT_EQ(m.id, i);
      if ((i % 20u) == 0u) {
        TrackedWrapObj lm{};
        ASSERT_TRUE(sub_latest.try_read(&lm, 1));
        ASSERT_EQ(lm.id, i);
        ASSERT_GT(lm.id, latest_prev);
        latest_prev = lm.id;
      }
    }
    ASSERT_LT(Hook::mpmc_frame_write_pos(*ring), 0x00100000u);
    ASSERT_EQ(sub_strict.dropped_frames(), 0u);
    ASSERT_GT(sub_be_slow.dropped_frames(), 0u);
    ASSERT_GT(sub_latest.dropped_frames(), 0u);

    // Push 3 more post-wrap frames and verify SubscribeStart::kLatestSample lands on the exact newest frame!
    for (uint32_t i = kTotal + 1u; i <= kTotal + 3u; ++i) {
      ASSERT_TRUE(pub.try_emplace(i));
    }
    Ring::Subscriber sub_from_latest(ring, zeroring::SubscribeStart::kLatestSample);
    ASSERT_TRUE(sub_from_latest.valid());
    TrackedWrapObj fl{};
    ASSERT_TRUE(sub_from_latest.try_read(&fl, 1));
    ASSERT_EQ(fl.id, kTotal + 3u);
    ASSERT_FALSE(sub_from_latest.try_read(&fl, 1));
  }
  ASSERT_EQ(TrackedWrapObj::live.load(), 0);
}

TEST(Uint32WraparoundTest, Commit2ShrinkOnCommitFlushAndStreamCrossUint32Max) {
  // 1) MpscRing: Shrink-on-Commit & Cancel-Rewind crossing 0xFFFFFFFF -> 0x00000000 + flush!
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 256;
    opt.enable_notify = true;
    zeroring::ByteMpscRing ring(opt);
    Hook::seed_mpsc_frame(ring, 0xFFFFFFC0u);  // offset 192, to_end = 64!

    zeroring::ByteMpscRing::Producer prod(ring);
    zeroring::ByteMpscRing::Consumer cons(ring);

    using Geom = zeroring::detail::FrameGeometry<uint8_t>;
    constexpr size_t kMaxToEnd = 64u - Geom::kPayloadOffset;
    constexpr uint32_t kFrame8 = Geom::FrameBytesConst(8);

    // Reserve kMaxToEnd (64B frame -> claim_end wraps to 0x00000000!), dirty tail, shrink-commit 8B!
    // Rewinds write_pos_ backward across 0x00000000 -> 0xFFFFFFC0 + kFrame8!
    auto r1 = prod.try_reserve(kMaxToEnd);
    ASSERT_TRUE(r1);
    std::memset(r1.raw_bytes().data, 0xFF, r1.raw_bytes().size);
    std::memcpy(r1.raw_bytes().data, "wrap_ok1", 8);
    r1.commit(8);
    ASSERT_EQ(Hook::mpsc_frame_write_pos(ring), 0xFFFFFFC0u + kFrame8);

    // Reserve remaining tail to 0x00000000, cancel -> rewinds across 0x00000000 back to 0xFFFFFFC0 + kFrame8!
    const size_t rem_payload = (64u - kFrame8) - Geom::kPayloadOffset;
    auto rc = prod.try_reserve(rem_payload);
    ASSERT_TRUE(rc);
    std::memset(rc.raw_bytes().data, 0xEE, rc.raw_bytes().size);
    rc.cancel();
    ASSERT_EQ(Hook::mpsc_frame_write_pos(ring), 0xFFFFFFC0u + kFrame8);

    // Reserve kMaxToEnd (64B frame > remaining tail -> wraps across 0x00000000!), shrink-commit 8B!
    auto r2 = prod.try_reserve(kMaxToEnd);
    ASSERT_TRUE(r2);
    std::memset(r2.raw_bytes().data, 0xAA, r2.raw_bytes().size);
    std::memcpy(r2.raw_bytes().data, "wrap_ok2", 8);
    r2.commit(8);
    ASSERT_EQ(Hook::mpsc_frame_write_pos(ring), kFrame8);

    ASSERT_FALSE(ring.flush(std::chrono::milliseconds(5)));
    auto b = cons.try_read();
    ASSERT_TRUE(b);
    auto c1 = b.next();
    auto c2 = b.next();
    ASSERT_EQ(c1.size, 8u);
    ASSERT_EQ(std::memcmp(c1.data, "wrap_ok1", 8), 0);
    ASSERT_EQ(c2.size, 8u);
    ASSERT_EQ(std::memcmp(c2.data, "wrap_ok2", 8), 0);
    b.release();
    ASSERT_TRUE(ring.flush(std::chrono::milliseconds(50)));
  }

  // 2) MpmcRing: Shrink-on-Commit + kLatest attach + flush crossing 0xFFFFFFFF -> 0x00000000!
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 256;
    opt.enable_notify = true;
    auto ring = zeroring::ByteMpmcRing::Create(opt);
    Hook::seed_mpmc_frame(*ring, 0xFFFFFFC0u);

    zeroring::ByteMpmcRing::Producer prod(ring);
    zeroring::ByteMpmcRing::Consumer cons(ring);

    using Geom = zeroring::detail::FrameGeometry<uint8_t>;
    constexpr size_t kMaxToEnd = 64u - Geom::kPayloadOffset;
    constexpr uint32_t kFrame8 = Geom::FrameBytesConst(8);

    // Uncommitted reservation spanning to 0x00000000 while kLatest subscriber attaches!
    auto r = prod.try_reserve(kMaxToEnd);
    ASSERT_TRUE(r);
    std::memset(r.raw_bytes().data, 0xFF, r.raw_bytes().size);
    zeroring::ByteMpmcRing::Subscriber sub_lat(ring, zeroring::SubscribeStart::kTail);
    ASSERT_TRUE(sub_lat.valid());

    std::memcpy(r.raw_bytes().data, "mpmc_sh!", 8);
    r.commit(8);  // Rewinds 0x00000000 -> 0xFFFFFFC0 + kFrame8
    ASSERT_EQ(Hook::mpmc_frame_write_pos(*ring), 0xFFFFFFC0u + kFrame8);

    // Push wrapped frame crossing 0x00000000.
    ASSERT_TRUE(prod.try_write_bytes("postwrap", 8));
    auto rwrap = prod.try_reserve(kMaxToEnd);
    ASSERT_TRUE(rwrap);
    std::memcpy(rwrap.raw_bytes().data, "crossed!", 8);
    rwrap.commit(8);
    ASSERT_LT(Hook::mpmc_frame_write_pos(*ring), 0x00000100u);

    ASSERT_FALSE(ring->flush(std::chrono::milliseconds(5)));
    auto cb = cons.try_read();
    ASSERT_TRUE(cb);
    cb.release();
    // Still blocked until sub_lat drains!
    ASSERT_FALSE(ring->flush(std::chrono::milliseconds(5)));
    auto sb = sub_lat.try_read();
    ASSERT_TRUE(sb);
    std::vector<std::string> got;
    while (auto ch = sb.next()) {
      got.emplace_back(reinterpret_cast<const char*>(ch.data), ch.size);
    }
    sb.release();
    ASSERT_EQ(got.size(), 3u);
    ASSERT_EQ(got[0], "mpmc_sh!");
    ASSERT_EQ(got[1], "postwrap");
    ASSERT_EQ(got[2], "crossed!");
    ASSERT_TRUE(ring->flush(std::chrono::milliseconds(50)));
  }

  // 3) SpscRing & ShmSpscRing: 2-pass try_push_stream / try_pop_stream / readable / flush crossing UINT32_MAX!
  {
    zeroring::SpscOptions opt;
    opt.capacity = 8;
    opt.enable_notify = true;
    zeroring::SpscRing<std::byte> ring(opt);
    Hook::seed_spsc(ring, 0xFFFFFFFDu);  // offset 5, 3 slots before 0x00000000!

    zeroring::SpscRing<std::byte>::Producer prod(ring);
    zeroring::SpscRing<std::byte>::Consumer cons(ring);

    const char msg[8] = {'1', '2', '3', '4', '5', '6', '7', '8'};
    ASSERT_EQ(prod.try_write_stream(msg, 8), 8u);  // 3 tail + 5 head across 0xFFFFFFFF -> 0x00000000!
    ASSERT_EQ(Hook::spsc_in(ring), 0x00000005u);
    ASSERT_EQ(ring.readable(), 8u);
    ASSERT_FALSE(ring.flush(std::chrono::milliseconds(5)));

    char dst[8]{};
    ASSERT_EQ(cons.try_read_stream(dst, 8), 8u);
    ASSERT_EQ(std::memcmp(dst, msg, 8), 0);
    ASSERT_EQ(ring.readable(), 0u);
    ASSERT_TRUE(ring.flush(std::chrono::milliseconds(50)));
  }

  {
    constexpr size_t kCap = 8;
    constexpr size_t kBytes = zeroring::ShmSpscRing<std::byte, 64>::RequiredBufferBytes(kCap);
    alignas(64) std::array<std::byte, kBytes> mem{};
    auto ring = zeroring::ShmSpscRing<std::byte, 64>::CreateInPlace(mem.data(), mem.size(), kCap);
    ASSERT_TRUE(ring);
    Hook::seed_shm_spsc(ring, 0xFFFFFFFDu);

    zeroring::ShmSpscRing<std::byte, 64>::Producer prod(ring);
    zeroring::ShmSpscRing<std::byte, 64>::Consumer cons(ring);

    const char msg[8] = {'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'};
    ASSERT_EQ(prod.try_write_stream(msg, 8), 8u);
    ASSERT_EQ(Hook::shm_spsc_in(ring), 0x00000005u);
    ASSERT_EQ(ring.readable(), 8u);
    char dst[8]{};
    ASSERT_EQ(cons.try_read_stream(dst, 8), 8u);
    ASSERT_EQ(std::memcmp(dst, msg, 8), 0);
    ASSERT_EQ(ring.readable(), 0u);
  }
}

TEST(Uint32WraparoundTest, ShmFramePoolCrosses30BitSeqAnd16BitGenWrap) {
  using Pool = zeroring::ShmFramePool<uint32_t, 64>;
  zeroring::ShmFramePoolOptions opt;
  opt.frame_bytes = 64u;
  opt.slot_count = 4u;
  opt.payload_align = 64u;
  opt.max_readers = 4u;
  const size_t kBytes = Pool::RequiredBufferBytes(opt);

  alignas(64) std::vector<std::byte> storage(kBytes + 64u);
  void* ptr = storage.data();
  size_t space = storage.size();
  ASSERT_NE(std::align(64u, kBytes, ptr, space), nullptr);

  auto pool = Pool::CreateInPlace(ptr, kBytes, opt);
  ASSERT_TRUE(pool);

  // Seed 4 frames before 30-bit seq wrap (0x3FFFFFFF -> 0x00000000),
  // 2 cycles before 16-bit gen16 wrap (0xFFFF -> 0x0001 skipping 0),
  // and 2 frames before 32-bit published_count wrap (0xFFFFFFFF -> 0x00000000)!
  Hook::seed_shm_frame_pool(pool, 0x3FFFFFFCu, 0xFFFEu, 0xFFFFFFFEu);

  Pool::Writer writer(pool, 1u);
  Pool::Reader seq_reader(pool, zeroring::SubscribeStart::kTail, zeroring::ConsumePolicy::kSequential, 2u);
  Pool::Reader lat_reader(pool, zeroring::SubscribeStart::kTail, zeroring::ConsumePolicy::kLatest, 3u);
  Pool::Reader pinner(pool, zeroring::SubscribeStart::kTail, zeroring::ConsumePolicy::kSequential, 4u);
  ASSERT_TRUE(writer.valid() && seq_reader.valid() && lat_reader.valid() && pinner.valid());

  // Publish first frame and hold a pin on it across the 30-bit seq & 16-bit gen16 wrap!
  const uint32_t first_val = 1000u;
  ASSERT_TRUE(writer.try_publish(&first_val, sizeof(first_val), first_val));
  auto pinned_v = pinner.try_take();
  ASSERT_TRUE(pinned_v);
  ASSERT_EQ(pinned_v.seq(), 0x3FFFFFFCu);
  ASSERT_NE(pinned_v.generation(), 0u);
  {
    auto sv = seq_reader.try_take();
    ASSERT_TRUE(sv);
    ASSERT_EQ(sv.seq(), 0x3FFFFFFCu);
    ASSERT_EQ(sv.meta(), first_val);
  }

  // Publish 40 more frames across 0x3FFFFFFF -> 0x00000000 and gen16 0xFFFF -> 0x0001!
  for (uint32_t i = 1u; i <= 40u; ++i) {
    const uint32_t val = 1000u + i;
    ASSERT_TRUE(writer.try_publish(&val, sizeof(val), val));

    auto sv = seq_reader.try_take();
    ASSERT_TRUE(sv);
    ASSERT_EQ(sv.meta(), val);
    ASSERT_EQ(sv.seq(), (0x3FFFFFFCu + i) & 0x3FFFFFFFu);
    ASSERT_NE(sv.generation(), 0u);
    uint32_t got_payload = 0u;
    std::memcpy(&got_payload, sv.data(), sizeof(got_payload));
    ASSERT_EQ(got_payload, val);
    sv.release();

    if ((i % 8u) == 0u) {
      auto lv = lat_reader.try_take();
      ASSERT_TRUE(lv);
      ASSERT_EQ(lv.meta(), val);
      ASSERT_NE(lv.generation(), 0u);
      lv.release();
    }
  }

  ASSERT_LT(Hook::shm_frame_pool_write_seq(pool), 64u);
  ASSERT_EQ(seq_reader.dropped_frames(), 0u);
  ASSERT_GT(lat_reader.dropped_frames(), 0u);

  // Pinned pre-wrap slot MUST still be 100% intact after 40 post-wrap overwrites!
  uint32_t pinned_payload = 0u;
  std::memcpy(&pinned_payload, pinned_v.data(), sizeof(pinned_payload));
  ASSERT_EQ(pinned_payload, first_val);
  pinned_v.release();

  // Late attach with kOldestAvailable & kLatestSample after 30-bit seq + 32-bit published_count wrap!
  pinner.close();
  Pool::Reader late_from_latest(pool, zeroring::SubscribeStart::kLatestSample, zeroring::ConsumePolicy::kSequential,
                                5u);
  ASSERT_TRUE(late_from_latest.valid());
  auto lfv = late_from_latest.try_take();
  ASSERT_TRUE(lfv);
  ASSERT_EQ(lfv.meta(), 1040u);
  lfv.release();
}

TEST(Uint32WraparoundTest, ShmMpmcSlotAndVarCross30BitSeq13BitSlot19BitGranuleAnd32BitPubWrap) {
  // 1) ShmMpmcSlotRing: crosses 30-bit write_seq (0x3FFFFFFF -> 0) & 32-bit published_count (0xFFFFFFFF -> 0)!
  {
    using SlotRing = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 16u;
    opt.payload_align = 8u;
    opt.queue_depth = 4u;
    opt.max_tracked_consumers = 8u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;
    const size_t bytes = SlotRing::RequiredBufferBytes(opt);
    std::vector<std::byte> storage(bytes + 64u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(storage.data()) + 63u) & ~uintptr_t{63u});

    auto ring = SlotRing::CreateInPlace(ptr, bytes, opt);
    ASSERT_TRUE(ring);
    Hook::seed_shm_mpmc_slot(ring, 0x3FFFFFFCu, 0xFFFFFFFEu);

    SlotRing::Writer writer(ring, 1u);
    zeroring::ShmMpmcReaderOptions strict_opt{};
    strict_opt.start = zeroring::SubscribeStart::kTail;
    strict_opt.delivery = zeroring::DeliveryMode::kStrict;
    strict_opt.owner_id = 2u;
    SlotRing::Reader strict_r(ring, strict_opt);

    zeroring::ShmMpmcReaderOptions grp_opt{};
    grp_opt.group_id = 5u;
    grp_opt.start = zeroring::SubscribeStart::kTail;
    grp_opt.delivery = zeroring::DeliveryMode::kStrict;
    grp_opt.owner_id = 3u;
    SlotRing::Reader gw1(ring, grp_opt);
    SlotRing::Reader gw2(ring, grp_opt);

    zeroring::ShmMpmcReaderOptions lat_opt{};
    lat_opt.start = zeroring::SubscribeStart::kTail;
    lat_opt.delivery = zeroring::DeliveryMode::kBestEffort;
    lat_opt.consume = zeroring::ConsumePolicy::kLatest;
    SlotRing::Reader lat_r(ring, lat_opt);
    ASSERT_TRUE(strict_r.valid() && gw1.valid() && gw2.valid() && lat_r.valid());

    uint32_t out[4]{};
    SlotRing::SampleInfo info{};
    for (uint32_t i = 0u; i < 40u; ++i) {
      const uint32_t tag = 2000u + i;
      const uint32_t words[4] = {tag, ~tag, i, tag ^ 0x55555555u};
      ASSERT_TRUE(writer.try_publish(words, tag));

      ASSERT_TRUE(strict_r.try_take(out, &info));
      ASSERT_EQ(info.meta, tag);
      ASSERT_EQ(info.seq, (0x3FFFFFFCu + i) & 0x3FFFFFFFu);
      ASSERT_EQ(out[0], tag);
      ASSERT_EQ(out[1], ~tag);

      ASSERT_TRUE(((i & 1u) ? gw2 : gw1).try_take(out, &info));
      ASSERT_EQ(info.meta, tag);

      if ((i % 8u) == 7u) {
        ASSERT_TRUE(lat_r.try_take(out, &info));
        ASSERT_EQ(info.meta, tag);
      }
    }
    ASSERT_LT(Hook::shm_mpmc_slot_write_seq(ring), 64u);
    ASSERT_EQ(strict_r.dropped_frames(), 0u);
    ASSERT_GT(lat_r.dropped_frames(), 0u);

    // Late attach with kFromLatest & kOldestAvailable AFTER both 30-bit seq & 32-bit pub_cnt wrapped!
    zeroring::ShmMpmcReaderOptions fl_opt{};
    fl_opt.start = zeroring::SubscribeStart::kLatestSample;
    fl_opt.delivery = zeroring::DeliveryMode::kBestEffort;
    SlotRing::Reader late_fl(ring, fl_opt);
    ASSERT_TRUE(late_fl.try_take(out, &info));
    ASSERT_EQ(info.meta, 2039u);
    ASSERT_FALSE(late_fl.try_take(out, &info));

    zeroring::ShmMpmcReaderOptions old_opt{};
    old_opt.start = zeroring::SubscribeStart::kOldestAvailable;
    old_opt.delivery = zeroring::DeliveryMode::kBestEffort;
    SlotRing::Reader late_old(ring, old_opt);
    uint32_t seen = 0u;
    while (late_old.try_take(out, &info)) {
      ASSERT_EQ(info.meta, 2036u + seen);
      ++seen;
    }
    ASSERT_EQ(seen, 4u);
  }

  // 2) ShmMpmcVarRing: crosses seq30 (0x3FFFFFFF->0), seq13 (0x1FFF->0), head_gran19 (0x7FFFF->0),
  //    gen16 (0xFFFF->1 skipping 0), AND published_count32 (0xFFFFFFFF->0) simultaneously!
  {
    using VarRing = zeroring::ShmMpmcVarRing<uint32_t, 64>;
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 2048u;
    opt.max_payload_bytes = 512u;
    opt.payload_align = 64u;
    opt.queue_depth = 4u;
    opt.max_readers = 8u;
    opt.max_tracked_consumers = 8u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;
    const size_t bytes = VarRing::RequiredBufferBytes(opt);
    std::vector<std::byte> storage(bytes + 64u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(storage.data()) + 63u) & ~uintptr_t{63u});

    auto ring = VarRing::CreateInPlace(ptr, bytes, opt);
    ASSERT_TRUE(ring);
    // Invariant: (seq30 & 0x1FFFu) == seq13; 0x3FFFFFFEu crosses BOTH seq30 and seq13 wrap in 2 pushes!
    Hook::seed_shm_mpmc_var(ring, 0x3FFFFFFEu, 0x1FFEu, 0x7FFFEu, 0xFFFEu, 0xFFFFFFFEu);

    VarRing::Writer writer(ring, 11u);
    zeroring::ShmMpmcReaderOptions strict_opt{};
    strict_opt.start = zeroring::SubscribeStart::kTail;
    strict_opt.delivery = zeroring::DeliveryMode::kStrict;
    strict_opt.owner_id = 12u;
    VarRing::Reader strict_r(ring, strict_opt);

    zeroring::ShmMpmcReaderOptions lat_opt{};
    lat_opt.start = zeroring::SubscribeStart::kTail;
    lat_opt.delivery = zeroring::DeliveryMode::kBestEffort;
    lat_opt.consume = zeroring::ConsumePolicy::kLatest;
    lat_opt.owner_id = 13u;
    VarRing::Reader lat_r(ring, lat_opt);
    ASSERT_TRUE(strict_r.valid() && lat_r.valid());

    for (uint32_t i = 0u; i < 40u; ++i) {
      const uint32_t tag = 3000u + i;
      const uint32_t len = 20u + ((i * 53u) % 240u);
      auto res = writer.try_reserve(len + 128u);  // Also exercise Shrink-on-Commit across wrap!
      ASSERT_TRUE(res);
      std::memset(res.data(), static_cast<int>(i & 0xFFu), len);
      ASSERT_TRUE(res.commit(len, tag));

      auto v = strict_r.try_take();
      ASSERT_TRUE(v);
      ASSERT_EQ(v.meta(), tag);
      ASSERT_EQ(v.seq(), (0x3FFFFFFEu + i) & 0x3FFFFFFFu);
      ASSERT_EQ(v.size(), len);
      ASSERT_EQ(static_cast<uint8_t>(v.bytes()[0]), static_cast<uint8_t>(i & 0xFFu));
      ASSERT_EQ(static_cast<uint8_t>(v.bytes()[len - 1u]), static_cast<uint8_t>(i & 0xFFu));
      v.release();

      if ((i % 8u) == 7u) {
        auto lv = lat_r.try_take();
        ASSERT_TRUE(lv);
        ASSERT_EQ(lv.meta(), tag);
        lv.release();
      }
    }

    ASSERT_LT(Hook::shm_mpmc_var_write_seq(ring), 64u);
    const uint32_t ps = Hook::shm_mpmc_var_prod_state(ring);
    ASSERT_LT(ps & 0x1FFFu, 64u);             // 13-bit prod_seq wrapped past 0!
    ASSERT_LT((ps >> 13u) & 0x7FFFFu, 512u);  // 19-bit head_granule wrapped past 0!
    ASSERT_EQ(strict_r.dropped_frames(), 0u);
    ASSERT_GT(lat_r.dropped_frames(), 0u);

    // Late attach with kFromLatest after all 5 wraparounds!
    zeroring::ShmMpmcReaderOptions fl_opt{};
    fl_opt.start = zeroring::SubscribeStart::kLatestSample;
    fl_opt.delivery = zeroring::DeliveryMode::kBestEffort;
    fl_opt.owner_id = 14u;
    VarRing::Reader late_fl(ring, fl_opt);
    auto lv = late_fl.try_take();
    ASSERT_TRUE(lv);
    ASSERT_EQ(lv.meta(), 3039u);
    lv.release();
  }
}

TEST(Uint32WraparoundTest, ConcurrentShmFramePoolAndPubSubLatestCrossWraparoundStress) {
  // 1) Multi-writer + multi-reader + pinned-view + mid-rollover late-attach on ShmFramePool
  //    crossing 30-bit seq (0x3FFFFFFF->0), 16-bit gen16 (0xFFFF->1), and 32-bit pub_cnt (0xFFFFFFFF->0).
  {
    using Pool = zeroring::ShmFramePool<uint32_t, 64>;
    zeroring::ShmFramePoolOptions opt{};
    opt.frame_bytes = 64u;
    opt.slot_count = 8u;
    opt.payload_align = 64u;
    opt.max_readers = 8u;
    const size_t bytes = Pool::RequiredBufferBytes(opt);
    std::vector<std::byte> storage(bytes + 64u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(storage.data()) + 63u) & ~uintptr_t{63u});

    auto pool = Pool::CreateInPlace(ptr, bytes, opt);
    ASSERT_TRUE(pool);
    Hook::seed_shm_frame_pool(pool, 0x3FFFFF80u, 0xFFF0u, 0xFFFFFF80u);

    Pool::Writer seed_w(pool, 1u);
    Pool::Reader pinner(pool, zeroring::SubscribeStart::kTail, zeroring::ConsumePolicy::kSequential, 2u);
    const uint32_t pinned_magic = 0x5A5AA5A5u;
    const uint32_t pinned_words[2] = {pinned_magic, ~pinned_magic};
    ASSERT_TRUE(seed_w.try_publish(pinned_words, sizeof(pinned_words), pinned_magic));
    auto pinned_view = pinner.try_take();
    ASSERT_TRUE(pinned_view);

    constexpr int kWriters = 3;
    constexpr uint32_t kPerWriter = 120u;
    std::atomic<bool> start_flag{false};
    std::atomic<bool> writers_done{false};
    std::atomic<uint32_t> corrupt_obs{0u};

    std::vector<std::thread> writers;
    for (int w = 0; w < kWriters; ++w) {
      writers.emplace_back([&, w] {
        Pool::Writer pw(pool, static_cast<uint32_t>(10 + w));
        while (!start_flag.load(std::memory_order_acquire)) {
          std::this_thread::yield();
        }
        for (uint32_t i = 1u; i <= kPerWriter; ++i) {
          const uint32_t tag = static_cast<uint32_t>((w + 1) * 100000u) + i;
          const uint32_t words[2] = {tag, ~tag};
          while (!pw.try_publish(words, sizeof(words), tag)) {
            std::this_thread::yield();
          }
        }
      });
    }

    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
      readers.emplace_back([&, r] {
        const auto pol = (r == 2) ? zeroring::ConsumePolicy::kLatest : zeroring::ConsumePolicy::kSequential;
        Pool::Reader pr(pool, zeroring::SubscribeStart::kTail, pol, static_cast<uint32_t>(30 + r));
        while (!start_flag.load(std::memory_order_acquire)) {
          std::this_thread::yield();
        }
        for (;;) {
          if (auto v = pr.try_take()) {
            if (v.generation() == 0u || v.size() != 8u) {
              corrupt_obs.fetch_add(1u, std::memory_order_relaxed);
            } else {
              uint32_t got[2]{};
              std::memcpy(got, v.data(), sizeof(got));
              if (got[0] != v.meta() || got[1] != ~v.meta()) {
                corrupt_obs.fetch_add(1u, std::memory_order_relaxed);
              }
            }
            v.release();
          } else if (writers_done.load(std::memory_order_acquire)) {
            break;
          } else {
            std::this_thread::yield();
          }
        }
      });
    }

    // Late-attaching churn thread attaching repeatedly right across the 30-bit seq & 32-bit pub wrap!
    std::thread late_churn([&] {
      while (!start_flag.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (uint32_t k = 0u; k < 24u && !writers_done.load(std::memory_order_acquire); ++k) {
        Pool::Reader lr(pool,
                        (k & 1u) ? zeroring::SubscribeStart::kLatestSample : zeroring::SubscribeStart::kOldestAvailable,
                        zeroring::ConsumePolicy::kSequential, static_cast<uint32_t>(60u + k));
        if (lr.valid()) {
          if (auto v = lr.try_take()) {
            uint32_t got[2]{};
            if (v.size() != 8u || v.generation() == 0u) {
              corrupt_obs.fetch_add(1u, std::memory_order_relaxed);
            } else {
              std::memcpy(got, v.data(), sizeof(got));
              if (got[0] != v.meta() || got[1] != ~v.meta()) {
                corrupt_obs.fetch_add(1u, std::memory_order_relaxed);
              }
            }
          }
        }
        std::this_thread::yield();
      }
    });

    start_flag.store(true, std::memory_order_release);
    for (auto& t : writers) t.join();
    writers_done.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();
    late_churn.join();

    ASSERT_EQ(corrupt_obs.load(std::memory_order_acquire), 0u);
    ASSERT_LT(Hook::shm_frame_pool_write_seq(pool), 512u);
    uint32_t check_pin = 0u;
    std::memcpy(&check_pin, pinned_view.data(), sizeof(check_pin));
    ASSERT_EQ(check_pin, pinned_magic);
    pinned_view.release();
  }

  // 2) Concurrent ShmPubSubRing + ShmSpscRing + ShmLatestSlot crossing 32-bit boundaries.
  {
    using PubSub = zeroring::ShmPubSubRing<uint32_t, 64>;
    const size_t ps_bytes = PubSub::RequiredBufferBytes(1024u);
    std::vector<std::byte> ps_mem(ps_bytes + 64u);
    void* ps_ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(ps_mem.data()) + 63u) & ~uintptr_t{63u});
    auto ps_ring = PubSub::CreateInPlace(ps_ptr, ps_bytes, 1024u);
    ASSERT_TRUE(ps_ring);
    // Seed 32 units before 0x7FFFFFFF->0x80000000 half-epoch flip (with high half_epochs near 0xFFFFFFFE)!
    Hook::seed_shm_pubsub(ps_ring, 0x7FFFFFE0u, 0xFFFFFFFEu);

    std::atomic<bool> pub_done{false};
    std::atomic<uint32_t> ps_bad{0u};
    std::thread pub_thr([&] {
      PubSub::Publisher pub(ps_ring);
      for (uint32_t i = 1u; i <= 400u; ++i) {
        const uint32_t frame[2] = {i, i ^ 0xA5A5A5A5u};
        if (!pub.try_publish_batch(frame, 2u)) {
          ps_bad.fetch_add(1u, std::memory_order_relaxed);
        }
      }
      pub_done.store(true, std::memory_order_release);
    });

    std::vector<std::thread> subs;
    for (int s = 0; s < 3; ++s) {
      subs.emplace_back([&] {
        PubSub::Subscriber sub(ps_ring, zeroring::SubscribeStart::kTail);
        uint32_t buf[4]{};
        uint32_t last_id = 0u;
        for (;;) {
          auto rr = sub.try_read(buf, 4u);
          if (rr.count == 2u) {
            if ((buf[0] ^ 0xA5A5A5A5u) != buf[1] || buf[0] <= last_id) {
              ps_bad.fetch_add(1u, std::memory_order_relaxed);
            }
            last_id = buf[0];
          } else if (pub_done.load(std::memory_order_acquire) && !sub.has_data()) {
            break;
          } else {
            std::this_thread::yield();
          }
        }
      });
    }
    pub_thr.join();
    for (auto& t : subs) t.join();
    ASSERT_EQ(ps_bad.load(std::memory_order_acquire), 0u);

    using Latest = zeroring::ShmLatestSlot<uint64_t, 64>;
    std::vector<std::byte> lat_mem(Latest::RequiredBufferBytes() + 64u);
    void* lat_ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(lat_mem.data()) + 63u) & ~uintptr_t{63u});
    auto slot = Latest::CreateInPlace(lat_ptr, Latest::RequiredBufferBytes());
    ASSERT_TRUE(slot);
    Hook::seed_shm_latest(slot, 0xFFFFFFE0u);  // Even seqlock sequence 16 writes before wrap!
    std::atomic<bool> lat_done{false};
    std::atomic<uint32_t> lat_bad{0u};
    std::thread lw([&] {
      for (uint64_t i = 1u; i <= 200u; ++i) {
        slot.write((i << 32u) | (~i & 0xFFFFFFFFULL));
      }
      lat_done.store(true, std::memory_order_release);
    });
    std::thread lr([&] {
      uint64_t v = 0u;
      while (!lat_done.load(std::memory_order_acquire)) {
        if (slot.try_read(v)) {
          const uint32_t hi = static_cast<uint32_t>(v >> 32u);
          const uint32_t lo = static_cast<uint32_t>(v & 0xFFFFFFFFULL);
          if (lo != ~hi) lat_bad.fetch_add(1u, std::memory_order_relaxed);
        }
      }
    });
    lw.join();
    lr.join();
    ASSERT_EQ(lat_bad.load(std::memory_order_acquire), 0u);
  }
}

TEST(Uint32WraparoundTest, ConcurrentShmMpmcSlotAndVarMultiGroupCrossAllBitfieldWraps) {
  // 1) Concurrent 3W + competing kStrict group + standalone kStrict + kLatest across ShmMpmcSlotRing 30-bit wrap.
  {
    using SlotRing = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 16u;
    opt.payload_align = 8u;
    opt.queue_depth = 16u;
    opt.max_tracked_consumers = 8u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    const size_t bytes = SlotRing::RequiredBufferBytes(opt);
    std::vector<std::byte> storage(bytes + 64u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(storage.data()) + 63u) & ~uintptr_t{63u});
    auto ring = SlotRing::CreateInPlace(ptr, bytes, opt);
    ASSERT_TRUE(ring);
    Hook::seed_shm_mpmc_slot(ring, 0x3FFFFFA0u, 0xFFFFFFA0u);

    zeroring::ShmMpmcReaderOptions grp_opt{};
    grp_opt.group_id = 3u;
    grp_opt.start = zeroring::SubscribeStart::kTail;
    grp_opt.delivery = zeroring::DeliveryMode::kStrict;
    grp_opt.owner_id = 21u;
    SlotRing::Reader gw1(ring, grp_opt);
    grp_opt.owner_id = 22u;
    SlotRing::Reader gw2(ring, grp_opt);

    zeroring::ShmMpmcReaderOptions lat_opt{};
    lat_opt.start = zeroring::SubscribeStart::kTail;
    lat_opt.delivery = zeroring::DeliveryMode::kBestEffort;
    lat_opt.consume = zeroring::ConsumePolicy::kLatest;
    SlotRing::Reader lat_r(ring, lat_opt);
    ASSERT_TRUE(gw1.valid() && gw2.valid() && lat_r.valid());

    constexpr int kWriters = 3;
    constexpr uint32_t kPerWriter = 80u;
    constexpr uint32_t kTotal = kWriters * kPerWriter;
    uint64_t expected_sum = 0u;
    for (int w = 0; w < kWriters; ++w) {
      for (uint32_t i = 1u; i <= kPerWriter; ++i) {
        expected_sum += static_cast<uint64_t>((w + 1) * 10000u + i);
      }
    }

    std::atomic<uint32_t> grp_cnt{0u};
    std::atomic<uint64_t> grp_sum{0u};
    std::atomic<uint32_t> bad{0u};

    std::vector<std::thread> writers;
    for (int w = 0; w < kWriters; ++w) {
      writers.emplace_back([&, w] {
        SlotRing::Writer pw(ring, static_cast<uint32_t>(1 + w));
        for (uint32_t i = 1u; i <= kPerWriter; ++i) {
          const uint32_t tag = static_cast<uint32_t>((w + 1) * 10000u) + i;
          const uint32_t words[4] = {tag, ~tag, i, tag ^ 0x12345678u};
          while (!pw.try_publish(words, tag)) {
            std::this_thread::yield();
          }
        }
      });
    }

    auto grp_worker = [&](SlotRing::Reader& r) {
      uint32_t out[4]{};
      SlotRing::SampleInfo info{};
      while (grp_cnt.load(std::memory_order_acquire) < kTotal) {
        if (r.try_take(out, &info)) {
          if (out[0] != info.meta || out[1] != ~info.meta || out[3] != (info.meta ^ 0x12345678u)) {
            bad.fetch_add(1u, std::memory_order_relaxed);
          }
          grp_sum.fetch_add(info.meta, std::memory_order_relaxed);
          grp_cnt.fetch_add(1u, std::memory_order_release);
        } else {
          std::this_thread::yield();
        }
      }
    };

    std::thread c1(grp_worker, std::ref(gw1));
    std::thread c2(grp_worker, std::ref(gw2));
    std::thread clat([&] {
      uint32_t out[4]{};
      SlotRing::SampleInfo info{};
      while (grp_cnt.load(std::memory_order_acquire) < kTotal) {
        if (lat_r.try_take(out, &info)) {
          if (out[0] != info.meta || out[1] != ~info.meta) {
            bad.fetch_add(1u, std::memory_order_relaxed);
          }
        }
        std::this_thread::yield();
      }
    });

    for (auto& t : writers) t.join();
    c1.join();
    c2.join();
    clat.join();

    ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
    ASSERT_EQ(grp_cnt.load(std::memory_order_acquire), kTotal);
    ASSERT_EQ(grp_sum.load(std::memory_order_acquire), expected_sum);
    ASSERT_LT(Hook::shm_mpmc_slot_write_seq(ring), 256u);
  }

  // 2) Concurrent 3W + 2 competing kStrict readers + kLatest reader on ShmMpmcVarRing crossing ALL 5 wraps!
  {
    using VarRing = zeroring::ShmMpmcVarRing<uint32_t, 64>;
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 4096u;
    opt.max_payload_bytes = 256u;
    opt.payload_align = 64u;
    opt.queue_depth = 16u;
    opt.max_readers = 8u;
    opt.max_tracked_consumers = 8u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    const size_t bytes = VarRing::RequiredBufferBytes(opt);
    std::vector<std::byte> storage(bytes + 64u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(storage.data()) + 63u) & ~uintptr_t{63u});
    auto ring = VarRing::CreateInPlace(ptr, bytes, opt);
    ASSERT_TRUE(ring);
    // Invariant: (seq30 & 0x1FFFu) == seq13 -> 0x3FFFFFA0 & 0x1FFF == 0x1FA0 (96 frames before simultaneous wrap!).
    Hook::seed_shm_mpmc_var(ring, 0x3FFFFFA0u, 0x1FA0u, 0x7FF80u, 0xFFF0u, 0xFFFFFFA0u);

    zeroring::ShmMpmcReaderOptions grp_opt{};
    grp_opt.group_id = 7u;
    grp_opt.start = zeroring::SubscribeStart::kTail;
    grp_opt.delivery = zeroring::DeliveryMode::kStrict;
    grp_opt.owner_id = 41u;
    VarRing::Reader gw1(ring, grp_opt);
    grp_opt.owner_id = 42u;
    VarRing::Reader gw2(ring, grp_opt);

    zeroring::ShmMpmcReaderOptions lat_opt{};
    lat_opt.start = zeroring::SubscribeStart::kTail;
    lat_opt.delivery = zeroring::DeliveryMode::kBestEffort;
    lat_opt.consume = zeroring::ConsumePolicy::kLatest;
    lat_opt.owner_id = 43u;
    VarRing::Reader lat_r(ring, lat_opt);
    ASSERT_TRUE(gw1.valid() && gw2.valid() && lat_r.valid());

    constexpr int kWriters = 3;
    constexpr uint32_t kPerWriter = 80u;
    constexpr uint32_t kTotal = kWriters * kPerWriter;
    uint64_t expected_sum = 0u;
    for (int w = 0; w < kWriters; ++w) {
      for (uint32_t i = 1u; i <= kPerWriter; ++i) {
        expected_sum += static_cast<uint64_t>((w + 1) * 10000u + i);
      }
    }

    std::atomic<uint32_t> grp_cnt{0u};
    std::atomic<uint64_t> grp_sum{0u};
    std::atomic<uint32_t> bad{0u};

    std::vector<std::thread> writers;
    for (int w = 0; w < kWriters; ++w) {
      writers.emplace_back([&, w] {
        VarRing::Writer pw(ring, static_cast<uint32_t>(10 + w));
        for (uint32_t i = 1u; i <= kPerWriter; ++i) {
          // Periodically exercise cancel() right across wraparound!
          if ((i % 17u) == 0u) {
            if (auto cres = pw.try_reserve(128u)) {
              cres.cancel();
            }
          }
          const uint32_t tag = static_cast<uint32_t>((w + 1) * 10000u) + i;
          const uint32_t actual_len = 16u + ((i * 29u) % 96u);
          for (;;) {
            // Reserve larger and Shrink-on-Commit!
            if (auto res = pw.try_reserve(actual_len + 64u)) {
              const uint8_t fill = static_cast<uint8_t>((tag * 7u) & 0xFFu);
              std::memset(res.data(), fill, actual_len);
              if (!res.commit(actual_len, tag)) {
                bad.fetch_add(1u, std::memory_order_relaxed);
              }
              break;
            }
            std::this_thread::yield();
          }
        }
      });
    }

    auto var_worker = [&](VarRing::Reader& r) {
      while (grp_cnt.load(std::memory_order_acquire) < kTotal) {
        if (auto v = r.try_take()) {
          const uint8_t exp_fill = static_cast<uint8_t>((v.meta() * 7u) & 0xFFu);
          if (v.size() < 16u || static_cast<uint8_t>(v.bytes()[0]) != exp_fill ||
              static_cast<uint8_t>(v.bytes()[v.size() - 1u]) != exp_fill) {
            bad.fetch_add(1u, std::memory_order_relaxed);
          }
          grp_sum.fetch_add(v.meta(), std::memory_order_relaxed);
          grp_cnt.fetch_add(1u, std::memory_order_release);
          v.release();
        } else {
          std::this_thread::yield();
        }
      }
    };

    std::thread c1(var_worker, std::ref(gw1));
    std::thread c2(var_worker, std::ref(gw2));
    std::thread clat([&] {
      while (grp_cnt.load(std::memory_order_acquire) < kTotal) {
        if (auto v = lat_r.try_take()) {
          const uint8_t exp_fill = static_cast<uint8_t>((v.meta() * 7u) & 0xFFu);
          if (v.size() < 16u || static_cast<uint8_t>(v.bytes()[0]) != exp_fill) {
            bad.fetch_add(1u, std::memory_order_relaxed);
          }
          v.release();
        }
        std::this_thread::yield();
      }
    });

    for (auto& t : writers) t.join();
    c1.join();
    c2.join();
    clat.join();

    ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
    ASSERT_EQ(grp_cnt.load(std::memory_order_acquire), kTotal);
    ASSERT_EQ(grp_sum.load(std::memory_order_acquire), expected_sum);
    ASSERT_LT(Hook::shm_mpmc_var_write_seq(ring), 256u);
    const uint32_t ps = Hook::shm_mpmc_var_prod_state(ring);
    ASSERT_LT(ps & 0x1FFFu, 256u);
    ASSERT_LT((ps >> 13u) & 0x7FFFFu, 1024u);
  }
}

}  // namespace

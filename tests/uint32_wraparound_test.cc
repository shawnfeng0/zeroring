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
    using Ring = zeroring::MultiPubSubRing<uint64_t>;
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

}





}  // namespace

#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "zeroring/chunk_pool.h"
#include "zeroring/latest_buffer.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/pubsub_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/spsc_ring.h"

namespace {

// =============================================================================
// Part 1: Strong Exception Safety Across All ZeroRing Engines
// =============================================================================
#if ZERORING_HAS_EXCEPTIONS
struct ThrowOnNthObj {
  static std::atomic<int> live;
  static std::atomic<int> throw_at_call;
  static std::atomic<int> ctor_calls;

  uint32_t value{0};

  static void Reset(int fail_call = -1) {
    live.store(0, std::memory_order_relaxed);
    ctor_calls.store(0, std::memory_order_relaxed);
    throw_at_call.store(fail_call, std::memory_order_relaxed);
  }

  explicit ThrowOnNthObj(uint32_t v) : value(v) {
    const int n = ctor_calls.fetch_add(1, std::memory_order_relaxed) + 1;
    if (n == throw_at_call.load(std::memory_order_relaxed)) {
      throw std::runtime_error("injected ctor failure");
    }
    live.fetch_add(1, std::memory_order_relaxed);
  }

  ThrowOnNthObj(const ThrowOnNthObj& o) : value(o.value) {
    const int n = ctor_calls.fetch_add(1, std::memory_order_relaxed) + 1;
    if (n == throw_at_call.load(std::memory_order_relaxed)) {
      throw std::runtime_error("injected copy failure");
    }
    live.fetch_add(1, std::memory_order_relaxed);
  }

  ThrowOnNthObj(ThrowOnNthObj&& o) noexcept : value(o.value) {
    o.value = 0;
    live.fetch_add(1, std::memory_order_relaxed);
  }

  ~ThrowOnNthObj() { live.fetch_sub(1, std::memory_order_relaxed); }
};

std::atomic<int> ThrowOnNthObj::live{0};
std::atomic<int> ThrowOnNthObj::throw_at_call{-1};
std::atomic<int> ThrowOnNthObj::ctor_calls{0};

template <typename RingT, typename OptionsT>
void VerifyBatchEmplaceExceptionRollback(const OptionsT& opt) {
  ThrowOnNthObj::Reset(3);
  {
    auto ring = RingT::Create(opt);
    typename RingT::Producer prod(ring);
    typename RingT::Consumer cons(ring);

    bool threw = false;
    try {
      auto res = prod.try_reserve(5);
      ASSERT_TRUE(res);
      for (uint32_t i = 1; i <= 5; ++i) {
        res.emplace_back(i);  // Throws on i == 3!
      }
      res.commit(5);
    } catch (const std::runtime_error&) {
      threw = true;
    }
    ASSERT_TRUE(threw);
    // Elements 1..2 MUST have been destroyed by reservation RAII rollback, and ring must be empty!
    ASSERT_EQ(ThrowOnNthObj::live.load(), 0);
    ASSERT_FALSE(cons.try_read());

    // Disable injection and confirm ring remains 100% healthy for subsequent batches!
    ThrowOnNthObj::throw_at_call.store(-1, std::memory_order_relaxed);
    {
      auto res = prod.try_reserve(3);
      ASSERT_TRUE(res);
      res.emplace_back(10u);
      res.emplace_back(20u);
      res.emplace_back(30u);
      res.commit(3);
    }
    uint32_t sum = 0;
    size_t got = 0;
    if (auto b = cons.try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          sum += ch.data[i].value;
          ++got;
        }
      }
      b.release();
    }
    ASSERT_EQ(got, 3u);
    ASSERT_EQ(sum, 60u);
    ASSERT_EQ(ThrowOnNthObj::live.load(), 0);
  }
  ASSERT_EQ(ThrowOnNthObj::live.load(), 0);
}

TEST(ExceptionSafetyTest, SpscRingRollsBackPartialBatchAndRemainsUsable) {
  zeroring::SpscOptions opt;
  opt.capacity = 16;
  VerifyBatchEmplaceExceptionRollback<zeroring::SpscRing<ThrowOnNthObj>>(opt);
}

TEST(ExceptionSafetyTest, MpscRingRollsBackPartialBatchAndRemainsUsable) {
  zeroring::MpscOptions opt;
  opt.capacity = 32;
  VerifyBatchEmplaceExceptionRollback<zeroring::MpscRing<ThrowOnNthObj>>(opt);
}

TEST(ExceptionSafetyTest, ShardedMpscRingRollsBackPartialBatchAndRemainsUsable) {
  zeroring::ShardedMpscOptions opt;
  opt.shard_capacity = 16;
  opt.num_shards = 2;
  VerifyBatchEmplaceExceptionRollback<zeroring::ShardedMpscRing<ThrowOnNthObj, 2>>(opt);
}

TEST(ExceptionSafetyTest, MpmcRingRollsBackPartialBatchAndRemainsUsable) {
  zeroring::MpmcOptions opt;
  opt.capacity = 32;
  VerifyBatchEmplaceExceptionRollback<zeroring::MpmcRing<ThrowOnNthObj>>(opt);
}

TEST(ExceptionSafetyTest, ChunkPoolAndLatestBufferExceptionRollback) {
  // 1) ChunkPool
  ThrowOnNthObj::Reset(3);
  {
    zeroring::ChunkPoolOptions opt;
    opt.chunk_count = 4;
    opt.chunk_elements = 4;
    zeroring::ChunkPool<ThrowOnNthObj> pool(opt);
    bool threw = false;
    try {
      auto lease = pool.allocate();
      ASSERT_TRUE(lease);
      for (uint32_t i = 1; i <= 4; ++i) lease.emplace_back(i);
    } catch (const std::runtime_error&) {
      threw = true;
    }
    ASSERT_TRUE(threw);
    ASSERT_EQ(ThrowOnNthObj::live.load(), 0);
    ASSERT_EQ(pool.available_chunks(), 4u);
  }
  ASSERT_EQ(ThrowOnNthObj::live.load(), 0);

  // 3) LatestBuffer preserves prior value on throwing emplace
  ThrowOnNthObj::Reset(2);
  {
    zeroring::LatestBuffer<ThrowOnNthObj, 2> latest;
    ASSERT_TRUE(latest.emplace(77u));
    bool threw = false;
    try {
      (void)latest.emplace(88u);  // 2nd ctor throws!
    } catch (const std::runtime_error&) {
      threw = true;
    }
    ASSERT_TRUE(threw);
    ASSERT_EQ(ThrowOnNthObj::live.load(), 1);
    auto g = latest.read_latest();
    ASSERT_TRUE(g);
    ASSERT_EQ(g->value, 77u);
  }
  ASSERT_EQ(ThrowOnNthObj::live.load(), 0);
}
#endif  // ZERORING_HAS_EXCEPTIONS

// =============================================================================
// Part 2: Variable-Length Byte Frame Partial Commit, commit(0), cancel(), Wrap
// =============================================================================
template <typename RingT, typename OptionsT>
void VerifyByteStreamPartialCommitAndWrap(const OptionsT& opt) {
  auto ring = RingT::Create(opt);
  typename RingT::Producer prod(ring);
  typename RingT::Consumer cons(ring);

  // Exercise exact edge lengths: 0 (commit 0), 1, 3, 4, 5, 7, 13, 37, 64, 111, 200, plus explicit cancel().
  const size_t lengths[] = {0, 1, 3, 4, 5, 7, 13, 37, 64, 111, 200, 19, 0, 88};
  std::vector<std::string> expected;
  std::vector<std::string> observed;

  for (int lap = 0; lap < 12; ++lap) {
    for (size_t idx = 0; idx < sizeof(lengths) / sizeof(lengths[0]); ++idx) {
      const size_t actual = lengths[idx];
      auto drain_all = [&] {
        while (auto b = cons.try_read()) {
          while (auto ch = b.next()) {
            observed.emplace_back(reinterpret_cast<const char*>(ch.data), ch.size);
          }
          b.release();
        }
      };

      // Deliberately over-reserve (e.g. 256 bytes like snprintf upper bound), then commit actual!
      auto r = prod.try_reserve(256);
      if (!r) {
        drain_all();
        r = prod.try_reserve(256);
      }
      ASSERT_TRUE(r);
      if (idx == 4 && (lap % 2 == 0)) {
        r.cancel();  // Explicit cancel must leave zero garbage frame!
      } else {
        auto bytes = r.raw_bytes();
        ASSERT_GE(bytes.size, 256u);
        std::string payload(actual, static_cast<char>('A' + ((lap + static_cast<int>(idx)) % 26)));
        if (actual > 0) {
          std::memcpy(bytes.data, payload.data(), actual);
        }
        r.commit(actual);
        if (actual > 0) {
          expected.push_back(std::move(payload));
        }
      }

      // Periodically drain to force wrap-around across varied boundary offsets.
      if ((idx % 3) == 2) {
        while (auto b = cons.try_read()) {
          while (auto ch = b.next()) {
            observed.emplace_back(reinterpret_cast<const char*>(ch.data), ch.size);
          }
          b.release();
        }
      }
    }
  }

  while (auto b = cons.try_read()) {
    while (auto ch = b.next()) {
      observed.emplace_back(reinterpret_cast<const char*>(ch.data), ch.size);
    }
    b.release();
  }

  ASSERT_EQ(observed.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    ASSERT_EQ(observed[i], expected[i]);
  }
}

TEST(PartialCommitTest, MpscRingByteStreamPartialCommitCancelAndWrap) {
  zeroring::MpscOptions opt;
  opt.capacity_bytes = 1024;
  VerifyByteStreamPartialCommitAndWrap<zeroring::MpscRing<std::byte>>(opt);
}

TEST(PartialCommitTest, MpmcRingByteStreamPartialCommitCancelAndWrap) {
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = 1024;
  VerifyByteStreamPartialCommitAndWrap<zeroring::MpmcRing<std::byte>>(opt);
}

TEST(PartialCommitTest, MpscRingConcurrentMultiProducerVariableBytePartialCommit) {
  zeroring::MpscOptions opt;
  opt.capacity_bytes = 4096;
  auto ring = zeroring::MpscRing<std::byte>::Create(opt);

  constexpr int kProducers = 4;
  constexpr int kMsgsPerProd = 400;
  std::atomic<int> done_p{0};

  std::vector<std::thread> producers;
  producers.reserve(kProducers);
  for (int p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p] {
      zeroring::MpscRing<std::byte>::Producer prod(ring);
      for (int i = 0; i < kMsgsPerProd; ++i) {
        const size_t actual = 8u + static_cast<size_t>((p * 17 + i * 13) % 120);
        zeroring::MpscRing<std::byte>::Reservation r;
        while (!(r = prod.try_reserve(160))) {
          std::this_thread::yield();
        }
        auto raw = r.raw_bytes();
        const uint32_t hdr[2] = {static_cast<uint32_t>(p), static_cast<uint32_t>(i)};
        std::memcpy(raw.data, hdr, sizeof(hdr));
        if (actual > sizeof(hdr)) {
          std::memset(raw.data + sizeof(hdr), static_cast<int>('a' + ((p + i) % 26)), actual - sizeof(hdr));
        }
        r.commit(actual);
      }
      if (done_p.fetch_add(1, std::memory_order_acq_rel) + 1 == kProducers) {
        ring->close();
      }
    });
  }

  zeroring::MpscRing<std::byte>::Consumer cons(ring);
  std::vector<int> expected_seq(kProducers, 0);
  int total_rx = 0;
  while (true) {
    auto b = cons.read_for(std::chrono::milliseconds(50));
    if (!b) {
      if (done_p.load(std::memory_order_acquire) == kProducers && ring->empty()) {
        break;
      }
      continue;
    }
    while (auto ch = b.next()) {
      ASSERT_GE(ch.size, 8u);
      uint32_t hdr[2]{};
      std::memcpy(hdr, ch.data, sizeof(hdr));
      ASSERT_LT(hdr[0], static_cast<uint32_t>(kProducers));
      const int p = static_cast<int>(hdr[0]);
      const int seq = static_cast<int>(hdr[1]);
      ASSERT_EQ(seq, expected_seq[p]);  // Strict per-producer FIFO preserved!
      const size_t expect_len = 8u + static_cast<size_t>((p * 17 + seq * 13) % 120);
      ASSERT_EQ(ch.size, expect_len);
      expected_seq[p] = seq + 1;
      ++total_rx;
    }
    b.release();
  }

  for (auto& t : producers) t.join();
  ASSERT_EQ(total_rx, kProducers * kMsgsPerProd);
  for (int p = 0; p < kProducers; ++p) {
    ASSERT_EQ(expected_seq[p], kMsgsPerProd);
  }
}

}  // namespace

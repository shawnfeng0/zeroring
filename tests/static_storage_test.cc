#include "zeroring/static_storage.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>

#include "zeroring/latest_buffer.h"

namespace {

#if ZERORING_HAS_PMR
// Custom PMR resource that fails the test immediately if ANY dynamic allocation occurs.
class FailingMemoryResource final : public std::pmr::memory_resource {
 public:
  size_t alloc_calls() const noexcept { return alloc_calls_.load(std::memory_order_relaxed); }

 private:
  void* do_allocate(size_t, size_t) override {
    alloc_calls_.fetch_add(1u, std::memory_order_relaxed);
    throw std::bad_alloc();
  }
  void do_deallocate(void*, size_t, size_t) override {}
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }

  std::atomic<size_t> alloc_calls_{0};
};
#endif

struct TelemetrySample {
  uint32_t seq{0};
  int32_t value{0};
};

struct alignas(64) OverAlignedItem {
  uint64_t a{0};
  uint64_t b{0};
};

struct NonTrivialRecord {
  static inline std::atomic<int> live{0};
  int id{0};
  std::string tag;

  NonTrivialRecord(int i, std::string t) : id(i), tag(std::move(t)) { live.fetch_add(1, std::memory_order_relaxed); }
  NonTrivialRecord(const NonTrivialRecord& o) : id(o.id), tag(o.tag) { live.fetch_add(1, std::memory_order_relaxed); }
  NonTrivialRecord(NonTrivialRecord&& o) noexcept : id(o.id), tag(std::move(o.tag)) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  NonTrivialRecord& operator=(const NonTrivialRecord&) = default;
  NonTrivialRecord& operator=(NonTrivialRecord&&) noexcept = default;
  ~NonTrivialRecord() noexcept { live.fetch_sub(1, std::memory_order_relaxed); }
};

TEST(StaticStorageTest, AllExactStaticWrappersOperateWithZeroHeapAllocations) {
#if ZERORING_HAS_PMR
  FailingMemoryResource no_heap;
#endif

  // 1. StaticSpscRing
  {
    zeroring::SpscOptions opt;
#if ZERORING_HAS_PMR
    opt.memory = &no_heap;
#endif
    zeroring::StaticSpscRing<TelemetrySample, 16> ring(opt);
    ASSERT_EQ(ring->capacity(), 16u);
    zeroring::SpscRing<TelemetrySample>::Producer prod(ring);
    zeroring::SpscRing<TelemetrySample>::Consumer cons(ring);
    for (uint32_t i = 0; i < 16u; ++i) {
      ASSERT_TRUE(prod.try_push(TelemetrySample{i, static_cast<int32_t>(i * 3)}));
    }
    ASSERT_FALSE(prod.try_push(TelemetrySample{99u, 0}));
    for (uint32_t i = 0; i < 16u; ++i) {
      TelemetrySample out{};
      ASSERT_TRUE(cons.try_pop(out));
      ASSERT_EQ(out.seq, i);
      ASSERT_EQ(out.value, static_cast<int32_t>(i * 3));
    }
  }

  // 2. StaticMpscRing (variable-length bytes)
  {
    zeroring::MpscOptions opt;
#if ZERORING_HAS_PMR
    opt.memory = &no_heap;
#endif
    zeroring::StaticMpscRing<std::byte, 512> ring(opt);
    ASSERT_EQ(ring->capacity_bytes(), 512u);
    zeroring::MpscRing<std::byte>::Producer prod(ring);
    zeroring::MpscRing<std::byte>::Consumer cons(ring);
    const char msg[] = "zero-heap-mpsc";
    ASSERT_TRUE(prod.try_write_bytes(msg, sizeof(msg) - 1u));
    auto b = cons.try_read();
    ASSERT_TRUE(b);
    auto ch = b.next();
    ASSERT_TRUE(ch);
    ASSERT_EQ(std::string(reinterpret_cast<const char*>(ch.data), ch.size), "zero-heap-mpsc");
    b.release();
  }

  // 3. StaticMpmcRing (with non-trivial objects + inline group/pin)
  NonTrivialRecord::live.store(0);
  {
    zeroring::MpmcOptions opt;
#if ZERORING_HAS_PMR
    opt.memory = &no_heap;
#endif
    zeroring::StaticMpmcRing<NonTrivialRecord, 2048, 2> ring(opt);
    zeroring::MpmcRing<NonTrivialRecord, 2>::Producer prod(ring);
    zeroring::MpmcRing<NonTrivialRecord, 2>::Consumer c0(ring, 0);
    zeroring::MpmcRing<NonTrivialRecord, 2>::Consumer c1(ring, 1);
    ASSERT_TRUE(prod.try_emplace(7, "alpha"));
    ASSERT_TRUE(prod.try_emplace(8, "beta"));
    int sum0 = 0, sum1 = 0;
    if (auto b = c0.try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) sum0 += ch.data[i].id;
      }
    }
    if (auto b = c1.try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) sum1 += ch.data[i].id;
      }
    }
    ASSERT_EQ(sum0, 15);
    ASSERT_EQ(sum1, 15);
  }
  ASSERT_EQ(NonTrivialRecord::live.load(), 0);

  // 4. StaticShardedMpscRing
  {
    zeroring::ShardedMpscOptions opt;
#if ZERORING_HAS_PMR
    opt.memory = &no_heap;
#endif
    zeroring::StaticShardedMpscRing<TelemetrySample, 8, 4> ring(opt);
    zeroring::ShardedMpscRing<TelemetrySample, 4>::Producer p1(ring);
    zeroring::ShardedMpscRing<TelemetrySample, 4>::Producer p2(ring);
    zeroring::ShardedMpscRing<TelemetrySample, 4>::Consumer cons(ring);
    ASSERT_TRUE(p1.try_push(TelemetrySample{1u, 10}));
    ASSERT_TRUE(p2.try_push(TelemetrySample{2u, 20}));
    int32_t total = 0;
    uint32_t count = 0;
    while (auto b = cons.try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          total += ch.data[i].value;
          ++count;
        }
      }
    }
    ASSERT_EQ(count, 2u);
    ASSERT_EQ(total, 30);
  }

  // 5. StaticPubSubRing (0-RMW Seqlock drop-oldest broadcast)
  {
    zeroring::PubSubOptions opt;
#if ZERORING_HAS_PMR
    opt.memory = &no_heap;
#endif
    zeroring::StaticPubSubRing<TelemetrySample, 512> drop_ring(opt);
    zeroring::PubSubRing<TelemetrySample>::Subscriber sub(drop_ring, zeroring::SubscribeStart::kOldestAvailable);
    zeroring::PubSubRing<TelemetrySample>::Publisher pub(drop_ring);
    ASSERT_TRUE(pub.publish(TelemetrySample{11u, 111}));
    TelemetrySample out{};
    auto res = sub.try_read(&out, 1);
    ASSERT_TRUE(res);
    ASSERT_EQ(out.seq, 11u);
    ASSERT_EQ(out.value, 111);
  }

  // 7. StaticChunkPool (including over-aligned payload type)
  {
    zeroring::ChunkPoolOptions opt;
#if ZERORING_HAS_PMR
    opt.memory = &no_heap;
#endif
    zeroring::StaticChunkPool<OverAlignedItem, 4, 2, 128> pool(opt);
    auto lease = pool->allocate();
    ASSERT_TRUE(lease);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(lease.data()) % 128u, 0u);
    lease.emplace_back(OverAlignedItem{123u, 456u});
    auto shared = std::move(lease).share();
    ASSERT_EQ(shared->a, 123u);
    ASSERT_EQ(shared->b, 456u);
  }

  // 8. StaticZeroCopyBroadcast (zero heap for BOTH slots_arena AND ChunkPool!)
  {
    zeroring::ZeroCopyBroadcast<TelemetrySample>::Options opt;
#if ZERORING_HAS_PMR
    opt.memory = &no_heap;
#endif
    zeroring::StaticZeroCopyBroadcast<TelemetrySample, 4, 4, 1> topic(opt);
    zeroring::ZeroCopyBroadcast<TelemetrySample>::Subscriber sub(topic, zeroring::SubscribeStart::kOldestAvailable);

    // Pin the first frame while publishing 20 more frames to verify overwrite + pinned skipping in static SRAM.
    auto l0 = topic->allocate();
    ASSERT_TRUE(l0);
    l0.emplace_back(TelemetrySample{1u, 100});
    ASSERT_TRUE(topic->publish(std::move(l0)));
    auto pinned = sub.try_read();
    ASSERT_TRUE(pinned);
    ASSERT_EQ(pinned->seq, 1u);

    for (uint32_t i = 2; i <= 21u; ++i) {
      auto l = topic->allocate();
      ASSERT_TRUE(l);
      l.emplace_back(TelemetrySample{i, static_cast<int32_t>(i * 10)});
      ASSERT_TRUE(topic->publish(std::move(l)));
    }

    // Pinned chunk must remain completely uncorrupted!
    ASSERT_EQ(pinned->seq, 1u);
    ASSERT_EQ(pinned->value, 100);
    pinned.reset();

    uint64_t dropped = 0;
    auto latest = sub.try_read(&dropped);
    ASSERT_TRUE(latest);
    ASSERT_GT(dropped, 0u);
    ASSERT_GE(latest->seq, 18u);
  }

  // 8. Generic StaticRing<SpscRing<T>, N>
  {
    using Q = zeroring::SpscRing<TelemetrySample>;
    zeroring::SpscOptions opt;
    opt.capacity = 8;
#if ZERORING_HAS_PMR
    opt.memory = &no_heap;
#endif
    zeroring::StaticRing<Q, 8u * sizeof(TelemetrySample)> static_q(opt);
    Q::Producer prod(static_q);
    Q::Consumer cons(static_q);
    ASSERT_TRUE(prod.try_push(TelemetrySample{77u, 777}));
    TelemetrySample out{};
    ASSERT_TRUE(cons.try_pop(out));
    ASSERT_EQ(out.seq, 77u);
    ASSERT_EQ(out.value, 777);
  }

#if ZERORING_HAS_PMR
  ASSERT_EQ(no_heap.alloc_calls(), 0u);
#endif
}

#if ZERORING_HAS_EXCEPTIONS
TEST(StaticStorageTest, UndersizedStaticRingAndZeroCopyBroadcastThrowInvalidArgument) {
  zeroring::SpscOptions sopt;
  sopt.capacity = 64;
  ASSERT_THROW((zeroring::StaticRing<zeroring::SpscRing<uint64_t>, 64>(sopt)), std::invalid_argument);

  alignas(zeroring::kStaticArenaAlign) std::byte tiny_buf[64]{};
  zeroring::ZeroCopyBroadcast<uint64_t>::Options zopt;
  zopt.ring_capacity = 4;
  zopt.extra_chunks = 4;
  zopt.chunk_elements = 16;
  zopt.external_buffer = tiny_buf;
  zopt.external_bytes = sizeof(tiny_buf);
  ASSERT_THROW((zeroring::ZeroCopyBroadcast<uint64_t>(zopt)), std::invalid_argument);
}
#endif

}  // namespace

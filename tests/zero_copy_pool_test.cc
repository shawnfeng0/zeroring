#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory_resource>
#include <string>
#include <thread>
#include <vector>

#include "zeroring/chunk_pool.h"
#include "zeroring/latest_buffer.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"

namespace {

class FailingMemoryResource final : public std::pmr::memory_resource {
 public:
  std::atomic<size_t> alloc_attempts{0};

 private:
  void* do_allocate(size_t /*bytes*/, size_t /*alignment*/) override {
    alloc_attempts.fetch_add(1, std::memory_order_relaxed);
    throw std::bad_alloc();
  }
  void do_deallocate(void* /*p*/, size_t /*bytes*/, size_t /*alignment*/) override {}
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};

struct TrackedLargePayload {
  static std::atomic<int> live;

  uint64_t frame_id{0};
  std::string camera_name{};
  std::array<uint64_t, 32> pixels{};

  TrackedLargePayload() = delete;
  TrackedLargePayload(uint64_t id, std::string cam) : frame_id(id), camera_name(std::move(cam)) {
    for (size_t i = 0; i < pixels.size(); ++i) {
      pixels[i] = id * 1009ULL + i;
    }
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedLargePayload(const TrackedLargePayload&) = delete;
  TrackedLargePayload& operator=(const TrackedLargePayload&) = delete;

  TrackedLargePayload(TrackedLargePayload&& o) noexcept
      : frame_id(o.frame_id), camera_name(std::move(o.camera_name)), pixels(o.pixels) {
    o.frame_id = 0;
    live.fetch_add(1, std::memory_order_relaxed);
  }
  ~TrackedLargePayload() { live.fetch_sub(1, std::memory_order_relaxed); }
};

std::atomic<int> TrackedLargePayload::live{0};

TEST(ChunkPoolAndZeroCopyBroadcastTest, ReaderPinnedChunkAutomaticallySkippedAcrossHundredsOfOverwrites) {
  TrackedLargePayload::live.store(0, std::memory_order_relaxed);
  {
    zeroring::ZeroCopyBroadcast<TrackedLargePayload>::Options opt;
    opt.ring_capacity = 4;  // Tiny 4-slot overwrite ring
    opt.extra_chunks = 6;   // Total 10 chunks in pool
    opt.chunk_elements = 1;

    auto topic = zeroring::ZeroCopyBroadcast<TrackedLargePayload>::Create(opt);
    ASSERT_EQ(topic->pool().chunk_count(), 10u);

    zeroring::ZeroCopyBroadcast<TrackedLargePayload>::Subscriber slow_sub(*topic);
    zeroring::ZeroCopyBroadcast<TrackedLargePayload>::Subscriber fast_sub(*topic);

    // Publish Frame #1 and let slow_sub PIN it!
    {
      auto lease = topic->allocate();
      ASSERT_TRUE(lease);
      lease.emplace_back(1ULL, "cam-front-1");
      ASSERT_TRUE(topic->publish(std::move(lease)));
    }

    auto pinned_frame = slow_sub.try_read();
    ASSERT_TRUE(pinned_frame);
    const TrackedLargePayload* pinned_addr = pinned_frame.data();
    ASSERT_EQ(pinned_frame->frame_id, 1ULL);
    ASSERT_EQ(pinned_frame->camera_name, "cam-front-1");

    // Also consume Frame #1 on fast_sub.
    {
      auto f1 = fast_sub.try_read();
      ASSERT_TRUE(f1);
      ASSERT_EQ(f1.data(), pinned_addr);  // True zero-copy: exact same memory address!
    }

    // Now publish 500 MORE frames (125 full ring laps!) WHILE `pinned_frame` stays held by slow_sub!
    for (uint64_t id = 2; id <= 501; ++id) {
      auto lease = topic->allocate();
      ASSERT_TRUE(lease);
      // Publisher MUST NEVER allocate the chunk still pinned by slow_sub!
      ASSERT_NE(lease.data(), pinned_addr);
      lease.emplace_back(id, "cam-front-" + std::to_string(id));
      ASSERT_TRUE(topic->publish(std::move(lease)));

      auto fast_chunk = fast_sub.try_read();
      ASSERT_TRUE(fast_chunk);
      ASSERT_EQ(fast_chunk->frame_id, id);
      ASSERT_NE(fast_chunk.data(), pinned_addr);
    }

    // Verify slow_sub's pinned Frame #1 is 100% intact after 500 overwrites!
    ASSERT_EQ(pinned_frame->frame_id, 1ULL);
    ASSERT_EQ(pinned_frame->camera_name, "cam-front-1");
    for (size_t i = 0; i < pinned_frame->pixels.size(); ++i) {
      ASSERT_EQ(pinned_frame->pixels[i], 1009ULL + i);
    }

    // Release slow_sub's pinned handle -> chunk returns to pool immediately!
    pinned_frame.reset();
    // 4 slots retained in ring_capacity=4, so 10 - 4 = 6 chunks must be free in pool!
    ASSERT_EQ(topic->available_chunks(), 6u);

    // Slow_sub now reads again -> skips overwritten history, reports exact drops, and gets frames 498..501!
    uint64_t dropped = 0;
    auto resumed = slow_sub.try_read(&dropped);
    ASSERT_TRUE(resumed);
    ASSERT_EQ(dropped, 496u);
    ASSERT_EQ(resumed->frame_id, 498ULL);
  }
  ASSERT_EQ(TrackedLargePayload::live.load(), 0);
}

TEST(ChunkPoolTest, SharedChunkComposesWithMpscAndMpmcRingsAndStaticBuffer) {
  TrackedLargePayload::live.store(0, std::memory_order_relaxed);
  FailingMemoryResource fail_mr;
  {
    using Pool = zeroring::ChunkPool<TrackedLargePayload>;
    using Handle = Pool::SharedChunk;

    zeroring::ChunkPoolOptions popt;
    popt.chunk_count = 32;
    popt.chunk_elements = 1;
    popt.memory = &fail_mr;
    const size_t pool_bytes = Pool::RequiredBufferBytes(popt);
    alignas(std::max_align_t) std::vector<std::byte> pool_mem(pool_bytes);
    popt.external_buffer = pool_mem.data();
    popt.external_bytes = pool_mem.size();

    Pool pool(popt);
    ASSERT_EQ(fail_mr.alloc_attempts.load(), 0u);

    // Send zero-copy SharedChunk handles across MpmcRing<Handle>!
    zeroring::MpmcOptions qopt;
    qopt.capacity = 32;
    auto work_q = zeroring::MpmcRing<Handle>::Create(qopt);

    constexpr size_t kProducers = 2;
    constexpr size_t kConsumers = 2;
    constexpr uint64_t kPerProd = 200;
    std::atomic<size_t> done_p{0};
    std::atomic<uint64_t> sum_ids{0};
    std::atomic<size_t> count_rx{0};

    std::vector<std::thread> prods;
    for (size_t p = 0; p < kProducers; ++p) {
      prods.emplace_back([&, p] {
        zeroring::MpmcRing<Handle>::Producer prod(work_q);
        for (uint64_t i = 1; i <= kPerProd; ++i) {
          Pool::ChunkLease lease;
          while (!(lease = pool.allocate())) {
            std::this_thread::yield();
          }
          const uint64_t id = p * kPerProd + i;
          lease.emplace_back(id, "job-" + std::to_string(id));
          prod.push(std::move(lease).share());
        }
        if (done_p.fetch_add(1, std::memory_order_acq_rel) + 1 == kProducers) {
          work_q->close();
        }
      });
    }

    std::vector<std::thread> cons;
    for (size_t c = 0; c < kConsumers; ++c) {
      cons.emplace_back([&] {
        zeroring::MpmcRing<Handle>::Consumer consumer(work_q);
        uint64_t lsum = 0;
        size_t lcnt = 0;
        Handle h;
        while (consumer.pop_for(h, std::chrono::milliseconds(20)) || (!work_q->empty() && consumer.try_pop(h))) {
          ASSERT_TRUE(h);
          ASSERT_EQ(h->pixels[5], h->frame_id * 1009ULL + 5ULL);
          lsum += h->frame_id;
          ++lcnt;
          h.reset();
        }
        sum_ids.fetch_add(lsum, std::memory_order_relaxed);
        count_rx.fetch_add(lcnt, std::memory_order_release);
      });
    }

    for (auto& t : prods) t.join();
    for (auto& t : cons) t.join();

    constexpr uint64_t kTotal = kProducers * kPerProd;
    ASSERT_EQ(count_rx.load(), kTotal);
    ASSERT_EQ(sum_ids.load(), kTotal * (kTotal + 1) / 2);
    ASSERT_EQ(pool.available_chunks(), 32u);
  }
  ASSERT_EQ(TrackedLargePayload::live.load(), 0);
}

TEST(LatestBufferTest, ConcurrentWriterAndFourReadersZeroCopyKeepLastIntegrity) {
  TrackedLargePayload::live.store(0, std::memory_order_relaxed);
  {
    constexpr size_t kReaders = 4;
    zeroring::LatestBuffer<TrackedLargePayload, kReaders> latest;
    ASSERT_FALSE(latest.has_value());

    std::atomic<size_t> readers_ready{0};
    std::atomic<bool> writer_done{false};
    std::vector<std::thread> readers;
    std::atomic<size_t> total_reads{0};

    for (size_t r = 0; r < kReaders; ++r) {
      readers.emplace_back([&] {
        readers_ready.fetch_add(1, std::memory_order_release);
        uint64_t prev_id = 0;
        size_t local_reads = 0;
        while (!writer_done.load(std::memory_order_acquire) || local_reads == 0) {
          auto guard = latest.read_latest();
          if (!guard) {
            zeroring::CpuRelax();
            continue;
          }
          const uint64_t id = guard->frame_id;
          ASSERT_GE(id, prev_id);
          prev_id = id;
          ASSERT_EQ(guard->camera_name, "latest-" + std::to_string(id));
          for (size_t i = 0; i < guard->pixels.size(); ++i) {
            ASSERT_EQ(guard->pixels[i], id * 1009ULL + i);
          }
          ++local_reads;
        }
        // Final read after writer finished MUST see exact last frame (5000)!
        auto last = latest.read_latest();
        ASSERT_TRUE(last);
        ASSERT_EQ(last->frame_id, 5000ULL);
        total_reads.fetch_add(local_reads, std::memory_order_relaxed);
      });
    }

    while (readers_ready.load(std::memory_order_acquire) < kReaders) {
      std::this_thread::yield();
    }
    for (uint64_t id = 1; id <= 5000; ++id) {
      ASSERT_TRUE(latest.emplace(id, "latest-" + std::to_string(id)));
    }
    writer_done.store(true, std::memory_order_release);

    for (auto& t : readers) t.join();
    ASSERT_GT(total_reads.load(), 0u);
  }
  ASSERT_EQ(TrackedLargePayload::live.load(), 0);
}

TEST(LatestBufferTest, WriteLeaseMoveAssignAndCleanupIntegrity) {
  TrackedLargePayload::live.store(0, std::memory_order_relaxed);
  {
    zeroring::LatestBuffer<TrackedLargePayload, 2> latest;
    auto l1 = latest.acquire_write();
    ASSERT_TRUE(l1);
    l1.emplace(10ULL, "first");

    zeroring::LatestBuffer<TrackedLargePayload, 2>::WriteLease l2;
    l2 = std::move(l1);
    ASSERT_FALSE(l1);
    ASSERT_TRUE(l2);
    l2.publish();

    auto g = latest.read_latest();
    ASSERT_TRUE(g);
    ASSERT_EQ(g->frame_id, 10ULL);
    ASSERT_EQ(g->camera_name, "first");
  }
  ASSERT_EQ(TrackedLargePayload::live.load(), 0);
}

TEST(ChunkPoolTest, ExhaustionWhenAllChunksPinnedRecoversCleanly) {
  TrackedLargePayload::live.store(0, std::memory_order_relaxed);
  {
    zeroring::ChunkPoolOptions opt;
    opt.chunk_count = 3;
    opt.chunk_elements = 1;
    zeroring::ChunkPool<TrackedLargePayload> pool(opt);
    ASSERT_EQ(pool.available_chunks(), 3u);

    std::vector<zeroring::ChunkPool<TrackedLargePayload>::SharedChunk> pinned;
    for (uint64_t i = 1; i <= 3; ++i) {
      auto lease = pool.allocate();
      ASSERT_TRUE(lease);
      lease.emplace_back(i, "pinned-" + std::to_string(i));
      pinned.push_back(std::move(lease).share());
    }
    ASSERT_EQ(pool.available_chunks(), 0u);
    ASSERT_FALSE(pool.allocate());

    // Release one pinned chunk -> immediately reusable with new generation.
    const auto old_tok = pinned[1].token();
    pinned[1].reset();
    ASSERT_EQ(pool.available_chunks(), 1u);
    ASSERT_FALSE(pool.try_acquire_shared(old_tok));

    auto reused = pool.allocate();
    ASSERT_TRUE(reused);
    reused.emplace_back(99ULL, "reused");
    auto shared = std::move(reused).share();
    ASSERT_NE(shared.token().generation, old_tok.generation);
    ASSERT_EQ(shared->frame_id, 99ULL);
    ASSERT_EQ(shared->camera_name, "reused");
  }
  ASSERT_EQ(TrackedLargePayload::live.load(), 0);
}

TEST(ChunkPoolAndZeroCopyBroadcastTest, MultiReaderConcurrentOverwriteAbaStress) {
  TrackedLargePayload::live.store(0, std::memory_order_relaxed);
  {
    constexpr size_t kReaders = 4;
    constexpr uint64_t kFrames = 2000;

    zeroring::ZeroCopyBroadcast<TrackedLargePayload>::Options opt;
    opt.ring_capacity = 8;
    opt.extra_chunks = 12;
    opt.chunk_elements = 1;

    auto topic = zeroring::ZeroCopyBroadcast<TrackedLargePayload>::Create(opt);
    std::atomic<size_t> ready{0};
    std::atomic<bool> done{false};
    std::atomic<uint64_t> total_reads{0};
    std::vector<std::thread> readers;
    readers.reserve(kReaders);

    for (size_t r = 0; r < kReaders; ++r) {
      readers.emplace_back([&] {
        zeroring::ZeroCopyBroadcast<TrackedLargePayload>::Subscriber sub(*topic);
        ready.fetch_add(1, std::memory_order_release);
        uint64_t prev_id = 0;
        uint64_t reads = 0;
        while (!done.load(std::memory_order_acquire) || reads == 0) {
          if (auto frame = sub.try_read()) {
            const uint64_t id = frame->frame_id;
            ASSERT_GT(id, prev_id);
            prev_id = id;
            ASSERT_EQ(frame->pixels[3], id * 1009ULL + 3ULL);
            ++reads;
          } else {
            std::this_thread::yield();
          }
        }
        // Drain any remaining frames after writer finished.
        while (auto frame = sub.try_read()) {
          ASSERT_GT(frame->frame_id, prev_id);
          prev_id = frame->frame_id;
          ++reads;
        }
        total_reads.fetch_add(reads, std::memory_order_relaxed);
      });
    }

    while (ready.load(std::memory_order_acquire) < kReaders) {
      std::this_thread::yield();
    }
    for (uint64_t id = 1; id <= kFrames; ++id) {
      zeroring::ZeroCopyBroadcast<TrackedLargePayload>::ChunkLease lease;
      while (!(lease = topic->allocate())) {
        std::this_thread::yield();
      }
      lease.emplace_back(id, "f-" + std::to_string(id));
      ASSERT_TRUE(topic->publish(std::move(lease)));
    }
    done.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();
    ASSERT_GT(total_reads.load(), 0u);
  }
  ASSERT_EQ(TrackedLargePayload::live.load(), 0);
}

TEST(LatestBufferTest, CancelledWritePreservesPreviousSnapshotAndZeroLeaks) {
  TrackedLargePayload::live.store(0, std::memory_order_relaxed);
  {
    zeroring::LatestBuffer<TrackedLargePayload, 2> latest;
    ASSERT_TRUE(latest.emplace(7ULL, "stable"));

    // Acquire write lease, construct object, then drop WITHOUT calling publish().
    {
      auto lease = latest.acquire_write();
      ASSERT_TRUE(lease);
      lease.emplace(8ULL, "aborted");
    }

    auto g = latest.read_latest();
    ASSERT_TRUE(g);
    ASSERT_EQ(g->frame_id, 7ULL);
    ASSERT_EQ(g->camera_name, "stable");
  }
  ASSERT_EQ(TrackedLargePayload::live.load(), 0);
}

TEST(ChunkPoolAndZeroCopyBroadcastTest, SubscribeStartLatestSampleDeliversMostRecentPublishedChunk) {
  zeroring::ZeroCopyBroadcastOptions opt;
  opt.ring_capacity = 4;
  opt.extra_chunks = 4;
  opt.chunk_elements = 1;
  zeroring::ZeroCopyBroadcast<uint32_t> topic(opt);

  // Before any publish, kLatestSample starts at empty tail.
  zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber empty_sub(topic, zeroring::SubscribeStart::kLatestSample);
  ASSERT_FALSE(empty_sub.try_read());

  for (uint32_t v = 10u; v <= 30u; v += 10u) {
    auto lease = topic.allocate();
    ASSERT_TRUE(lease);
    lease.emplace_back(v);
    ASSERT_TRUE(topic.publish(std::move(lease)));
  }

  // Late subscriber with kLatestSample receives only the latest published frame (30), then follows live!
  zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber late_sub(topic, zeroring::SubscribeStart::kLatestSample);
  auto got = late_sub.try_read();
  ASSERT_TRUE(got);
  ASSERT_EQ(*got, 30u);
  ASSERT_EQ(late_sub.dropped_frames(), 0u);
  ASSERT_FALSE(late_sub.try_read());
}

TEST(ChunkPoolAndZeroCopyBroadcastTest, BlockingReadForUntilCloseAndDrainZeroSpin) {
  zeroring::ZeroCopyBroadcastOptions opt;
  opt.ring_capacity = 4;
  opt.extra_chunks = 4;
  opt.chunk_elements = 1;
  ASSERT_EQ(opt.wait_strategy, zeroring::WaitStrategy::kPark);
  ASSERT_TRUE(opt.enable_notify);

  auto topic = zeroring::ZeroCopyBroadcast<uint32_t>::Create(opt);
  zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber sub(topic);

  // 1) Empty timeout returns cleanly.
  ASSERT_FALSE(sub.read_for(std::chrono::milliseconds(15)));

  // 2) Blocked read_for wakes promptly on publish from another thread.
  std::thread pub1([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    auto lease = topic->allocate();
    ASSERT_TRUE(lease);
    lease.emplace_back(111u);
    ASSERT_TRUE(topic->publish(std::move(lease)));
  });
  const auto t0 = std::chrono::steady_clock::now();
  auto got1 = sub.read_for(std::chrono::seconds(2));
  const auto dt1 = std::chrono::steady_clock::now() - t0;
  pub1.join();
  ASSERT_TRUE(got1);
  ASSERT_EQ(*got1, 111u);
  ASSERT_LT(dt1, std::chrono::milliseconds(500));

  // 3) read_until wakes promptly on publish.
  std::thread pub2([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    auto lease = topic->allocate();
    ASSERT_TRUE(lease);
    lease.emplace_back(222u);
    ASSERT_TRUE(topic->publish(std::move(lease)));
  });
  auto got2 = sub.read_until(std::chrono::steady_clock::now() + std::chrono::seconds(2));
  pub2.join();
  ASSERT_TRUE(got2);
  ASSERT_EQ(*got2, 222u);

  // 4) Publish then close(): subscriber drains remaining chunk, then read() returns empty.
  {
    auto lease = topic->allocate();
    ASSERT_TRUE(lease);
    lease.emplace_back(333u);
    ASSERT_TRUE(topic->publish(std::move(lease)));
  }
  topic->close();
  ASSERT_TRUE(topic->is_closed());
  {
    auto late_lease = topic->allocate();
    ASSERT_TRUE(late_lease);
    late_lease.emplace_back(444u);
    ASSERT_FALSE(topic->publish(std::move(late_lease)));
  }
  auto drained = sub.read();
  ASSERT_TRUE(drained);
  ASSERT_EQ(*drained, 333u);
  ASSERT_FALSE(sub.read());

  // 5) Blocked read() on open topic unblocks immediately on close().
  auto topic2 = zeroring::ZeroCopyBroadcast<uint32_t>::Create(opt);
  zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber sub2(topic2);
  std::thread closer([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    topic2->close();
  });
  const auto t_close = std::chrono::steady_clock::now();
  ASSERT_FALSE(sub2.read());
  const auto dt_close = std::chrono::steady_clock::now() - t_close;
  closer.join();
  ASSERT_LT(dt_close, std::chrono::milliseconds(500));
}

}  // namespace

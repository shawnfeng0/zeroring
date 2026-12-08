#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#if defined(__linux__)
#include <errno.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "zeroring/chunk_pool.h"
#include "zeroring/latest_buffer.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/posix_shm.h"
#include "zeroring/pubsub_ring.h"
#include "zeroring/shm_frame_pool.h"
#include "zeroring/shm_mpmc_slot_ring.h"
#include "zeroring/shm_mpmc_var_ring.h"
#include "zeroring/shm_ring.h"

namespace {

using namespace std::chrono_literals;
using zeroring::ConsumePolicy;
using zeroring::ConsumerOptions;
using zeroring::DeliveryMode;
using zeroring::LatestBuffer;
using zeroring::MpmcOptions;
using zeroring::MpmcRing;
using zeroring::OverflowPolicy;
using zeroring::PubSubOptions;
using zeroring::PubSubRing;
using zeroring::RetentionPolicy;
using zeroring::ShmFramePool;
using zeroring::ShmFramePoolOptions;
using zeroring::ShmMpmcReaderOptions;
using zeroring::ShmMpmcSlotOptions;
using zeroring::ShmMpmcSlotRing;
using zeroring::ShmMpmcVarOptions;
using zeroring::ShmMpmcVarRing;
using zeroring::ShmPubSubRing;
using zeroring::SubscribeStart;
using zeroring::SubscriberOptions;
using zeroring::ZeroCopyBroadcast;
using zeroring::ZeroCopyBroadcastOptions;

struct AlignedShmBuf {
  explicit AlignedShmBuf(size_t bytes) : raw(bytes + 128u, std::byte{0}) {
    const auto addr = reinterpret_cast<uintptr_t>(raw.data());
    ptr = reinterpret_cast<void*>((addr + 63u) & ~uintptr_t{63u});
    size = bytes;
  }
  std::vector<std::byte> raw;
  void* ptr{nullptr};
  size_t size{0u};
};

struct ChurnObj {
  static inline std::atomic<int> live{0};
  uint32_t writer_id{0u};
  uint32_t seq{0u};
  std::string payload;

  ChurnObj() : writer_id(0u), seq(0u), payload("empty") { live.fetch_add(1, std::memory_order_relaxed); }
  ChurnObj(uint32_t wid, uint32_t s)
      : writer_id(wid), seq(s), payload("w=" + std::to_string(wid) + ":s=" + std::to_string(s)) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  ChurnObj(const ChurnObj& o) : writer_id(o.writer_id), seq(o.seq), payload(o.payload) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  ChurnObj(ChurnObj&& o) noexcept : writer_id(o.writer_id), seq(o.seq), payload(std::move(o.payload)) {
    o.writer_id = 0u;
    o.seq = 0u;
    live.fetch_add(1, std::memory_order_relaxed);
  }
  ChurnObj& operator=(const ChurnObj& o) = default;
  ChurnObj& operator=(ChurnObj&& o) noexcept = default;
  ~ChurnObj() noexcept { live.fetch_sub(1, std::memory_order_relaxed); }

  bool intact() const noexcept { return writer_id > 0u && seq > 0u && payload.size() >= 6u; }
};

struct CheckedMsg {
  uint32_t writer_id{0u};
  uint32_t seq{0u};
  uint32_t magic{0u};
  uint32_t checksum{0u};

  static CheckedMsg Make(uint32_t wid, uint32_t s) noexcept {
    CheckedMsg m{};
    m.writer_id = wid;
    m.seq = s;
    m.magic = 0x5A3C96E1u;
    m.checksum = (wid * 2654435761u) ^ (s * 2246822519u) ^ m.magic;
    return m;
  }

  bool valid() const noexcept {
    return magic == 0x5A3C96E1u && checksum == ((writer_id * 2654435761u) ^ (seq * 2246822519u) ^ magic);
  }
};
static_assert(std::is_trivially_copyable_v<CheckedMsg>);
static_assert(sizeof(CheckedMsg) == 16u);

// -----------------------------------------------------------------------------
// 1. MpmcRing: Dynamic Producers + Dynamic Strict/BestEffort Subscribers & Groups
//    under kWaitAllReaders with Baseline Exactness & Competing-Group Exactly-Once
// -----------------------------------------------------------------------------
TEST(DynamicParticipantChurnTest, MpmcRingWaitAllDynamicProducersSubscribersAndScalingGroupExactDelivery) {
  ChurnObj::live.store(0, std::memory_order_relaxed);
  {
    // Small InlineGroups=4 forces frequent dynamic GroupChunk & HazardPinTable expansion/reuse.
    using Ring = MpmcRing<ChurnObj, 4>;
    MpmcOptions opt{};
    opt.capacity = 64u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = true;
    auto ring = Ring::Create(opt);
    ASSERT_NE(ring, nullptr);

    constexpr uint32_t kWriterThreads = 4u;
    constexpr uint32_t kWavesPerWriter = 10u;
    constexpr uint32_t kMsgsPerWave = 20u;
    constexpr uint32_t kTotalMsgs = kWriterThreads * kWavesPerWriter * kMsgsPerWave;

    {
      // Resident strict baseline subscriber: MUST receive 100% of every committed message in per-writer order!
      SubscriberOptions base_sub_opt{};
      base_sub_opt.start = SubscribeStart::kOldestAvailable;
      base_sub_opt.delivery = DeliveryMode::kStrict;
      Ring::Subscriber baseline_sub(ring, base_sub_opt);
      ASSERT_TRUE(baseline_sub.valid());

      // Competing Group 10 (kStrict): 2 resident workers + 2 dynamically joining/leaving workers.
      // Union of items consumed across all workers in Group 10 MUST be 100% exactly-once!
      ConsumerOptions g10_opt{};
      g10_opt.group_id = 10u;
      g10_opt.start = SubscribeStart::kOldestAvailable;
      g10_opt.delivery = DeliveryMode::kStrict;
      Ring::Consumer g10_res1(ring, g10_opt);
      Ring::Consumer g10_res2(ring, g10_opt);
      ASSERT_TRUE(g10_res1.valid());
      ASSERT_TRUE(g10_res2.valid());

    std::atomic<bool> writers_done{false};
    std::atomic<uint32_t> bad_data{0u};

    // Baseline strict subscriber thread.
    std::vector<uint32_t> base_last_seq(kWriterThreads + 1u, 0u);
    uint32_t base_count = 0u;
    std::thread base_sub_thread([&]() {
      while (base_count < kTotalMsgs) {
        auto b = baseline_sub.read_for(100ms);
        if (!b) continue;
        while (auto ch = b.next()) {
          for (size_t i = 0u; i < ch.size; ++i) {
            const ChurnObj& obj = ch.data[i];
            if (!obj.intact() || obj.writer_id > kWriterThreads) {
              bad_data.fetch_add(1u, std::memory_order_relaxed);
              continue;
            }
            if (obj.seq != base_last_seq[obj.writer_id] + 1u) {
              bad_data.fetch_add(1u, std::memory_order_relaxed);
            }
            base_last_seq[obj.writer_id] = obj.seq;
            ++base_count;
          }
        }
        b.release();
      }
    });

    // Competing Group 10 accounting (protected by mutex only for test verification).
    std::mutex g10_mu;
    std::vector<uint8_t> g10_seen(kTotalMsgs, 0u);
    std::atomic<uint32_t> g10_total{0u};
    std::atomic<uint32_t> g10_dupes{0u};

    auto record_g10 = [&](const ChurnObj& obj) {
      if (!obj.intact() || obj.writer_id == 0u || obj.writer_id > kWriterThreads ||
          obj.seq == 0u || obj.seq > kWavesPerWriter * kMsgsPerWave) {
        bad_data.fetch_add(1u, std::memory_order_relaxed);
        return;
      }
      const uint32_t idx = (obj.writer_id - 1u) * (kWavesPerWriter * kMsgsPerWave) + (obj.seq - 1u);
      {
        std::lock_guard<std::mutex> lk(g10_mu);
        if (g10_seen[idx] != 0u) {
          g10_dupes.fetch_add(1u, std::memory_order_relaxed);
        }
        g10_seen[idx] = 1u;
      }
      g10_total.fetch_add(1u, std::memory_order_release);
    };

    auto run_g10_resident = [&](Ring::Consumer& c) {
      while (g10_total.load(std::memory_order_acquire) < kTotalMsgs) {
        auto b = c.read_for(20ms);
        if (!b) continue;
        while (auto ch = b.next()) {
          for (size_t i = 0u; i < ch.size; ++i) {
            record_g10(ch.data[i]);
          }
        }
        b.release();
      }
    };
    std::thread g10_t1([&]() { run_g10_resident(g10_res1); });
    std::thread g10_t2([&]() { run_g10_resident(g10_res2); });

    // 2 dynamically joining/leaving workers for competing Group 10!
    std::vector<std::thread> g10_churners;
    for (int k = 0; k < 2; ++k) {
      g10_churners.emplace_back([&]() {
        while (!writers_done.load(std::memory_order_acquire) &&
               g10_total.load(std::memory_order_acquire) < kTotalMsgs) {
          Ring::Consumer tmp(ring, g10_opt);
          if (!tmp.valid()) continue;
          for (int burst = 0; burst < 3; ++burst) {
            auto b = tmp.try_read();
            if (!b) break;
            while (auto ch = b.next()) {
              for (size_t i = 0u; i < ch.size; ++i) {
                record_g10(ch.data[i]);
              }
            }
            b.release();
          }
          // Destructor dynamically detaches member from Group 10 while siblings keep running!
          std::this_thread::yield();
        }
      });
    }

    // 4 dynamic churn threads creating/destroying transient subscribers & dynamic groups (both kBestEffort & kStrict).
    std::vector<std::thread> sub_churners;
    for (int t = 0; t < 4; ++t) {
      sub_churners.emplace_back([&, t]() {
        const SubscribeStart starts[3] = {SubscribeStart::kTail, SubscribeStart::kOldestAvailable,
                                          SubscribeStart::kLatestSample};
        uint32_t iter = 0u;
        while (!writers_done.load(std::memory_order_acquire)) {
          const SubscribeStart st = starts[(static_cast<uint32_t>(t) + iter) % 3u];
          if ((iter & 1u) == 0u) {
            SubscriberOptions sopt{};
            sopt.start = st;
            sopt.delivery = ((iter % 4u) == 0u) ? DeliveryMode::kStrict : DeliveryMode::kBestEffort;
            sopt.consume = (sopt.delivery == DeliveryMode::kBestEffort && (iter % 3u) == 0u)
                               ? ConsumePolicy::kLatest
                               : ConsumePolicy::kSequential;
            Ring::Subscriber sub(ring, sopt);
            if (auto b = sub.try_read()) {
              while (auto ch = b.next()) {
                for (size_t i = 0u; i < ch.size; ++i) {
                  if (!ch.data[i].intact()) bad_data.fetch_add(1u, std::memory_order_relaxed);
                }
              }
              b.release();
            }
          } else {
            ConsumerOptions copt{};
            copt.group_id = 20u + ((static_cast<uint32_t>(t) * 5u + iter) % 16u);
            copt.start = st;
            copt.delivery = DeliveryMode::kBestEffort;
            copt.consume = ((iter % 3u) == 0u) ? ConsumePolicy::kLatest : ConsumePolicy::kSequential;
            Ring::Consumer cons(ring, copt);
            if (auto b = cons.try_read()) {
              while (auto ch = b.next()) {
                for (size_t i = 0u; i < ch.size; ++i) {
                  if (!ch.data[i].intact()) bad_data.fetch_add(1u, std::memory_order_relaxed);
                }
              }
              b.release();
            }
          }
          ++iter;
          if ((iter & 3u) == 0u) std::this_thread::yield();
        }
      });
    }

    // 4 dynamic producer threads: repeatedly create Producer, publish a wave (with cancel/shrink mix), destroy Producer!
    std::vector<std::thread> writer_threads;
    for (uint32_t wid = 1u; wid <= kWriterThreads; ++wid) {
      writer_threads.emplace_back([&, wid]() {
        uint32_t next_seq = 1u;
        for (uint32_t wave = 0u; wave < kWavesPerWriter; ++wave) {
          Ring::Producer prod(ring);
          for (uint32_t m = 0u; m < kMsgsPerWave; ++m) {
            if ((m % 5u) == 0u) {
              // Exercise reservation cancel() interleaved with dynamic churn.
              auto canceled = prod.try_reserve(2u);
              if (canceled) canceled.cancel();
            }
            if ((m & 1u) == 0u) {
              auto res = prod.reserve_for(2u, 2000ms);
              ASSERT_TRUE(res);
              res.emplace_back(wid, next_seq++);
              res.commit(1u);  // Shrink-on-Commit under concurrent churn!
            } else {
              auto res = prod.reserve_for(1u, 2000ms);
              ASSERT_TRUE(res);
              res.emplace_back(wid, next_seq++);
              res.commit(1u);
            }
          }
          // Producer destroyed here before next wave re-creates a fresh Producer!
          std::this_thread::yield();
        }
      });
    }

    for (auto& t : writer_threads) t.join();
    writers_done.store(true, std::memory_order_release);
    for (auto& t : sub_churners) t.join();
    for (auto& t : g10_churners) t.join();
    base_sub_thread.join();
    g10_t1.join();
    g10_t2.join();

    ASSERT_EQ(bad_data.load(std::memory_order_acquire), 0u);
    ASSERT_EQ(base_count, kTotalMsgs);
    ASSERT_EQ(g10_total.load(std::memory_order_acquire), kTotalMsgs);
    ASSERT_EQ(g10_dupes.load(std::memory_order_acquire), 0u);
    for (uint32_t i = 0u; i < kTotalMsgs; ++i) {
      ASSERT_EQ(g10_seen[i], 1u);
    }

    }  // baseline_sub, g10_res1, g10_res2 detach cleanly here.
    ASSERT_EQ(ring->active_groups(), 0u);
    ASSERT_EQ(ring->active_subscribers(), 0u);
    ASSERT_EQ(ring->active_consumers(), 0u);
    ASSERT_TRUE(ring->empty());
  }
  ASSERT_EQ(ChurnObj::live.load(std::memory_order_acquire), 0);
}

// -----------------------------------------------------------------------------
// 2. MpmcRing: Slow kStrict Detach Unblocks Backpressure & kAtLeastOneConsumed 0<->N Oscillation
// -----------------------------------------------------------------------------
TEST(DynamicParticipantChurnTest, MpmcRingSlowStrictDetachUnblocksWritersAndAtLeastOneConsumedOscillation) {
  // (A) Slow kStrict subscriber & 2-member kStrict group detach while 2 producers are blocked in reserve_for().
  {
    MpmcOptions opt{};
    opt.capacity = 8u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    opt.drop_when_no_readers = false;
    opt.enable_notify = true;
    auto ring = MpmcRing<uint32_t>::Create(opt);

    SubscriberOptions sopt{};
    sopt.start = SubscribeStart::kOldestAvailable;
    sopt.delivery = DeliveryMode::kStrict;
    auto fast_sub = std::make_unique<MpmcRing<uint32_t>::Subscriber>(ring, sopt);
    auto slow_sub = std::make_unique<MpmcRing<uint32_t>::Subscriber>(ring, sopt);

    ConsumerOptions gopt{};
    gopt.group_id = 7u;
    gopt.start = SubscribeStart::kOldestAvailable;
    gopt.delivery = DeliveryMode::kStrict;
    auto g7_m1 = std::make_unique<MpmcRing<uint32_t>::Consumer>(ring, gopt);
    auto g7_m2 = std::make_unique<MpmcRing<uint32_t>::Consumer>(ring, gopt);

    MpmcRing<uint32_t>::Producer fill_p(ring);
    uint32_t filled = 0u;
    while (fill_p.try_push(filled + 1u)) {
      ++filled;
    }
    ASSERT_GT(filled, 0u);

    // Spawn 2 blocked writers waiting for space.
    std::atomic<uint32_t> unblocked{0u};
    std::vector<std::thread> blocked_writers;
    for (int w = 0; w < 2; ++w) {
      blocked_writers.emplace_back([&, w]() {
        MpmcRing<uint32_t>::Producer p(ring);
        auto res = p.reserve_for(1u, 2000ms);
        ASSERT_TRUE(res);
        res.emplace_back(1000u + static_cast<uint32_t>(w));
        res.commit(1u);
        unblocked.fetch_add(1u, std::memory_order_release);
      });
    }
    std::this_thread::sleep_for(15ms);
    ASSERT_EQ(unblocked.load(std::memory_order_acquire), 0u);

    // Fast subscriber drains all items, but slow_sub & g7 still pin backpressure!
    while (auto b = fast_sub->try_read()) {
      b.release();
    }
    std::this_thread::sleep_for(10ms);
    ASSERT_EQ(unblocked.load(std::memory_order_acquire), 0u);

    // Slow subscriber detaches without draining, g7_m1 detaches (g7 still has m2!).
    slow_sub.reset();
    g7_m1.reset();
    std::this_thread::sleep_for(10ms);
    ASSERT_EQ(unblocked.load(std::memory_order_acquire), 0u);

    // Last member of g7 detaches -> release_pos_ advances & wakes BOTH blocked producers!
    g7_m2.reset();
    for (auto& t : blocked_writers) t.join();
    ASSERT_EQ(unblocked.load(std::memory_order_acquire), 2u);

    // Fast subscriber receives the 2 newly unblocked items!
    uint32_t got_after = 0u;
    while (auto b = fast_sub->try_read()) {
      got_after += static_cast<uint32_t>(b.size());
      b.release();
    }
    ASSERT_EQ(got_after, 2u);
    fast_sub.reset();
    ASSERT_EQ(ring->active_groups(), 0u);
    ASSERT_TRUE(ring->empty());
  }

  // (B) RetentionPolicy::kAtLeastOneConsumed with 0 -> N -> 0 -> N reader oscillation across 8 cycles.
  {
    MpmcOptions opt{};
    opt.capacity = 16u;
    opt.overflow_policy = OverflowPolicy::kDropOldest;
    opt.retention_policy = RetentionPolicy::kAtLeastOneConsumed;
    opt.enable_notify = true;
    auto ring = MpmcRing<uint32_t>::Create(opt);

    for (uint32_t cycle = 0u; cycle < 8u; ++cycle) {
      ASSERT_EQ(ring->active_groups(), 0u);
      // Push 4 cold-start frames with 0 readers attached; kAtLeastOneConsumed MUST retain all 4!
      {
        MpmcRing<uint32_t>::Producer p(ring);
        for (uint32_t i = 0u; i < 4u; ++i) {
          ASSERT_TRUE(p.try_push(cycle * 100u + i));
        }
      }
      // Attach 2 transient readers (1 kOldestAvailable subscriber + 1 kTail subscriber), drain, detach back to 0!
      {
        SubscriberOptions old_opt{};
        old_opt.start = SubscribeStart::kOldestAvailable;
        old_opt.delivery = DeliveryMode::kBestEffort;
        MpmcRing<uint32_t>::Subscriber r_old(ring, old_opt);
        MpmcRing<uint32_t>::Subscriber r_tail(ring, SubscribeStart::kTail);

        uint32_t got = 0u;
        uint32_t val = 0u;
        while (r_old.try_pop(val)) {
          ASSERT_EQ(val, cycle * 100u + got);
          ++got;
        }
        ASSERT_EQ(got, 4u);
        ASSERT_FALSE(r_tail.try_pop(val));
      }
      ASSERT_EQ(ring->active_groups(), 0u);
      ASSERT_TRUE(ring->empty());
    }
  }
}

// -----------------------------------------------------------------------------
// 3. ShmMpmcSlotRing: Concurrent Dynamic Writer/Reader Churn, ConsumerTable Boundary,
//    Baseline Exactness & Scaling Competing Group Exactly-Once
// -----------------------------------------------------------------------------
TEST(DynamicParticipantChurnTest, ShmMpmcSlotRingConcurrentDynamicChurnTableBoundaryAndExactlyOnceGroup) {
  using Ring = ShmMpmcSlotRing<uint32_t, 64>;
  ShmMpmcSlotOptions opt{};
  opt.payload_size = sizeof(CheckedMsg);
  opt.payload_align = 8u;
  opt.queue_depth = 16u;
  opt.max_tracked_consumers = 6u;  // Tight table boundary to stress full-table & slot reuse!
  opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
  opt.drop_when_no_readers = false;

  const size_t bytes = Ring::RequiredBufferBytes(opt);
  AlignedShmBuf buf(bytes);
  auto ring = Ring::CreateInPlace(buf.ptr, buf.size, opt);
  ASSERT_TRUE(ring.valid());

  constexpr uint32_t kWriters = 3u;
  constexpr uint32_t kWaves = 8u;
  constexpr uint32_t kMsgsPerWave = 25u;
  constexpr uint32_t kTotalMsgs = kWriters * kWaves * kMsgsPerWave;

  // Resident baseline kStrict standalone reader.
  auto base_opts = ShmMpmcReaderOptions::Standalone(SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                                    ConsumePolicy::kSequential, /*owner_id=*/101u);
#if defined(__linux__)
  base_opts.space_doorbell = zeroring::MakeShmFutexDoorbell(ring.space_bell());
#endif
  Ring::Reader baseline_r(ring, base_opts);
  ASSERT_TRUE(baseline_r.valid());

  // Competing Group 50 (kStrict): 1 resident worker + 2 dynamically joining/leaving workers.
  auto g50_opts = ShmMpmcReaderOptions::Group(50u, SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                              ConsumePolicy::kSequential, /*owner_id=*/201u);
#if defined(__linux__)
  g50_opts.space_doorbell = zeroring::MakeShmFutexDoorbell(ring.space_bell());
#endif
  Ring::Reader g50_res(ring, g50_opts);
  ASSERT_TRUE(g50_res.valid());

  std::atomic<bool> writers_done{false};
  std::atomic<uint32_t> bad_data{0u};

  // Baseline reader thread verifies 100% lossless per-writer sequential delivery.
  std::vector<uint32_t> base_last(kWriters + 1u, 0u);
  uint32_t base_count = 0u;
  std::thread base_t([&]() {
    CheckedMsg msg{};
    Ring::SampleInfo info{};
    while (base_count < kTotalMsgs) {
      if (baseline_r.try_take(&msg, &info)) {
        if (!msg.valid() || msg.writer_id == 0u || msg.writer_id > kWriters ||
            msg.seq != base_last[msg.writer_id] + 1u) {
          bad_data.fetch_add(1u, std::memory_order_relaxed);
        } else {
          base_last[msg.writer_id] = msg.seq;
        }
        ++base_count;
      } else {
        std::this_thread::yield();
      }
    }
  });

  // Competing Group 50 exactly-once verification.
  std::mutex g50_mu;
  std::vector<uint8_t> g50_seen(kTotalMsgs, 0u);
  std::atomic<uint32_t> g50_total{0u};
  std::atomic<uint32_t> g50_dupes{0u};

  auto record_g50 = [&](const CheckedMsg& msg) {
    if (!msg.valid() || msg.writer_id == 0u || msg.writer_id > kWriters ||
        msg.seq == 0u || msg.seq > kWaves * kMsgsPerWave) {
      bad_data.fetch_add(1u, std::memory_order_relaxed);
      return;
    }
    const uint32_t idx = (msg.writer_id - 1u) * (kWaves * kMsgsPerWave) + (msg.seq - 1u);
    {
      std::lock_guard<std::mutex> lk(g50_mu);
      if (g50_seen[idx] != 0u) g50_dupes.fetch_add(1u, std::memory_order_relaxed);
      g50_seen[idx] = 1u;
    }
    g50_total.fetch_add(1u, std::memory_order_release);
  };

  std::thread g50_res_t([&]() {
    CheckedMsg msg{};
    while (g50_total.load(std::memory_order_acquire) < kTotalMsgs) {
      if (g50_res.try_take(&msg)) {
        record_g50(msg);
      } else {
        std::this_thread::yield();
      }
    }
  });

  // 2 dynamic join/leave siblings on Group 50!
  std::vector<std::thread> g50_dyn;
  for (uint32_t k = 0u; k < 2u; ++k) {
    g50_dyn.emplace_back([&, k]() {
      CheckedMsg msg{};
      while (!writers_done.load(std::memory_order_acquire) && g50_total.load(std::memory_order_acquire) < kTotalMsgs) {
        auto opts = g50_opts;
        opts.owner_id = 210u + k;
        Ring::Reader r(ring, opts);
        if (r.valid()) {
          for (int b = 0; b < 4; ++b) {
            if (!r.try_take(&msg)) break;
            record_g50(msg);
          }
        }
        std::this_thread::yield();
      }
    });
  }

  // 5 dynamic churner threads exceeding max_tracked_consumers=6 to hammer ConsumerTable slots & table_lock!
  std::vector<std::thread> churners;
  for (uint32_t c = 0u; c < 5u; ++c) {
    churners.emplace_back([&, c]() {
      const SubscribeStart starts[3] = {SubscribeStart::kTail, SubscribeStart::kOldestAvailable,
                                        SubscribeStart::kLatestSample};
      uint32_t iter = 0u;
      CheckedMsg msg{};
      while (!writers_done.load(std::memory_order_acquire)) {
        const SubscribeStart st = starts[(c + iter) % 3u];
        ShmMpmcReaderOptions ropt{};
        if ((iter % 3u) == 0u) {
          ropt = ShmMpmcReaderOptions::Standalone(st, DeliveryMode::kStrict, ConsumePolicy::kSequential,
                                                  300u + c * 10u + (iter & 7u));
        } else if ((iter % 3u) == 1u) {
          ropt = ShmMpmcReaderOptions::Standalone(st, DeliveryMode::kBestEffort,
                                                  (iter & 1u) ? ConsumePolicy::kLatest : ConsumePolicy::kSequential,
                                                  400u + c);
        } else {
          ropt = ShmMpmcReaderOptions::Group(60u + ((c + iter) % 6u), st, DeliveryMode::kBestEffort,
                                             ConsumePolicy::kSequential, 500u + c);
        }
#if defined(__linux__)
        ropt.space_doorbell = zeroring::MakeShmFutexDoorbell(ring.space_bell());
#endif
        Ring::Reader r(ring, ropt);
        if (r.valid()) {
          for (int reads = 0; reads < 2; ++reads) {
            if (!r.try_take(&msg)) break;
            if (!msg.valid()) bad_data.fetch_add(1u, std::memory_order_relaxed);
          }
        }
        ++iter;
        if ((iter & 3u) == 0u) std::this_thread::yield();
      }
    });
  }

  // 3 dynamic writer threads creating/destroying Writer each wave!
  std::vector<std::thread> writer_threads;
  for (uint32_t wid = 1u; wid <= kWriters; ++wid) {
    writer_threads.emplace_back([&, wid]() {
      uint32_t next_seq = 1u;
      for (uint32_t wave = 0u; wave < kWaves; ++wave) {
        Ring::Writer w(ring, 700u + wid * 100u + wave
#if defined(__linux__)
                       ,
                       zeroring::MakeShmFutexDoorbell(ring.wake_bell())
#endif
        );
        ASSERT_TRUE(w.valid());
        for (uint32_t m = 0u; m < kMsgsPerWave; ++m) {
          const CheckedMsg payload = CheckedMsg::Make(wid, next_seq);
          const uint32_t meta = (wid << 16u) | next_seq;
          if ((m & 3u) == 0u) {
            for (;;) {
              if (auto res = w.try_reserve()) {
                // TSan-clean atomic payload write (required when concurrent kBestEffort Seqlock readers exist).
                ASSERT_TRUE(res.write_bytes(&payload, sizeof(payload)));
                ASSERT_TRUE(res.commit(meta));
                break;
              }
              std::this_thread::yield();
            }
          } else {
#if defined(__linux__)
            ASSERT_TRUE(zeroring::ShmPublishFor(w, &payload, 2000ms, meta));
#else
            while (!w.try_publish(&payload, meta)) std::this_thread::yield();
#endif
          }
          ++next_seq;
        }
      }
    });
  }

  for (auto& t : writer_threads) t.join();
  writers_done.store(true, std::memory_order_release);
  for (auto& t : churners) t.join();
  for (auto& t : g50_dyn) t.join();
  base_t.join();
  g50_res_t.join();

  ASSERT_EQ(bad_data.load(std::memory_order_acquire), 0u);
  ASSERT_EQ(base_count, kTotalMsgs);
  ASSERT_EQ(g50_total.load(std::memory_order_acquire), kTotalMsgs);
  ASSERT_EQ(g50_dupes.load(std::memory_order_acquire), 0u);
  for (uint32_t i = 0u; i < kTotalMsgs; ++i) {
    ASSERT_EQ(g50_seen[i], 1u);
  }

  baseline_r.close();
  g50_res.close();
  ASSERT_EQ(ring.active_writers(), 0u);
  ASSERT_EQ(ring.active_readers(), 0u);

  // Verify ALL 6 ConsumerTable slots are cleanly reusable after churn!
  std::vector<Ring::Reader> verify_readers;
  for (uint32_t i = 0u; i < opt.max_tracked_consumers; ++i) {
    verify_readers.emplace_back(
        ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kTail, DeliveryMode::kStrict,
                                               ConsumePolicy::kSequential, 900u + i));
    ASSERT_TRUE(verify_readers.back().valid());
  }
  verify_readers.clear();
  ASSERT_EQ(ring.active_readers(), 0u);
}

// -----------------------------------------------------------------------------
// 4. ShmMpmcSlotRing: Slow Strict Reader & Group Member Detach Unblocks Blocked Writers
// -----------------------------------------------------------------------------
#if defined(__linux__)
TEST(DynamicParticipantChurnTest, ShmMpmcSlotRingSlowStrictAndGroupDetachWakesBlockedWriters) {
  using Ring = ShmMpmcSlotRing<uint32_t, 64>;
  ShmMpmcSlotOptions opt{};
  opt.payload_size = sizeof(uint64_t);
  opt.payload_align = 8u;
  opt.queue_depth = 4u;
  opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
  opt.drop_when_no_readers = false;

  AlignedShmBuf buf(Ring::RequiredBufferBytes(opt));
  auto ring = Ring::CreateInPlace(buf.ptr, buf.size, opt);
  ASSERT_TRUE(ring.valid());

  auto space_db = zeroring::MakeShmFutexDoorbell(ring.space_bell());
  auto slow_solo = std::make_unique<Ring::Reader>(
      ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                             ConsumePolicy::kSequential, 11u, space_db));
  auto g88_m1 = std::make_unique<Ring::Reader>(
      ring, ShmMpmcReaderOptions::Group(88u, SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                        ConsumePolicy::kSequential, 21u, space_db));
  auto g88_m2 = std::make_unique<Ring::Reader>(
      ring, ShmMpmcReaderOptions::Group(88u, SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                        ConsumePolicy::kSequential, 22u, space_db));
  ASSERT_TRUE(slow_solo->valid() && g88_m1->valid() && g88_m2->valid());

  Ring::Writer fill_w(ring, 1u);
  for (uint64_t i = 1u; i <= 4u; ++i) {
    ASSERT_TRUE(fill_w.try_publish(&i, static_cast<uint32_t>(i)));
  }
  ASSERT_FALSE(fill_w.has_space());

  std::atomic<uint32_t> unblocked{0u};
  std::vector<std::thread> waiters;
  for (uint32_t w = 0u; w < 2u; ++w) {
    waiters.emplace_back([&, w]() {
      Ring::Writer wr(ring, 50u + w);
      uint64_t v = 100u + w;
      const bool ok = zeroring::ShmPublishFor(wr, &v, 2000ms, 100u + w);
      ASSERT_TRUE(ok);
      unblocked.fetch_add(1u, std::memory_order_release);
    });
  }
  std::this_thread::sleep_for(15ms);
  ASSERT_EQ(unblocked.load(std::memory_order_acquire), 0u);

  // Detach slow_solo, then g88_m1: g88_m2 still pins floor_seq at 0!
  slow_solo.reset();
  g88_m1.reset();
  std::this_thread::sleep_for(10ms);
  ASSERT_EQ(unblocked.load(std::memory_order_acquire), 0u);

  // Detach last strict reader g88_m2, then attach a fresh kTail strict reader so floor_seq jumps to write_seq!
  g88_m2.reset();
  Ring::Reader late_tail(ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kTail, DeliveryMode::kStrict,
                                                                ConsumePolicy::kSequential, 33u, space_db));
  ASSERT_TRUE(late_tail.valid());

  for (auto& t : waiters) t.join();
  ASSERT_EQ(unblocked.load(std::memory_order_acquire), 2u);
}
#endif

// -----------------------------------------------------------------------------
// 5. ShmMpmcVarRing: Concurrent Dynamic Churn + HeldTable/ConsumerTable Boundary
//    + View Outliving Reader::close() (kEpDetachedWithViews)
// -----------------------------------------------------------------------------
TEST(DynamicParticipantChurnTest, ShmMpmcVarRingConcurrentChurnHeldTableAndOutlivingViews) {
  using Ring = ShmMpmcVarRing<uint32_t, 64>;
  ShmMpmcVarOptions opt{};
  opt.arena_bytes = 4096u;
  opt.queue_depth = 16u;
  opt.max_payload_bytes = 192u;
  opt.payload_align = 16u;
  opt.max_readers = 6u;            // Tight HeldTable boundary!
  opt.max_tracked_consumers = 6u;  // Tight ConsumerTable boundary!
  opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
  opt.drop_when_no_readers = false;

  AlignedShmBuf buf(Ring::RequiredBufferBytes(opt));
  auto ring = Ring::CreateInPlace(buf.ptr, buf.size, opt);
  ASSERT_TRUE(ring.valid());

  constexpr uint32_t kWriters = 3u;
  constexpr uint32_t kWaves = 6u;
  constexpr uint32_t kMsgsPerWave = 20u;
  constexpr uint32_t kTotalMsgs = kWriters * kWaves * kMsgsPerWave;

  auto base_opts = ShmMpmcReaderOptions::Standalone(SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                                    ConsumePolicy::kSequential, 101u);
  auto g30_opts = ShmMpmcReaderOptions::Group(30u, SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                              ConsumePolicy::kSequential, 201u);
#if defined(__linux__)
  base_opts.space_doorbell = zeroring::MakeShmFutexDoorbell(ring.space_bell());
  g30_opts.space_doorbell = zeroring::MakeShmFutexDoorbell(ring.space_bell());
#endif
  Ring::Reader baseline_r(ring, base_opts);
  Ring::Reader g30_res(ring, g30_opts);
  ASSERT_TRUE(baseline_r.valid());
  ASSERT_TRUE(g30_res.valid());

  std::atomic<bool> writers_done{false};
  std::atomic<uint32_t> bad_data{0u};

  auto check_var_view = [&](const Ring::View& v, uint32_t& out_wid, uint32_t& out_seq) -> bool {
    if (v.size() < sizeof(CheckedMsg)) return false;
    CheckedMsg hdr{};
    std::memcpy(&hdr, v.data(), sizeof(hdr));
    if (!hdr.valid()) return false;
    const uint8_t fill = static_cast<uint8_t>((hdr.writer_id * 31u + hdr.seq) & 0xFFu);
    const auto* bytes_p = static_cast<const uint8_t*>(v.data());
    for (uint32_t i = sizeof(CheckedMsg); i < v.size(); ++i) {
      if (bytes_p[i] != fill) return false;
    }
    out_wid = hdr.writer_id;
    out_seq = hdr.seq;
    return true;
  };

  // Resident baseline kStrict reader thread.
  std::vector<uint32_t> base_last(kWriters + 1u, 0u);
  uint32_t base_count = 0u;
  std::thread base_t([&]() {
    while (base_count < kTotalMsgs) {
      if (auto v = baseline_r.try_take()) {
        uint32_t wid = 0u, seq = 0u;
        if (!check_var_view(v, wid, seq) || wid == 0u || wid > kWriters || seq != base_last[wid] + 1u) {
          bad_data.fetch_add(1u, std::memory_order_relaxed);
        } else {
          base_last[wid] = seq;
        }
        v.release();
        ++base_count;
      } else {
        std::this_thread::yield();
      }
    }
  });

  // Competing Group 30 exactly-once verification (1 resident + 1 dynamic join/leave sibling).
  std::mutex g30_mu;
  std::vector<uint8_t> g30_seen(kTotalMsgs, 0u);
  std::atomic<uint32_t> g30_total{0u};
  std::atomic<uint32_t> g30_dupes{0u};
  auto record_g30 = [&](const Ring::View& v) {
    uint32_t wid = 0u, seq = 0u;
    if (!check_var_view(v, wid, seq) || wid == 0u || wid > kWriters || seq == 0u || seq > kWaves * kMsgsPerWave) {
      bad_data.fetch_add(1u, std::memory_order_relaxed);
      return;
    }
    const uint32_t idx = (wid - 1u) * (kWaves * kMsgsPerWave) + (seq - 1u);
    {
      std::lock_guard<std::mutex> lk(g30_mu);
      if (g30_seen[idx] != 0u) g30_dupes.fetch_add(1u, std::memory_order_relaxed);
      g30_seen[idx] = 1u;
    }
    g30_total.fetch_add(1u, std::memory_order_release);
  };

  std::thread g30_res_t([&]() {
    while (g30_total.load(std::memory_order_acquire) < kTotalMsgs) {
      if (auto v = g30_res.try_take()) {
        record_g30(v);
        v.release();
      } else {
        std::this_thread::yield();
      }
    }
  });

  std::thread g30_dyn_t([&]() {
    while (!writers_done.load(std::memory_order_acquire) && g30_total.load(std::memory_order_acquire) < kTotalMsgs) {
      auto opts = g30_opts;
      opts.owner_id = 202u;
      Ring::Reader r(ring, opts);
      if (r.valid()) {
        if (auto v = r.try_take()) {
          // Intentionally close Reader BEFORE releasing View (kEpDetachedWithViews)!
          r.close();
          record_g30(v);
          v.release();
        }
      }
      std::this_thread::yield();
    }
  });

  // 4 dynamic churn threads hammering HeldTable + ConsumerTable with outliving Views!
  std::vector<std::thread> churners;
  for (uint32_t c = 0u; c < 4u; ++c) {
    churners.emplace_back([&, c]() {
      const SubscribeStart starts[3] = {SubscribeStart::kTail, SubscribeStart::kOldestAvailable,
                                        SubscribeStart::kLatestSample};
      uint32_t iter = 0u;
      while (!writers_done.load(std::memory_order_acquire)) {
        const SubscribeStart st = starts[(c + iter) % 3u];
        auto ropt = ShmMpmcReaderOptions::Standalone(
            st, ((iter & 3u) == 0u) ? DeliveryMode::kStrict : DeliveryMode::kBestEffort,
            ((iter & 1u) == 1u && (iter & 3u) != 0u) ? ConsumePolicy::kLatest : ConsumePolicy::kSequential,
            300u + c * 16u + (iter & 7u));
#if defined(__linux__)
        ropt.space_doorbell = zeroring::MakeShmFutexDoorbell(ring.space_bell());
#endif
        Ring::View outliving;
        {
          Ring::Reader r(ring, ropt);
          if (r.valid()) {
            outliving = r.try_take();
          }
        }  // Reader closed/destroyed HERE while `outliving` still pins the View & HeldEndpoint!
        if (outliving.valid()) {
          uint32_t wid = 0u, seq = 0u;
          if (!check_var_view(outliving, wid, seq)) {
            bad_data.fetch_add(1u, std::memory_order_relaxed);
          }
          outliving.release();
        }
        ++iter;
        if ((iter & 3u) == 0u) std::this_thread::yield();
      }
    });
  }

  // 3 dynamic writer threads creating/destroying Writer each wave with Shrink-on-Commit & cancel()!
  std::vector<std::thread> writer_threads;
  for (uint32_t wid = 1u; wid <= kWriters; ++wid) {
    writer_threads.emplace_back([&, wid]() {
      uint32_t next_seq = 1u;
      for (uint32_t wave = 0u; wave < kWaves; ++wave) {
        Ring::Writer w(ring, 700u + wid * 100u + wave
#if defined(__linux__)
                       ,
                       zeroring::MakeShmFutexDoorbell(ring.wake_bell())
#endif
        );
        ASSERT_TRUE(w.valid());
        for (uint32_t m = 0u; m < kMsgsPerWave; ++m) {
          if ((m % 6u) == 0u) {
            if (auto c = w.try_reserve(64u)) c.cancel();
          }
          const uint32_t actual = static_cast<uint32_t>(sizeof(CheckedMsg)) + ((wid * 19u + m * 17u) % 96u);
          const uint32_t req = ((m & 1u) == 0u) ? std::min<uint32_t>(opt.max_payload_bytes, actual + 48u) : actual;
          const CheckedMsg hdr = CheckedMsg::Make(wid, next_seq);
          const uint8_t fill = static_cast<uint8_t>((wid * 31u + next_seq) & 0xFFu);

          for (;;) {
#if defined(__linux__)
            auto res = zeroring::ShmReserveFor(w, req, 2000ms);
#else
            auto res = w.try_reserve(req);
#endif
            if (res.valid()) {
              std::memcpy(res.data(), &hdr, sizeof(hdr));
              if (actual > sizeof(CheckedMsg)) {
                std::memset(static_cast<uint8_t*>(res.data()) + sizeof(CheckedMsg), fill, actual - sizeof(CheckedMsg));
              }
              ASSERT_TRUE(res.commit(actual, (wid << 16u) | next_seq));
              break;
            }
            std::this_thread::yield();
          }
          ++next_seq;
        }
      }
    });
  }

  for (auto& t : writer_threads) t.join();
  writers_done.store(true, std::memory_order_release);
  for (auto& t : churners) t.join();
  g30_dyn_t.join();
  base_t.join();
  g30_res_t.join();

  ASSERT_EQ(bad_data.load(std::memory_order_acquire), 0u);
  ASSERT_EQ(base_count, kTotalMsgs);
  ASSERT_EQ(g30_total.load(std::memory_order_acquire), kTotalMsgs);
  ASSERT_EQ(g30_dupes.load(std::memory_order_acquire), 0u);
  for (uint32_t i = 0u; i < kTotalMsgs; ++i) {
    ASSERT_EQ(g30_seen[i], 1u);
  }

  baseline_r.close();
  g30_res.close();
  ASSERT_EQ(ring.active_writers(), 0u);
  ASSERT_EQ(ring.active_readers(), 0u);

  // All 6 HeldTable + ConsumerTable slots must be 100% free & reusable!
  std::vector<Ring::Reader> verify;
  for (uint32_t i = 0u; i < opt.max_readers; ++i) {
    verify.emplace_back(ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kTail, DeliveryMode::kStrict,
                                                               ConsumePolicy::kSequential, 900u + i));
    ASSERT_TRUE(verify.back().valid());
  }
  verify.clear();
  ASSERT_EQ(ring.active_readers(), 0u);
}

// -----------------------------------------------------------------------------
// 6. ShmFramePool: Dynamic Multi-Writer & HeldTable Boundary Outliving-View Churn
// -----------------------------------------------------------------------------
TEST(DynamicParticipantChurnTest, ShmFramePoolConcurrentDynamicWritersAndHeldTableOutlivingViewChurn) {
  using Pool = ShmFramePool<uint32_t, 64>;
  ShmFramePoolOptions opt{};
  opt.slot_count = 8u;
  opt.frame_bytes = 64u;
  opt.max_readers = 4u;  // Tight HeldTable boundary!

  AlignedShmBuf buf(Pool::RequiredBufferBytes(opt));
  auto pool = Pool::CreateInPlace(buf.ptr, buf.size, opt);
  ASSERT_TRUE(pool.valid());

  std::atomic<bool> writers_done{false};
  std::atomic<uint32_t> bad_data{0u};
  std::atomic<uint32_t> total_reads{0u};

  // 6 reader churn threads (> max_readers=4) constantly attach, pin View, close Reader BEFORE View::release()!
  std::vector<std::thread> readers;
  for (uint32_t r = 0u; r < 6u; ++r) {
    readers.emplace_back([&, r]() {
      const SubscribeStart starts[3] = {SubscribeStart::kTail, SubscribeStart::kOldestAvailable,
                                        SubscribeStart::kLatestSample};
      uint32_t iter = 0u;
      while (!writers_done.load(std::memory_order_acquire)) {
        Pool::View v;
        {
          Pool::Reader rdr(pool, starts[(r + iter) % 3u],
                           (iter & 1u) ? ConsumePolicy::kLatest : ConsumePolicy::kSequential, 100u + r);
          if (rdr.valid()) {
            v = rdr.try_take();
          }
        }  // Reader closed while View still held!
        if (v.valid()) {
          if (v.size() != sizeof(CheckedMsg)) {
            bad_data.fetch_add(1u, std::memory_order_relaxed);
          } else {
            CheckedMsg m{};
            std::memcpy(&m, v.data(), sizeof(m));
            if (!m.valid() || v.meta() != ((m.writer_id << 16u) | (m.seq & 0xFFFFu))) {
              bad_data.fetch_add(1u, std::memory_order_relaxed);
            }
          }
          total_reads.fetch_add(1u, std::memory_order_relaxed);
          v.release();
        }
        ++iter;
        if ((iter & 3u) == 0u) std::this_thread::yield();
      }
    });
  }

  // 3 dynamic writer threads repeatedly creating/destroying Writer across 8 waves.
  std::vector<std::thread> writers;
  for (uint32_t wid = 1u; wid <= 3u; ++wid) {
    writers.emplace_back([&, wid]() {
      uint32_t seq = 1u;
      for (uint32_t wave = 0u; wave < 8u; ++wave) {
        Pool::Writer w(pool, 500u + wid * 20u + wave);
        ASSERT_TRUE(w.valid());
        for (uint32_t i = 0u; i < 40u; ++i) {
          if ((i % 7u) == 0u) {
            if (auto c = w.try_reserve()) c.cancel();
          }
          for (;;) {
            if (auto res = w.try_reserve()) {
              const CheckedMsg m = CheckedMsg::Make(wid, seq);
              std::memcpy(res.data(), &m, sizeof(m));
              ASSERT_TRUE(res.commit(sizeof(m), (wid << 16u) | (seq & 0xFFFFu)));
              ++seq;
              break;
            }
            std::this_thread::yield();
          }
        }
      }
    });
  }

  for (auto& t : writers) t.join();
  writers_done.store(true, std::memory_order_release);
  for (auto& t : readers) t.join();

  ASSERT_EQ(bad_data.load(std::memory_order_acquire), 0u);
  ASSERT_GT(total_reads.load(std::memory_order_acquire), 0u);
  ASSERT_EQ(pool.active_writers(), 0u);
  ASSERT_EQ(pool.active_readers(), 0u);

  // All 4 HeldTable slots must be cleanly reusable!
  std::vector<Pool::Reader> verify;
  for (uint32_t i = 0u; i < opt.max_readers; ++i) {
    verify.emplace_back(pool, SubscribeStart::kTail, ConsumePolicy::kSequential, 900u + i);
    ASSERT_TRUE(verify.back().valid());
  }
  verify.clear();
  ASSERT_EQ(pool.active_readers(), 0u);
}

// -----------------------------------------------------------------------------
// 7. PubSubRing & ShmPubSubRing: Dynamic Multi-Publisher & Multi-Subscriber Churn
// -----------------------------------------------------------------------------
TEST(DynamicParticipantChurnTest, PubSubRingAndShmPubSubRingDynamicMultiPubMultiSubChurn) {
  // (A) In-process PubSubRing<uint32_t>
  {
    PubSubOptions opt{};
    opt.capacity_bytes = 2048u;
    auto ring = PubSubRing<uint32_t>::Create(opt);
    ASSERT_NE(ring, nullptr);

    std::atomic<bool> done{false};
    std::atomic<uint32_t> bad{0u};
    std::atomic<uint32_t> resident_reads{0u};
    std::atomic<uint32_t> churn_reads{0u};

    auto verify_buf = [&](const uint32_t* buf, size_t cnt) -> bool {
      if (cnt < 4u) return false;
      CheckedMsg hdr{};
      std::memcpy(&hdr, buf, sizeof(hdr));
      if (!hdr.valid()) return false;
      for (size_t i = 4u; i < cnt; ++i) {
        if (buf[i] != (hdr.seq ^ static_cast<uint32_t>(i))) return false;
      }
      return true;
    };

    // Resident fast subscriber.
    std::thread resident_t([&]() {
      PubSubRing<uint32_t>::Subscriber sub(ring, SubscribeStart::kOldestAvailable);
      std::vector<uint32_t> out(320u, 0u);
      while (!done.load(std::memory_order_acquire) || sub.has_data()) {
        auto rr = sub.try_read(out.data(), out.size());
        ASSERT_FALSE(rr.truncated);
        if (rr) {
          if (!verify_buf(out.data(), rr.count)) bad.fetch_add(1u, std::memory_order_relaxed);
          resident_reads.fetch_add(1u, std::memory_order_relaxed);
        } else {
          std::this_thread::yield();
        }
      }
    });

    // 5 dynamic subscriber churn threads (all 3 SubscribeStart modes + read_for).
    std::vector<std::thread> churners;
    for (uint32_t c = 0u; c < 5u; ++c) {
      churners.emplace_back([&, c]() {
        const SubscribeStart starts[3] = {SubscribeStart::kTail, SubscribeStart::kOldestAvailable,
                                          SubscribeStart::kLatestSample};
        std::vector<uint32_t> out(320u, 0u);
        uint32_t iter = 0u;
        while (!done.load(std::memory_order_acquire)) {
          PubSubRing<uint32_t>::Subscriber sub(ring, starts[(c + iter) % 3u]);
          auto rr = ((iter & 7u) == 0u) ? sub.read_for(out.data(), out.size(), 2ms)
                                        : sub.try_read(out.data(), out.size());
          ASSERT_FALSE(rr.truncated);
          if (rr) {
            if (!verify_buf(out.data(), rr.count)) bad.fetch_add(1u, std::memory_order_relaxed);
            churn_reads.fetch_add(1u, std::memory_order_relaxed);
          }
          ++iter;
        }
      });
    }

    // 3 dynamic publisher threads creating/destroying Publisher across waves (including huge >50% wrap frames!).
    std::vector<std::thread> pubs;
    for (uint32_t wid = 1u; wid <= 3u; ++wid) {
      pubs.emplace_back([&, wid]() {
        uint32_t seq = 1u;
        std::vector<uint32_t> frame;
        for (uint32_t wave = 0u; wave < 10u; ++wave) {
          PubSubRing<uint32_t>::Publisher pub(ring);
          for (uint32_t m = 0u; m < 40u; ++m) {
            const size_t n = ((m % 15u) == 0u) ? 280u : (4u + ((wid * 7u + m * 5u) % 24u));
            frame.resize(n);
            const CheckedMsg hdr = CheckedMsg::Make(wid, seq);
            std::memcpy(frame.data(), &hdr, sizeof(hdr));
            for (size_t i = 4u; i < n; ++i) frame[i] = seq ^ static_cast<uint32_t>(i);
            ASSERT_TRUE(pub.try_publish_batch(frame.data(), n));
            ++seq;
          }
        }
      });
    }

    for (auto& t : pubs) t.join();
    done.store(true, std::memory_order_release);
    for (auto& t : churners) t.join();
    resident_t.join();
    ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
    ASSERT_GT(resident_reads.load(std::memory_order_acquire), 0u);
    ASSERT_GT(churn_reads.load(std::memory_order_acquire), 0u);
  }

  // (B) Shared-memory ShmPubSubRing<uint32_t>
  {
    const size_t cap = 2048u;
    AlignedShmBuf buf(ShmPubSubRing<uint32_t>::RequiredBufferBytes(cap));
    auto ring = ShmPubSubRing<uint32_t>::CreateInPlace(buf.ptr, buf.size, cap);
    ASSERT_TRUE(ring.valid());

    std::atomic<bool> done{false};
    std::atomic<uint32_t> bad{0u};
    std::atomic<uint32_t> reads{0u};

    std::vector<std::thread> churners;
    for (uint32_t c = 0u; c < 5u; ++c) {
      churners.emplace_back([&, c]() {
        const SubscribeStart starts[3] = {SubscribeStart::kTail, SubscribeStart::kOldestAvailable,
                                          SubscribeStart::kLatestSample};
        uint32_t out[32] = {};
        uint32_t iter = 0u;
        while (!done.load(std::memory_order_acquire)) {
          ShmPubSubRing<uint32_t>::Subscriber sub(ring, starts[(c + iter) % 3u]);
          auto rr = sub.try_read(out, 32u);
          if (rr) {
            CheckedMsg hdr{};
            if (rr.count < 4u) {
              bad.fetch_add(1u, std::memory_order_relaxed);
            } else {
              std::memcpy(&hdr, out, sizeof(hdr));
              if (!hdr.valid()) bad.fetch_add(1u, std::memory_order_relaxed);
            }
            reads.fetch_add(1u, std::memory_order_relaxed);
          }
          ++iter;
          if ((iter & 3u) == 0u) std::this_thread::yield();
        }
      });
    }

    std::vector<std::thread> pubs;
    for (uint32_t wid = 1u; wid <= 3u; ++wid) {
      pubs.emplace_back([&, wid]() {
        uint32_t seq = 1u;
        uint32_t frame[8] = {};
        for (uint32_t wave = 0u; wave < 10u; ++wave) {
          ShmPubSubRing<uint32_t>::Publisher pub(ring);
          ASSERT_TRUE(pub.valid());
          for (uint32_t m = 0u; m < 40u; ++m) {
            const CheckedMsg hdr = CheckedMsg::Make(wid, seq++);
            std::memcpy(frame, &hdr, sizeof(hdr));
            ASSERT_TRUE(pub.try_publish_batch(frame, 4u + (m & 3u)));
          }
        }
      });
    }

    for (auto& t : pubs) t.join();
    done.store(true, std::memory_order_release);
    for (auto& t : churners) t.join();
    ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
    ASSERT_GT(reads.load(std::memory_order_acquire), 0u);
  }
}

// -----------------------------------------------------------------------------
// 8. ZeroCopyBroadcast & LatestBuffer: Dynamic Multi-Writer & Reader Churn
// -----------------------------------------------------------------------------
TEST(DynamicParticipantChurnTest, ZeroCopyBroadcastAndLatestBufferDynamicMultiWriterAndReaderChurn) {
  // (A) ZeroCopyBroadcast<uint32_t>: dynamic writers + subscribers destroying before SharedChunk release -> 0 chunk leak!
  {
    ZeroCopyBroadcastOptions opt{};
    opt.ring_capacity = 8u;
    opt.extra_chunks = 24u;
    opt.chunk_elements = 8u;
    auto zcb = ZeroCopyBroadcast<uint32_t>::Create(opt);
    ASSERT_NE(zcb, nullptr);

    std::atomic<bool> done{false};
    std::atomic<uint32_t> bad{0u};
    std::atomic<uint32_t> reads{0u};

    std::vector<std::thread> sub_churners;
    for (uint32_t c = 0u; c < 6u; ++c) {
      sub_churners.emplace_back([&, c]() {
        const SubscribeStart starts[3] = {SubscribeStart::kTail, SubscribeStart::kOldestAvailable,
                                          SubscribeStart::kLatestSample};
        uint32_t iter = 0u;
        while (!done.load(std::memory_order_acquire)) {
          ZeroCopyBroadcast<uint32_t>::SharedChunk outliving;
          {
            ZeroCopyBroadcast<uint32_t>::Subscriber sub(zcb, starts[(c + iter) % 3u]);
            outliving = ((iter & 7u) == 0u) ? sub.read_for(2ms) : sub.try_read();
          }  // Subscriber destroyed BEFORE SharedChunk is released!
          if (outliving) {
            if (outliving.size() != 4u) {
              bad.fetch_add(1u, std::memory_order_relaxed);
            } else {
              CheckedMsg hdr{};
              std::memcpy(&hdr, outliving.data(), sizeof(hdr));
              if (!hdr.valid()) bad.fetch_add(1u, std::memory_order_relaxed);
            }
            reads.fetch_add(1u, std::memory_order_relaxed);
            outliving.reset();
          }
          ++iter;
        }
      });
    }

    // 3 writer threads starting/stopping across 6 waves (testing dynamic writer arrival/departure).
    for (uint32_t wave = 0u; wave < 4u; ++wave) {
      std::vector<std::thread> writers;
      for (uint32_t wid = 1u; wid <= 3u; ++wid) {
        writers.emplace_back([&, wid, wave]() {
          for (uint32_t i = 1u; i <= 150u; ++i) {
            for (;;) {
              if (auto lease = zcb->allocate()) {
                const CheckedMsg hdr = CheckedMsg::Make(wid, wave * 1000u + i);
                std::memcpy(lease.data(), &hdr, sizeof(hdr));
                lease.set_size(4u);
                ASSERT_TRUE(zcb->publish(std::move(lease)));
                break;
              }
              std::this_thread::yield();
            }
          }
        });
      }
      for (auto& t : writers) t.join();
    }

    done.store(true, std::memory_order_release);
    for (auto& t : sub_churners) t.join();

    ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
    ASSERT_GT(reads.load(std::memory_order_acquire), 0u);
    // Exact chunk conservation: total chunks == ring_capacity (retained in slots) + available_chunks (free list)!
    ASSERT_EQ(zcb->pool().available_chunks(), zcb->pool().chunk_count() - opt.ring_capacity);
  }

  // (B) LatestBuffer<ChurnObj, 4>: dynamic writers + readers churning around/over MaxReaders=4 boundary!
  ChurnObj::live.store(0, std::memory_order_relaxed);
  {
    auto lb = LatestBuffer<ChurnObj, 4>::Create();
    ASSERT_TRUE(lb->emplace(1u, 1u));

    std::atomic<bool> done{false};
    std::atomic<uint32_t> bad{0u};
    std::vector<std::thread> readers;
    for (int r = 0; r < 6; ++r) {  // 6 > MaxReaders(4): tests transient saturation + clean recovery!
      readers.emplace_back([&]() {
        uint32_t prev_seq = 0u;
        bool has_prev = false;
        while (!done.load(std::memory_order_acquire)) {
          if (auto g = lb->read_latest()) {
            if (!g->intact()) bad.fetch_add(1u, std::memory_order_relaxed);
            if (has_prev && static_cast<int32_t>(prev_seq - g.sequence()) > 0) {
              bad.fetch_add(1u, std::memory_order_relaxed);
            }
            prev_seq = g.sequence();
            has_prev = true;
          }
          std::this_thread::yield();
        }
      });
    }

    // Dynamic writer waves starting & finishing concurrently with churning readers.
    for (uint32_t wave = 0u; wave < 4u; ++wave) {
      std::vector<std::thread> writers;
      for (uint32_t wid = 1u; wid <= 3u; ++wid) {
        writers.emplace_back([&, wid, wave]() {
          for (uint32_t i = 1u; i <= 250u; ++i) {
            while (!lb->emplace(wid, wave * 1000u + i)) {
              std::this_thread::yield();
            }
          }
        });
      }
      for (auto& t : writers) t.join();
    }

    done.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();
    ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);

    // Once readers drop to 0, writer MUST succeed immediately on first try!
    ASSERT_TRUE(lb->emplace(99u, 9999u));
    auto final_g = lb->read_latest();
    ASSERT_TRUE(final_g);
    ASSERT_EQ(final_g->writer_id, 99u);
    ASSERT_EQ(final_g->seq, 9999u);
  }
  ASSERT_EQ(ChurnObj::live.load(std::memory_order_acquire), 0);
}

// -----------------------------------------------------------------------------
// 9. Multi-Process fork() Dynamic Waves: Join, Clean Exit, Random SIGKILL & Self-Heal
// -----------------------------------------------------------------------------
#if defined(__linux__)
static bool IsOsPidDead(uint32_t owner_id) noexcept {
  if (owner_id == 0u) return false;
  return ::kill(static_cast<pid_t>(owner_id), 0) == -1 && errno == ESRCH;
}

TEST(DynamicParticipantChurnTest, ForkMultiProcessDynamicWavesJoinLeaveAndSigkillSelfHeal) {
  // (A) ShmMpmcSlotRing across 3 waves of dynamically forked writers, clean readers & SIGKILLed strict readers.
  {
    using Ring = ShmMpmcSlotRing<uint32_t, 64>;
    ShmMpmcSlotOptions opt{};
    opt.payload_size = sizeof(CheckedMsg);
    opt.payload_align = 8u;
    opt.queue_depth = 8u;
    opt.max_tracked_consumers = 8u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    opt.drop_when_no_readers = false;

    const size_t bytes = Ring::RequiredBufferBytes(opt);
    auto shm = zeroring::PosixShmRegion::CreateAnonymousShared(bytes);
    ASSERT_TRUE(shm.valid());
    auto ring = Ring::CreateInPlace(shm.data(), shm.size(), opt);
    ASSERT_TRUE(ring.valid());

    // Parent keeps a resident baseline kStrict reader across all 3 waves.
    Ring::Reader parent_base(
        ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                               ConsumePolicy::kSequential, static_cast<uint32_t>(::getpid())));
    ASSERT_TRUE(parent_base.valid());

    constexpr uint32_t kWaves = 3u;
    constexpr uint32_t kMsgsPerWave = 6u;
    uint32_t total_base_read = 0u;

    for (uint32_t wave = 1u; wave <= kWaves; ++wave) {
      // 1) Fork a strict reader child that attaches and then gets SIGKILLed without closing!
      int ready_pipe[2] = {-1, -1};
      ASSERT_EQ(::pipe(ready_pipe), 0);
      const pid_t victim = ::fork();
      ASSERT_GE(victim, 0);
      if (victim == 0) {
        ::close(ready_pipe[0]);
        auto child_ring = Ring::AttachExisting(shm.data(), shm.size(), &opt);
        Ring::Reader strict_r(
            child_ring, ShmMpmcReaderOptions::Standalone(SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                                         ConsumePolicy::kSequential,
                                                         static_cast<uint32_t>(::getpid())));
        const char tok = strict_r.valid() ? '1' : '0';
        const ssize_t wr = ::write(ready_pipe[1], &tok, 1);
        (void)wr;
        ::close(ready_pipe[1]);
        for (;;) ::pause();
      }
      ::close(ready_pipe[1]);
      char tok = '0';
      ASSERT_EQ(::read(ready_pipe[0], &tok, 1), 1);
      ::close(ready_pipe[0]);
      ASSERT_EQ(tok, '1');

      // Kill the strict reader process abruptly (SIGKILL)!
      ASSERT_EQ(::kill(victim, SIGKILL), 0);
      int wstatus = 0;
      ASSERT_EQ(::waitpid(victim, &wstatus, 0), victim);

      // 2) Fork a transient writer child that self-heals dead strict reader via try_publish_with_reclaim!
      const pid_t writer_child = ::fork();
      ASSERT_GE(writer_child, 0);
      if (writer_child == 0) {
        auto child_ring = Ring::AttachExisting(shm.data(), shm.size(), &opt);
        if (!child_ring.valid()) ::_exit(10);
        Ring::Writer w(child_ring, static_cast<uint32_t>(::getpid()));
        if (!w.valid()) ::_exit(11);
        for (uint32_t i = 1u; i <= kMsgsPerWave; ++i) {
          const CheckedMsg msg = CheckedMsg::Make(wave, i);
          bool ok = false;
          for (int retry = 0; retry < 500; ++retry) {
            if (w.try_publish_with_reclaim(&msg, IsOsPidDead, (wave << 16u) | i)) {
              ok = true;
              break;
            }
            ::usleep(1000);
          }
          if (!ok) ::_exit(12);
        }
        w.close();
        ::_exit(0);
      }

      // 3) Fork a transient clean reader child (competing group 40) that reads >= 1 frame & exits cleanly!
      const pid_t reader_child = ::fork();
      ASSERT_GE(reader_child, 0);
      if (reader_child == 0) {
        auto child_ring = Ring::AttachExisting(shm.data(), shm.size(), &opt);
        if (!child_ring.valid()) ::_exit(20);
        Ring::Reader r(child_ring, ShmMpmcReaderOptions::Group(40u, SubscribeStart::kOldestAvailable,
                                                               DeliveryMode::kBestEffort, ConsumePolicy::kSequential,
                                                               static_cast<uint32_t>(::getpid())));
        if (!r.valid()) ::_exit(21);
        CheckedMsg m{};
        for (int tries = 0; tries < 200; ++tries) {
          if (r.try_take(&m)) {
            if (!m.valid()) ::_exit(22);
            break;
          }
          ::usleep(1000);
        }
        r.close();
        ::_exit(0);
      }

      // Parent drains this wave's messages concurrently while writer_child publishes!
      uint32_t wave_read = 0u;
      CheckedMsg got{};
      while (wave_read < kMsgsPerWave) {
        if (parent_base.try_take_with_reclaim(&got, IsOsPidDead)) {
          ASSERT_TRUE(got.valid());
          ASSERT_EQ(got.writer_id, wave);
          ASSERT_EQ(got.seq, wave_read + 1u);
          ++wave_read;
          ++total_base_read;
        } else {
          ::usleep(500);
        }
      }

      int ws = 0;
      ASSERT_EQ(::waitpid(writer_child, &ws, 0), writer_child);
      ASSERT_TRUE(WIFEXITED(ws) && WEXITSTATUS(ws) == 0);
      int rs = 0;
      ASSERT_EQ(::waitpid(reader_child, &rs, 0), reader_child);
      ASSERT_TRUE(WIFEXITED(rs) && WEXITSTATUS(rs) == 0);

      // Reclaim any remaining dead owners after wave.
      (void)ring.reclaim_stale_owners(IsOsPidDead);
    }

    ASSERT_EQ(total_base_read, kWaves * kMsgsPerWave);
    parent_base.close();
    ASSERT_EQ(ring.active_writers(), 0u);
    ASSERT_EQ(ring.active_readers(), 0u);
  }

  // (B) ShmMpmcVarRing across 2 waves: victim child holds an active zero-copy View and gets SIGKILLed!
  {
    using Ring = ShmMpmcVarRing<uint32_t, 64>;
    ShmMpmcVarOptions opt{};
    opt.arena_bytes = 2048u;
    opt.queue_depth = 8u;
    opt.max_payload_bytes = 128u;
    opt.max_readers = 6u;
    opt.max_tracked_consumers = 6u;
    opt.overflow_policy = OverflowPolicy::kWaitAllReaders;
    opt.drop_when_no_readers = false;

    const size_t bytes = Ring::RequiredBufferBytes(opt);
    auto shm = zeroring::PosixShmRegion::CreateAnonymousShared(bytes);
    ASSERT_TRUE(shm.valid());
    auto ring = Ring::CreateInPlace(shm.data(), shm.size(), opt);
    ASSERT_TRUE(ring.valid());

    Ring::Writer parent_w(ring, static_cast<uint32_t>(::getpid()));
    ASSERT_TRUE(parent_w.valid());

    for (uint32_t wave = 1u; wave <= 2u; ++wave) {
      const CheckedMsg seed = CheckedMsg::Make(wave, 1u);
      ASSERT_TRUE(parent_w.try_publish_with_reclaim(&seed, sizeof(seed), IsOsPidDead, wave));

      // Victim child attaches as kStrict reader, pins a zero-copy View, signals parent, then gets SIGKILLed!
      int pfd[2] = {-1, -1};
      ASSERT_EQ(::pipe(pfd), 0);
      const pid_t victim = ::fork();
      ASSERT_GE(victim, 0);
      if (victim == 0) {
        ::close(pfd[0]);
        auto cr = Ring::AttachExisting(shm.data(), shm.size(), &opt);
        Ring::Reader r(cr, ShmMpmcReaderOptions::Standalone(SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                                            ConsumePolicy::kSequential,
                                                            static_cast<uint32_t>(::getpid())));
        auto pinned = r.try_take();
        const char tok = (r.valid() && pinned.valid()) ? '1' : '0';
        const ssize_t wr = ::write(pfd[1], &tok, 1);
        (void)wr;
        ::close(pfd[1]);
        for (;;) ::pause();
      }
      ::close(pfd[1]);
      char tok = '0';
      ASSERT_EQ(::read(pfd[0], &tok, 1), 1);
      ::close(pfd[0]);
      ASSERT_EQ(tok, '1');

      ASSERT_EQ(::kill(victim, SIGKILL), 0);
      int st = 0;
      ASSERT_EQ(::waitpid(victim, &st, 0), victim);

      // Victim writer child reserves a slot (kSlotWriting) and gets SIGKILLed before commit!
      int wpfd[2] = {-1, -1};
      ASSERT_EQ(::pipe(wpfd), 0);
      const pid_t victim_w = ::fork();
      ASSERT_GE(victim_w, 0);
      if (victim_w == 0) {
        ::close(wpfd[0]);
        auto cr = Ring::AttachExisting(shm.data(), shm.size(), &opt);
        Ring::Writer w(cr, static_cast<uint32_t>(::getpid()));
        auto res = w.try_reserve(sizeof(CheckedMsg));
        const char wtok = (w.valid() && res.valid()) ? '1' : '0';
        const ssize_t wr = ::write(wpfd[1], &wtok, 1);
        (void)wr;
        ::close(wpfd[1]);
        for (;;) ::pause();
      }
      ::close(wpfd[1]);
      char wtok = '0';
      ASSERT_EQ(::read(wpfd[0], &wtok, 1), 1);
      ::close(wpfd[0]);
      ASSERT_EQ(wtok, '1');

      ASSERT_EQ(::kill(victim_w, SIGKILL), 0);
      int wst = 0;
      ASSERT_EQ(::waitpid(victim_w, &wst, 0), victim_w);

      // Reclaim BOTH dead victim reader's pinned View + ConsumerTable slot AND dead writer's Reservation!
      ASSERT_GE(ring.reclaim_stale_owners(IsOsPidDead), 2u);
      ASSERT_EQ(ring.active_writers(), 1u);  // only parent_w remains
      ASSERT_EQ(ring.active_readers(), 0u);

      // Publish a post-heal message to verify the ring is fully unblocked after dead reader + dead writer reclaim.
      const CheckedMsg post_heal = CheckedMsg::Make(wave, 2u);
      ASSERT_TRUE(parent_w.try_publish_with_reclaim(&post_heal, sizeof(post_heal), IsOsPidDead, wave * 10u + 2u));

      // Fresh clean reader child attaches at kOldestAvailable, reads post_heal, and exits cleanly!
      const pid_t clean_r = ::fork();
      ASSERT_GE(clean_r, 0);
      if (clean_r == 0) {
        auto cr = Ring::AttachExisting(shm.data(), shm.size(), &opt);
        Ring::Reader r(cr, ShmMpmcReaderOptions::Standalone(SubscribeStart::kOldestAvailable, DeliveryMode::kStrict,
                                                            ConsumePolicy::kSequential,
                                                            static_cast<uint32_t>(::getpid())));
        if (!r.valid()) ::_exit(30);
        auto v = r.try_take();
        if (!v.valid() || v.size() != sizeof(CheckedMsg)) ::_exit(31);
        CheckedMsg m{};
        std::memcpy(&m, v.data(), sizeof(m));
        v.release();
        if (!m.valid() || m.writer_id != wave || m.seq != 2u) ::_exit(32);
        auto extra = r.try_take();
        if (extra.valid()) {
          extra.release();
          ::_exit(33);
        }
        r.close();
        ::_exit(0);
      }
      int cs = 0;
      ASSERT_EQ(::waitpid(clean_r, &cs, 0), clean_r);
      ASSERT_TRUE(WIFEXITED(cs));
      ASSERT_EQ(WEXITSTATUS(cs), 0);
    }

    parent_w.close();
    ASSERT_EQ(ring.active_writers(), 0u);
    ASSERT_EQ(ring.active_readers(), 0u);
  }
}
#endif

}  // namespace

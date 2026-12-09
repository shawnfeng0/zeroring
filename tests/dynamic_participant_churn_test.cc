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
#include "zeroring/pubsub_ring.h"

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
using zeroring::SubscribeStart;
using zeroring::SubscriberOptions;
using zeroring::ZeroCopyBroadcast;
using zeroring::ZeroCopyBroadcastOptions;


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

// -----------------------------------------------------------------------------
// 4. ShmMpmcSlotRing: Slow Strict Reader & Group Member Detach Unblocks Blocked Writers
// -----------------------------------------------------------------------------
#if defined(__linux__)
#endif

// -----------------------------------------------------------------------------
// 5. ShmMpmcVarRing: Concurrent Dynamic Churn + HeldTable/ConsumerTable Boundary
//    + View Outliving Reader::close() (kEpDetachedWithViews)
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// 6. ShmFramePool: Dynamic Multi-Writer & HeldTable Boundary Outliving-View Churn
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// 7. PubSubRing & ShmPubSubRing: Dynamic Multi-Publisher & Multi-Subscriber Churn
// -----------------------------------------------------------------------------
TEST(DynamicParticipantChurnTest, PubSubRingAndShmPubSubRingDynamicMultiPubMultiSubChurn) {
  // (A) In-process MultiPubSubRing<uint32_t>
  {
    PubSubOptions opt{};
    opt.capacity_bytes = 2048u;
    using RingT = zeroring::MultiPubSubRing<uint32_t>;
    auto ring = RingT::Create(opt);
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
      RingT::Subscriber sub(ring, SubscribeStart::kOldestAvailable);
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
          RingT::Subscriber sub(ring, starts[(c + iter) % 3u]);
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
          RingT::Publisher pub(ring);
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

#endif

}  // namespace

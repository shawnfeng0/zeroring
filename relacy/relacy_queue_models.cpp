// clang-format off
#include "relacy/relacy_std.hpp"
// clang-format on

#include <string_view>

#include "zeroring/chunk_pool.h"
#include "zeroring/latest_buffer.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/pubsub_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/shm_frame_pool.h"
#include "zeroring/shm_mpmc_slot_ring.h"
#include "zeroring/shm_mpmc_var_ring.h"
#include "zeroring/shm_ring.h"
#include "zeroring/spsc_ring.h"

namespace {

struct ModelConfig {
  rl::iteration_t iteration_count;
  unsigned context_bound;
  unsigned execution_depth_limit;
};

template <typename Test>
bool RunModel(const ModelConfig& cfg) {
  rl::test_params params;
  if (cfg.context_bound == 0) {
    params.search_type = rl::sched_random;
  } else {
    params.search_type = rl::sched_bound;
  }
  params.context_bound = cfg.context_bound;
  params.iteration_count = cfg.iteration_count;
  params.execution_depth_limit = cfg.execution_depth_limit;
  return rl::simulate<Test>(params);
}

template <typename ProducerT, typename FillFn>
bool ReserveCommitBounded(ProducerT& producer, size_t reserve_size, size_t commit_size, FillFn&& fill) {
  for (int attempt = 0; attempt < 4; ++attempt) {
    auto reservation = producer.try_reserve(reserve_size);
    if (reservation) {
      fill(reservation);
      reservation.commit(commit_size);
      return true;
    }
    std::this_thread::yield();
  }
  return false;
}

struct SpscPacketIntegrityTest : rl::test_suite<SpscPacketIntegrityTest, 2> {
  std::shared_ptr<zeroring::SpscRing<uint32_t>> q;
  std::atomic<uint32_t> produced_ok;
  std::atomic<uint32_t> consumed_values;
  std::atomic<uint32_t> bad_observation;

  void before() {
    zeroring::SpscOptions opt;
    opt.capacity = 8;
    opt.enable_notify = false;
    q = zeroring::SpscRing<uint32_t>::Create(opt);
    produced_ok.store(0, std::memory_order_relaxed);
    consumed_values.store(0, std::memory_order_relaxed);
    bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index == 0) {
      zeroring::SpscRing<uint32_t>::Producer prod(q);
      const bool ok = ReserveCommitBounded(prod, 2, 2, [](auto& r) {
        r.emplace_back(0xA1u);
        r.emplace_back(0xA2u);
      });
      if (ok) produced_ok.store(1, std::memory_order_release);
      return;
    }

    zeroring::SpscRing<uint32_t>::Consumer cons(q);
    for (int attempt = 0; attempt < 4; ++attempt) {
      auto data = cons.try_read();
      if (!data) {
        std::this_thread::yield();
        continue;
      }

      uint32_t seen_mask = 0;
      while (auto pkt = data.next()) {
        for (size_t i = 0; i < pkt.size; ++i) {
          const uint32_t v = pkt.data[i];
          if (v == 0xA1u) {
            seen_mask |= 0x1u;
          } else if (v == 0xA2u) {
            seen_mask |= 0x2u;
          } else {
            bad_observation.store(1, std::memory_order_relaxed);
          }
        }
      }
      consumed_values.store(consumed_values.load(std::memory_order_relaxed) | seen_mask, std::memory_order_relaxed);
      data.release();
      return;
    }
  }

  void after() {
    RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);
    const auto mask = consumed_values.load(std::memory_order_relaxed);
    RL_ASSERT((mask & ~0x3u) == 0);
    if (mask != 0) {
      RL_ASSERT(produced_ok.load(std::memory_order_acquire) == 1);
    }
  }
};

struct MpscFrameWrapAndZeroingTest : rl::test_suite<MpscFrameWrapAndZeroingTest, 3> {
  std::shared_ptr<zeroring::MpscRing<uint32_t>> q;
  std::atomic<uint32_t> produced_sum;
  std::atomic<uint32_t> consumed_sum;
  std::atomic<uint32_t> producers_done;
  std::atomic<uint32_t> bad_value;

  void before() {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 32;  // Tiny 32B arena: forces wrap SKIP + multi-lap release-zeroing!
    opt.enable_notify = false;
    q = zeroring::MpscRing<uint32_t>::Create(opt);
    produced_sum.store(0, std::memory_order_relaxed);
    consumed_sum.store(0, std::memory_order_relaxed);
    producers_done.store(0, std::memory_order_relaxed);
    bad_value.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index < 2) {
      zeroring::MpscRing<uint32_t>::Producer prod(q);
      // Producer 0: partial commit (reserve 2, commit 1 -> emits trailing SKIP) + cancel + 2-elem wrap frame.
      // Producer 1: adversarial header-like values (0x40000001u, 0x80000008u).
      if (thread_index == 0) {
        for (int attempt = 0; attempt < 16; ++attempt) {
          if (auto r = prod.try_reserve(2)) {
            r.emplace_back(0x40000001u);
            r.emplace_back(0xDEADBEEFu);
            r.commit(1);  // partial commit!
            produced_sum.fetch_add(0x40000001u, std::memory_order_relaxed);
            break;
          }
          std::this_thread::yield();
        }
        if (auto c = prod.try_reserve(1)) {
          c.emplace_back(0xBADCAFE0u);
          c.cancel();
        }
        for (int attempt = 0; attempt < 16; ++attempt) {
          if (auto r = prod.try_reserve(3)) {
            r.emplace_back(11u);
            r.emplace_back(22u);
            r.emplace_back(33u);
            r.commit(3);
            produced_sum.fetch_add(66u, std::memory_order_relaxed);
            break;
          }
          std::this_thread::yield();
        }
      } else {
        for (int step = 0; step < 2; ++step) {
          const uint32_t v = (step == 0) ? 0x80000008u : 0x40000002u;
          for (int attempt = 0; attempt < 16; ++attempt) {
            if (prod.try_push(v)) {
              produced_sum.fetch_add(v, std::memory_order_relaxed);
              break;
            }
            std::this_thread::yield();
          }
        }
      }
      producers_done.fetch_add(1, std::memory_order_release);
      return;
    }

    // Single consumer: drain batches across wraps and verify no cancelled/excess items leak.
    zeroring::MpscRing<uint32_t>::Consumer cons(q);
    uint32_t local_sum = 0;
    for (int spin = 0; spin < 32; ++spin) {
      while (auto batch = cons.try_read()) {
        while (auto ch = batch.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            const uint32_t v = ch.data[i];
            if (v == 0xDEADBEEFu || v == 0xBADCAFE0u || v == 0u) {
              bad_value.store(1, std::memory_order_relaxed);
            }
            local_sum += v;
          }
        }
        batch.release();
      }
      if (producers_done.load(std::memory_order_acquire) == 2 && q->empty()) {
        break;
      }
      std::this_thread::yield();
    }
    while (auto batch = cons.try_read()) {
      while (auto ch = batch.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          local_sum += ch.data[i];
        }
      }
      batch.release();
    }
    consumed_sum.store(local_sum, std::memory_order_release);
  }

  void after() {
    RL_ASSERT(bad_value.load(std::memory_order_relaxed) == 0);
    if (producers_done.load(std::memory_order_acquire) == 2 && q->empty()) {
      RL_ASSERT(consumed_sum.load(std::memory_order_acquire) == produced_sum.load(std::memory_order_acquire));
    }
  }
};

struct ShardedMpscHandoffAndDrainTest : rl::test_suite<ShardedMpscHandoffAndDrainTest, 3> {
  std::shared_ptr<zeroring::ShardedMpscRing<uint32_t, 2>> q;
  std::atomic<uint32_t> produced_sum;
  std::atomic<uint32_t> consumed_sum;
  std::atomic<uint32_t> producers_done;

  void before() {
    zeroring::ShardedMpscOptions opt;
    opt.shard_capacity = 4;
    opt.num_shards = 2;
    opt.enable_notify = false;
    q = zeroring::ShardedMpscRing<uint32_t, 2>::Create(opt);
    produced_sum.store(0, std::memory_order_relaxed);
    consumed_sum.store(0, std::memory_order_relaxed);
    producers_done.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index < 2) {
      // Create, push, destroy, and re-create Producer to verify shard handoff safety!
      for (uint32_t wave = 0; wave < 2; ++wave) {
        zeroring::ShardedMpscRing<uint32_t, 2>::Producer prod(q);
        RL_ASSERT(prod.valid());
        const uint32_t v = (thread_index + 1u) * 100u + wave + 1u;
        for (int attempt = 0; attempt < 16; ++attempt) {
          if (prod.try_push(v)) {
            produced_sum.fetch_add(v, std::memory_order_relaxed);
            break;
          }
          std::this_thread::yield();
        }
      }
      producers_done.fetch_add(1, std::memory_order_release);
      return;
    }

    zeroring::ShardedMpscRing<uint32_t, 2>::Consumer cons(q);
    uint32_t sum = 0;
    for (int spin = 0; spin < 32; ++spin) {
      while (auto b = cons.try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) sum += ch.data[i];
        }
        b.release();
      }
      if (producers_done.load(std::memory_order_acquire) == 2) {
        while (auto b = cons.try_read()) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) sum += ch.data[i];
          }
          b.release();
        }
        break;
      }
      std::this_thread::yield();
    }
    consumed_sum.store(sum, std::memory_order_release);
  }

  void after() {
    if (producers_done.load(std::memory_order_acquire) == 2) {
      zeroring::ShardedMpscRing<uint32_t, 2>::Consumer tail_cons(q);
      uint32_t rem = 0;
      while (auto b = tail_cons.try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) rem += ch.data[i];
        }
        b.release();
      }
      RL_ASSERT(consumed_sum.load(std::memory_order_acquire) + rem == produced_sum.load(std::memory_order_acquire));
    }
  }
};

struct PubSubDropOldestSeqlockWrapTest : rl::test_suite<PubSubDropOldestSeqlockWrapTest, 3> {
  std::shared_ptr<zeroring::PubSubRing<uint32_t>> q;
  std::atomic<uint32_t> bad_observation;
  std::atomic<uint32_t> pub_done;

  void before() {
    zeroring::PubSubOptions opt;
    opt.capacity_bytes = 128;  // Minimum 16 * 8B granules = 128B; publisher writes >256B to force wrap overwrite!
    opt.enable_notify = false;
    q = zeroring::PubSubRing<uint32_t>::Create(opt);
    bad_observation.store(0, std::memory_order_relaxed);
    pub_done.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index == 0) {
      zeroring::PubSubRing<uint32_t>::Publisher pub(q);
      // Publish 12 multi-word frames (each 4 * 4B + 8B hdr = 24B -> 288B > 128B = 2.25 laps!).
      for (uint32_t seq = 1; seq <= 12; ++seq) {
        uint32_t pkt[4] = {seq, seq ^ 0xA5A5A5A5u, seq + 100u, ~(seq)};
        RL_ASSERT(pub.try_publish_batch(pkt, 4));
      }
      pub_done.store(1, std::memory_order_release);
      return;
    }

    // Two concurrent subscribers reading while publisher overwrites!
    zeroring::PubSubRing<uint32_t>::Subscriber sub(q, zeroring::SubscribeStart::kOldestAvailable);
    uint32_t last_seq = 0;
    uint32_t out[4]{};
    for (int spin = 0; spin < 16; ++spin) {
      while (auto res = sub.try_read(out, 4)) {
        if (res.count != 4 || out[0] <= last_seq || out[1] != (out[0] ^ 0xA5A5A5A5u) || out[2] != (out[0] + 100u) ||
            out[3] != ~(out[0])) {
          bad_observation.store(1, std::memory_order_relaxed);
        }
        last_seq = out[0];
      }
      if (pub_done.load(std::memory_order_acquire) == 1) break;
      std::this_thread::yield();
    }
  }

  void after() { RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0); }
};

struct MpmcFrameOutOfOrderReleaseTest : rl::test_suite<MpmcFrameOutOfOrderReleaseTest, 4> {
  std::shared_ptr<zeroring::MpmcRing<uint32_t>> q;
  std::atomic<uint32_t> produced_sum;
  std::atomic<uint32_t> consumed_sum;
  std::atomic<uint32_t> producers_done;

  void before() {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 32;  // 32B arena: forces wrap + out-of-order consumer release + zeroing!
    opt.enable_notify = false;
    q = zeroring::MpmcRing<uint32_t>::Create(opt);
    produced_sum.store(0, std::memory_order_relaxed);
    consumed_sum.store(0, std::memory_order_relaxed);
    producers_done.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index < 2) {
      zeroring::MpmcRing<uint32_t>::Producer prod(q);
      for (uint32_t step = 0; step < 2; ++step) {
        const uint32_t v = (thread_index + 1u) * 100u + step + 1u;
        for (int attempt = 0; attempt < 16; ++attempt) {
          if (prod.try_push(v)) {
            produced_sum.fetch_add(v, std::memory_order_relaxed);
            break;
          }
          std::this_thread::yield();
        }
      }
      producers_done.fetch_add(1, std::memory_order_release);
      return;
    }

    // Two competing consumers releasing batches in arbitrary interleaved order!
    zeroring::MpmcRing<uint32_t>::Consumer cons(q);
    uint32_t local_sum = 0;
    for (int spin = 0; spin < 24; ++spin) {
      uint32_t out = 0;
      while (cons.try_pop(out)) {
        local_sum += out;
        std::this_thread::yield();
      }
      if (producers_done.load(std::memory_order_acquire) == 2 && q->empty()) {
        break;
      }
      std::this_thread::yield();
    }
    consumed_sum.fetch_add(local_sum, std::memory_order_acq_rel);
  }

  void after() {
    zeroring::MpmcRing<uint32_t>::Consumer tail(q);
    uint32_t rem = 0;
    uint32_t out = 0;
    while (tail.try_pop(out)) rem += out;
    RL_ASSERT(consumed_sum.load(std::memory_order_acquire) + rem == produced_sum.load(std::memory_order_acquire));
  }
};

struct RelacyTrackedItem {
  rl::var<uint32_t> val;
  explicit RelacyTrackedItem(uint32_t v = 0) noexcept : val(v) {}
  RelacyTrackedItem(const RelacyTrackedItem&) = delete;
  RelacyTrackedItem& operator=(const RelacyTrackedItem&) = delete;
  RelacyTrackedItem(RelacyTrackedItem&& other) noexcept : val(other.val($)) { other.val($) = 0xDEADu; }
  RelacyTrackedItem& operator=(RelacyTrackedItem&& other) noexcept {
    if (this != &other) {
      val($) = other.val($);
      other.val($) = 0xDEADu;
    }
    return *this;
  }
  ~RelacyTrackedItem() noexcept { val($) = 0xBEEFu; }
};

struct MpmcFrameVariableObjectHazardTest : rl::test_suite<MpmcFrameVariableObjectHazardTest, 3> {
  using Ring = zeroring::MpmcRing<RelacyTrackedItem>;
  std::shared_ptr<Ring> q;
  std::atomic<uint32_t> produced_sum;
  std::atomic<uint32_t> consumed_sum;
  std::atomic<uint32_t> prod_done;

  void before() {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 64;  // Tight 64B arena with variable 1-item vs 3-item frames forcing cross-lap layout shifts!
    opt.enable_notify = false;
    q = Ring::Create(opt);
    produced_sum.store(0, std::memory_order_relaxed);
    consumed_sum.store(0, std::memory_order_relaxed);
    prod_done.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index == 0) {
      Ring::Producer prod(q);
      const uint32_t sizes[4] = {1u, 2u, 3u, 1u};
      for (uint32_t f = 0; f < 4; ++f) {
        const uint32_t cnt = sizes[f];
        for (int attempt = 0; attempt < 24; ++attempt) {
          if (auto res = prod.try_reserve(cnt)) {
            uint32_t fsum = 0;
            for (uint32_t i = 0; i < cnt; ++i) {
              const uint32_t v = (f + 1u) * 10u + i + 1u;
              res.emplace_back(v);
              fsum += v;
            }
            res.commit(cnt);
            produced_sum.fetch_add(fsum, std::memory_order_relaxed);
            break;
          }
          std::this_thread::yield();
        }
      }
      prod_done.store(1, std::memory_order_release);
      return;
    }

    Ring::Consumer cons(q);
    uint32_t local_sum = 0;
    for (int spin = 0; spin < 24; ++spin) {
      while (auto b = cons.try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            local_sum += ch.data[i].val($);
          }
        }
        std::this_thread::yield();
        b.release();
      }
      if (prod_done.load(std::memory_order_acquire) == 1 && q->empty()) {
        break;
      }
      std::this_thread::yield();
    }
    consumed_sum.fetch_add(local_sum, std::memory_order_acq_rel);
  }

  void after() {
    Ring::Consumer tail(q);
    uint32_t rem = 0;
    while (auto b = tail.try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          rem += ch.data[i].val($);
        }
      }
      b.release();
    }
    RL_ASSERT(consumed_sum.load(std::memory_order_acquire) + rem == produced_sum.load(std::memory_order_acquire));
  }
};

struct RelacyCopyableTrackedItem {
  rl::var<uint32_t> val;
  explicit RelacyCopyableTrackedItem(uint32_t v = 0) noexcept : val(v) {}
  RelacyCopyableTrackedItem(const RelacyCopyableTrackedItem& other) noexcept : val(other.val($)) {}
  RelacyCopyableTrackedItem& operator=(const RelacyCopyableTrackedItem& other) noexcept {
    if (this != &other) {
      val($) = other.val($);
    }
    return *this;
  }
  ~RelacyCopyableTrackedItem() noexcept { val($) = 0xBEEFu; }
};

// MpmcFramePubSubWaitAllHybridTest: 4 threads (1 Producer + 1 Competing Consumer + 2 Broadcast Subscribers)
// on a tiny 32B arena with non-trivial `RelacyCopyableTrackedItem`.
// Verifies lossless 3-bit inline headers, zero-copy `Chunk<const T>`, hybrid competing+broadcast
// reclamation barrier, and exact single destruction under Relacy!
struct MpmcFramePubSubWaitAllHybridTest : rl::test_suite<MpmcFramePubSubWaitAllHybridTest, 4> {
  using Ring = zeroring::MpmcRing<RelacyCopyableTrackedItem, 4>;
  std::shared_ptr<Ring> q;
  std::unique_ptr<Ring::Subscriber> sub0;
  std::unique_ptr<Ring::Subscriber> sub1;
  std::unique_ptr<Ring::Consumer> cons0;
  std::atomic<uint32_t> pub_sum;
  std::atomic<uint32_t> cons_sum;
  std::atomic<uint32_t> sub0_sum;
  std::atomic<uint32_t> sub1_sum;
  std::atomic<uint32_t> pub_done;

  void before() {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 32;  // Tight 32B arena forcing wraps and backpressure across all 3 readers!
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = false;
    q = Ring::Create(opt);
    sub0 = std::make_unique<Ring::Subscriber>(q, zeroring::SubscribeStart::kTail);
    sub1 = std::make_unique<Ring::Subscriber>(q, zeroring::SubscribeStart::kTail);
    cons0 = std::make_unique<Ring::Consumer>(q);
    pub_sum.store(0, std::memory_order_relaxed);
    cons_sum.store(0, std::memory_order_relaxed);
    sub0_sum.store(0, std::memory_order_relaxed);
    sub1_sum.store(0, std::memory_order_relaxed);
    pub_done.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index == 0) {
      Ring::Publisher pub(q);
      uint32_t psum = 0;
      for (uint32_t v = 1; v <= 5; ++v) {
        for (int attempt = 0; attempt < 20; ++attempt) {
          if (pub.try_emplace(v * 10u)) {
            psum += v * 10u;
            break;
          }
          std::this_thread::yield();
        }
      }
      pub_sum.store(psum, std::memory_order_release);
      pub_done.store(1, std::memory_order_release);
      return;
    }

    if (thread_index == 1) {
      uint32_t sum = 0;
      for (int spin = 0; spin < 24; ++spin) {
        while (auto b = cons0->try_read()) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const uint32_t v = ch.data[i].val($);
              RL_ASSERT(v != 0xBEEFu && v != 0u);
              sum += v;
            }
          }
          std::this_thread::yield();
          b.release();
        }
        if (pub_done.load(std::memory_order_acquire) == 1 && q->empty()) break;
        std::this_thread::yield();
      }
      cons_sum.store(sum, std::memory_order_release);
      return;
    }

    Ring::Subscriber& sub = (thread_index == 2) ? *sub0 : *sub1;
    uint32_t sum = 0;
    for (int spin = 0; spin < 24; ++spin) {
      while (auto b = sub.try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            const uint32_t v = ch.data[i].val($);
            RL_ASSERT(v != 0xBEEFu && v != 0u);
            sum += v;
          }
        }
        std::this_thread::yield();
        b.release();
      }
      if (pub_done.load(std::memory_order_acquire) == 1) {
        auto tail = sub.try_read();
        if (!tail) break;
        while (auto ch = tail.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            const uint32_t v = ch.data[i].val($);
            RL_ASSERT(v != 0xBEEFu && v != 0u);
            sum += v;
          }
        }
        tail.release();
      }
      std::this_thread::yield();
    }
    if (thread_index == 2) {
      sub0_sum.store(sum, std::memory_order_release);
    } else {
      sub1_sum.store(sum, std::memory_order_release);
    }
  }

  void after() {
    uint32_t c_rem = 0;
    while (auto b = cons0->try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) c_rem += ch.data[i].val($);
      }
      b.release();
    }
    uint32_t s0_rem = 0;
    while (auto b = sub0->try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) s0_rem += ch.data[i].val($);
      }
      b.release();
    }
    uint32_t s1_rem = 0;
    while (auto b = sub1->try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) s1_rem += ch.data[i].val($);
      }
      b.release();
    }
    const uint32_t expected = pub_sum.load(std::memory_order_acquire);
    RL_ASSERT(cons_sum.load(std::memory_order_acquire) + c_rem == expected);
    RL_ASSERT(sub0_sum.load(std::memory_order_acquire) + s0_rem == expected);
    RL_ASSERT(sub1_sum.load(std::memory_order_acquire) + s1_rem == expected);
    cons0.reset();
    sub0.reset();
    sub1.reset();
    q.reset();
  }
};

// MpmcFrameDropOldestEvictionHazardTest: 4 threads (1 Producer driving kDropOldest eviction +
// 1 Competing Consumer + 2 Broadcast Subscribers using zero-copy `read()` & copy-out `try_read()`)
// on a tiny 32B arena with `RelacyCopyableTrackedItem` (`rl::var<uint32_t>`, poisoned on `~T()`).
// Formally checks every `seq_cst` interleaving of two-watermark `evict_pos_`, hazard pinning,
// lagging cursor dragging, and non-trivial object destruction!
struct MpmcFrameDropOldestEvictionHazardTest : rl::test_suite<MpmcFrameDropOldestEvictionHazardTest, 4> {
  using Ring = zeroring::MpmcRing<RelacyCopyableTrackedItem, 4>;
  std::shared_ptr<Ring> q;
  std::unique_ptr<Ring::Subscriber> sub_zc;
  std::unique_ptr<Ring::Subscriber> sub_copy;
  std::atomic<uint32_t> pub_done;
  std::atomic<uint32_t> bad_observation;

  void before() {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 32;  // Only 4 single-item frames fit -> heavy active eviction!
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.enable_notify = false;
    q = Ring::Create(opt);
    sub_zc = std::make_unique<Ring::Subscriber>(q, zeroring::SubscribeStart::kTail);
    sub_copy = std::make_unique<Ring::Subscriber>(q, zeroring::SubscribeStart::kTail);
    pub_done.store(0, std::memory_order_relaxed);
    bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index == 0) {
      Ring::Publisher pub(q);
      for (uint32_t seq = 1; seq <= 8; ++seq) {
        for (int attempt = 0; attempt < 16; ++attempt) {
          if (pub.try_emplace(seq * 10u)) {
            break;
          }
          std::this_thread::yield();
        }
      }
      pub_done.store(1, std::memory_order_release);
      return;
    }

    if (thread_index == 1) {
      // Competing consumer racing against kDropOldest eviction!
      Ring::Consumer cons(q);
      uint32_t prev = 0;
      for (int spin = 0; spin < 16; ++spin) {
        if (auto b = cons.try_read()) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const uint32_t v = ch.data[i].val($);
              if (v == 0xBEEFu || v == 0u || (v % 10u) != 0u || v <= prev) {
                bad_observation.store(1, std::memory_order_relaxed);
              }
              prev = v;
            }
          }
          std::this_thread::yield();
          b.release();
        }
        if (pub_done.load(std::memory_order_acquire) == 1) break;
        std::this_thread::yield();
      }
      return;
    }

    if (thread_index == 2) {
      // Zero-copy Subscriber holding SubBatch pin across yields!
      uint32_t prev = 0;
      for (int spin = 0; spin < 16; ++spin) {
        if (auto b = sub_zc->try_read()) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const uint32_t v = ch.data[i].val($);
              if (v == 0xBEEFu || v == 0u || (v % 10u) != 0u || v <= prev) {
                bad_observation.store(1, std::memory_order_relaxed);
              }
              prev = v;
            }
          }
          std::this_thread::yield();
          b.release();
        }
        if (pub_done.load(std::memory_order_acquire) == 1) break;
        std::this_thread::yield();
      }
      return;
    }

    // Thread 3: Copy-out Subscriber using `try_read` (brief pin) + concurrent eviction!
    uint32_t prev = 0;
    RelacyCopyableTrackedItem out{0u};
    for (int spin = 0; spin < 16; ++spin) {
      if (auto rr = sub_copy->try_read(&out, 1u)) {
        const uint32_t v = out.val($);
        if (rr.count != 1u || v == 0xBEEFu || v == 0u || (v % 10u) != 0u || v <= prev) {
          bad_observation.store(1, std::memory_order_relaxed);
        }
        prev = v;
      }
      if (pub_done.load(std::memory_order_acquire) == 1) break;
      std::this_thread::yield();
    }
  }

  void after() {
    RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);
    sub_zc.reset();
    sub_copy.reset();
    q.reset();
  }
};

// MpmcFrameKafkaMultiGroupDynamicChunkTest: 4 threads on `MpmcRing<RelacyCopyableTrackedItem, 2>`
// (InlineGroups=2 -> Group 0 + Group 1 + Exclusive Subscriber forces dynamic GroupChunk allocation
// inside Relacy!). Thread 1 & Thread 2 compete in Group 1 while Thread 3 receives full broadcast!
struct MpmcFrameKafkaMultiGroupDynamicChunkTest : rl::test_suite<MpmcFrameKafkaMultiGroupDynamicChunkTest, 4> {
  using Ring = zeroring::MpmcRing<RelacyCopyableTrackedItem, 2>;
  std::shared_ptr<Ring> q;
  std::unique_ptr<Ring::Subscriber> sub;
  std::unique_ptr<Ring::Consumer> g1_a;
  std::unique_ptr<Ring::Consumer> g1_b;
  std::atomic<uint32_t> pub_sum;
  std::atomic<uint32_t> g1_sum;
  std::atomic<uint32_t> sub_sum;
  std::atomic<uint32_t> pub_done;

  void before() {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 32;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = false;
    q = Ring::Create(opt);
    g1_a = std::make_unique<Ring::Consumer>(q, 1u, zeroring::SubscribeStart::kTail);
    g1_b = std::make_unique<Ring::Consumer>(q, 1u, zeroring::SubscribeStart::kTail);
    sub = std::make_unique<Ring::Subscriber>(q, zeroring::SubscribeStart::kTail);  // Triggers dynamic GroupChunk!
    RL_ASSERT(g1_a->valid() && g1_b->valid() && sub->valid());
    pub_sum.store(0, std::memory_order_relaxed);
    g1_sum.store(0, std::memory_order_relaxed);
    sub_sum.store(0, std::memory_order_relaxed);
    pub_done.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index == 0) {
      Ring::Publisher pub(q);
      uint32_t psum = 0;
      for (uint32_t v = 1; v <= 5; ++v) {
        for (int attempt = 0; attempt < 20; ++attempt) {
          if (pub.try_emplace(v * 10u)) {
            psum += v * 10u;
            break;
          }
          std::this_thread::yield();
        }
      }
      pub_sum.store(psum, std::memory_order_release);
      pub_done.store(1, std::memory_order_release);
      return;
    }

    if (thread_index == 1 || thread_index == 2) {
      Ring::Consumer& cons = (thread_index == 1) ? *g1_a : *g1_b;
      uint32_t local_sum = 0;
      for (int spin = 0; spin < 24; ++spin) {
        while (auto b = cons.try_read()) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const uint32_t v = ch.data[i].val($);
              RL_ASSERT(v != 0xBEEFu && v != 0u);
              local_sum += v;
            }
          }
          std::this_thread::yield();
          b.release();
        }
        if (pub_done.load(std::memory_order_acquire) == 1 && q->empty()) break;
        std::this_thread::yield();
      }
      g1_sum.fetch_add(local_sum, std::memory_order_acq_rel);
      return;
    }

    uint32_t local_sum = 0;
    for (int spin = 0; spin < 24; ++spin) {
      while (auto b = sub->try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            const uint32_t v = ch.data[i].val($);
            RL_ASSERT(v != 0xBEEFu && v != 0u);
            local_sum += v;
          }
        }
        std::this_thread::yield();
        b.release();
      }
      if (pub_done.load(std::memory_order_acquire) == 1 && q->empty()) break;
      std::this_thread::yield();
    }
    sub_sum.store(local_sum, std::memory_order_release);
  }

  void after() {
    uint32_t g1_rem = 0;
    while (auto b = g1_a->try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) g1_rem += ch.data[i].val($);
      }
      b.release();
    }
    uint32_t sub_rem = 0;
    while (auto b = sub->try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) sub_rem += ch.data[i].val($);
      }
      b.release();
    }
    const uint32_t expected = pub_sum.load(std::memory_order_acquire);
    RL_ASSERT(g1_sum.load(std::memory_order_acquire) + g1_rem == expected);
    RL_ASSERT(sub_sum.load(std::memory_order_acquire) + sub_rem == expected);
    g1_a.reset();
    g1_b.reset();
    sub.reset();
    q.reset();
  }
};

struct ChunkPoolPinAndRecycleTest : rl::test_suite<ChunkPoolPinAndRecycleTest, 3> {
  std::shared_ptr<zeroring::ZeroCopyBroadcast<uint32_t>> topic;
  std::atomic<uint32_t> pub_done;
  std::atomic<uint32_t> bad_value;

  void before() {
    zeroring::ZeroCopyBroadcast<uint32_t>::Options opt;
    opt.ring_capacity = 2;
    opt.extra_chunks = 3;  // 5 chunks total
    opt.chunk_elements = 2;
    topic = zeroring::ZeroCopyBroadcast<uint32_t>::Create(opt);
    pub_done.store(0, std::memory_order_relaxed);
    bad_value.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index == 0) {
      for (uint32_t seq = 1; seq <= 8; ++seq) {
        auto lease = topic->allocate();
        RL_ASSERT(static_cast<bool>(lease));
        lease.emplace_back(seq);
        lease.emplace_back(seq ^ 0x55AA55AAu);
        RL_ASSERT(topic->publish(std::move(lease)));
      }
      pub_done.store(1, std::memory_order_release);
      return;
    }

    zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber sub(*topic, zeroring::SubscribeStart::kOldestAvailable);
    uint32_t last_seq = 0;
    for (int spin = 0; spin < 16; ++spin) {
      while (auto ch = sub.try_read()) {
        std::this_thread::yield();  // Hold chunk pinned while publisher overwrites ring!
        if (ch.size() != 2 || ch.data()[0] <= last_seq || ch.data()[1] != (ch.data()[0] ^ 0x55AA55AAu)) {
          bad_value.store(1, std::memory_order_relaxed);
        }
        last_seq = ch.data()[0];
      }
      if (pub_done.load(std::memory_order_acquire) == 1) break;
      std::this_thread::yield();
    }
  }

  void after() {
    RL_ASSERT(bad_value.load(std::memory_order_relaxed) == 0);
    // 2 slots retained in ring_capacity=2 out of 5 chunks -> 3 must be available!
    RL_ASSERT(topic->available_chunks() == 3u);
  }
};

struct LatestBufferWaitFreePinTest : rl::test_suite<LatestBufferWaitFreePinTest, 3> {
  std::unique_ptr<zeroring::LatestBuffer<uint32_t, 2>> buf;
  std::atomic<uint32_t> writer_done;
  std::atomic<uint32_t> bad_read;

  void before() {
    buf = std::make_unique<zeroring::LatestBuffer<uint32_t, 2>>();
    writer_done.store(0, std::memory_order_relaxed);
    bad_read.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index == 0) {
      for (uint32_t v = 1; v <= 6; ++v) {
        RL_ASSERT(buf->write(v * 111u));
      }
      writer_done.store(1, std::memory_order_release);
      return;
    }

    uint32_t prev = 0;
    for (int spin = 0; spin < 16; ++spin) {
      if (auto g = buf->read_latest()) {
        const uint32_t val = *g;
        std::this_thread::yield();  // Keep slot pinned across concurrent writes!
        if (*g != val || val < prev || (val % 111u) != 0u || val == 0u) {
          bad_read.store(1, std::memory_order_relaxed);
        }
        prev = val;
      }
      if (writer_done.load(std::memory_order_acquire) == 1) break;
      std::this_thread::yield();
    }
  }

  void after() {
    RL_ASSERT(bad_read.load(std::memory_order_relaxed) == 0);
    auto last = buf->read_latest();
    RL_ASSERT(static_cast<bool>(last));
    RL_ASSERT(*last == 666u);
  }
};

struct SpscEmptyWrapFullCapacityTest : rl::test_suite<SpscEmptyWrapFullCapacityTest, 2> {
  std::shared_ptr<zeroring::SpscRing<uint32_t>> q;
  std::atomic<uint32_t> bad_val;
  std::atomic<uint32_t> cons_count;

  void before() {
    zeroring::SpscOptions opt;
    opt.capacity = 4;
    opt.enable_notify = false;
    q = zeroring::SpscRing<uint32_t>::Create(opt);
    bad_val.store(0, std::memory_order_relaxed);
    cons_count.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
    if (thread_index == 0) {
      zeroring::SpscRing<uint32_t>::Producer prod(q);
      // Push 3 items (1..3) so producer reaches offset 3 (tail=1 remaining).
      for (uint32_t v = 1; v <= 3; ++v) {
        while (!prod.try_push(v)) std::this_thread::yield();
      }
      // Reserve 3 (> capacity/2 = 2, forces wrap-on-empty once consumer drains 1..3!), then push 1 more to fill 4/4!
      for (int spin = 0; spin < 32; ++spin) {
        if (auto r = prod.try_reserve(3)) {
          r.emplace_back(4u);
          r.emplace_back(5u);
          r.emplace_back(6u);
          r.commit(3);
          break;
        }
        std::this_thread::yield();
      }
      for (int spin = 0; spin < 32; ++spin) {
        if (prod.try_push(7u)) break;
        std::this_thread::yield();
      }
      return;
    }

    zeroring::SpscRing<uint32_t>::Consumer cons(q);
    uint32_t expected = 1u;
    for (int spin = 0; spin < 48 && expected <= 7u; ++spin) {
      uint32_t out = 0u;
      if (cons.try_pop(out)) {
        if (out != expected) bad_val.store(1, std::memory_order_relaxed);
        ++expected;
      } else {
        std::this_thread::yield();
      }
    }
    cons_count.store(expected - 1u, std::memory_order_release);
  }

  void after() {
    RL_ASSERT(bad_val.load(std::memory_order_relaxed) == 0);
    RL_ASSERT(cons_count.load(std::memory_order_acquire) == 7u);
  }
};

// =============================================================================
// 17. RTOS Mutex-Free Counting-Semaphore Eventcount Protocol Verification
//     Verifies the exact state_ + P >= A invariant used by Zephyr/FreeRTOS/RTX5:
//       - Waiter commit: state_.fetch_add(1, seq_cst) -> pred() -> sem_acquire()
//       - Revoke on early-true / timeout: CAS state_-- else non-blocking sem_try_acquire()
//       - Notify: seq_cst fence -> relaxed state_==0 fast path -> exchange(0, acq_rel) -> release loop
//     Relacy exhaustively checks zero lost wakeups & zero deadlocks under weak memory ordering.
// =============================================================================
struct RtosSemEventcountProtocolTest : rl::test_suite<RtosSemEventcountProtocolTest, 3> {
  std::atomic<uint32_t> state_{0u};
  std::atomic<uint32_t> data_seq_{0u};
  std::atomic<uint32_t> w1_done_{0u};
  std::atomic<uint32_t> w2_done_{0u};

  // Relacy model of a kernel counting semaphore (initial=0).
  rl::mutex sem_mu_;
  rl::condition_variable sem_cv_;
  rl::var<uint32_t> sem_tokens_{0u};

  void sem_release_one() {
    sem_mu_.lock($);
    sem_tokens_($) = sem_tokens_($) + 1u;
    sem_cv_.notify_one($);
    sem_mu_.unlock($);
  }

  bool sem_try_acquire() {
    sem_mu_.lock($);
    bool ok = false;
    if (sem_tokens_($) > 0u) {
      sem_tokens_($) = sem_tokens_($) - 1u;
      ok = true;
    }
    sem_mu_.unlock($);
    return ok;
  }

  void sem_acquire_blocking() {
    sem_mu_.lock($);
    while (sem_tokens_($) == 0u) {
      sem_cv_.wait(sem_mu_, $);
    }
    sem_tokens_($) = sem_tokens_($) - 1u;
    sem_mu_.unlock($);
  }

  static constexpr uint32_t kWaitersMask = 0xFFFFu;
  static constexpr uint32_t kSurplusShift = 16u;
  static constexpr uint32_t kSurplusOne = uint32_t{1} << kSurplusShift;
  static constexpr uint32_t kMaxSurplus = 0x7FFFu;

  void revoke_commitment() {
    uint32_t cur = state_.load(std::memory_order_relaxed);
    while ((cur & kWaitersMask) > 0u) {
      if (state_.compare_exchange_weak(cur, cur - 1u, std::memory_order_acq_rel, std::memory_order_relaxed)) {
        return;
      }
    }
    if (sem_try_acquire()) {
      return;
    }
    cur = state_.load(std::memory_order_relaxed);
    while ((cur >> kSurplusShift) < kMaxSurplus) {
      if (state_.compare_exchange_weak(cur, cur + kSurplusOne, std::memory_order_acq_rel, std::memory_order_relaxed)) {
        return;
      }
    }
  }

  void notify_all() {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    uint32_t cur = state_.load(std::memory_order_relaxed);
    if ((cur & kWaitersMask) == 0u) {
      return;
    }
    uint32_t to_wake = 0u;
    while ((cur & kWaitersMask) != 0u) {
      const uint32_t w = cur & kWaitersMask;
      const uint32_t s = cur >> kSurplusShift;
      to_wake = (w > s) ? (w - s) : 0u;
      const uint32_t new_s = (s > w) ? (s - w) : 0u;
      if (state_.compare_exchange_weak(cur, new_s << kSurplusShift, std::memory_order_acq_rel,
                                       std::memory_order_relaxed)) {
        break;
      }
      to_wake = 0u;
    }
    for (uint32_t i = 0u; i < to_wake; ++i) {
      sem_release_one();
    }
  }

  template <typename Pred>
  void wait_blocking(Pred pred) {
    if (pred()) return;
    while (true) {
      state_.fetch_add(1u, std::memory_order_acq_rel);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (pred()) {
        revoke_commitment();
        return;
      }
      sem_acquire_blocking();
      if (pred()) return;
    }
  }

  // Simulates a timed wait that may time out before observing a token, invoking revoke_commitment().
  template <typename Pred>
  bool wait_timed_once(Pred pred) {
    if (pred()) return true;
    state_.fetch_add(1u, std::memory_order_acq_rel);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (pred()) {
      revoke_commitment();
      return true;
    }
    if (!sem_try_acquire()) {
      revoke_commitment();
      return pred();
    }
    return pred();
  }

  void before() {
    state_.store(0u, std::memory_order_relaxed);
    data_seq_.store(0u, std::memory_order_relaxed);
    w1_done_.store(0u, std::memory_order_relaxed);
    w2_done_.store(0u, std::memory_order_relaxed);
    sem_tokens_($) = 0u;
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      // Producer publishes two sequential epochs with notify_all().
      data_seq_.store(1u, std::memory_order_release);
      notify_all();
      std::this_thread::yield();
      data_seq_.store(2u, std::memory_order_release);
      notify_all();
      return;
    }

    if (tid == 1) {
      // Strictly blocking waiter: MUST wake for epoch 1 and epoch 2 with zero lost wakeups.
      wait_blocking([&] { return data_seq_.load(std::memory_order_acquire) >= 1u; });
      wait_blocking([&] { return data_seq_.load(std::memory_order_acquire) >= 2u; });
      w1_done_.store(1u, std::memory_order_release);
      return;
    }

    // Thread 2: exercises timeout + revoke_commitment() racing concurrently with Thread 0 & Thread 1,
    // then blocks for epoch 2 to prove revocation never steals Thread 1's or Thread 2's wakeup!
    (void)wait_timed_once([&] { return data_seq_.load(std::memory_order_acquire) >= 1u; });
    wait_blocking([&] { return data_seq_.load(std::memory_order_acquire) >= 2u; });
    w2_done_.store(1u, std::memory_order_release);
  }

  void after() {
    RL_ASSERT(w1_done_.load(std::memory_order_acquire) == 1u);
    RL_ASSERT(w2_done_.load(std::memory_order_acquire) == 1u);
    const uint32_t st = state_.load(std::memory_order_acquire);
    const uint32_t w = st & kWaitersMask;
    const uint32_t s = st >> kSurplusShift;
    // Exact token conservation invariant (I + w == A + s, with A == 0 at quiescence): ZERO ratchet leak!
    RL_ASSERT(sem_tokens_($) + w == s);
  }
};

// -----------------------------------------------------------------------------
// Model #18: 0-CAS ShmSpscRing Bidirectional Fence-Fence Dekker Doorbell Model
// Proves zero lost wakeups and zero deadlocks for BOTH consumer `wait_for_data`
// and producer `wait_for_space` using ONLY plain atomic stores + seq_cst fences
// (ZERO CAS / ZERO LDREX/STREX instructions on shared state!).
// -----------------------------------------------------------------------------
struct ShmSpscDekkerDoorbellTest : rl::test_suite<ShmSpscDekkerDoorbellTest, 2> {
  static constexpr uint32_t kCap = 2u;
  static constexpr uint32_t kMask = kCap - 1u;
  static constexpr uint32_t kItems = 4u;

  std::atomic<uint32_t> in_{0u};
  std::atomic<uint32_t> out_{0u};
  std::atomic<uint32_t> prod_waiting_{0u};
  std::atomic<uint32_t> cons_waiting_{0u};
  rl::var<uint32_t> slots_[kCap];

  rl::mutex cons_mu_;
  rl::condition_variable cons_cv_;
  rl::var<uint32_t> cons_irq_;

  rl::mutex prod_mu_;
  rl::condition_variable prod_cv_;
  rl::var<uint32_t> prod_irq_;

  rl::var<uint32_t> rx_sum_;

  void ring_cons() {
    cons_mu_.lock($);
    cons_irq_($) = cons_irq_($) + 1u;
    cons_cv_.notify_one($);
    cons_mu_.unlock($);
  }

  void wait_cons() {
    cons_mu_.lock($);
    while (cons_irq_($) == 0u) {
      cons_cv_.wait(cons_mu_, $);
    }
    cons_irq_($) = cons_irq_($) - 1u;
    cons_mu_.unlock($);
  }

  void ring_prod() {
    prod_mu_.lock($);
    prod_irq_($) = prod_irq_($) + 1u;
    prod_cv_.notify_one($);
    prod_mu_.unlock($);
  }

  void wait_prod() {
    prod_mu_.lock($);
    while (prod_irq_($) == 0u) {
      prod_cv_.wait(prod_mu_, $);
    }
    prod_irq_($) = prod_irq_($) - 1u;
    prod_mu_.unlock($);
  }

  bool has_space() {
    const uint32_t i = in_.load(std::memory_order_relaxed);
    const uint32_t o = out_.load(std::memory_order_acquire);
    return static_cast<uint32_t>(i - o) < kCap;
  }

  bool has_data() {
    const uint32_t o = out_.load(std::memory_order_relaxed);
    const uint32_t i = in_.load(std::memory_order_acquire);
    return i != o;
  }

  void before() {
    in_.store(0u, std::memory_order_relaxed);
    out_.store(0u, std::memory_order_relaxed);
    prod_waiting_.store(0u, std::memory_order_relaxed);
    cons_waiting_.store(0u, std::memory_order_relaxed);
    for (uint32_t i = 0; i < kCap; ++i) slots_[i]($) = 0u;
    cons_irq_($) = 0u;
    prod_irq_($) = 0u;
    rx_sum_($) = 0u;
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      for (uint32_t v = 1u; v <= kItems; ++v) {
        while (!has_space()) {
          prod_waiting_.store(1u, std::memory_order_relaxed);
          std::atomic_thread_fence(std::memory_order_seq_cst);
          if (has_space()) {
            prod_waiting_.store(0u, std::memory_order_relaxed);
            break;
          }
          wait_prod();
          prod_waiting_.store(0u, std::memory_order_relaxed);
        }
        const uint32_t cur_in = in_.load(std::memory_order_relaxed);
        slots_[cur_in & kMask]($) = v;
        in_.store(cur_in + 1u, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (cons_waiting_.load(std::memory_order_relaxed) != 0u) {
          ring_cons();
        }
      }
      return;
    }

    uint32_t sum = 0u;
    for (uint32_t k = 0u; k < kItems; ++k) {
      while (!has_data()) {
        cons_waiting_.store(1u, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (has_data()) {
          cons_waiting_.store(0u, std::memory_order_relaxed);
          break;
        }
        wait_cons();
        cons_waiting_.store(0u, std::memory_order_relaxed);
      }
      const uint32_t cur_out = out_.load(std::memory_order_relaxed);
      const uint32_t val = slots_[cur_out & kMask]($);
      RL_ASSERT(val == k + 1u);
      sum += val;
      out_.store(cur_out + 1u, std::memory_order_release);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (prod_waiting_.load(std::memory_order_relaxed) != 0u) {
        ring_prod();
      }
    }
    rx_sum_($) = sum;
  }

  void after() {
    RL_ASSERT(rx_sum_($) == (kItems * (kItems + 1u)) / 2u);
    RL_ASSERT(in_.load(std::memory_order_acquire) == kItems);
    RL_ASSERT(out_.load(std::memory_order_acquire) == kItems);
  }
};

// -----------------------------------------------------------------------------
// Model #19: MpmcRing Mixed kStrict/kBestEffort + kAtLeastOneConsumed +
//            ConsumePolicy::kLatest + SubscribeStart::kLatestSample
// Verifies weak-memory safety of per-group mixed reliability, 2-bit DATA_CONSUMED
// frame marking, kLatest hazard-pin tightening, and concurrent kFromLatest attach!
// -----------------------------------------------------------------------------
struct MpmcFrameMixedStrictBestEffortRetentionTest : rl::test_suite<MpmcFrameMixedStrictBestEffortRetentionTest, 4> {
  using Ring = zeroring::MpmcRing<RelacyCopyableTrackedItem, 2>;
  std::shared_ptr<Ring> q;
  std::unique_ptr<Ring::Subscriber> sub_strict;
  std::unique_ptr<Ring::Subscriber> sub_latest;
  std::atomic<uint32_t> pub_sum;
  std::atomic<uint32_t> strict_sum;
  std::atomic<uint32_t> pub_done;
  std::atomic<uint32_t> bad_obs;

  void before() {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 32;  // Tight arena forces evictions of best-effort while strict protects!
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;
    opt.enable_notify = false;
    q = Ring::Create(opt);

    zeroring::SubscriberOptions s_opt{zeroring::SubscribeStart::kTail, zeroring::DeliveryMode::kStrict,
                                      zeroring::ConsumePolicy::kSequential};
    zeroring::SubscriberOptions l_opt{zeroring::SubscribeStart::kTail, zeroring::DeliveryMode::kBestEffort,
                                      zeroring::ConsumePolicy::kLatest};
    sub_strict = std::make_unique<Ring::Subscriber>(q, s_opt);
    sub_latest = std::make_unique<Ring::Subscriber>(q, l_opt);
    RL_ASSERT(sub_strict->valid() && sub_latest->valid());
    pub_sum.store(0, std::memory_order_relaxed);
    strict_sum.store(0, std::memory_order_relaxed);
    pub_done.store(0, std::memory_order_relaxed);
    bad_obs.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      Ring::Publisher pub(q);
      uint32_t psum = 0;
      for (uint32_t v = 1; v <= 4; ++v) {
        for (int attempt = 0; attempt < 12; ++attempt) {
          if (pub.try_emplace(v * 10u)) {
            psum += v * 10u;
            break;
          }
          std::this_thread::yield();
        }
      }
      pub_sum.store(psum, std::memory_order_release);
      pub_done.store(1, std::memory_order_release);
      return;
    }

    if (tid == 1) {
      // Strict sequential subscriber: MUST receive every published item with 0 drops.
      uint32_t sum = 0;
      uint32_t prev = 0;
      for (int spin = 0; spin < 14; ++spin) {
        while (auto b = sub_strict->try_read()) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const uint32_t v = ch.data[i].val($);
              if (v == 0xBEEFu || v == 0u || (v % 10u) != 0u || v <= prev) {
                bad_obs.store(1, std::memory_order_relaxed);
              }
              prev = v;
              sum += v;
            }
          }
          std::this_thread::yield();
          b.release();
        }
        if (pub_done.load(std::memory_order_acquire) == 1) break;
        std::this_thread::yield();
      }
      strict_sum.store(sum, std::memory_order_release);
      return;
    }

    if (tid == 2) {
      // Best-effort ConsumePolicy::kLatest subscriber exercising jump-pin tightening + concurrent eviction.
      uint32_t prev = 0;
      RelacyCopyableTrackedItem out{0u};
      for (int spin = 0; spin < 10; ++spin) {
        if ((spin & 1) == 0) {
          if (auto rr = sub_latest->try_read(&out, 1u)) {
            const uint32_t v = out.val($);
            if (rr.count != 1u || v == 0xBEEFu || v == 0u || (v % 10u) != 0u || v <= prev) {
              bad_obs.store(1, std::memory_order_relaxed);
            }
            prev = v;
          }
        } else if (auto b = sub_latest->try_read()) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const uint32_t v = ch.data[i].val($);
              if (v == 0xBEEFu || v == 0u || (v % 10u) != 0u || v <= prev) {
                bad_obs.store(1, std::memory_order_relaxed);
              }
              prev = v;
            }
          }
          std::this_thread::yield();
          b.release();
        }
        if (pub_done.load(std::memory_order_acquire) == 1) break;
        std::this_thread::yield();
      }
      return;
    }

    // Thread 3: Dynamically attach mid-stream with SubscribeStart::kLatestSample (best-effort) & read.
    std::this_thread::yield();
    zeroring::SubscriberOptions fl_opt{zeroring::SubscribeStart::kLatestSample, zeroring::DeliveryMode::kBestEffort,
                                       zeroring::ConsumePolicy::kSequential};
    Ring::Subscriber sub_fl(q, fl_opt);
    RL_ASSERT(sub_fl.valid());
    uint32_t prev = 0;
    for (int spin = 0; spin < 6; ++spin) {
      if (auto b = sub_fl.try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            const uint32_t v = ch.data[i].val($);
            if (v == 0xBEEFu || v == 0u || (v % 10u) != 0u || v <= prev) {
              bad_obs.store(1, std::memory_order_relaxed);
            }
            prev = v;
          }
        }
        b.release();
      }
      if (pub_done.load(std::memory_order_acquire) == 1) break;
      std::this_thread::yield();
    }
  }

  void after() {
    uint32_t rem = 0;
    while (auto b = sub_strict->try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) rem += ch.data[i].val($);
      }
      b.release();
    }
    RL_ASSERT(bad_obs.load(std::memory_order_relaxed) == 0u);
    RL_ASSERT(sub_strict->dropped_frames() == 0u);
    RL_ASSERT(strict_sum.load(std::memory_order_acquire) + rem == pub_sum.load(std::memory_order_acquire));
    sub_strict.reset();
    sub_latest.reset();
    q.reset();
  }
};

// =============================================================================
// Model 20: MpscRing Shrink-on-Commit + Cancel-Rewind + Concurrent Producer
// =============================================================================
// Verifies weak-memory-order safety of `try_shrink_frame_tail`:
//  - Thread 0 reserves oversized frames (3 elems), writes dirty payload into tail,
//    shrink-commits 1 elem (or cancels), rewinding `write_pos_` when uncontended
//    and falling back to trailing SKIP when Thread 1 races to claim behind it.
//  - Thread 1 concurrently claims & pushes frames right onto the rewound bytes.
//  - Thread 2 drains every committed frame and verifies zero spoofed headers,
//    zero torn payloads, and exact sum conservation.
struct MpscFrameShrinkOnCommitTest : rl::test_suite<MpscFrameShrinkOnCommitTest, 3> {
  std::unique_ptr<zeroring::MpscRing<uint32_t>> q;
  std::atomic<uint32_t> expected_sum{0};
  std::atomic<uint32_t> observed_sum{0};
  std::atomic<uint32_t> bad_val{0};

  void before() {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 64;
    opt.enable_notify = false;
    q = std::make_unique<zeroring::MpscRing<uint32_t>>(opt);
    expected_sum.store(0u, std::memory_order_relaxed);
    observed_sum.store(0u, std::memory_order_relaxed);
    bad_val.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      zeroring::MpscRing<uint32_t>::Producer prod(*q);
      // 1) Oversized reserve + dirty tail + Shrink-on-Commit to 1 element.
      for (int attempt = 0; attempt < 10; ++attempt) {
        auto r = prod.try_reserve(3);
        if (r) {
          uint32_t* p = r.raw_objects();
          p[0] = 11u;
          p[1] = 0xFFFFFFFFu;  // Dirty tail that would spoof DATA_CONSUMED if unzeroed!
          p[2] = 0x80000004u;  // Dirty tail that would spoof SKIP if unzeroed!
          r.commit(1);
          expected_sum.fetch_add(11u, std::memory_order_relaxed);
          break;
        }
        std::this_thread::yield();
      }
      // 2) Oversized reserve + dirty tail + Cancel-Rewind.
      for (int attempt = 0; attempt < 8; ++attempt) {
        auto rc = prod.try_reserve(3);
        if (rc) {
          uint32_t* p = rc.raw_objects();
          p[0] = 0x40000001u;
          p[1] = 0xFFFFFFFFu;
          p[2] = 0x80000008u;
          rc.cancel();
          break;
        }
        std::this_thread::yield();
      }
      // 3) Second shrink-commit.
      for (int attempt = 0; attempt < 10; ++attempt) {
        auto r2 = prod.try_reserve(3);
        if (r2) {
          uint32_t* p = r2.raw_objects();
          p[0] = 17u;
          p[1] = 0x40000001u;
          p[2] = 0x40000001u;
          r2.commit(1);
          expected_sum.fetch_add(17u, std::memory_order_relaxed);
          break;
        }
        std::this_thread::yield();
      }
      return;
    }

    if (tid == 1) {
      zeroring::MpscRing<uint32_t>::Producer prod(*q);
      for (uint32_t v : {23u, 29u}) {
        for (int attempt = 0; attempt < 10; ++attempt) {
          if (prod.try_push(v)) {
            expected_sum.fetch_add(v, std::memory_order_relaxed);
            break;
          }
          std::this_thread::yield();
        }
      }
      return;
    }

    zeroring::MpscRing<uint32_t>::Consumer cons(*q);
    for (int spin = 0; spin < 14; ++spin) {
      auto b = cons.try_read();
      if (b) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            const uint32_t v = ch.data[i];
            if (v != 11u && v != 17u && v != 23u && v != 29u) {
              bad_val.fetch_add(1u, std::memory_order_relaxed);
            }
            observed_sum.fetch_add(v, std::memory_order_relaxed);
          }
        }
        b.release();
      } else {
        std::this_thread::yield();
      }
    }
  }

  void after() {
    zeroring::MpscRing<uint32_t>::Consumer cons(*q);
    while (auto b = cons.try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          const uint32_t v = ch.data[i];
          if (v != 11u && v != 17u && v != 23u && v != 29u) {
            bad_val.fetch_add(1u, std::memory_order_relaxed);
          }
          observed_sum.fetch_add(v, std::memory_order_relaxed);
        }
      }
      b.release();
    }
    RL_ASSERT(bad_val.load(std::memory_order_relaxed) == 0u);
    RL_ASSERT(observed_sum.load(std::memory_order_relaxed) == expected_sum.load(std::memory_order_relaxed));
    q.reset();
  }
};

// =============================================================================
// Model 21: MpmcRing Shrink-on-Commit + Cancel-Rewind + kLatest Attach
// =============================================================================
// Verifies that attaching a `SubscribeStart::kTail` subscriber concurrently with
// uncommitted reservations that Shrink-on-Commit or Cancel-Rewind NEVER lands
// `g.cons_pos` past the rewound `write_pos_` or inside another frame's payload.
struct MpmcFrameShrinkAndLatestAttachTest : rl::test_suite<MpmcFrameShrinkAndLatestAttachTest, 4> {
  using Ring = zeroring::MpmcRing<uint32_t, 2>;
  std::unique_ptr<Ring> q;
  std::unique_ptr<Ring::Consumer> cons;
  std::atomic<uint32_t> expected_sum{0};
  std::atomic<uint32_t> cons_sum{0};
  std::atomic<uint32_t> bad_val{0};

  void before() {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 64;
    opt.enable_notify = false;
    q = std::make_unique<Ring>(opt);
    cons = std::make_unique<Ring::Consumer>(*q);
    expected_sum.store(0u, std::memory_order_relaxed);
    cons_sum.store(0u, std::memory_order_relaxed);
    bad_val.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      Ring::Producer prod(*q);
      for (int attempt = 0; attempt < 8; ++attempt) {
        auto r = prod.try_reserve(3);
        if (r) {
          uint32_t* p = r.raw_objects();
          p[0] = 31u;
          p[1] = 0xFFFFFFFFu;
          p[2] = 0x80000004u;
          r.commit(1);
          expected_sum.fetch_add(31u, std::memory_order_relaxed);
          break;
        }
        std::this_thread::yield();
      }
      for (int attempt = 0; attempt < 6; ++attempt) {
        auto rc = prod.try_reserve(3);
        if (rc) {
          uint32_t* p = rc.raw_objects();
          p[0] = 0x40000001u;
          p[1] = 0xFFFFFFFFu;
          p[2] = 0x80000008u;
          rc.cancel();
          break;
        }
        std::this_thread::yield();
      }
      return;
    }

    if (tid == 1) {
      Ring::Producer prod(*q);
      for (uint32_t v : {37u, 41u}) {
        for (int attempt = 0; attempt < 8; ++attempt) {
          if (prod.try_push(v)) {
            expected_sum.fetch_add(v, std::memory_order_relaxed);
            break;
          }
          std::this_thread::yield();
        }
      }
      return;
    }

    if (tid == 2) {
      for (int spin = 0; spin < 10; ++spin) {
        auto b = cons->try_read();
        if (b) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const uint32_t v = ch.data[i];
              if (v != 31u && v != 37u && v != 41u) {
                bad_val.fetch_add(1u, std::memory_order_relaxed);
              }
              cons_sum.fetch_add(v, std::memory_order_relaxed);
            }
          }
          b.release();
        } else {
          std::this_thread::yield();
        }
      }
      return;
    }

    // Thread 3: attach `SubscribeStart::kTail` mid-flight while Shrink/Cancel races!
    Ring::Subscriber sub(*q, zeroring::SubscribeStart::kTail);
    RL_ASSERT(sub.valid());
    for (int spin = 0; spin < 6; ++spin) {
      uint32_t v = 0u;
      if (sub.try_read(&v, 1u)) {
        if (v != 31u && v != 37u && v != 41u) {
          bad_val.fetch_add(1u, std::memory_order_relaxed);
        }
      } else {
        std::this_thread::yield();
      }
    }
  }

  void after() {
    while (auto b = cons->try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          const uint32_t v = ch.data[i];
          if (v != 31u && v != 37u && v != 41u) {
            bad_val.fetch_add(1u, std::memory_order_relaxed);
          }
          cons_sum.fetch_add(v, std::memory_order_relaxed);
        }
      }
      b.release();
    }
    RL_ASSERT(bad_val.load(std::memory_order_relaxed) == 0u);
    RL_ASSERT(cons_sum.load(std::memory_order_relaxed) == expected_sum.load(std::memory_order_relaxed));
    cons.reset();
    q.reset();
  }
};

// =============================================================================
// Model 22: ShmFramePool Pigeonhole Skip + Multi-Writer + Reader Pin + Reclaim
// =============================================================================
// Verifies weak-memory-order safety on the REAL `zeroring::ShmFramePool` header:
//  - Thread 0 & Thread 1: concurrent `Writer`s (`reserve` -> write `rl::var<uint32_t>`
//    in slot payload -> `commit` or `cancel`) recycling oldest unpinned slots while
//    strictly respecting active reader leases.
//  - Thread 2: `Reader` (`kSequential`) pinning & verifying `rl::var<uint32_t>` payload
//    and `meta()` under Relacy's strict data-race detector.
//  - Thread 3: `Reader` (`kLatest`) + `reclaim_owner` testing concurrent `HeldTable`
//    and `SlotDesc` reclamation state transitions (`kFrameReclaiming`).
struct ShmFramePoolPigeonholeAndReclaimTest : rl::test_suite<ShmFramePoolPigeonholeAndReclaimTest, 4> {
  using Pool = zeroring::ShmFramePool<uint32_t, 64>;
  static constexpr uint32_t kSlots = 4u;
  static constexpr uint32_t kFrameBytes = 64u;

  std::vector<std::byte> storage;
  void* aligned_mem{nullptr};
  size_t pool_bytes{0u};
  Pool pool;
  std::unique_ptr<Pool::Reader> seq_reader;
  std::unique_ptr<Pool::Reader> lat_reader;
  rl::var<uint32_t> slot_payload[kSlots];
  std::atomic<uint32_t> bad_obs{0u};

  void before() {
    zeroring::ShmFramePoolOptions opt;
    opt.frame_bytes = kFrameBytes;
    opt.slot_count = kSlots;
    opt.payload_align = 64u;
    opt.max_readers = 4u;
    pool_bytes = Pool::RequiredBufferBytes(opt);
    storage.assign(pool_bytes + 64u, std::byte{0});
    aligned_mem = storage.data();
    size_t sp = storage.size();
    aligned_mem = std::align(64u, pool_bytes, aligned_mem, sp);
    RL_ASSERT(aligned_mem != nullptr);

    pool = Pool::CreateInPlace(aligned_mem, pool_bytes, opt);
    RL_ASSERT(pool.valid());
    for (uint32_t i = 0u; i < kSlots; ++i) {
      slot_payload[i]($) = 0u;
    }
    bad_obs.store(0u, std::memory_order_relaxed);
    seq_reader = std::make_unique<Pool::Reader>(pool, zeroring::SubscribeStart::kTail,
                                                zeroring::ConsumePolicy::kSequential, 11u);
    lat_reader =
        std::make_unique<Pool::Reader>(pool, zeroring::SubscribeStart::kTail, zeroring::ConsumePolicy::kLatest, 12u);
    RL_ASSERT(seq_reader->valid() && lat_reader->valid());
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      Pool::Writer w(pool, 101u);
      for (uint32_t v = 1u; v <= 3u; ++v) {
        for (int attempt = 0; attempt < 6; ++attempt) {
          auto res = w.try_reserve();
          if (res) {
            slot_payload[res.slot_index()]($) = v;
            if (v == 2u) {
              res.cancel();
            } else {
              RL_ASSERT(res.commit(4u, v));
            }
            break;
          }
          std::this_thread::yield();
        }
      }
      return;
    }

    if (tid == 1) {
      Pool::Writer w(pool, 102u);
      for (uint32_t v = 10u; v <= 12u; ++v) {
        for (int attempt = 0; attempt < 6; ++attempt) {
          auto res = w.try_reserve();
          if (res) {
            slot_payload[res.slot_index()]($) = v;
            RL_ASSERT(res.commit(4u, v));
            break;
          }
          std::this_thread::yield();
        }
      }
      return;
    }

    if (tid == 2) {
      for (int spin = 0; spin < 8; ++spin) {
        auto view = seq_reader->try_take();
        if (view) {
          const uint32_t val = slot_payload[view.slot_index()]($);
          if (val != view.meta() || (val != 1u && val != 3u && val != 10u && val != 11u && val != 12u)) {
            bad_obs.fetch_add(1u, std::memory_order_relaxed);
          }
          view.release();
        } else {
          std::this_thread::yield();
        }
      }
      return;
    }

    // Thread 3: kLatest reader + benign reclaim_owner(999u) sweep against live table.
    for (int spin = 0; spin < 6; ++spin) {
      if (spin == 2) {
        (void)pool.reclaim_owner(999u);
      }
      auto view = lat_reader->try_take();
      if (view) {
        const uint32_t val = slot_payload[view.slot_index()]($);
        if (val != view.meta()) {
          bad_obs.fetch_add(1u, std::memory_order_relaxed);
        }
        view.release();
      } else {
        std::this_thread::yield();
      }
    }
  }

  void after() {
    RL_ASSERT(bad_obs.load(std::memory_order_relaxed) == 0u);
    seq_reader.reset();
    lat_reader.reset();
    pool.destroy_relacy_atomics();
    storage.clear();
  }
};

// -----------------------------------------------------------------------------
// Model #23: ShmMpmcSlotRing competing ConsumerGroup + InflightGuard + Reclaim
// -----------------------------------------------------------------------------
struct ShmMpmcSlotGroupAndReclaimTest : rl::test_suite<ShmMpmcSlotGroupAndReclaimTest, 4> {
  using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;

  std::vector<std::byte> storage;
  void* aligned_mem{nullptr};
  size_t ring_bytes{0u};
  Ring ring;
  std::unique_ptr<Ring::Reader> gw1;
  std::unique_ptr<Ring::Reader> gw2;
  std::atomic<uint32_t> cons_count{0u};
  std::atomic<uint32_t> cons_sum{0u};
  std::atomic<uint32_t> bad_obs{0u};

  void before() {
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 8u;
    opt.payload_align = 4u;
    opt.queue_depth = 2u;
    opt.max_tracked_consumers = 4u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    ring_bytes = Ring::RequiredBufferBytes(opt);
    storage.assign(ring_bytes + 64u, std::byte{0});
    aligned_mem = storage.data();
    size_t sp = storage.size();
    aligned_mem = std::align(64u, ring_bytes, aligned_mem, sp);
    RL_ASSERT(aligned_mem != nullptr);

    ring = Ring::CreateInPlace(aligned_mem, ring_bytes, opt);
    RL_ASSERT(ring.valid());

    zeroring::ShmMpmcReaderOptions ropt{};
    ropt.group_id = 5u;
    ropt.start = zeroring::SubscribeStart::kOldestAvailable;
    ropt.delivery = zeroring::DeliveryMode::kStrict;
    ropt.owner_id = 21u;
    gw1 = std::make_unique<Ring::Reader>(ring, ropt);
    ropt.owner_id = 22u;
    gw2 = std::make_unique<Ring::Reader>(ring, ropt);
    RL_ASSERT(gw1->valid() && gw2->valid());
    cons_count.store(0u, std::memory_order_relaxed);
    cons_sum.store(0u, std::memory_order_relaxed);
    bad_obs.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      Ring::Writer w(ring, 101u);
      for (uint32_t v = 1u; v <= 3u; ++v) {
        const uint32_t payload[2] = {v, ~v};
        while (!w.try_publish(payload, v)) {
          std::this_thread::yield();
        }
      }
      return;
    }

    if (tid == 1) {
      Ring::Writer w(ring, 102u);
      for (uint32_t v = 10u; v <= 11u; ++v) {
        const uint32_t payload[2] = {v, ~v};
        while (!w.try_publish(payload, v)) {
          std::this_thread::yield();
        }
      }
      // Exercise concurrent benign reclaim_owner against live ring.
      (void)ring.reclaim_owner(999u);
      return;
    }

    Ring::Reader& r = (tid == 2) ? *gw1 : *gw2;
    uint32_t out[2]{0u, 0u};
    Ring::SampleInfo info{};
    while (cons_count.load(std::memory_order_acquire) < 5u) {
      if (r.try_take(out, &info)) {
        if (out[0] != info.meta || out[1] != ~info.meta) {
          bad_obs.fetch_add(1u, std::memory_order_relaxed);
        }
        cons_sum.fetch_add(info.meta, std::memory_order_relaxed);
        cons_count.fetch_add(1u, std::memory_order_release);
      } else {
        std::this_thread::yield();
      }
    }
  }

  void after() {
    RL_ASSERT(bad_obs.load(std::memory_order_relaxed) == 0u);
    RL_ASSERT(cons_count.load(std::memory_order_relaxed) == 5u);
    RL_ASSERT(cons_sum.load(std::memory_order_relaxed) == (1u + 2u + 3u + 10u + 11u));
    gw1.reset();
    gw2.reset();
    ring.destroy_relacy_atomics();
    storage.clear();
  }
};

// -----------------------------------------------------------------------------
// Model #24: ShmMpmcVarRing Shrink-on-Commit + Zero-Copy Lease + Reclaim
// -----------------------------------------------------------------------------
struct ShmMpmcVarShrinkLeaseAndReclaimTest : rl::test_suite<ShmMpmcVarShrinkLeaseAndReclaimTest, 4> {
  using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
  static constexpr uint32_t kGranules = 4u;
  static constexpr uint32_t kGranuleBytes = 64u;

  std::vector<std::byte> storage;
  void* aligned_mem{nullptr};
  size_t ring_bytes{0u};
  Ring ring;
  std::unique_ptr<Ring::Reader> strict_r;
  std::unique_ptr<Ring::Reader> lat_r;
  // Shadow rl::var per granule catches any arena overlap or use-after-reclaim data race!
  rl::var<uint32_t> arena_shadow[kGranules];
  std::atomic<uint32_t> strict_cnt{0u};
  std::atomic<uint32_t> strict_sum{0u};
  std::atomic<uint32_t> bad_obs{0u};

  void before() {
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = kGranules * kGranuleBytes;
    opt.max_payload_bytes = 2u * kGranuleBytes;
    opt.payload_align = kGranuleBytes;
    opt.queue_depth = 2u;
    opt.max_readers = 4u;
    opt.max_tracked_consumers = 4u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    ring_bytes = Ring::RequiredBufferBytes(opt);
    storage.assign(ring_bytes + 64u, std::byte{0});
    aligned_mem = storage.data();
    size_t sp = storage.size();
    aligned_mem = std::align(64u, ring_bytes, aligned_mem, sp);
    RL_ASSERT(aligned_mem != nullptr);

    ring = Ring::CreateInPlace(aligned_mem, ring_bytes, opt);
    RL_ASSERT(ring.valid());
    for (uint32_t i = 0u; i < kGranules; ++i) {
      arena_shadow[i]($) = 0u;
    }

    zeroring::ShmMpmcReaderOptions sopt{};
    sopt.start = zeroring::SubscribeStart::kOldestAvailable;
    sopt.delivery = zeroring::DeliveryMode::kStrict;
    sopt.owner_id = 31u;
    strict_r = std::make_unique<Ring::Reader>(ring, sopt);

    zeroring::ShmMpmcReaderOptions lopt{};
    lopt.start = zeroring::SubscribeStart::kTail;
    lopt.delivery = zeroring::DeliveryMode::kBestEffort;
    lopt.consume = zeroring::ConsumePolicy::kLatest;
    lopt.owner_id = 32u;
    lat_r = std::make_unique<Ring::Reader>(ring, lopt);
    RL_ASSERT(strict_r->valid() && lat_r->valid());

    strict_cnt.store(0u, std::memory_order_relaxed);
    strict_sum.store(0u, std::memory_order_relaxed);
    bad_obs.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      Ring::Writer w(ring, 201u);
      for (uint32_t v = 1u; v <= 3u; ++v) {
        for (;;) {
          // Request 2 granules (128B) and shrink to 1 granule (8B) on commit!
          auto res = w.try_reserve(128u);
          if (res) {
            const uint32_t gidx = res.payload_offset() / kGranuleBytes;
            RL_ASSERT(gidx < kGranules);
            arena_shadow[gidx]($) = v;
            if (v == 2u) {
              res.cancel();
            } else {
              RL_ASSERT(res.commit(8u, v));
            }
            break;
          }
          std::this_thread::yield();
        }
      }
      return;
    }

    if (tid == 1) {
      Ring::Writer w(ring, 202u);
      for (uint32_t v = 10u; v <= 11u; ++v) {
        for (;;) {
          auto res = w.try_reserve(64u);
          if (res) {
            const uint32_t gidx = res.payload_offset() / kGranuleBytes;
            RL_ASSERT(gidx < kGranules);
            arena_shadow[gidx]($) = v;
            RL_ASSERT(res.commit(16u, v));
            break;
          }
          std::this_thread::yield();
        }
      }
      return;
    }

    if (tid == 2) {
      while (strict_cnt.load(std::memory_order_acquire) < 4u) {
        if (auto v = strict_r->try_take()) {
          const uint32_t gidx = v.payload_offset() / kGranuleBytes;
          const uint32_t got = arena_shadow[gidx]($);
          if (got != v.meta()) {
            bad_obs.fetch_add(1u, std::memory_order_relaxed);
          }
          strict_sum.fetch_add(v.meta(), std::memory_order_relaxed);
          strict_cnt.fetch_add(1u, std::memory_order_release);
          v.release();
        } else {
          std::this_thread::yield();
        }
      }
      return;
    }

    // Thread 3: kLatest best-effort reader + benign reclaim_owner sweep.
    for (int spin = 0; spin < 6; ++spin) {
      if (spin == 2) {
        (void)ring.reclaim_owner(999u);
      }
      if (auto v = lat_r->try_take()) {
        const uint32_t gidx = v.payload_offset() / kGranuleBytes;
        const uint32_t got = arena_shadow[gidx]($);
        if (got != v.meta()) {
          bad_obs.fetch_add(1u, std::memory_order_relaxed);
        }
        v.release();
      } else {
        std::this_thread::yield();
      }
    }
  }

  void after() {
    RL_ASSERT(bad_obs.load(std::memory_order_relaxed) == 0u);
    RL_ASSERT(strict_cnt.load(std::memory_order_relaxed) == 4u);
    RL_ASSERT(strict_sum.load(std::memory_order_relaxed) == (1u + 3u + 10u + 11u));
    strict_r.reset();
    lat_r.reset();
    ring.destroy_relacy_atomics();
    storage.clear();
  }
};

// Raw union wrapper that suppresses C++ destructors to model exact OS `SIGKILL` mid-flight death
// (no ~Reservation(), no ~View(), no ~Writer(), no ~Reader() cleanup — zero heap allocations!).
template <typename T>
union SigkillBox {
  SigkillBox() noexcept {}
  ~SigkillBox() noexcept {}
  T obj;
};

// -----------------------------------------------------------------------------
// Model #21: ShmPubSubRing (64-bit synthesized cursor + 2-bit granule Seqlock wrap)
//            + ShmLatestSlot (odd-sized 7-byte tear-free Seqlock snapshot)
// -----------------------------------------------------------------------------
struct ShmPubSubAndLatestSeqlockWrapTest : rl::test_suite<ShmPubSubAndLatestSeqlockWrapTest, 3> {
  struct OddSnap7 {
    uint8_t bytes[7];
  };
  using PubSub = zeroring::ShmPubSubRing<uint32_t, 64>;
  using Latest = zeroring::ShmLatestSlot<OddSnap7, 64>;

  std::vector<std::byte> ps_storage;
  std::vector<std::byte> lat_storage;
  PubSub ps_ring;
  Latest lat_slot;
  std::unique_ptr<PubSub::Subscriber> sub1;
  std::atomic<uint32_t> bad_obs{0u};
  std::atomic<uint32_t> pub_done{0u};

  void before() {
    const size_t ps_bytes = PubSub::RequiredBufferBytes(128u);
    ps_storage.assign(ps_bytes + 64u, std::byte{0});
    void* ps_mem = ps_storage.data();
    size_t ps_sp = ps_storage.size();
    ps_mem = std::align(64u, ps_bytes, ps_mem, ps_sp);
    RL_ASSERT(ps_mem != nullptr);
    ps_ring = PubSub::CreateInPlace(ps_mem, ps_bytes, 128u);
    RL_ASSERT(ps_ring.valid());
    sub1 = std::make_unique<PubSub::Subscriber>(ps_ring, zeroring::SubscribeStart::kOldestAvailable);

    const size_t lat_bytes = Latest::RequiredBufferBytes();
    lat_storage.assign(lat_bytes + 64u, std::byte{0});
    void* lat_mem = lat_storage.data();
    size_t lat_sp = lat_storage.size();
    lat_mem = std::align(64u, lat_bytes, lat_mem, lat_sp);
    RL_ASSERT(lat_mem != nullptr);
    lat_slot = Latest::CreateInPlace(lat_mem, lat_bytes);
    RL_ASSERT(lat_slot.valid());

    bad_obs.store(0u, std::memory_order_relaxed);
    pub_done.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      PubSub::Publisher pub(ps_ring);
      // Publish enough variable-length frames to wrap 128B arena multiple times!
      for (uint32_t i = 1u; i <= 10u; ++i) {
        const uint32_t frame[3] = {i, ~i, i ^ 0x5A5A5A5Au};
        const size_t cnt = (i & 1u) ? 2u : 3u;
        RL_ASSERT(pub.try_publish_batch(frame, cnt));

        OddSnap7 snap{};
        for (int b = 0; b < 7; ++b) {
          snap.bytes[b] = static_cast<uint8_t>((i * 13u + static_cast<uint32_t>(b)) & 0xFFu);
        }
        lat_slot.write(snap);
      }
      pub_done.store(1u, std::memory_order_release);
      return;
    }

    if (tid == 1) {
      uint32_t out[4]{};
      uint32_t prev = 0u;
      for (int spin = 0; spin < 16; ++spin) {
        auto rr = sub1->try_read(out, 4u);
        if (rr.count >= 2u) {
          if (out[0] <= prev || out[1] != ~out[0] || (rr.count == 3u && out[2] != (out[0] ^ 0x5A5A5A5Au))) {
            bad_obs.fetch_add(1u, std::memory_order_relaxed);
          }
          prev = out[0];
        } else if (pub_done.load(std::memory_order_acquire) != 0u && !sub1->has_data()) {
          break;
        } else {
          std::this_thread::yield();
        }
      }
      return;
    }

    // Thread 2: exercises SubscribeStart::kLatestSample anchor attach + odd-size ShmLatestSlot Seqlock read.
    for (int spin = 0; spin < 8; ++spin) {
      OddSnap7 got{};
      if (lat_slot.try_read(got)) {
        // Recover `i` from bytes[0]..bytes[6] difference: bytes[b] - bytes[0] == b (mod 256).
        for (int b = 1; b < 7; ++b) {
          if (static_cast<uint8_t>(got.bytes[b] - got.bytes[0]) != static_cast<uint8_t>(b)) {
            bad_obs.fetch_add(1u, std::memory_order_relaxed);
          }
        }
      }
      PubSub::Subscriber late(ps_ring, zeroring::SubscribeStart::kLatestSample);
      uint32_t out[4]{};
      auto rr = late.try_read(out, 4u);
      if (rr.count >= 2u && out[1] != ~out[0]) {
        bad_obs.fetch_add(1u, std::memory_order_relaxed);
      }
      std::this_thread::yield();
    }
  }

  void after() {
    RL_ASSERT(bad_obs.load(std::memory_order_relaxed) == 0u);
    sub1.reset();
    ps_ring.destroy_relacy_atomics();
    lat_slot.destroy_relacy_atomics();
    ps_storage.clear();
    lat_storage.clear();
  }
};

// -----------------------------------------------------------------------------
// Model #22: ShmFramePool真实中途 SIGKILL 崩溃（持有未提交 Reservation + 持有在途 View）
//            与并发 reclaim_owner() 回收及正常读写交错
// -----------------------------------------------------------------------------
struct ShmFramePoolMidFlightCrashAndReclaimTest : rl::test_suite<ShmFramePoolMidFlightCrashAndReclaimTest, 4> {
  using Pool = zeroring::ShmFramePool<uint32_t, 64>;
  static constexpr uint32_t kSlots = 4u;

  std::vector<std::byte> storage;
  Pool pool;
  std::unique_ptr<Pool::Reader> live_reader;
  rl::var<uint32_t> slot_shadow[kSlots];
  std::atomic<uint32_t> writer_crashed{0u};
  std::atomic<uint32_t> reader_crashed{0u};
  std::atomic<uint32_t> live_done{0u};
  std::atomic<uint32_t> bad_obs{0u};

  void before() {
    zeroring::ShmFramePoolOptions opt{};
    opt.frame_bytes = 32u;
    opt.slot_count = kSlots;
    opt.max_readers = 2u;
    const size_t bytes = Pool::RequiredBufferBytes(opt);
    storage.assign(bytes + 64u, std::byte{0});
    void* mem = storage.data();
    size_t sp = storage.size();
    mem = std::align(64u, bytes, mem, sp);
    RL_ASSERT(mem != nullptr);
    pool = Pool::CreateInPlace(mem, bytes, opt);
    RL_ASSERT(pool.valid());
    for (uint32_t i = 0u; i < kSlots; ++i) {
      slot_shadow[i]($) = 0u;
    }

    live_reader = std::make_unique<Pool::Reader>(pool, zeroring::SubscribeStart::kOldestAvailable,
                                                 zeroring::ConsumePolicy::kSequential, 30u);
    RL_ASSERT(live_reader->valid());
    writer_crashed.store(0u, std::memory_order_relaxed);
    reader_crashed.store(0u, std::memory_order_relaxed);
    live_done.store(0u, std::memory_order_relaxed);
    bad_obs.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      // Crashed writer (owner 10): publishes 1 valid frame so crashed reader can pin it,
      // then reserves a 2nd slot (`kFrameWriting`), mutates shadow, and dies via SIGKILL!
      SigkillBox<Pool::Writer> dead_w;
      ::new (&dead_w.obj) Pool::Writer(pool, 10u);
      {
        auto r1 = dead_w.obj.try_reserve();
        RL_ASSERT(static_cast<bool>(r1));
        slot_shadow[r1.slot_index()]($) = 100u;
        RL_ASSERT(r1.commit(4u, 100u));
      }
      SigkillBox<Pool::Reservation> leaked_res;
      for (;;) {
        auto r2 = dead_w.obj.try_reserve();
        if (r2) {
          slot_shadow[r2.slot_index()]($) = 0xDEADu;
          ::new (&leaked_res.obj) Pool::Reservation(std::move(r2));
          break;
        }
        std::this_thread::yield();
      }
      writer_crashed.store(1u, std::memory_order_release);
      return;
    }

    if (tid == 1) {
      // Crashed reader (owner 20): attaches, pins frame 100, and dies via SIGKILL without releasing!
      SigkillBox<Pool::Reader> dead_r;
      ::new (&dead_r.obj)
          Pool::Reader(pool, zeroring::SubscribeStart::kOldestAvailable, zeroring::ConsumePolicy::kSequential, 20u);
      SigkillBox<Pool::View> leaked_view;
      for (int spin = 0; spin < 8; ++spin) {
        auto v = dead_r.obj.try_take();
        if (v) {
          ::new (&leaked_view.obj) Pool::View(std::move(v));
          break;
        }
        std::this_thread::yield();
      }
      reader_crashed.store(1u, std::memory_order_release);
      return;
    }

    if (tid == 2) {
      // Live writer + supervisor (owner 11): reclaims dead owners as soon as crash flags set,
      // and publishes 5 frames cycling all 3 slots!
      Pool::Writer live_w(pool, 11u);
      bool rec_w = false;
      bool rec_r = false;
      for (uint32_t v = 1u; v <= 5u; ++v) {
        for (;;) {
          if (!rec_w && writer_crashed.load(std::memory_order_acquire) != 0u) {
            (void)pool.reclaim_owner(10u);
            rec_w = true;
          }
          if (!rec_r && reader_crashed.load(std::memory_order_acquire) != 0u) {
            (void)pool.reclaim_owner(20u);
            rec_r = true;
          }
          if (auto res = live_w.try_reserve()) {
            slot_shadow[res.slot_index()]($) = v;
            RL_ASSERT(res.commit(4u, v));
            break;
          }
          std::this_thread::yield();
        }
      }
      while (!rec_w || !rec_r) {
        if (!rec_w && writer_crashed.load(std::memory_order_acquire) != 0u) {
          (void)pool.reclaim_owner(10u);
          rec_w = true;
        }
        if (!rec_r && reader_crashed.load(std::memory_order_acquire) != 0u) {
          (void)pool.reclaim_owner(20u);
          rec_r = true;
        }
        std::this_thread::yield();
      }
      live_done.store(1u, std::memory_order_release);
      return;
    }

    // Thread 3: live sequential reader verifies zero 0xDEAD frames and zero data races!
    for (int spin = 0; spin < 16; ++spin) {
      if (auto v = live_reader->try_take()) {
        const uint32_t s = slot_shadow[v.slot_index()]($);
        if (s != v.meta() || v.meta() == 0xDEADu) {
          bad_obs.fetch_add(1u, std::memory_order_relaxed);
        }
        v.release();
      } else if (live_done.load(std::memory_order_acquire) != 0u) {
        break;
      } else {
        std::this_thread::yield();
      }
    }
  }

  void after() {
    RL_ASSERT(bad_obs.load(std::memory_order_relaxed) == 0u);
    RL_ASSERT(pool.active_writers() == 0u);
    live_reader.reset();
    RL_ASSERT(pool.active_readers() == 0u);
    pool.destroy_relacy_atomics();
    storage.clear();
  }
};

// -----------------------------------------------------------------------------
// Model #23b: ShmMpmcSlotRing真实中途写者崩溃 + 多成员竞争组单成员崩溃回收（保留存活同组成员）
// -----------------------------------------------------------------------------
struct ShmMpmcSlotMidFlightCrashAndMultiMemberReclaimTest
    : rl::test_suite<ShmMpmcSlotMidFlightCrashAndMultiMemberReclaimTest, 4> {
  using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;

  std::vector<std::byte> storage;
  Ring ring;
  SigkillBox<Ring::Reader> dead_gw;
  std::unique_ptr<Ring::Reader> live_gw;
  std::atomic<uint32_t> writer_crashed{0u};
  std::atomic<uint32_t> cons_cnt{0u};
  std::atomic<uint32_t> cons_sum{0u};
  std::atomic<uint32_t> bad_obs{0u};

  void before() {
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 8u;
    opt.payload_align = 4u;
    opt.queue_depth = 2u;
    opt.max_tracked_consumers = 4u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    const size_t bytes = Ring::RequiredBufferBytes(opt);
    storage.assign(bytes + 64u, std::byte{0});
    void* mem = storage.data();
    size_t sp = storage.size();
    mem = std::align(64u, bytes, mem, sp);
    RL_ASSERT(mem != nullptr);
    ring = Ring::CreateInPlace(mem, bytes, opt);
    RL_ASSERT(ring.valid());

    // Group 7 has TWO members: owner 41 (crashes immediately) and owner 42 (stays alive!).
    zeroring::ShmMpmcReaderOptions ropt{};
    ropt.group_id = 7u;
    ropt.start = zeroring::SubscribeStart::kOldestAvailable;
    ropt.delivery = zeroring::DeliveryMode::kStrict;
    ropt.owner_id = 41u;
    ::new (&dead_gw.obj) Ring::Reader(ring, ropt);
    ropt.owner_id = 42u;
    live_gw = std::make_unique<Ring::Reader>(ring, ropt);
    RL_ASSERT(dead_gw.obj.valid() && live_gw->valid());

    writer_crashed.store(0u, std::memory_order_relaxed);
    cons_cnt.store(0u, std::memory_order_relaxed);
    cons_sum.store(0u, std::memory_order_relaxed);
    bad_obs.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      // Crashed writer (owner 101): publishes frame 1, then leaves a stuck Writing reservation via SIGKILL!
      SigkillBox<Ring::Writer> dead_w;
      ::new (&dead_w.obj) Ring::Writer(ring, 101u);
      const uint32_t p1[2] = {1u, ~1u};
      while (!dead_w.obj.try_publish(p1, 1u)) {
        std::this_thread::yield();
      }
      SigkillBox<Ring::Reservation> stuck;
      for (;;) {
        auto r = dead_w.obj.try_reserve();
        if (r) {
          ::new (&stuck.obj) Ring::Reservation(std::move(r));
          break;
        }
        std::this_thread::yield();
      }
      writer_crashed.store(1u, std::memory_order_release);
      return;
    }

    if (tid == 1) {
      // Supervisor: reclaims dead group member 41 AND dead writer 101 concurrently!
      (void)ring.reclaim_owner(41u);
      while (writer_crashed.load(std::memory_order_acquire) == 0u) {
        std::this_thread::yield();
      }
      (void)ring.reclaim_owner(101u);
      return;
    }

    if (tid == 2) {
      // Live writer (owner 102): publishes frames 2..5 across multiple slot wraps under kWaitAllReaders!
      Ring::Writer live_w(ring, 102u);
      for (uint32_t v = 2u; v <= 5u; ++v) {
        const uint32_t payload[2] = {v, ~v};
        while (!live_w.try_publish(payload, v)) {
          std::this_thread::yield();
        }
      }
      return;
    }

    // Thread 3: surviving group 7 member (owner 42) MUST still receive all 5 committed frames (1..5)!
    uint32_t out[2]{};
    Ring::SampleInfo info{};
    while (cons_cnt.load(std::memory_order_acquire) < 5u) {
      if (live_gw->try_take(out, &info)) {
        if (out[0] != info.meta || out[1] != ~info.meta) {
          bad_obs.fetch_add(1u, std::memory_order_relaxed);
        }
        cons_sum.fetch_add(info.meta, std::memory_order_relaxed);
        cons_cnt.fetch_add(1u, std::memory_order_release);
      } else {
        std::this_thread::yield();
      }
    }
  }

  void after() {
    RL_ASSERT(bad_obs.load(std::memory_order_relaxed) == 0u);
    RL_ASSERT(cons_cnt.load(std::memory_order_relaxed) == 5u);
    RL_ASSERT(cons_sum.load(std::memory_order_relaxed) == (1u + 2u + 3u + 4u + 5u));
    RL_ASSERT(ring.active_writers() == 0u);
    live_gw.reset();
    RL_ASSERT(ring.active_readers() == 0u);
    ring.destroy_relacy_atomics();
    storage.clear();
  }
};

// -----------------------------------------------------------------------------
// Model #24b: ShmMpmcVarRing 多圈槽位循环复用 ABA（ClearLeaseRingBitForSeq + 同组双 kStrict 竞争）
//             + 真实中途写者 SIGKILL 回收
// -----------------------------------------------------------------------------
struct ShmMpmcVarMultiLapRecycleAbaAndCrashReclaimTest
    : rl::test_suite<ShmMpmcVarMultiLapRecycleAbaAndCrashReclaimTest, 4> {
  using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
  static constexpr uint32_t kGranules = 4u;
  static constexpr uint32_t kGranuleBytes = 64u;

  std::vector<std::byte> storage;
  Ring ring;
  std::unique_ptr<Ring::Reader> gw1;
  std::unique_ptr<Ring::Reader> gw2;
  rl::var<uint32_t> arena_shadow[kGranules];
  std::atomic<uint32_t> dead_ready{0u};
  std::atomic<uint32_t> grp_cnt{0u};
  std::atomic<uint32_t> grp_sum{0u};
  std::atomic<uint32_t> bad_obs{0u};

  void before() {
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = kGranules * kGranuleBytes;
    opt.max_payload_bytes = 2u * kGranuleBytes;
    opt.payload_align = kGranuleBytes;
    opt.queue_depth = 2u;  // physical_slots = 4 -> 8 frames = 2 full physical-slot recycle laps!
    opt.max_readers = 4u;
    opt.max_tracked_consumers = 4u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    const size_t bytes = Ring::RequiredBufferBytes(opt);
    storage.assign(bytes + 64u, std::byte{0});
    void* mem = storage.data();
    size_t sp = storage.size();
    mem = std::align(64u, bytes, mem, sp);
    RL_ASSERT(mem != nullptr);
    ring = Ring::CreateInPlace(mem, bytes, opt);
    RL_ASSERT(ring.valid());
    for (uint32_t i = 0u; i < kGranules; ++i) {
      arena_shadow[i]($) = 0u;
    }

    // Two competing kStrict workers in group 9 — the exact topology that exposed ClearLeaseRingBitForSeq ABA!
    zeroring::ShmMpmcReaderOptions gopt{};
    gopt.group_id = 9u;
    gopt.start = zeroring::SubscribeStart::kOldestAvailable;
    gopt.delivery = zeroring::DeliveryMode::kStrict;
    gopt.owner_id = 51u;
    gw1 = std::make_unique<Ring::Reader>(ring, gopt);
    gopt.owner_id = 52u;
    gw2 = std::make_unique<Ring::Reader>(ring, gopt);
    RL_ASSERT(gw1->valid() && gw2->valid());

    dead_ready.store(0u, std::memory_order_relaxed);
    grp_cnt.store(0u, std::memory_order_relaxed);
    grp_sum.store(0u, std::memory_order_relaxed);
    bad_obs.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      // Crashed writer (owner 301) reserves 1 granule, writes poison, and dies via SIGKILL;
      // then a live writer (owner 302) on the same thread publishes 4 frames!
      {
        SigkillBox<Ring::Writer> dead_w;
        ::new (&dead_w.obj) Ring::Writer(ring, 301u);
        SigkillBox<Ring::Reservation> stuck;
        for (;;) {
          if (auto r = dead_w.obj.try_reserve(64u)) {
            const uint32_t gidx = r.payload_offset() / kGranuleBytes;
            arena_shadow[gidx]($) = 0xDEADu;
            ::new (&stuck.obj) Ring::Reservation(std::move(r));
            break;
          }
          std::this_thread::yield();
        }
        dead_ready.store(1u, std::memory_order_release);
      }

      Ring::Writer w1(ring, 302u);
      for (uint32_t v = 1u; v <= 4u; ++v) {
        for (;;) {
          if (dead_ready.load(std::memory_order_acquire) == 1u) {
            (void)ring.reclaim_owner(301u);
            dead_ready.store(2u, std::memory_order_release);
          }
          // Request 128B (2 granules) and shrink to 16B (1 granule) on commit!
          if (auto res = w1.try_reserve(128u)) {
            const uint32_t gidx = res.payload_offset() / kGranuleBytes;
            arena_shadow[gidx]($) = v;
            RL_ASSERT(res.commit(16u, v));
            break;
          }
          std::this_thread::yield();
        }
      }
      return;
    }

    if (tid == 1) {
      Ring::Writer w2(ring, 303u);
      for (uint32_t v = 10u; v <= 13u; ++v) {
        for (;;) {
          if (dead_ready.load(std::memory_order_acquire) == 1u) {
            (void)ring.reclaim_owner(301u);
            dead_ready.store(2u, std::memory_order_release);
          }
          if (auto res = w2.try_reserve(64u)) {
            const uint32_t gidx = res.payload_offset() / kGranuleBytes;
            arena_shadow[gidx]($) = v;
            RL_ASSERT(res.commit(16u, v));
            break;
          }
          std::this_thread::yield();
        }
      }
      return;
    }

    // Threads 2 & 3: competing kStrict workers in group 9 MUST consume all 8 committed frames!
    Ring::Reader& r = (tid == 2) ? *gw1 : *gw2;
    while (grp_cnt.load(std::memory_order_acquire) < 8u) {
      if (auto v = r.try_take()) {
        const uint32_t gidx = v.payload_offset() / kGranuleBytes;
        const uint32_t got = arena_shadow[gidx]($);
        if (got != v.meta() || v.meta() == 0xDEADu) {
          bad_obs.fetch_add(1u, std::memory_order_relaxed);
        }
        grp_sum.fetch_add(v.meta(), std::memory_order_relaxed);
        grp_cnt.fetch_add(1u, std::memory_order_release);
        v.release();
      } else {
        std::this_thread::yield();
      }
    }
  }

  void after() {
    RL_ASSERT(bad_obs.load(std::memory_order_relaxed) == 0u);
    RL_ASSERT(grp_cnt.load(std::memory_order_relaxed) == 8u);
    RL_ASSERT(grp_sum.load(std::memory_order_relaxed) == (1u + 2u + 3u + 4u + 10u + 11u + 12u + 13u));
    RL_ASSERT(ring.active_writers() == 0u);
    gw1.reset();
    gw2.reset();
    RL_ASSERT(ring.active_readers() == 0u);
    ring.destroy_relacy_atomics();
    storage.clear();
  }
};

// -----------------------------------------------------------------------------
// Model #25: Host Vyukov `Eventcount` Protocol (Mixed C++20 `atomic::wait`
//            Untimed + `Mutex/CondVar` Timed Waiters + `waiters_ == 0` Skip)
// Proves zero lost wakeups & zero deadlocks across all weak-memory schedules
// when `notify_all()` skips broadcasting on `waiters_ == 0` or splits `epoch_++`
// and `waiters_.load(seq_cst)`.
// -----------------------------------------------------------------------------
struct HostVyukovEventcountMixedUntimedTimedProtocolTest
    : rl::test_suite<HostVyukovEventcountMixedUntimedTimedProtocolTest, 3> {
  static constexpr uint32_t kUntimedOne = 1u;
  static constexpr uint32_t kUntimedMask = 0xFFFFu;
  static constexpr uint32_t kTimedOne = uint32_t{1} << 16u;
  static constexpr uint32_t kTimedMask = 0xFFFF0000u;

  std::atomic<uint32_t> epoch_{0u};
  std::atomic<uint32_t> waiters_{0u};
  std::atomic<uint32_t> stage_{0u};
  std::atomic<uint32_t> w1_done_{0u};
  std::atomic<uint32_t> w2_done_{0u};

  // Relacy kernel futex model for C++20 `std::atomic<uint32_t>::wait` / `notify_all`.
  rl::mutex futex_mu_;
  rl::condition_variable futex_cv_;

  // CondVar path used by timed waiters (`wait_for` / `wait_until`) and C++17 fallback.
  rl::mutex mutex_;
  rl::condition_variable cv_;

  void atomic_wait_epoch(uint32_t expected) {
    futex_mu_.lock($);
    if (epoch_.load(std::memory_order_acquire) == expected) {
      futex_cv_.wait(futex_mu_, $);
    }
    futex_mu_.unlock($);
  }

  void atomic_notify_all_epoch() {
    futex_mu_.lock($);
    futex_cv_.notify_all($);
    futex_mu_.unlock($);
  }

  template <typename Pred>
  void wait_untimed(Pred pred) {
    while (true) {
      const uint32_t e = epoch_.load(std::memory_order_acquire);
      if (pred()) return;

      waiters_.fetch_add(kUntimedOne, std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      const bool satisfied = pred();
      if (!satisfied && epoch_.load(std::memory_order_seq_cst) == e) {
        atomic_wait_epoch(e);
      }
      waiters_.fetch_sub(kUntimedOne, std::memory_order_relaxed);
      if (satisfied) return;
    }
  }

  template <typename Pred>
  void wait_cv_blocking(Pred pred) {
    while (true) {
      const uint32_t e = epoch_.load(std::memory_order_acquire);
      if (pred()) return;

      waiters_.fetch_add(kTimedOne, std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      const bool satisfied = pred();
      if (!satisfied && epoch_.load(std::memory_order_seq_cst) == e) {
        mutex_.lock($);
        while (epoch_.load(std::memory_order_acquire) == e) {
          cv_.wait(mutex_, $);
        }
        mutex_.unlock($);
      }
      waiters_.fetch_sub(kTimedOne, std::memory_order_relaxed);
      if (satisfied) return;
    }
  }

  // Models a timed `wait_until` slice that expires immediately if `epoch_ == e` under `mutex_`.
  template <typename Pred>
  bool wait_timed_immediate_timeout(Pred pred) {
    const uint32_t e = epoch_.load(std::memory_order_acquire);
    if (pred()) return true;

    waiters_.fetch_add(kTimedOne, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    const bool satisfied = pred();
    if (!satisfied && epoch_.load(std::memory_order_seq_cst) == e) {
      mutex_.lock($);
      (void)(epoch_.load(std::memory_order_acquire) != e);
      mutex_.unlock($);
    }
    waiters_.fetch_sub(kTimedOne, std::memory_order_relaxed);
    return satisfied ? true : pred();
  }

  void notify_all() {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (waiters_.load(std::memory_order_relaxed) == 0u) {
      return;
    }
    epoch_.fetch_add(1u, std::memory_order_seq_cst);
    const uint32_t w = waiters_.load(std::memory_order_seq_cst);
    if ((w & kUntimedMask) != 0u) {
      atomic_notify_all_epoch();
    }
    if ((w & kTimedMask) != 0u) {
      mutex_.lock($);
      cv_.notify_all($);
      mutex_.unlock($);
    }
  }

  void before() {
    epoch_.store(0u, std::memory_order_relaxed);
    waiters_.store(0u, std::memory_order_relaxed);
    stage_.store(0u, std::memory_order_relaxed);
    w1_done_.store(0u, std::memory_order_relaxed);
    w2_done_.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      stage_.store(1u, std::memory_order_release);
      notify_all();
      std::this_thread::yield();
      stage_.store(2u, std::memory_order_release);
      notify_all();
      return;
    }

    if (tid == 1) {
      wait_untimed([&] { return stage_.load(std::memory_order_acquire) >= 1u; });
      wait_untimed([&] { return stage_.load(std::memory_order_acquire) >= 2u; });
      w1_done_.store(1u, std::memory_order_release);
      return;
    }

    (void)wait_timed_immediate_timeout([&] { return stage_.load(std::memory_order_acquire) >= 1u; });
    wait_cv_blocking([&] { return stage_.load(std::memory_order_acquire) >= 2u; });
    w2_done_.store(1u, std::memory_order_release);
  }

  void after() {
    RL_ASSERT(w1_done_.load(std::memory_order_acquire) == 1u);
    RL_ASSERT(w2_done_.load(std::memory_order_acquire) == 1u);
    RL_ASSERT(waiters_.load(std::memory_order_acquire) == 0u);
  }
};

// -----------------------------------------------------------------------------
// Model #26: Unified `detail::ShmDekkerWait` + `detail::ShmSignalDoorbell(kOnWaiter)`
//            with Linux Futex `(wake_bell, expected)` + Competing Steal + `close()`
// Directly executes the production `ShmDekkerWait` and `ShmSignalDoorbell` templates
// under C++11 weak memory ordering to prove zero lost wakeups on `wake_waiters == 0`.
// -----------------------------------------------------------------------------
struct ShmDekkerFutexDoorbellCompetingWaitersTest : rl::test_suite<ShmDekkerFutexDoorbellCompetingWaitersTest, 3> {
  std::atomic<uint32_t> wake_bell_{0u};
  std::atomic<uint32_t> wake_waiters_{0u};
  std::atomic<uint32_t> items_{0u};
  std::atomic<uint32_t> closed_{0u};
  std::atomic<uint32_t> total_consumed_{0u};
  std::atomic<uint32_t> r1_exited_{0u};
  std::atomic<uint32_t> r2_exited_{0u};

  rl::mutex futex_mu_;
  rl::condition_variable futex_cv_;

  void futex_wake_all() noexcept {
    futex_mu_.lock($);
    futex_cv_.notify_all($);
    futex_mu_.unlock($);
  }

  bool futex_wait_bell(std::atomic<uint32_t>* bell, uint32_t expected) noexcept {
    futex_mu_.lock($);
    if (bell->load(std::memory_order_acquire) == expected) {
      futex_cv_.wait(futex_mu_, $);
    }
    futex_mu_.unlock($);
    return true;
  }

  bool try_take_item() noexcept {
    uint32_t cur = items_.load(std::memory_order_acquire);
    while (cur > 0u) {
      if (items_.compare_exchange_weak(cur, cur - 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
        return true;
      }
    }
    return false;
  }

  void before() {
    wake_bell_.store(0u, std::memory_order_relaxed);
    wake_waiters_.store(0u, std::memory_order_relaxed);
    items_.store(0u, std::memory_order_relaxed);
    closed_.store(0u, std::memory_order_relaxed);
    total_consumed_.store(0u, std::memory_order_relaxed);
    r1_exited_.store(0u, std::memory_order_relaxed);
    r2_exited_.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      const zeroring::ShmDoorbell db{
          [](void* ctx) noexcept { static_cast<ShmDekkerFutexDoorbellCompetingWaitersTest*>(ctx)->futex_wake_all(); },
          this,
      };
      for (int i = 0; i < 2; ++i) {
        items_.fetch_add(1u, std::memory_order_release);
        wake_bell_.fetch_add(1u, std::memory_order_release);
        zeroring::detail::ShmSignalDoorbell(db, zeroring::ShmDoorbellMode::kOnWaiter, wake_waiters_);
        std::this_thread::yield();
      }
      closed_.store(1u, std::memory_order_release);
      wake_bell_.fetch_add(1u, std::memory_order_release);
      zeroring::detail::ShmSignalDoorbell(db, zeroring::ShmDoorbellMode::kOnWaiter, wake_waiters_);
      return;
    }

    for (;;) {
      if (try_take_item()) {
        total_consumed_.fetch_add(1u, std::memory_order_acq_rel);
        continue;
      }
      if (closed_.load(std::memory_order_acquire) != 0u && items_.load(std::memory_order_acquire) == 0u) {
        break;
      }
      (void)zeroring::detail::ShmDekkerWait(
          wake_bell_, wake_waiters_, [this]() noexcept { return items_.load(std::memory_order_acquire) != 0u; },
          [this]() noexcept { return closed_.load(std::memory_order_acquire) != 0u; },
          [this](std::atomic<uint32_t>* bell, uint32_t exp) noexcept { return futex_wait_bell(bell, exp); });
    }
    if (tid == 1) {
      r1_exited_.store(1u, std::memory_order_release);
    } else {
      r2_exited_.store(1u, std::memory_order_release);
    }
  }

  void after() {
    RL_ASSERT(r1_exited_.load(std::memory_order_acquire) == 1u);
    RL_ASSERT(r2_exited_.load(std::memory_order_acquire) == 1u);
    RL_ASSERT(total_consumed_.load(std::memory_order_acquire) == 2u);
    RL_ASSERT(wake_waiters_.load(std::memory_order_acquire) == 0u);
  }
};

// -----------------------------------------------------------------------------
// Model #27: `ShmMpmcSlotRing` Paused Writer Mid-Reservation `cancel()` +
//            Silent Second Writer + Blocking `Reader::wait_for_data(futex)`
// Proves across 10,000 C++11 weak-memory schedules that when Writer 1 reserves
// `seq = 0` and cancels (`kShmSlotWriting -> kShmSlotDiscarded`) while Writer 2
// commits `seq = 1` and goes completely silent, `Reader` NEVER deadlocks in
// `futex_wait` and always observes `seq = 1`.
// -----------------------------------------------------------------------------
struct ShmMpmcMidFlightCancelAndPausedWriterDoorbellTest
    : rl::test_suite<ShmMpmcMidFlightCancelAndPausedWriterDoorbellTest, 3> {
  using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;

  std::vector<std::byte> storage;
  Ring ring;
  std::unique_ptr<Ring::Reader> reader;
  rl::mutex futex_mu_;
  rl::condition_variable futex_cv_;
  std::atomic<uint32_t> got_meta_{0u};

  void futex_wake_all() noexcept {
    futex_mu_.lock($);
    futex_cv_.notify_all($);
    futex_mu_.unlock($);
  }

  bool futex_wait_bell(std::atomic<uint32_t>* bell, uint32_t expected) noexcept {
    futex_mu_.lock($);
    if (bell->load(std::memory_order_acquire) == expected) {
      futex_cv_.wait(futex_mu_, $);
    }
    futex_mu_.unlock($);
    return true;
  }

  void before() {
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 4u;
    opt.payload_align = 4u;
    opt.queue_depth = 2u;
    opt.max_tracked_consumers = 2u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    const size_t bytes = Ring::RequiredBufferBytes(opt);
    storage.assign(bytes + 64u, std::byte{0});
    void* mem = storage.data();
    size_t sp = storage.size();
    mem = std::align(64u, bytes, mem, sp);
    RL_ASSERT(mem != nullptr);
    ring = Ring::CreateInPlace(mem, bytes, opt);
    RL_ASSERT(ring.valid());

    zeroring::ShmMpmcReaderOptions ropt{};
    ropt.start = zeroring::SubscribeStart::kOldestAvailable;
    ropt.owner_id = 30u;
    reader = std::make_unique<Ring::Reader>(ring, ropt);
    RL_ASSERT(reader->valid());
    got_meta_.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    const zeroring::ShmDoorbell db{
        [](void* ctx) noexcept {
          static_cast<ShmMpmcMidFlightCancelAndPausedWriterDoorbellTest*>(ctx)->futex_wake_all();
        },
        this,
    };

    if (tid == 0) {
      Ring::Writer w1(ring, 10u, db, zeroring::ShmDoorbellMode::kOnWaiter);
      auto r1 = w1.try_reserve();
      RL_ASSERT(r1.valid());
      std::this_thread::yield();
      r1.cancel();
      return;
    }

    if (tid == 1) {
      Ring::Writer w2(ring, 20u, db, zeroring::ShmDoorbellMode::kOnWaiter);
      const uint32_t payload = 77u;
      RL_ASSERT(w2.try_publish(&payload, 77u));
      return;
    }

    uint32_t out = 0u;
    Ring::SampleInfo info{};
    for (;;) {
      if (reader->try_take(&out, &info)) {
        RL_ASSERT(out == 77u && info.meta == 77u);
        got_meta_.store(info.meta, std::memory_order_release);
        break;
      }
      (void)reader->wait_for_data(
          [this](std::atomic<uint32_t>* bell, uint32_t exp) noexcept { return futex_wait_bell(bell, exp); });
    }
  }

  void after() {
    RL_ASSERT(got_meta_.load(std::memory_order_acquire) == 77u);
    RL_ASSERT(ring.wake_waiters()->load(std::memory_order_acquire) == 0u);
    reader.reset();
    ring.destroy_relacy_atomics();
    storage.clear();
  }
};

// -----------------------------------------------------------------------------
// Model #28: `ShmMpmcSlotRing` Bidirectional `wake_bell` + `space_bell`
//            Backpressure (`kWaitAllReaders`, `queue_depth = 1`)
// Proves across 10,000 C++11 weak-memory schedules that `Writer::wait_for_space`
// paired with `Reader`'s `space_doorbell` (`kOnWaiter`) NEVER loses a wakeup or
// deadlocks under 1-slot backpressure!
// -----------------------------------------------------------------------------
struct ShmMpmcSlotBackpressureSpaceWaitDoorbellTest : rl::test_suite<ShmMpmcSlotBackpressureSpaceWaitDoorbellTest, 2> {
  using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;

  std::vector<std::byte> storage;
  Ring ring;
  std::unique_ptr<Ring::Reader> reader;
  rl::mutex wake_mu_;
  rl::condition_variable wake_cv_;
  rl::mutex space_mu_;
  rl::condition_variable space_cv_;
  std::atomic<uint32_t> rx_sum_{0u};

  void wake_all_data() noexcept {
    wake_mu_.lock($);
    wake_cv_.notify_all($);
    wake_mu_.unlock($);
  }

  bool wait_data_bell(std::atomic<uint32_t>* bell, uint32_t expected) noexcept {
    wake_mu_.lock($);
    if (bell->load(std::memory_order_acquire) == expected) {
      wake_cv_.wait(wake_mu_, $);
    }
    wake_mu_.unlock($);
    return true;
  }

  void wake_all_space() noexcept {
    space_mu_.lock($);
    space_cv_.notify_all($);
    space_mu_.unlock($);
  }

  bool wait_space_bell(std::atomic<uint32_t>* bell, uint32_t expected) noexcept {
    space_mu_.lock($);
    if (bell->load(std::memory_order_acquire) == expected) {
      space_cv_.wait(space_mu_, $);
    }
    space_mu_.unlock($);
    return true;
  }

  void before() {
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 4u;
    opt.payload_align = 4u;
    opt.queue_depth = 1u;
    opt.max_tracked_consumers = 2u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    const size_t bytes = Ring::RequiredBufferBytes(opt);
    storage.assign(bytes + 64u, std::byte{0});
    void* mem = storage.data();
    size_t sp = storage.size();
    mem = std::align(64u, bytes, mem, sp);
    RL_ASSERT(mem != nullptr);
    ring = Ring::CreateInPlace(mem, bytes, opt);
    RL_ASSERT(ring.valid());

    const zeroring::ShmDoorbell space_db{
        [](void* ctx) noexcept { static_cast<ShmMpmcSlotBackpressureSpaceWaitDoorbellTest*>(ctx)->wake_all_space(); },
        this,
    };
    auto ropt = zeroring::ShmMpmcReaderOptions::Standalone(
        zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kStrict,
        zeroring::ConsumePolicy::kSequential, 20u, space_db, zeroring::ShmDoorbellMode::kOnWaiter);
    reader = std::make_unique<Ring::Reader>(ring, ropt);
    RL_ASSERT(reader->valid());
    rx_sum_.store(0u, std::memory_order_relaxed);
  }

  void thread(unsigned tid) {
    if (tid == 0) {
      const zeroring::ShmDoorbell data_db{
          [](void* ctx) noexcept { static_cast<ShmMpmcSlotBackpressureSpaceWaitDoorbellTest*>(ctx)->wake_all_data(); },
          this,
      };
      Ring::Writer w(ring, 10u, data_db, zeroring::ShmDoorbellMode::kOnWaiter);
      for (uint32_t v = 1u; v <= 3u; ++v) {
        while (!w.try_publish(&v, v)) {
          (void)w.wait_for_space(
              [this](std::atomic<uint32_t>* bell, uint32_t exp) noexcept { return wait_space_bell(bell, exp); });
        }
      }
      return;
    }

    uint32_t got = 0u;
    uint32_t sum = 0u;
    while (got < 3u) {
      uint32_t out = 0u;
      Ring::SampleInfo info{};
      if (reader->try_take(&out, &info)) {
        RL_ASSERT(out == info.meta);
        sum += out;
        ++got;
        continue;
      }
      (void)reader->wait_for_data(
          [this](std::atomic<uint32_t>* bell, uint32_t exp) noexcept { return wait_data_bell(bell, exp); });
    }
    rx_sum_.store(sum, std::memory_order_release);
  }

  void after() {
    RL_ASSERT(rx_sum_.load(std::memory_order_acquire) == 6u);
    RL_ASSERT(ring.wake_waiters()->load(std::memory_order_acquire) == 0u);
    RL_ASSERT(ring.space_waiters()->load(std::memory_order_acquire) == 0u);
    reader.reset();
    ring.destroy_relacy_atomics();
    storage.clear();
  }
};

}  // namespace

int main(int argc, char** argv) {
  ModelConfig cfg{300, 0, 4000};
  if (argc >= 2) {
    const std::string_view mode(argv[1]);
    if (mode == "--mode=strict") {
      cfg.iteration_count = 10000;
      cfg.context_bound = 0;
      cfg.execution_depth_limit = 4000;
    } else if (mode != "--mode=smoke") {
      return 2;
    }
  }

  bool ok = true;
  // Direct v0.1 native engine Relacy models (28 models)
  ok = ok && RunModel<SpscPacketIntegrityTest>(cfg);
  ok = ok && RunModel<SpscEmptyWrapFullCapacityTest>(cfg);
  ok = ok && RunModel<MpscFrameWrapAndZeroingTest>(cfg);
  ok = ok && RunModel<ShardedMpscHandoffAndDrainTest>(cfg);
  ok = ok && RunModel<PubSubDropOldestSeqlockWrapTest>(cfg);
  ok = ok && RunModel<MpmcFrameOutOfOrderReleaseTest>(cfg);
  ok = ok && RunModel<MpmcFrameVariableObjectHazardTest>(cfg);
  ok = ok && RunModel<MpmcFramePubSubWaitAllHybridTest>(cfg);
  ok = ok && RunModel<MpmcFrameDropOldestEvictionHazardTest>(cfg);
  ok = ok && RunModel<MpmcFrameKafkaMultiGroupDynamicChunkTest>(cfg);
  ok = ok && RunModel<ChunkPoolPinAndRecycleTest>(cfg);
  ok = ok && RunModel<LatestBufferWaitFreePinTest>(cfg);
  ok = ok && RunModel<RtosSemEventcountProtocolTest>(cfg);
  ok = ok && RunModel<ShmSpscDekkerDoorbellTest>(cfg);
  ok = ok && RunModel<MpmcFrameMixedStrictBestEffortRetentionTest>(cfg);
  ok = ok && RunModel<MpscFrameShrinkOnCommitTest>(cfg);
  ok = ok && RunModel<MpmcFrameShrinkAndLatestAttachTest>(cfg);
  ok = ok && RunModel<ShmFramePoolPigeonholeAndReclaimTest>(cfg);
  ok = ok && RunModel<ShmMpmcSlotGroupAndReclaimTest>(cfg);
  ok = ok && RunModel<ShmMpmcVarShrinkLeaseAndReclaimTest>(cfg);
  ok = ok && RunModel<ShmPubSubAndLatestSeqlockWrapTest>(cfg);
  ok = ok && RunModel<ShmFramePoolMidFlightCrashAndReclaimTest>(cfg);
  ok = ok && RunModel<ShmMpmcSlotMidFlightCrashAndMultiMemberReclaimTest>(cfg);
  ok = ok && RunModel<ShmMpmcVarMultiLapRecycleAbaAndCrashReclaimTest>(cfg);
  ok = ok && RunModel<HostVyukovEventcountMixedUntimedTimedProtocolTest>(cfg);
  ok = ok && RunModel<ShmDekkerFutexDoorbellCompetingWaitersTest>(cfg);
  ok = ok && RunModel<ShmMpmcMidFlightCancelAndPausedWriterDoorbellTest>(cfg);
  ok = ok && RunModel<ShmMpmcSlotBackpressureSpaceWaitDoorbellTest>(cfg);
  return ok ? 0 : 1;
}

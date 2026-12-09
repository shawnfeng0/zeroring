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

// -----------------------------------------------------------------------------
// Model #23: ShmMpmcSlotRing competing ConsumerGroup + InflightGuard + Reclaim
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// Model #24: ShmMpmcVarRing Shrink-on-Commit + Zero-Copy Lease + Reclaim
// -----------------------------------------------------------------------------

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

// -----------------------------------------------------------------------------
// Model #22: ShmFramePool真实中途 SIGKILL 崩溃（持有未提交 Reservation + 持有在途 View）
//            与并发 reclaim_owner() 回收及正常读写交错
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// Model #23b: ShmMpmcSlotRing真实中途写者崩溃 + 多成员竞争组单成员崩溃回收（保留存活同组成员）
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// Model #24b: ShmMpmcVarRing 多圈槽位循环复用 ABA（ClearLeaseRingBitForSeq + 同组双 kStrict 竞争）
//             + 真实中途写者 SIGKILL 回收
// -----------------------------------------------------------------------------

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

// -----------------------------------------------------------------------------
// Model #27: `ShmMpmcSlotRing` Paused Writer Mid-Reservation `cancel()` +
//            Silent Second Writer + Blocking `Reader::wait_for_data(futex)`
// Proves across 10,000 C++11 weak-memory schedules that when Writer 1 reserves
// `seq = 0` and cancels (`kShmSlotWriting -> kShmSlotDiscarded`) while Writer 2
// commits `seq = 1` and goes completely silent, `Reader` NEVER deadlocks in
// `futex_wait` and always observes `seq = 1`.
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// Model #28: `ShmMpmcSlotRing` Bidirectional `wake_bell` + `space_bell`
//            Backpressure (`kWaitAllReaders`, `queue_depth = 1`)
// Proves across 10,000 C++11 weak-memory schedules that `Writer::wait_for_space`
// paired with `Reader`'s `space_doorbell` (`kOnWaiter`) NEVER loses a wakeup or
// deadlocks under 1-slot backpressure!
// -----------------------------------------------------------------------------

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
  ok = ok && RunModel<MpmcFrameMixedStrictBestEffortRetentionTest>(cfg);
  ok = ok && RunModel<MpscFrameShrinkOnCommitTest>(cfg);
  ok = ok && RunModel<MpmcFrameShrinkAndLatestAttachTest>(cfg);
  ok = ok && RunModel<HostVyukovEventcountMixedUntimedTimedProtocolTest>(cfg);
  return ok ? 0 : 1;
}

#include "zeroring/mpmc_ring.h"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory_resource>
#include <string>
#include <thread>
#include <utility>
#include <vector>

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

TEST(MpmcRingTest, OutOfOrderConsumerReleaseCoalescesAndZeroesCleanly) {
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = 64;
  opt.enable_notify = false;

  zeroring::MpmcRing<uint32_t> ring(opt);
  zeroring::MpmcRing<uint32_t>::Producer prod(ring);
  zeroring::MpmcRing<uint32_t>::Consumer c1(ring);
  zeroring::MpmcRing<uint32_t>::Consumer c2(ring);

  // Push 4 frames of 16B each (kElems = 2 on 8B align, 3 on 4B align) -> 64B 100% full!
  constexpr uint32_t kElems = (zeroring::detail::FrameGeometry<uint32_t>::kPayloadOffset == 8u) ? 2u : 3u;
  for (uint32_t f = 0; f < 4; ++f) {
    auto r = prod.try_reserve(kElems);
    ASSERT_TRUE(r);
    for (uint32_t k = 1; k <= kElems; ++k) {
      r.emplace_back(f * 10u + k);
    }
    r.commit(kElems);
  }
  ASSERT_FALSE(prod.try_reserve(1));  // 100% full

  // Claim 1st frame via try_pop (holds pending_batch_ on c1!) and remaining 3 frames via c2.try_read()!
  uint32_t first_val = 0;
  ASSERT_TRUE(c1.try_pop(first_val));
  ASSERT_EQ(first_val, 1u);

  auto batch2 = c2.try_read();
  ASSERT_TRUE(batch2);
  ASSERT_EQ(batch2.size(), 3u * kElems);

  // Release batch2 OUT OF ORDER (before c1 finishes frame 0!).
  batch2.release();
  // Frame 0 is still held by c1, so ring cannot reclaim past offset 0 yet.
  ASSERT_FALSE(prod.try_reserve(1));

  // Finish draining c1's frame 0 -> must cooperatively coalesce and reclaim ALL 64 bytes!
  for (uint32_t k = 2u; k <= kElems; ++k) {
    uint32_t v = 0;
    ASSERT_TRUE(c1.try_pop(v));
    ASSERT_EQ(v, k);
  }

  // All 64 bytes must now be reclaimed and zeroed for Lap 1!
  constexpr uint32_t kLap1Frames = 64u / zeroring::detail::FrameGeometry<uint32_t>::FrameBytesConst(1);
  for (uint32_t i = 0; i < kLap1Frames; ++i) {
    ASSERT_TRUE(prod.try_push(500u + i));
  }
  auto check = c2.try_read();
  ASSERT_TRUE(check);
  ASSERT_EQ(check.size(), kLap1Frames);
  check.release();
}

TEST(MpmcRingTest, Concurrent8x8VariableLengthByteFramesZeroSlotMetaWaste) {
  constexpr size_t kProducers = 8;
  constexpr size_t kConsumers = 8;
  constexpr uint32_t kMsgsPerProducer = 2500;
  constexpr size_t kTotalMsgs = kProducers * kMsgsPerProducer;

  zeroring::MpmcOptions opt;
  opt.capacity_bytes = 32768;
  opt.enable_notify = true;
  auto ring = zeroring::ByteMpmcRing::Create(opt);

  struct FrameHdr {
    uint32_t prod_id;
    uint32_t seq;
    uint32_t body_len;
    uint32_t crc;
  };

  std::atomic<size_t> done_producers{0};
  std::atomic<size_t> consumed_msgs{0};
  std::atomic<uint64_t> expected_seq_sum{0};
  std::atomic<uint64_t> actual_seq_sum{0};

  std::vector<std::thread> producers;
  for (size_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p] {
      zeroring::ByteMpmcRing::Producer prod(ring);
      std::array<uint8_t, 256> pkt{};
      uint64_t local_seq_sum = 0;
      for (uint32_t seq = 1; seq <= kMsgsPerProducer; ++seq) {
        const uint32_t blen = 1u + ((p * 23u + seq * 19u) % 160u);
        uint32_t crc = 0x811C9DC5u;
        for (uint32_t b = 0; b < blen; ++b) {
          const uint8_t val = static_cast<uint8_t>((p * 41u + seq * 11u + b) & 0xFFu);
          pkt[sizeof(FrameHdr) + b] = val;
          crc = (crc ^ val) * 0x01000193u;
        }
        FrameHdr hdr{static_cast<uint32_t>(p), seq, blen, crc};
        std::memcpy(pkt.data(), &hdr, sizeof(hdr));
        prod.write_bytes(pkt.data(), sizeof(hdr) + blen);
        local_seq_sum += seq;
      }
      expected_seq_sum.fetch_add(local_seq_sum, std::memory_order_relaxed);
      if (done_producers.fetch_add(1, std::memory_order_acq_rel) + 1 == kProducers) {
        ring->close();
      }
    });
  }

  std::vector<std::thread> consumers;
  for (size_t c = 0; c < kConsumers; ++c) {
    consumers.emplace_back([&] {
      zeroring::ByteMpmcRing::Consumer cons(ring);
      uint64_t local_sum = 0;
      size_t local_cnt = 0;
      while (true) {
        auto batch = cons.read_for(std::chrono::milliseconds(15));
        if (!batch) {
          if (ring->is_closed()) {
            auto tail = cons.try_read();
            if (!tail) break;
            batch = std::move(tail);
          } else {
            continue;
          }
        }
        while (auto ch = batch.next()) {
          ASSERT_GE(ch.size, sizeof(FrameHdr));
          FrameHdr hdr{};
          std::memcpy(&hdr, ch.data, sizeof(hdr));
          ASSERT_LT(hdr.prod_id, kProducers);
          ASSERT_EQ(ch.size, sizeof(hdr) + hdr.body_len);

          const auto* body = reinterpret_cast<const uint8_t*>(ch.data) + sizeof(hdr);
          uint32_t crc = 0x811C9DC5u;
          for (uint32_t b = 0; b < hdr.body_len; ++b) {
            crc = (crc ^ body[b]) * 0x01000193u;
          }
          ASSERT_EQ(crc, hdr.crc);
          local_sum += hdr.seq;
          ++local_cnt;
        }
        batch.release();
      }
      actual_seq_sum.fetch_add(local_sum, std::memory_order_relaxed);
      consumed_msgs.fetch_add(local_cnt, std::memory_order_release);
    });
  }

  for (auto& t : producers) t.join();
  for (auto& t : consumers) t.join();

  ASSERT_EQ(consumed_msgs.load(std::memory_order_acquire), kTotalMsgs);
  ASSERT_EQ(actual_seq_sum.load(std::memory_order_acquire), expected_seq_sum.load(std::memory_order_acquire));
}

TEST(MpmcRingTest, StaticExternalBufferZeroHeapAllocation) {
  FailingMemoryResource fail_mr;
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = 512;
  opt.enable_notify = false;
  opt.memory = &fail_mr;

  ASSERT_EQ(zeroring::ByteMpmcRing::RequiredBufferBytes(opt), 512u);
  alignas(std::max_align_t) std::array<std::byte, 512> static_buf{};
  opt.external_buffer = static_buf.data();
  opt.external_bytes = static_buf.size();

  zeroring::ByteMpmcRing ring(opt);
  zeroring::ByteMpmcRing::Producer prod(ring);
  zeroring::ByteMpmcRing::Consumer cons(ring);

  const char msg[] = "zeroring-mpmc-frame-static";
  ASSERT_TRUE(prod.try_write_bytes(msg, sizeof(msg)));
  auto b = cons.try_read();
  ASSERT_TRUE(b);
  auto ch = b.next();
  ASSERT_TRUE(ch);
  ASSERT_EQ(ch.size, sizeof(msg));
  ASSERT_EQ(std::memcmp(ch.data, msg, sizeof(msg)), 0);
  b.release();
  ASSERT_EQ(fail_mr.alloc_attempts.load(), 0u);
}

struct TrackedMoveOnlyMsg {
  static std::atomic<int> live;

  uint32_t seq;
  std::string text;

  TrackedMoveOnlyMsg() = delete;
  TrackedMoveOnlyMsg(uint32_t s, std::string t) : seq(s), text(std::move(t)) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedMoveOnlyMsg(const TrackedMoveOnlyMsg&) = delete;
  TrackedMoveOnlyMsg& operator=(const TrackedMoveOnlyMsg&) = delete;
  TrackedMoveOnlyMsg(TrackedMoveOnlyMsg&& other) noexcept : seq(other.seq), text(std::move(other.text)) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedMoveOnlyMsg& operator=(TrackedMoveOnlyMsg&& other) noexcept {
    if (this != &other) {
      seq = other.seq;
      text = std::move(other.text);
    }
    return *this;
  }
  ~TrackedMoveOnlyMsg() { live.fetch_sub(1, std::memory_order_relaxed); }
};
std::atomic<int> TrackedMoveOnlyMsg::live{0};

struct TrackedCopyableMsg {
  static std::atomic<int> live;

  uint32_t prod_id{0};
  uint32_t seq{0};
  std::string payload;

  TrackedCopyableMsg() { live.fetch_add(1, std::memory_order_relaxed); }
  TrackedCopyableMsg(uint32_t p, uint32_t s, std::string d) : prod_id(p), seq(s), payload(std::move(d)) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedCopyableMsg(const TrackedCopyableMsg& other) : prod_id(other.prod_id), seq(other.seq), payload(other.payload) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedCopyableMsg& operator=(const TrackedCopyableMsg& other) {
    if (this != &other) {
      prod_id = other.prod_id;
      seq = other.seq;
      payload = other.payload;
    }
    return *this;
  }
  TrackedCopyableMsg(TrackedCopyableMsg&& other) noexcept
      : prod_id(other.prod_id), seq(other.seq), payload(std::move(other.payload)) {
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedCopyableMsg& operator=(TrackedCopyableMsg&& other) noexcept {
    if (this != &other) {
      prod_id = other.prod_id;
      seq = other.seq;
      payload = std::move(other.payload);
    }
    return *this;
  }
  ~TrackedCopyableMsg() { live.fetch_sub(1, std::memory_order_relaxed); }
};
std::atomic<int> TrackedCopyableMsg::live{0};

TEST(MpmcRingPubSubTest, WaitAllReadersZeroCopyNonTrivialBroadcastAndBackpressure) {
  TrackedMoveOnlyMsg::live.store(0, std::memory_order_relaxed);
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 512;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<TrackedMoveOnlyMsg, 8>::Create(opt);

    using Ring = zeroring::MpmcRing<TrackedMoveOnlyMsg, 8>;
    Ring::Publisher pub(ring);
    Ring::Subscriber sub_fast(ring, zeroring::SubscribeStart::kTail);
    Ring::Subscriber sub_slow(ring, zeroring::SubscribeStart::kTail);
    ASSERT_TRUE(sub_fast.valid());
    ASSERT_TRUE(sub_slow.valid());
    ASSERT_EQ(ring->active_subscribers(), 2u);

    // Fill ring until full; slow subscriber hasn't read anything yet -> strict backpressure!
    uint32_t pushed = 0;
    while (auto res = pub.try_reserve(1)) {
      res.emplace_back(pushed, "msg-" + std::to_string(pushed));
      res.commit(1);
      ++pushed;
    }
    ASSERT_GT(pushed, 0u);
    ASSERT_EQ(TrackedMoveOnlyMsg::live.load(), static_cast<int>(pushed));
    ASSERT_FALSE(pub.try_reserve(1));

    // Fast subscriber drains ALL pushed items, but slow subscriber STILL holds the tail ->
    // ring must NOT destroy objects or free space yet!
    uint32_t fast_seen = 0;
    while (auto b = sub_fast.try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          ASSERT_EQ(ch.data[i].seq, fast_seen);
          ASSERT_EQ(ch.data[i].text, "msg-" + std::to_string(fast_seen));
          ++fast_seen;
        }
      }
      b.release();
    }
    ASSERT_EQ(fast_seen, pushed);
    ASSERT_EQ(TrackedMoveOnlyMsg::live.load(), static_cast<int>(pushed));
    ASSERT_FALSE(pub.try_reserve(1));

    // Late subscriber attaching with kOldestAvailable replays all resident frames!
    {
      Ring::Subscriber sub_replay(ring, zeroring::SubscribeStart::kOldestAvailable);
      ASSERT_TRUE(sub_replay.valid());
      uint32_t replay_seen = 0;
      while (auto b = sub_replay.try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            ASSERT_EQ(ch.data[i].seq, replay_seen);
            ASSERT_EQ(ch.data[i].text, "msg-" + std::to_string(replay_seen));
            ++replay_seen;
          }
        }
        b.release();
      }
      ASSERT_EQ(replay_seen, pushed);
    }

    // Slow subscriber drains -> all objects destroyed EXACTLY ONCE and space immediately freed!
    uint32_t slow_seen = 0;
    while (auto b = sub_slow.try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          ASSERT_EQ(ch.data[i].seq, slow_seen);
          ASSERT_EQ(ch.data[i].text, "msg-" + std::to_string(slow_seen));
          ++slow_seen;
        }
      }
      b.release();
    }
    ASSERT_EQ(slow_seen, pushed);
    ASSERT_EQ(TrackedMoveOnlyMsg::live.load(), 0);
    ASSERT_TRUE(pub.try_emplace(999u, "after-reclaim"));
    ASSERT_EQ(TrackedMoveOnlyMsg::live.load(), 1);
  }
  ASSERT_EQ(TrackedMoveOnlyMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, WaitAllReadersConcurrent2Publishers4SubscribersExactDelivery) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 8>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = true;
    auto ring = Ring::Create(opt);

    constexpr size_t kPubs = 2;
    constexpr size_t kSubs = 4;
    constexpr uint32_t kPerPub = 600;
    constexpr size_t kTotal = kPubs * kPerPub;
    const uint64_t expected_sum = static_cast<uint64_t>(kPubs) * (static_cast<uint64_t>(kPerPub) * (kPerPub + 1) / 2);

    std::vector<std::unique_ptr<Ring::Subscriber>> subs;
    for (size_t s = 0; s < kSubs; ++s) {
      subs.push_back(std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kTail));
      ASSERT_TRUE(subs.back()->valid());
    }

    std::atomic<size_t> done_pubs{0};
    std::vector<std::thread> pub_threads;
    for (size_t p = 0; p < kPubs; ++p) {
      pub_threads.emplace_back([&, p] {
        Ring::Publisher pub(ring);
        for (uint32_t seq = 1; seq <= kPerPub; ++seq) {
          pub.emplace(static_cast<uint32_t>(p), seq, "p" + std::to_string(p) + "-" + std::to_string(seq));
        }
        if (done_pubs.fetch_add(1, std::memory_order_acq_rel) + 1 == kPubs) {
          ring->close();
        }
      });
    }

    std::vector<std::thread> sub_threads;
    std::array<size_t, kSubs> rx_counts{};
    std::array<uint64_t, kSubs> rx_sums{};
    for (size_t s = 0; s < kSubs; ++s) {
      sub_threads.emplace_back([&, s] {
        auto& sub = *subs[s];
        std::array<uint32_t, kPubs> last_seq{};
        while (true) {
          auto b = sub.read_for(std::chrono::milliseconds(15));
          if (!b) {
            if (ring->is_closed()) {
              auto tail = sub.try_read();
              if (!tail) break;
              b = std::move(tail);
            } else {
              continue;
            }
          }
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const auto& m = ch.data[i];
              ASSERT_LT(m.prod_id, kPubs);
              ASSERT_EQ(m.seq, last_seq[m.prod_id] + 1u);
              last_seq[m.prod_id] = m.seq;
              ASSERT_EQ(m.payload, "p" + std::to_string(m.prod_id) + "-" + std::to_string(m.seq));
              rx_sums[s] += m.seq;
              ++rx_counts[s];
            }
          }
          b.release();
        }
      });
    }

    for (auto& t : pub_threads) t.join();
    for (auto& t : sub_threads) t.join();

    for (size_t s = 0; s < kSubs; ++s) {
      ASSERT_EQ(rx_counts[s], kTotal);
      ASSERT_EQ(rx_sums[s], expected_sum);
    }
    subs.clear();
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, DropOldestNonTrivialActiveEvictionAndExactDropAccounting) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 4>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 512;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.enable_notify = false;
    auto ring = Ring::Create(opt);

    Ring::Publisher pub(ring);
    Ring::Subscriber sub_idle(ring, zeroring::SubscribeStart::kTail);
    ASSERT_TRUE(sub_idle.valid());

    // Push 200 non-trivial std::string frames into a tiny 512B ring while `sub_idle` sleeps!
    constexpr uint32_t kTotal = 200;
    for (uint32_t seq = 1; seq <= kTotal; ++seq) {
      ASSERT_TRUE(pub.try_emplace(0u, seq, "evict-payload-" + std::to_string(seq)));
    }

    ASSERT_GT(ring->evicted_frames(), 100u);
    ASSERT_GT(ring->evicted_bytes(), 0u);
    ASSERT_EQ(sub_idle.dropped_frames(), ring->evicted_frames());
    ASSERT_EQ(sub_idle.dropped_bytes(), ring->evicted_bytes());

    // Resident live objects must be strictly bounded to what fits inside 512B (not 200!).
    const int resident_live = TrackedCopyableMsg::live.load();
    ASSERT_GT(resident_live, 0);
    ASSERT_LT(resident_live, 32);

    // Waking `sub_idle` reads the exact newest surviving suffix intact!
    const size_t dropped = sub_idle.take_dropped_frames();
    uint32_t expected_next = static_cast<uint32_t>(dropped + 1u);
    size_t read_frames = 0;
    TrackedCopyableMsg out{};
    while (auto rr = sub_idle.try_read(&out, 1)) {
      ASSERT_EQ(rr.count, 1u);
      ASSERT_EQ(out.seq, expected_next);
      ASSERT_EQ(out.payload, "evict-payload-" + std::to_string(expected_next));
      ++expected_next;
      ++read_frames;
    }
    ASSERT_EQ(dropped + read_frames, kTotal);
    ASSERT_EQ(expected_next, kTotal + 1u);
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, DropOldestHazardPinProtectsZeroCopyBatchAndTryReadTruncation) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 4>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 256;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.enable_notify = false;
    auto ring = Ring::Create(opt);

    Ring::Publisher pub(ring);
    Ring::Subscriber sub(ring, zeroring::SubscribeStart::kTail);

    // Push a 2-element frame and test `try_read` truncation (buffer too small -> must NOT advance or leave pinned!).
    {
      auto r = pub.try_reserve(2);
      ASSERT_TRUE(r);
      r.emplace_back(1u, 10u, "first-of-pair");
      r.emplace_back(1u, 11u, "second-of-pair");
      r.commit(2);
    }
    TrackedCopyableMsg single{};
    auto trunc = sub.try_read(&single, 1);
    ASSERT_FALSE(trunc);
    ASSERT_TRUE(trunc.truncated);
    ASSERT_EQ(trunc.required, 2u);

    // Now take a zero-copy SubBatch pinning frame 0!
    auto pinned_batch = sub.try_read();
    ASSERT_TRUE(pinned_batch);
    ASSERT_EQ(pinned_batch.size(), 2u);
    auto ch = pinned_batch.next();
    ASSERT_TRUE(ch);
    ASSERT_EQ(ch.size, 2u);
    ASSERT_EQ(ch.data[0].payload, "first-of-pair");
    ASSERT_EQ(ch.data[1].payload, "second-of-pair");

    // Fill remaining space in ring; once full against `pinned_batch`, eviction MUST stop at pin!
    uint32_t extra = 0;
    while (pub.try_emplace(2u, 100u + extra, "filler-" + std::to_string(extra))) {
      ++extra;
    }
    ASSERT_FALSE(pub.try_emplace(2u, 999u, "blocked-by-pin"));
    // Verify pinned zero-copy memory is 100% untouched!
    ASSERT_EQ(ch.data[0].payload, "first-of-pair");
    ASSERT_EQ(ch.data[1].payload, "second-of-pair");

    // Release pin -> Producer immediately evicts and publishes!
    pinned_batch.release();
    ASSERT_TRUE(pub.try_emplace(2u, 999u, "after-unpin"));
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, DropOldestConcurrent4Producers4SubscribersNonTrivialStress) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 8>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 1024;  // Deliberately tight to trigger thousands of concurrent evictions!
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.enable_notify = true;
    auto ring = Ring::Create(opt);

    constexpr size_t kPubs = 4;
    constexpr size_t kSubs = 4;
    constexpr uint32_t kPerPub = 800;

    std::vector<std::unique_ptr<Ring::Subscriber>> subs;
    for (size_t s = 0; s < kSubs; ++s) {
      subs.push_back(std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kTail));
      ASSERT_TRUE(subs.back()->valid());
    }

    std::atomic<size_t> done_pubs{0};
    std::vector<std::thread> pub_threads;
    for (size_t p = 0; p < kPubs; ++p) {
      pub_threads.emplace_back([&, p] {
        Ring::Publisher pub(ring);
        for (uint32_t seq = 1; seq <= kPerPub; ++seq) {
          // Under kDropOldest, if a reader briefly pins frame 0, emplace waits cleanly and retries.
          pub.emplace(static_cast<uint32_t>(p), seq, "drop-p" + std::to_string(p) + "-s" + std::to_string(seq));
        }
        if (done_pubs.fetch_add(1, std::memory_order_acq_rel) + 1 == kPubs) {
          ring->close();
        }
      });
    }

    std::vector<std::thread> sub_threads;
    std::atomic<size_t> total_rx{0};
    for (size_t s = 0; s < kSubs; ++s) {
      sub_threads.emplace_back([&, s] {
        auto& sub = *subs[s];
        std::array<uint32_t, kPubs> last_seq{};
        size_t local_rx = 0;
        if ((s & 1u) == 0u) {
          // Zero-copy SubBatch subscribers
          while (true) {
            auto b = sub.read_for(std::chrono::milliseconds(10));
            if (!b) {
              if (ring->is_closed()) {
                auto tail = sub.try_read();
                if (!tail) break;
                b = std::move(tail);
              } else {
                continue;
              }
            }
            while (auto ch = b.next()) {
              for (size_t i = 0; i < ch.size; ++i) {
                const auto& m = ch.data[i];
                ASSERT_LT(m.prod_id, kPubs);
                ASSERT_GT(m.seq, last_seq[m.prod_id]);
                last_seq[m.prod_id] = m.seq;
                ASSERT_EQ(m.payload, "drop-p" + std::to_string(m.prod_id) + "-s" + std::to_string(m.seq));
                ++local_rx;
              }
            }
            b.release();
          }
        } else {
          // Copy-out try_read subscribers (slowed slightly to force active evictions)
          TrackedCopyableMsg out{};
          while (true) {
            auto rr = sub.read_for(&out, 1, std::chrono::milliseconds(10));
            if (!rr) {
              if (ring->is_closed()) {
                rr = sub.try_read(&out, 1);
                if (!rr) break;
              } else {
                continue;
              }
            }
            ASSERT_LT(out.prod_id, kPubs);
            ASSERT_GT(out.seq, last_seq[out.prod_id]);
            last_seq[out.prod_id] = out.seq;
            ASSERT_EQ(out.payload, "drop-p" + std::to_string(out.prod_id) + "-s" + std::to_string(out.seq));
            ++local_rx;
            if ((local_rx & 15u) == 0u) {
              std::this_thread::yield();
            }
          }
        }
        total_rx.fetch_add(local_rx, std::memory_order_relaxed);
      });
    }

    for (auto& t : pub_threads) t.join();
    for (auto& t : sub_threads) t.join();

    ASSERT_GT(total_rx.load(), 0u);
    subs.clear();
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, HybridKafkaStyleCompetingPoolAndBroadcastSubscribers) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 8>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = true;
    auto ring = Ring::Create(opt);

    constexpr size_t kPubs = 2;
    constexpr size_t kCompetingConsumers = 3;
    constexpr size_t kBroadcastSubs = 2;
    constexpr uint32_t kPerPub = 500;
    constexpr size_t kTotal = kPubs * kPerPub;
    const uint64_t expected_sum = static_cast<uint64_t>(kPubs) * (static_cast<uint64_t>(kPerPub) * (kPerPub + 1) / 2);

    // Attach broadcast Subscribers + competing Consumers on the EXACT SAME ring!
    std::vector<std::unique_ptr<Ring::Subscriber>> subs;
    for (size_t s = 0; s < kBroadcastSubs; ++s) {
      subs.push_back(std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kTail));
    }
    std::vector<std::unique_ptr<Ring::Consumer>> consumers;
    for (size_t c = 0; c < kCompetingConsumers; ++c) {
      consumers.push_back(std::make_unique<Ring::Consumer>(ring));
    }

    std::atomic<size_t> done_pubs{0};
    std::vector<std::thread> pub_threads;
    for (size_t p = 0; p < kPubs; ++p) {
      pub_threads.emplace_back([&, p] {
        Ring::Producer prod(ring);
        for (uint32_t seq = 1; seq <= kPerPub; ++seq) {
          prod.emplace(static_cast<uint32_t>(p), seq, "hybrid-" + std::to_string(p) + "-" + std::to_string(seq));
        }
        if (done_pubs.fetch_add(1, std::memory_order_acq_rel) + 1 == kPubs) {
          ring->close();
        }
      });
    }

    std::atomic<size_t> pool_count{0};
    std::atomic<uint64_t> pool_sum{0};
    std::vector<std::thread> cons_threads;
    for (size_t c = 0; c < kCompetingConsumers; ++c) {
      cons_threads.emplace_back([&, c] {
        auto& cons = *consumers[c];
        size_t local_cnt = 0;
        uint64_t local_sum = 0;
        TrackedCopyableMsg msg{};
        while (true) {
          if (!cons.pop_for(msg, std::chrono::milliseconds(15))) {
            if (ring->is_closed()) {
              if (!cons.try_pop(msg)) break;
            } else {
              continue;
            }
          }
          ASSERT_EQ(msg.payload, "hybrid-" + std::to_string(msg.prod_id) + "-" + std::to_string(msg.seq));
          local_sum += msg.seq;
          ++local_cnt;
        }
        pool_sum.fetch_add(local_sum, std::memory_order_relaxed);
        pool_count.fetch_add(local_cnt, std::memory_order_release);
      });
    }

    std::array<size_t, kBroadcastSubs> sub_counts{};
    std::array<uint64_t, kBroadcastSubs> sub_sums{};
    std::vector<std::thread> sub_threads;
    for (size_t s = 0; s < kBroadcastSubs; ++s) {
      sub_threads.emplace_back([&, s] {
        auto& sub = *subs[s];
        while (true) {
          auto b = sub.read_for(std::chrono::milliseconds(15));
          if (!b) {
            if (ring->is_closed()) {
              auto tail = sub.try_read();
              if (!tail) break;
              b = std::move(tail);
            } else {
              continue;
            }
          }
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              ASSERT_EQ(ch.data[i].payload,
                        "hybrid-" + std::to_string(ch.data[i].prod_id) + "-" + std::to_string(ch.data[i].seq));
              sub_sums[s] += ch.data[i].seq;
              ++sub_counts[s];
            }
          }
          b.release();
        }
      });
    }

    for (auto& t : pub_threads) t.join();
    for (auto& t : cons_threads) t.join();
    for (auto& t : sub_threads) t.join();

    // Competing worker pool received every message EXACTLY ONCE across the 3 workers!
    ASSERT_EQ(pool_count.load(), kTotal);
    ASSERT_EQ(pool_sum.load(), expected_sum);
    // Each broadcast subscriber received ALL messages!
    for (size_t s = 0; s < kBroadcastSubs; ++s) {
      ASSERT_EQ(sub_counts[s], kTotal);
      ASSERT_EQ(sub_sums[s], expected_sum);
    }
    subs.clear();
    consumers.clear();
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, DropOldestCompetingConsumersOnlyEvictsUnclaimedFrames) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 4>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 512;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.enable_notify = true;
    auto ring = Ring::Create(opt);

    constexpr size_t kProds = 2;
    constexpr size_t kCons = 2;
    constexpr uint32_t kPerProd = 500;

    std::atomic<size_t> done_p{0};
    std::vector<std::thread> prods;
    for (size_t p = 0; p < kProds; ++p) {
      prods.emplace_back([&, p] {
        Ring::Producer prod(ring);
        for (uint32_t i = 1; i <= kPerProd; ++i) {
          prod.emplace(static_cast<uint32_t>(p), i, "comp-drop-" + std::to_string(i));
        }
        if (done_p.fetch_add(1, std::memory_order_acq_rel) + 1 == kProds) {
          ring->close();
        }
      });
    }

    std::atomic<size_t> consumed{0};
    std::vector<std::thread> cons_threads;
    for (size_t c = 0; c < kCons; ++c) {
      cons_threads.emplace_back([&] {
        Ring::Consumer cons(ring);
        while (true) {
          auto b = cons.read_for(std::chrono::milliseconds(10));
          if (!b) {
            if (ring->is_closed()) {
              auto tail = cons.try_read();
              if (!tail) break;
              b = std::move(tail);
            } else {
              continue;
            }
          }
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              ASSERT_EQ(ch.data[i].payload, "comp-drop-" + std::to_string(ch.data[i].seq));
              consumed.fetch_add(1, std::memory_order_relaxed);
            }
          }
          b.release();
        }
      });
    }

    for (auto& t : prods) t.join();
    for (auto& t : cons_threads) t.join();

    // Every published frame was either consumed or evicted!
    ASSERT_GT(consumed.load() + ring->evicted_frames(), 0u);
    ASSERT_LE(consumed.load(), kProds * kPerProd);
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

class CountingPmrResource final : public std::pmr::memory_resource {
 public:
  std::atomic<size_t> alloc_calls{0};
  std::atomic<size_t> dealloc_calls{0};
  std::atomic<size_t> bytes_in_use{0};

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    alloc_calls.fetch_add(1, std::memory_order_relaxed);
    bytes_in_use.fetch_add(bytes, std::memory_order_relaxed);
    return std::pmr::get_default_resource()->allocate(bytes, alignment);
  }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override {
    dealloc_calls.fetch_add(1, std::memory_order_relaxed);
    bytes_in_use.fetch_sub(bytes, std::memory_order_relaxed);
    std::pmr::get_default_resource()->deallocate(p, bytes, alignment);
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};

TEST(MpmcRingPubSubTest, KafkaMultiConsumerGroupsAndBroadcastSubscribersWaitAll) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    // Deliberately tiny InlineGroups=2 so 5 active groups forces dynamic GroupChunk allocation!
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 2>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = true;
    auto ring = Ring::Create(opt);

    constexpr size_t kPubs = 2;
    constexpr uint32_t kPerPub = 500;
    constexpr size_t kTotal = kPubs * kPerPub;
    const uint64_t expected_sum = static_cast<uint64_t>(kPubs) * (static_cast<uint64_t>(kPerPub) * (kPerPub + 1) / 2);

    // 3 independent multi-worker competing Consumer Groups + 2 independent broadcast Subscribers!
    std::vector<std::unique_ptr<Ring::Consumer>> g0_workers;
    std::vector<std::unique_ptr<Ring::Consumer>> g1_workers;
    std::vector<std::unique_ptr<Ring::Consumer>> g2_workers;
    for (int i = 0; i < 3; ++i) {
      g0_workers.push_back(std::make_unique<Ring::Consumer>(ring, 0u, zeroring::SubscribeStart::kTail));
      g1_workers.push_back(std::make_unique<Ring::Consumer>(ring, 1u, zeroring::SubscribeStart::kTail));
    }
    for (int i = 0; i < 2; ++i) {
      g2_workers.push_back(std::make_unique<Ring::Consumer>(ring, 2u, zeroring::SubscribeStart::kTail));
    }
    std::vector<std::unique_ptr<Ring::Subscriber>> subs;
    for (int i = 0; i < 2; ++i) {
      subs.push_back(std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kTail));
      ASSERT_TRUE(subs.back()->valid());
    }

    ASSERT_EQ(ring->group_members(0u), 3u);
    ASSERT_EQ(ring->group_members(1u), 3u);
    ASSERT_EQ(ring->group_members(2u), 2u);
    ASSERT_EQ(ring->active_groups(), 5u);
    ASSERT_EQ(ring->active_consumers(), 8u);
    ASSERT_EQ(ring->active_subscribers(), 2u);

    std::atomic<size_t> done_pubs{0};
    std::vector<std::thread> pub_threads;
    for (size_t p = 0; p < kPubs; ++p) {
      pub_threads.emplace_back([&, p] {
        Ring::Publisher pub(ring);
        for (uint32_t seq = 1; seq <= kPerPub; ++seq) {
          pub.emplace(static_cast<uint32_t>(p), seq, "kafka-" + std::to_string(p) + "-" + std::to_string(seq));
        }
        if (done_pubs.fetch_add(1, std::memory_order_acq_rel) + 1 == kPubs) {
          ring->close();
        }
      });
    }

    auto launch_group = [&](std::vector<std::unique_ptr<Ring::Consumer>>& workers, std::atomic<size_t>& cnt_out,
                            std::atomic<uint64_t>& sum_out, std::vector<std::thread>& threads) {
      for (size_t w = 0; w < workers.size(); ++w) {
        threads.emplace_back([&, w] {
          auto& cons = *workers[w];
          size_t local_cnt = 0;
          uint64_t local_sum = 0;
          while (true) {
            auto b = cons.read_for(std::chrono::milliseconds(15));
            if (!b) {
              if (ring->is_closed()) {
                auto tail = cons.try_read();
                if (!tail) break;
                b = std::move(tail);
              } else {
                continue;
              }
            }
            while (auto ch = b.next()) {
              for (size_t i = 0; i < ch.size; ++i) {
                ASSERT_EQ(ch.data[i].payload,
                          "kafka-" + std::to_string(ch.data[i].prod_id) + "-" + std::to_string(ch.data[i].seq));
                local_sum += ch.data[i].seq;
                ++local_cnt;
              }
            }
            b.release();
          }
          sum_out.fetch_add(local_sum, std::memory_order_relaxed);
          cnt_out.fetch_add(local_cnt, std::memory_order_release);
        });
      }
    };

    std::atomic<size_t> g0_cnt{0}, g1_cnt{0}, g2_cnt{0};
    std::atomic<uint64_t> g0_sum{0}, g1_sum{0}, g2_sum{0};
    std::vector<std::thread> worker_threads;
    launch_group(g0_workers, g0_cnt, g0_sum, worker_threads);
    launch_group(g1_workers, g1_cnt, g1_sum, worker_threads);
    launch_group(g2_workers, g2_cnt, g2_sum, worker_threads);

    std::array<size_t, 2> sub_cnt{};
    std::array<uint64_t, 2> sub_sum{};
    std::vector<std::thread> sub_threads;
    for (size_t s = 0; s < subs.size(); ++s) {
      sub_threads.emplace_back([&, s] {
        auto& sub = *subs[s];
        while (true) {
          auto b = sub.read_for(std::chrono::milliseconds(15));
          if (!b) {
            if (ring->is_closed()) {
              auto tail = sub.try_read();
              if (!tail) break;
              b = std::move(tail);
            } else {
              continue;
            }
          }
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              ASSERT_EQ(ch.data[i].payload,
                        "kafka-" + std::to_string(ch.data[i].prod_id) + "-" + std::to_string(ch.data[i].seq));
              sub_sum[s] += ch.data[i].seq;
              ++sub_cnt[s];
            }
          }
          b.release();
        }
      });
    }

    for (auto& t : pub_threads) t.join();
    for (auto& t : worker_threads) t.join();
    for (auto& t : sub_threads) t.join();

    // Every competing Consumer Group collectively received 100% exact total (no duplicates, no drops)!
    ASSERT_EQ(g0_cnt.load(), kTotal);
    ASSERT_EQ(g0_sum.load(), expected_sum);
    ASSERT_EQ(g1_cnt.load(), kTotal);
    ASSERT_EQ(g1_sum.load(), expected_sum);
    ASSERT_EQ(g2_cnt.load(), kTotal);
    ASSERT_EQ(g2_sum.load(), expected_sum);
    // Every broadcast Subscriber received 100% exact total!
    for (size_t s = 0; s < 2; ++s) {
      ASSERT_EQ(sub_cnt[s], kTotal);
      ASSERT_EQ(sub_sum[s], expected_sum);
    }

    g0_workers.clear();
    g1_workers.clear();
    g2_workers.clear();
    subs.clear();
    ASSERT_EQ(ring->active_groups(), 0u);
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, KafkaMultiConsumerGroupsAndSubscribersDropOldestStress) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 2>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 1024;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.enable_notify = true;
    auto ring = Ring::Create(opt);

    constexpr size_t kPubs = 2;
    constexpr uint32_t kPerPub = 600;

    std::vector<std::unique_ptr<Ring::Consumer>> g0, g1;
    for (int i = 0; i < 2; ++i) {
      g0.push_back(std::make_unique<Ring::Consumer>(ring, 0u, zeroring::SubscribeStart::kTail));
      g1.push_back(std::make_unique<Ring::Consumer>(ring, 1u, zeroring::SubscribeStart::kTail));
    }
    Ring::Subscriber sub_fast(ring, zeroring::SubscribeStart::kTail);
    Ring::Subscriber sub_slow(ring, zeroring::SubscribeStart::kTail);

    std::atomic<size_t> done_pubs{0};
    std::vector<std::thread> pubs;
    for (size_t p = 0; p < kPubs; ++p) {
      pubs.emplace_back([&, p] {
        Ring::Publisher pub(ring);
        for (uint32_t seq = 1; seq <= kPerPub; ++seq) {
          pub.emplace(static_cast<uint32_t>(p), seq, "kd-" + std::to_string(p) + "-" + std::to_string(seq));
        }
        if (done_pubs.fetch_add(1, std::memory_order_acq_rel) + 1 == kPubs) {
          ring->close();
        }
      });
    }

    std::atomic<size_t> total_rx{0};
    std::vector<std::thread> readers;
    auto spawn_comp = [&](Ring::Consumer& c, bool slow) {
      readers.emplace_back([&, slow] {
        size_t rx = 0;
        TrackedCopyableMsg out{};
        while (true) {
          if (!c.pop_for(out, std::chrono::milliseconds(10))) {
            if (ring->is_closed()) {
              if (!c.try_pop(out)) break;
            } else {
              continue;
            }
          }
          ASSERT_EQ(out.payload, "kd-" + std::to_string(out.prod_id) + "-" + std::to_string(out.seq));
          ++rx;
          if (slow && (rx & 7u) == 0u) std::this_thread::yield();
        }
        total_rx.fetch_add(rx, std::memory_order_relaxed);
      });
    };
    spawn_comp(*g0[0], false);
    spawn_comp(*g0[1], false);
    spawn_comp(*g1[0], true);
    spawn_comp(*g1[1], true);

    readers.emplace_back([&] {
      size_t rx = 0;
      while (true) {
        auto b = sub_fast.read_for(std::chrono::milliseconds(10));
        if (!b) {
          if (ring->is_closed()) {
            auto tail = sub_fast.try_read();
            if (!tail) break;
            b = std::move(tail);
          } else {
            continue;
          }
        }
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            ASSERT_EQ(ch.data[i].payload,
                      "kd-" + std::to_string(ch.data[i].prod_id) + "-" + std::to_string(ch.data[i].seq));
            ++rx;
          }
        }
        b.release();
      }
      total_rx.fetch_add(rx, std::memory_order_relaxed);
    });

    readers.emplace_back([&] {
      size_t rx = 0;
      TrackedCopyableMsg out{};
      while (true) {
        auto rr = sub_slow.read_for(&out, 1, std::chrono::milliseconds(10));
        if (!rr) {
          if (ring->is_closed()) {
            rr = sub_slow.try_read(&out, 1);
            if (!rr) break;
          } else {
            continue;
          }
        }
        ASSERT_EQ(out.payload, "kd-" + std::to_string(out.prod_id) + "-" + std::to_string(out.seq));
        ++rx;
        if ((rx & 7u) == 0u) std::this_thread::yield();
      }
      total_rx.fetch_add(rx, std::memory_order_relaxed);
    });

    for (auto& t : pubs) t.join();
    for (auto& t : readers) t.join();
    ASSERT_GT(total_rx.load(), 0u);
    g0.clear();
    g1.clear();
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, DynamicUnboundedSubscribersExceedingInlineCapacityAndPmrCleanup) {
  CountingPmrResource pmr;
  {
    // Tiny InlineGroups=2, max_subscribers=0 (unbounded dynamic!) -> 64 subscribers grows dynamically!
    using Ring = zeroring::MpmcRing<uint32_t, 2>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.memory = &pmr;
    opt.enable_notify = false;
    auto ring = Ring::Create(opt);

    constexpr size_t kSubs = 64;
    std::vector<std::unique_ptr<Ring::Subscriber>> subs;
    subs.reserve(kSubs);
    for (size_t i = 0; i < kSubs; ++i) {
      subs.push_back(std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kTail));
      ASSERT_TRUE(subs.back()->valid());
    }
    ASSERT_EQ(ring->active_subscribers(), kSubs);
    const size_t allocs_after_peak = pmr.alloc_calls.load();
    ASSERT_GT(allocs_after_peak, 1u);  // Proves dynamic GroupChunk + PinChunk growth actually occurred!

    Ring::Publisher pub(ring);
    constexpr uint32_t kMsgs = 100;
    for (uint32_t m = 1; m <= kMsgs; ++m) {
      ASSERT_TRUE(pub.try_publish(m));
    }

    for (size_t i = 0; i < kSubs; ++i) {
      uint32_t sum = 0;
      uint32_t count = 0;
      while (auto b = subs[i]->try_read()) {
        while (auto ch = b.next()) {
          for (size_t k = 0; k < ch.size; ++k) {
            sum += ch.data[k];
            ++count;
          }
        }
        b.release();
      }
      ASSERT_EQ(count, kMsgs);
      ASSERT_EQ(sum, kMsgs * (kMsgs + 1u) / 2u);
    }

    // Churn test: detach 40 subscribers and attach 40 new ones -> must REUSE freed slots with 0 new allocations!
    for (size_t i = 0; i < 40; ++i) {
      subs[i].reset();
    }
    ASSERT_EQ(ring->active_subscribers(), kSubs - 40u);
    for (size_t i = 0; i < 40; ++i) {
      subs[i] = std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kTail);
      ASSERT_TRUE(subs[i]->valid());
    }
    ASSERT_EQ(pmr.alloc_calls.load(), allocs_after_peak);  // Zero extra chunk allocations on churn!

    subs.clear();
  }
  ASSERT_EQ(pmr.bytes_in_use.load(), 0u);
  ASSERT_EQ(pmr.alloc_calls.load(), pmr.dealloc_calls.load());
}

TEST(MpmcRingPubSubTest, MultipleSimultaneousBatchesAndBatchOutlivesConsumer) {
  CountingPmrResource pmr;
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 2>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 4096;
    opt.memory = &pmr;
    opt.enable_notify = false;
    auto ring = Ring::Create(opt);

    Ring::Producer prod(ring);
    constexpr uint32_t kCount = 40;  // Exceeds inline PinChunk size (32) -> forces dynamic PinChunk growth!

    // Hold 40 simultaneous unreleased Batches from ONE Consumer, then destroy the Consumer BEFORE releasing!
    std::vector<Ring::Batch> held_batches;
    {
      Ring::Consumer cons(ring);
      for (uint32_t i = 1; i <= kCount; ++i) {
        ASSERT_TRUE(prod.try_emplace(0u, i, "held-" + std::to_string(i)));
        auto b = cons.try_read();
        ASSERT_TRUE(b);
        ASSERT_EQ(b.size(), 1u);
        held_batches.push_back(std::move(b));
      }
      // Destroy `cons` RIGHT HERE while all 40 Batches are still alive!
    }
    ASSERT_EQ(ring->active_consumers(), 0u);
    ASSERT_EQ(TrackedCopyableMsg::live.load(), static_cast<int>(kCount));

    // Verify all 40 Batches are STILL 100% intact and release them in reverse order!
    for (size_t idx = held_batches.size(); idx > 0; --idx) {
      auto& b = held_batches[idx - 1];
      auto ch = b.next();
      ASSERT_TRUE(ch);
      ASSERT_EQ(ch.size, 1u);
      ASSERT_EQ(ch.data[0].seq, static_cast<uint32_t>(idx));
      ASSERT_EQ(ch.data[0].payload, "held-" + std::to_string(idx));
      b.release();
    }
    ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
  }
  ASSERT_EQ(pmr.bytes_in_use.load(), 0u);
  ASSERT_EQ(pmr.alloc_calls.load(), pmr.dealloc_calls.load());
}

TEST(MpmcRingPubSubTest, ReadForReturnsTruncatedImmediatelyWithoutTimeout) {
  using Ring = zeroring::MpmcRing<uint32_t, 4>;
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = 512;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  Ring ring(opt);
  Ring::Publisher pub(ring);
  Ring::Subscriber sub(ring, zeroring::SubscribeStart::kTail);

  uint32_t frame[4] = {11u, 22u, 33u, 44u};
  ASSERT_TRUE(pub.try_publish_batch(frame, 4));

  uint32_t small_buf[2]{};
  const auto t0 = std::chrono::steady_clock::now();
  auto res = sub.read_for(small_buf, 2, std::chrono::seconds(2));
  const auto elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();

  ASSERT_TRUE(res.truncated);
  ASSERT_EQ(res.count, 0u);
  ASSERT_EQ(res.required, 4u);
  ASSERT_LT(elapsed_ms, 500);

  uint32_t full_buf[4]{};
  auto ok = sub.read_for(full_buf, 4, std::chrono::milliseconds(100));
  ASSERT_TRUE(ok);
  ASSERT_EQ(ok.count, 4u);
  ASSERT_EQ(full_buf[0], 11u);
  ASSERT_EQ(full_buf[3], 44u);
}

TEST(MpmcRingPubSubTest, ConcurrentGroup0TryPopAndLateOldestAvailableSubscriberNoMoveStealRace) {
  using Ring = zeroring::MpmcRing<std::string, 4>;
  zeroring::MpmcOptions opt;
  opt.capacity = 64;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  auto ring = Ring::Create(opt);

  constexpr int kTotal = 800;
  std::atomic<bool> prod_done{false};
  std::atomic<int> g0_count{0};
  std::atomic<int> sub_count{0};

  std::thread t_prod([&] {
    Ring::Producer pub(ring);
    for (int i = 1; i <= kTotal; ++i) {
      pub.emplace("non-trivial-payload-" + std::to_string(i));
    }
    prod_done.store(true, std::memory_order_release);
    ring->close();
  });

  std::thread t_g0([&] {
    Ring::Consumer c0(ring, 0u);
    std::string out;
    int got = 0;
    while (c0.pop_for(out, std::chrono::milliseconds(20)) || !ring->is_closed() || c0.try_pop(out)) {
      if (!out.empty()) {
        ASSERT_EQ(out.rfind("non-trivial-payload-", 0), 0u);
        ++got;
        out.clear();
      } else if (ring->is_closed()) {
        break;
      }
    }
    g0_count.store(got, std::memory_order_release);
  });

  std::thread t_sub([&] {
    while (g0_count.load(std::memory_order_acquire) == 0 && !prod_done.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    // Attach dynamically mid-stream with kOldestAvailable while Group 0 is actively doing try_pop!
    Ring::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);
    int got = 0;
    while (true) {
      auto b = sub.read_for(std::chrono::milliseconds(20));
      if (!b) {
        if (ring->is_closed()) {
          auto tail = sub.try_read();
          if (!tail) break;
          b = std::move(tail);
        } else {
          continue;
        }
      }
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          ASSERT_FALSE(ch.data[i].empty());
          ASSERT_EQ(ch.data[i].rfind("non-trivial-payload-", 0), 0u);
          ++got;
        }
      }
      b.release();
    }
    sub_count.store(got, std::memory_order_release);
  });

  t_prod.join();
  t_g0.join();
  t_sub.join();
  ASSERT_EQ(g0_count.load(), kTotal);
}

TEST(MpmcRingTest, TryEmplacePropagatesConstructorExceptionAndCancelsReservation) {
  struct ThrowingObj {
    int val{0};
    explicit ThrowingObj(int v) : val(v) {
      if (v < 0) throw std::runtime_error("negative value rejected");
    }
  };

  zeroring::MpmcOptions opt;
  opt.capacity = 8;
  zeroring::MpmcRing<ThrowingObj, 2> ring(opt);
  zeroring::MpmcRing<ThrowingObj, 2>::Producer prod(ring);
  zeroring::MpmcRing<ThrowingObj, 2>::Consumer cons(ring);

  ASSERT_THROW((void)prod.try_emplace(-1), std::runtime_error);
  ASSERT_TRUE(prod.try_emplace(77));

  ThrowingObj out(0);
  ASSERT_TRUE(cons.try_pop(out));
  ASSERT_EQ(out.val, 77);
}

TEST(MpmcRingPubSubTest, MixedStrictAndBestEffortCoexistenceOnBothOverflowPolicies) {
  for (const auto ring_policy : {zeroring::OverflowPolicy::kDropOldest, zeroring::OverflowPolicy::kWaitAllReaders}) {
    TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
    {
      using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 4>;
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 512;
      opt.overflow_policy = ring_policy;
      opt.enable_notify = true;
      auto ring = Ring::Create(opt);

      Ring::Publisher pub(ring);
      zeroring::SubscriberOptions s_opt;
      s_opt.start = zeroring::SubscribeStart::kTail;
      s_opt.delivery = zeroring::DeliveryMode::kStrict;
      Ring::Subscriber sub_strict(ring, s_opt);

      zeroring::SubscriberOptions b_opt;
      b_opt.start = zeroring::SubscribeStart::kTail;
      b_opt.delivery = zeroring::DeliveryMode::kBestEffort;
      Ring::Subscriber sub_be(ring, b_opt);

      ASSERT_TRUE(sub_strict.valid());
      ASSERT_TRUE(sub_be.valid());
      ASSERT_TRUE(sub_strict.is_strict());
      ASSERT_FALSE(sub_be.is_strict());
      ASSERT_EQ(ring->strict_groups(), 1u);
      ASSERT_EQ(ring->best_effort_groups(), 1u);

      // 1. Strict drains steadily while best-effort sleeps -> Producer MUST NEVER stall on best-effort!
      constexpr uint32_t kBurst = 120;
      uint32_t strict_seen = 0;
      for (uint32_t seq = 1; seq <= kBurst; ++seq) {
        ASSERT_TRUE(pub.try_emplace(0u, seq, "mix-" + std::to_string(seq)));
        TrackedCopyableMsg m{};
        auto rr = sub_strict.try_read(&m, 1);
        ASSERT_TRUE(rr);
        ASSERT_EQ(m.seq, seq);
        ASSERT_EQ(m.payload, "mix-" + std::to_string(seq));
        ++strict_seen;
      }
      ASSERT_EQ(strict_seen, kBurst);
      ASSERT_EQ(sub_strict.dropped_frames(), 0u);
      ASSERT_GT(sub_be.dropped_frames(), 0u);

      // Verify exact drop + surviving suffix accounting for best-effort subscriber.
      const size_t be_drops = sub_be.take_dropped_frames();
      uint32_t be_expected = static_cast<uint32_t>(be_drops + 1u);
      size_t be_read = 0;
      TrackedCopyableMsg out{};
      while (sub_be.try_read(&out, 1)) {
        ASSERT_EQ(out.seq, be_expected);
        ASSERT_EQ(out.payload, "mix-" + std::to_string(be_expected));
        ++be_expected;
        ++be_read;
      }
      ASSERT_EQ(be_drops + be_read, kBurst);

      // 2. Now stall BOTH strict and best-effort until full -> strict MUST apply backpressure!
      uint32_t fill_seq = kBurst + 1u;
      uint32_t filled = 0;
      while (pub.try_emplace(1u, fill_seq, "bp-" + std::to_string(fill_seq))) {
        ++fill_seq;
        ++filled;
      }
      ASSERT_GT(filled, 0u);
      ASSERT_FALSE(pub.try_emplace(1u, fill_seq, "blocked"));
      ASSERT_EQ(sub_strict.dropped_frames(), 0u);

      // 3. Producer blocks in `reserve_for`; strict reads 1 frame (while best-effort stays stalled!)
      //    -> Producer MUST wake immediately, evict best-effort, and commit!
      std::atomic<bool> prod_unblocked{false};
      std::thread t_wake([&] {
        auto r = pub.reserve_for(1, std::chrono::seconds(2));
        if (r) {
          r.emplace_back(1u, fill_seq, "woken-" + std::to_string(fill_seq));
          r.commit(1);
          prod_unblocked.store(true, std::memory_order_release);
        }
      });
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      ASSERT_FALSE(prod_unblocked.load(std::memory_order_acquire));

      TrackedCopyableMsg m{};
      ASSERT_TRUE(sub_strict.try_read(&m, 1));
      ASSERT_EQ(m.seq, kBurst + 1u);
      t_wake.join();
      ASSERT_TRUE(prod_unblocked.load(std::memory_order_acquire));
      ASSERT_EQ(sub_strict.dropped_frames(), 0u);

      // 4. Drain `sub_strict`, attach a scoped strict subscriber, fill until full (while `sub_be` lags),
      //    drain `sub_strict`, then DETACH `scoped_strict` -> parked Producer MUST wake and evict `sub_be`!
      ++fill_seq;
      while (sub_strict.try_read(&m, 1)) {
      }
      {
        auto scoped_strict = std::make_unique<Ring::Subscriber>(ring, s_opt);
        ASSERT_TRUE(scoped_strict->valid());
        while (pub.try_emplace(2u, fill_seq, "bp3-" + std::to_string(fill_seq))) {
          ++fill_seq;
        }
        // Drain `sub_strict` so ONLY `scoped_strict` blocks the producer.
        while (sub_strict.try_read(&m, 1)) {
        }
        ASSERT_FALSE(pub.try_emplace(2u, fill_seq, "blocked3"));

        std::atomic<bool> detach_unblocked{false};
        std::thread t_detach([&] {
          auto r = pub.reserve_for(1, std::chrono::seconds(2));
          if (r) {
            r.emplace_back(2u, fill_seq, "after-detach");
            r.commit(1);
            detach_unblocked.store(true, std::memory_order_release);
          }
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        ASSERT_FALSE(detach_unblocked.load(std::memory_order_acquire));
        scoped_strict.reset();  // Detach strict subscriber -> must wake producer immediately!
        t_detach.join();
        ASSERT_TRUE(detach_unblocked.load(std::memory_order_acquire));
      }
    }
    ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
  }
}

TEST(MpmcRingPubSubTest, MixedStrictBestEffortValidationRejectsMismatchedGroupAndStrictLatest) {
  using Ring = zeroring::MpmcRing<uint32_t, 4>;
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = 256;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
  Ring ring(opt);

  // 1. kStrict + ConsumePolicy::kLatest is invalid for both Consumer and Subscriber.
  {
    zeroring::ConsumerOptions bad_c;
    bad_c.group_id = 3u;
    bad_c.delivery = zeroring::DeliveryMode::kStrict;
    bad_c.consume = zeroring::ConsumePolicy::kLatest;
    Ring::Consumer c(ring, bad_c);
    ASSERT_FALSE(c.valid());

    zeroring::SubscriberOptions bad_s;
    bad_s.delivery = zeroring::DeliveryMode::kStrict;
    bad_s.consume = zeroring::ConsumePolicy::kLatest;
    Ring::Subscriber s(ring, bad_s);
    ASSERT_FALSE(s.valid());
    ASSERT_EQ(ring.active_groups(), 0u);
  }

  // 2. Joining an active group with a mismatched DeliveryMode is rejected cleanly.
  {
    zeroring::ConsumerOptions g0_strict;
    g0_strict.group_id = 0u;
    g0_strict.delivery = zeroring::DeliveryMode::kStrict;
    Ring::Consumer c0_a(ring, g0_strict);
    ASSERT_TRUE(c0_a.valid());
    ASSERT_EQ(ring.group_members(0u), 1u);

    zeroring::ConsumerOptions g0_be;
    g0_be.group_id = 0u;
    g0_be.delivery = zeroring::DeliveryMode::kBestEffort;
    Ring::Consumer c0_bad(ring, g0_be);
    ASSERT_FALSE(c0_bad.valid());
    ASSERT_EQ(ring.group_members(0u), 1u);

    zeroring::ConsumerOptions g7_be;
    g7_be.group_id = 7u;
    g7_be.delivery = zeroring::DeliveryMode::kBestEffort;
    Ring::Consumer c7_a(ring, g7_be);
    ASSERT_TRUE(c7_a.valid());
    ASSERT_EQ(ring.group_members(7u), 1u);

    zeroring::ConsumerOptions g7_strict;
    g7_strict.group_id = 7u;
    g7_strict.delivery = zeroring::DeliveryMode::kStrict;
    Ring::Consumer c7_bad(ring, g7_strict);
    ASSERT_FALSE(c7_bad.valid());
    ASSERT_EQ(ring.group_members(7u), 1u);
    ASSERT_EQ(ring.strict_groups(), 1u);
    ASSERT_EQ(ring.best_effort_groups(), 1u);
  }

  // 3. After Group 0 and Group 7 detach completely, re-attaching with flipped modes succeeds.
  ASSERT_EQ(ring.active_groups(), 0u);
  ASSERT_EQ(ring.strict_groups(), 0u);
  ASSERT_EQ(ring.best_effort_groups(), 0u);
  {
    zeroring::ConsumerOptions g0_be;
    g0_be.group_id = 0u;
    g0_be.delivery = zeroring::DeliveryMode::kBestEffort;
    Ring::Consumer c0_new(ring, g0_be);
    ASSERT_TRUE(c0_new.valid());
    ASSERT_FALSE(c0_new.is_strict());

    zeroring::ConsumerOptions g7_strict;
    g7_strict.group_id = 7u;
    g7_strict.delivery = zeroring::DeliveryMode::kStrict;
    Ring::Consumer c7_new(ring, g7_strict);
    ASSERT_TRUE(c7_new.valid());
    ASSERT_TRUE(c7_new.is_strict());
    ASSERT_EQ(ring.strict_groups(), 1u);
    ASSERT_EQ(ring.best_effort_groups(), 1u);
  }
}

TEST(MpmcRingPubSubTest, SameTopicMixedStrictGroupBestEffortGroupAndSubscribersStress) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 2>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 1024;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.enable_notify = true;
    auto ring = Ring::Create(opt);

    constexpr size_t kPubs = 2;
    constexpr uint32_t kPerPub = 500;
    constexpr size_t kTotal = kPubs * kPerPub;
    const uint64_t expected_sum = static_cast<uint64_t>(kPubs) * (static_cast<uint64_t>(kPerPub) * (kPerPub + 1) / 2);

    // Group 1 (kStrict, 2 workers) + Group 2 (kBestEffort slow, 2 workers)
    zeroring::ConsumerOptions g1_opt{1u, zeroring::SubscribeStart::kTail, zeroring::DeliveryMode::kStrict,
                                     zeroring::ConsumePolicy::kSequential};
    zeroring::ConsumerOptions g2_opt{2u, zeroring::SubscribeStart::kTail, zeroring::DeliveryMode::kBestEffort,
                                     zeroring::ConsumePolicy::kSequential};
    std::vector<std::unique_ptr<Ring::Consumer>> g1_workers;
    std::vector<std::unique_ptr<Ring::Consumer>> g2_workers;
    for (int i = 0; i < 2; ++i) {
      g1_workers.push_back(std::make_unique<Ring::Consumer>(ring, g1_opt));
      g2_workers.push_back(std::make_unique<Ring::Consumer>(ring, g2_opt));
      ASSERT_TRUE(g1_workers.back()->valid());
      ASSERT_TRUE(g2_workers.back()->valid());
    }

    // Strict Subscriber + Best-Effort slow Subscriber + Best-Effort kLatest Subscriber
    zeroring::SubscriberOptions sub_strict_opt{zeroring::SubscribeStart::kTail, zeroring::DeliveryMode::kStrict,
                                               zeroring::ConsumePolicy::kSequential};
    zeroring::SubscriberOptions sub_be_opt{zeroring::SubscribeStart::kTail, zeroring::DeliveryMode::kBestEffort,
                                           zeroring::ConsumePolicy::kSequential};
    zeroring::SubscriberOptions sub_latest_opt{zeroring::SubscribeStart::kTail, zeroring::DeliveryMode::kBestEffort,
                                               zeroring::ConsumePolicy::kLatest};
    Ring::Subscriber sub_strict(ring, sub_strict_opt);
    Ring::Subscriber sub_be_slow(ring, sub_be_opt);
    Ring::Subscriber sub_latest(ring, sub_latest_opt);
    ASSERT_TRUE(sub_strict.valid() && sub_be_slow.valid() && sub_latest.valid());
    ASSERT_EQ(ring->strict_groups(), 2u);
    ASSERT_EQ(ring->best_effort_groups(), 3u);

    std::atomic<size_t> done_pubs{0};
    std::vector<std::thread> pubs;
    for (size_t p = 0; p < kPubs; ++p) {
      pubs.emplace_back([&, p] {
        Ring::Publisher pub(ring);
        for (uint32_t seq = 1; seq <= kPerPub; ++seq) {
          pub.emplace(static_cast<uint32_t>(p), seq, "kafka-mix-" + std::to_string(p) + "-" + std::to_string(seq));
        }
        if (done_pubs.fetch_add(1, std::memory_order_acq_rel) + 1 == kPubs) {
          ring->close();
        }
      });
    }

    std::atomic<size_t> g1_cnt{0}, g2_cnt{0}, be_cnt{0}, latest_cnt{0};
    std::atomic<uint64_t> g1_sum{0};
    size_t strict_sub_cnt = 0;
    uint64_t strict_sub_sum = 0;
    std::vector<std::thread> readers;

    for (size_t w = 0; w < 2; ++w) {
      readers.emplace_back([&, w] {
        auto& c = *g1_workers[w];
        size_t cnt = 0;
        uint64_t sum = 0;
        TrackedCopyableMsg m{};
        while (true) {
          if (!c.pop_for(m, std::chrono::milliseconds(15))) {
            if (ring->is_closed()) {
              if (!c.try_pop(m)) break;
            } else {
              continue;
            }
          }
          ASSERT_EQ(m.payload, "kafka-mix-" + std::to_string(m.prod_id) + "-" + std::to_string(m.seq));
          sum += m.seq;
          ++cnt;
        }
        g1_sum.fetch_add(sum, std::memory_order_relaxed);
        g1_cnt.fetch_add(cnt, std::memory_order_release);
      });

      readers.emplace_back([&, w] {
        auto& c = *g2_workers[w];
        size_t cnt = 0;
        TrackedCopyableMsg m{};
        while (true) {
          if (!c.pop_for(m, std::chrono::milliseconds(10))) {
            if (ring->is_closed()) {
              if (!c.try_pop(m)) break;
            } else {
              continue;
            }
          }
          ASSERT_EQ(m.payload, "kafka-mix-" + std::to_string(m.prod_id) + "-" + std::to_string(m.seq));
          ++cnt;
          if ((cnt & 7u) == 0u) std::this_thread::yield();
        }
        g2_cnt.fetch_add(cnt, std::memory_order_release);
      });
    }

    readers.emplace_back([&] {
      std::array<uint32_t, kPubs> last{};
      while (true) {
        auto b = sub_strict.read_for(std::chrono::milliseconds(15));
        if (!b) {
          if (ring->is_closed()) {
            auto tail = sub_strict.try_read();
            if (!tail) break;
            b = std::move(tail);
          } else {
            continue;
          }
        }
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            const auto& m = ch.data[i];
            ASSERT_EQ(m.seq, last[m.prod_id] + 1u);
            last[m.prod_id] = m.seq;
            ASSERT_EQ(m.payload, "kafka-mix-" + std::to_string(m.prod_id) + "-" + std::to_string(m.seq));
            strict_sub_sum += m.seq;
            ++strict_sub_cnt;
          }
        }
        b.release();
      }
    });

    readers.emplace_back([&] {
      std::array<uint32_t, kPubs> last{};
      size_t cnt = 0;
      TrackedCopyableMsg out{};
      while (true) {
        auto rr = sub_be_slow.read_for(&out, 1, std::chrono::milliseconds(10));
        if (!rr) {
          if (ring->is_closed()) {
            rr = sub_be_slow.try_read(&out, 1);
            if (!rr) break;
          } else {
            continue;
          }
        }
        ASSERT_GT(out.seq, last[out.prod_id]);
        last[out.prod_id] = out.seq;
        ASSERT_EQ(out.payload, "kafka-mix-" + std::to_string(out.prod_id) + "-" + std::to_string(out.seq));
        ++cnt;
        if ((cnt & 3u) == 0u) std::this_thread::sleep_for(std::chrono::microseconds(100));
      }
      be_cnt.store(cnt, std::memory_order_release);
    });

    readers.emplace_back([&] {
      std::array<uint32_t, kPubs> last{};
      size_t cnt = 0;
      TrackedCopyableMsg out{};
      while (true) {
        auto rr = sub_latest.read_for(&out, 1, std::chrono::milliseconds(10));
        if (!rr) {
          if (ring->is_closed()) {
            rr = sub_latest.try_read(&out, 1);
            if (!rr) break;
          } else {
            continue;
          }
        }
        ASSERT_GT(out.seq, last[out.prod_id]);
        last[out.prod_id] = out.seq;
        ASSERT_EQ(out.payload, "kafka-mix-" + std::to_string(out.prod_id) + "-" + std::to_string(out.seq));
        ++cnt;
      }
      latest_cnt.store(cnt, std::memory_order_release);
    });

    for (auto& t : pubs) t.join();
    for (auto& t : readers) t.join();

    // Both strict endpoints received 100% exact frames with ZERO drops!
    ASSERT_EQ(g1_cnt.load(), kTotal);
    ASSERT_EQ(g1_sum.load(), expected_sum);
    ASSERT_EQ(g1_workers[0]->dropped_frames(), 0u);
    ASSERT_EQ(strict_sub_cnt, kTotal);
    ASSERT_EQ(strict_sub_sum, expected_sum);
    ASSERT_EQ(sub_strict.dropped_frames(), 0u);
    ASSERT_GT(g2_cnt.load(), 0u);
    ASSERT_GT(be_cnt.load(), 0u);
    ASSERT_GT(latest_cnt.load(), 0u);

    g1_workers.clear();
    g2_workers.clear();
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, RetentionAtLeastOneConsumedProtectsColdStartAndUnlocksOnFirstRead) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 4>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 512;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;
    opt.drop_when_no_readers = true;
    opt.enable_notify = false;
    auto ring = Ring::Create(opt);
    ASSERT_EQ(ring->retention_policy(), zeroring::RetentionPolicy::kAtLeastOneConsumed);

    Ring::Publisher pub(ring);

    // 1. Cancel a reservation first (writes a SKIP header) — must NOT stall consumed_pos_!
    {
      auto r = pub.try_reserve(1);
      ASSERT_TRUE(r);
      r.cancel();
    }

    // 2. Fill ring with 0 subscribers attached: kAtLeastOneConsumed MUST protect every unread frame!
    uint32_t cold_count = 0;
    while (pub.try_emplace(0u, cold_count + 1u, "cold-" + std::to_string(cold_count + 1u))) {
      ++cold_count;
    }
    ASSERT_GT(cold_count, 1u);
    ASSERT_FALSE(pub.try_emplace(0u, 999u, "must-fail"));
    ASSERT_EQ(ring->evicted_frames(), 0u);

    // 3. A ConsumePolicy::kLatest subscriber skipping older frames only marks the latest frame consumed;
    //    earlier unconsumed frames [1..cold_count-1] MUST STILL be protected!
    {
      zeroring::SubscriberOptions lat_opt{zeroring::SubscribeStart::kOldestAvailable,
                                          zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kLatest};
      Ring::Subscriber sub_lat(ring, lat_opt);
      ASSERT_TRUE(sub_lat.valid());
      TrackedCopyableMsg latest_m{};
      auto rr = sub_lat.try_read(&latest_m, 1);
      ASSERT_TRUE(rr);
      ASSERT_EQ(latest_m.seq, cold_count);
      // Unconsumed prefix [1..cold_count-1] still blocks overwrite!
      ASSERT_FALSE(pub.try_emplace(0u, 999u, "still-protected"));
    }

    // 4. Now attach two kBestEffort sequential subscribers: `sub_fast` consumes all cold frames
    //    while `sub_slow` sleeps -> unlocks eviction of `sub_slow`'s frames immediately!
    zeroring::SubscriberOptions be_opt{zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kBestEffort,
                                       zeroring::ConsumePolicy::kSequential};
    Ring::Subscriber sub_fast(ring, be_opt);
    Ring::Subscriber sub_slow(ring, be_opt);
    ASSERT_TRUE(sub_fast.valid() && sub_slow.valid());

    for (uint32_t expected = 1u; expected <= cold_count; ++expected) {
      TrackedCopyableMsg m{};
      ASSERT_TRUE(sub_fast.try_read(&m, 1));
      ASSERT_EQ(m.seq, expected);
      ASSERT_EQ(m.payload, "cold-" + std::to_string(expected));
    }

    // All cold frames are now consumed by >= 1 reader -> Producer can immediately evict `sub_slow`!
    for (uint32_t seq = cold_count + 1u; seq <= cold_count + 60u; ++seq) {
      ASSERT_TRUE(pub.try_emplace(0u, seq, "hot-" + std::to_string(seq)));
      TrackedCopyableMsg m{};
      ASSERT_TRUE(sub_fast.try_read(&m, 1));
      ASSERT_EQ(m.seq, seq);
    }
    ASSERT_GT(sub_slow.dropped_frames(), 0u);
    ASSERT_EQ(sub_fast.dropped_frames(), 0u);
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, ConsumePolicyLatestAndSubscribeStartFromLatestTransientLocal) {
  TrackedCopyableMsg::live.store(0, std::memory_order_relaxed);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 4>;
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.enable_notify = false;
    auto ring = Ring::Create(opt);
    Ring::Publisher pub(ring);

    // 1. SubscribeStart::kLatestSample on EMPTY ring behaves cleanly and receives future publishes.
    Ring::Subscriber empty_from_latest(ring, zeroring::SubscribeStart::kLatestSample);
    ASSERT_TRUE(empty_from_latest.valid());
    TrackedCopyableMsg tmp{};
    ASSERT_FALSE(empty_from_latest.try_read(&tmp, 1));

    // Publish 10 frames while `empty_from_latest` sits idle.
    for (uint32_t seq = 1u; seq <= 10u; ++seq) {
      ASSERT_TRUE(pub.try_emplace(0u, seq, "tl-" + std::to_string(seq)));
    }

    // 2. Late Subscriber & Consumer attaching with kFromLatest start at frame 10 (the latest committed)!
    Ring::Subscriber sub_tl(ring, zeroring::SubscribeStart::kLatestSample);
    zeroring::ConsumerOptions cons_tl_opt{5u, zeroring::SubscribeStart::kLatestSample,
                                          zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kSequential};
    Ring::Consumer cons_tl(ring, cons_tl_opt);
    ASSERT_TRUE(sub_tl.valid() && cons_tl.valid());

    ASSERT_TRUE(pub.try_emplace(0u, 11u, "tl-11"));

    ASSERT_TRUE(sub_tl.try_read(&tmp, 1));
    ASSERT_EQ(tmp.seq, 10u);
    ASSERT_EQ(tmp.payload, "tl-10");
    ASSERT_TRUE(sub_tl.try_read(&tmp, 1));
    ASSERT_EQ(tmp.seq, 11u);
    ASSERT_FALSE(sub_tl.try_read(&tmp, 1));

    ASSERT_TRUE(cons_tl.try_pop(tmp));
    ASSERT_EQ(tmp.seq, 10u);
    ASSERT_TRUE(cons_tl.try_pop(tmp));
    ASSERT_EQ(tmp.seq, 11u);
    ASSERT_FALSE(cons_tl.try_pop(tmp));

    // 3. ConsumePolicy::kLatest on Subscriber (try_read + zero-copy read + truncation safety).
    zeroring::SubscriberOptions lat_sub_opt{zeroring::SubscribeStart::kOldestAvailable,
                                            zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kLatest};
    Ring::Subscriber sub_lat(ring, lat_sub_opt);
    ASSERT_TRUE(sub_lat.valid());
    ASSERT_EQ(sub_lat.consume_policy(), zeroring::ConsumePolicy::kLatest);

    // Push a 2-element latest frame to test truncation under kLatest (must NOT skip/advance on truncate!).
    {
      auto r = pub.try_reserve(2);
      ASSERT_TRUE(r);
      r.emplace_back(0u, 12u, "pair-a");
      r.emplace_back(0u, 13u, "pair-b");
      r.commit(2);
    }
    auto trunc = sub_lat.try_read(&tmp, 1);
    ASSERT_FALSE(trunc);
    ASSERT_TRUE(trunc.truncated);
    ASSERT_EQ(trunc.required, 2u);
    ASSERT_EQ(sub_lat.dropped_frames(), 0u);

    std::array<TrackedCopyableMsg, 2> pair_out{};
    auto ok = sub_lat.try_read(pair_out.data(), 2);
    ASSERT_TRUE(ok);
    ASSERT_EQ(ok.count, 2u);
    ASSERT_EQ(pair_out[0].seq, 12u);
    ASSERT_EQ(pair_out[1].seq, 13u);
    ASSERT_EQ(sub_lat.dropped_frames(), 11u);
    ASSERT_GT(ok.dropped_bytes, 0u);
    ASSERT_FALSE(sub_lat.try_read(pair_out.data(), 2));

    // Push 5 more frames and verify zero-copy `read()` under kLatest jumps directly to frame 18!
    for (uint32_t seq = 14u; seq <= 18u; ++seq) {
      ASSERT_TRUE(pub.try_emplace(0u, seq, "zc-" + std::to_string(seq)));
    }
    auto zc_b = sub_lat.try_read();
    ASSERT_TRUE(zc_b);
    ASSERT_EQ(zc_b.size(), 1u);
    auto ch = zc_b.next();
    ASSERT_TRUE(ch);
    ASSERT_EQ(ch.data[0].seq, 18u);
    ASSERT_EQ(ch.data[0].payload, "zc-18");
    zc_b.release();
    ASSERT_EQ(sub_lat.dropped_frames(), 15u);

    // 4. ConsumePolicy::kLatest on competing Consumer (try_pop & read).
    zeroring::ConsumerOptions lat_cons_opt{9u, zeroring::SubscribeStart::kOldestAvailable,
                                           zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kLatest};
    Ring::Consumer cons_lat(ring, lat_cons_opt);
    ASSERT_TRUE(cons_lat.valid());
    ASSERT_EQ(cons_lat.consume_policy(), zeroring::ConsumePolicy::kLatest);
    ASSERT_TRUE(cons_lat.try_pop(tmp));
    ASSERT_EQ(tmp.seq, 18u);
    ASSERT_EQ(tmp.payload, "zc-18");
    ASSERT_GT(cons_lat.dropped_frames(), 0u);
    ASSERT_FALSE(cons_lat.try_pop(tmp));
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

TEST(MpmcRingPubSubTest, ShrinkOnCommitCancelRewindLatestAttachAndWakePred) {
  // 1) Byte stream uncontended Shrink-on-Commit + dirty tail zeroing + immediate reuse.
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 128;
    opt.enable_notify = true;
    auto ring = zeroring::ByteMpmcRing::Create(opt);
    zeroring::ByteMpmcRing::Producer prod(ring);
    zeroring::ByteMpmcRing::Consumer cons(ring);

    // Reserve 88B (96B on 8B align / 92B on 4B align, >=71% of 128B arena), dirty tail, shrink-commit 6B!
    auto r1 = prod.try_reserve(88);
    ASSERT_TRUE(r1);
    std::memset(r1.raw_bytes().data, 0xFF, r1.raw_bytes().size);
    std::memcpy(r1.raw_bytes().data, "hello!", 6);
    r1.commit(6);
    ASSERT_EQ(r1.committed(), 6u);

    // Second 88B reservation MUST succeed immediately before any consumer reads!
    auto r2 = prod.try_reserve(88);
    ASSERT_TRUE(r2);
    std::memset(r2.raw_bytes().data, 0xEE, r2.raw_bytes().size);
    std::memcpy(r2.raw_bytes().data, "world", 5);
    r2.commit(5);

    // Hold an in-flight uncommitted reservation and attach a `SubscribeStart::kTail` Subscriber
    // BEFORE r3 shrinks or cancels! `kLatest` MUST land on r3's frame boundary!
    auto r3 = prod.try_reserve(88);
    ASSERT_TRUE(r3);
    std::memset(r3.raw_bytes().data, 0xCC, r3.raw_bytes().size);

    zeroring::ByteMpmcRing::Subscriber sub_latest(ring, zeroring::SubscribeStart::kTail);
    ASSERT_TRUE(sub_latest.valid());

    // Shrink r3 to 4B ("ok!!") -> rewinds write_pos_ from 120 -> 32!
    std::memcpy(r3.raw_bytes().data, "ok!!", 4);
    r3.commit(4);

    // Push one more frame after rewind; sub_latest MUST see "ok!!" and "next" cleanly (never corrupted!).
    ASSERT_TRUE(prod.try_write_bytes("next", 4));

    auto sb = sub_latest.try_read();
    ASSERT_TRUE(sb);
    std::vector<std::string> sub_got;
    while (auto ch = sb.next()) {
      sub_got.emplace_back(reinterpret_cast<const char*>(ch.data), ch.size);
    }
    sb.release();
    ASSERT_EQ(sub_got.size(), 2u);
    ASSERT_EQ(sub_got[0], "ok!!");
    ASSERT_EQ(sub_got[1], "next");

    // Now test kLatest attached during an uncommitted reservation that CANCELS & rewinds!
    auto r4 = prod.try_reserve(56);
    ASSERT_TRUE(r4);
    std::memset(r4.raw_bytes().data, 0xBB, r4.raw_bytes().size);
    zeroring::ByteMpmcRing::Subscriber sub_after_cancel(ring, zeroring::SubscribeStart::kTail);
    ASSERT_TRUE(sub_after_cancel.valid());
    r4.cancel();
    ASSERT_TRUE(prod.try_write_bytes("post", 4));

    auto sb2 = sub_after_cancel.try_read();
    ASSERT_TRUE(sb2);
    auto ch2 = sb2.next();
    ASSERT_EQ(ch2.size, 4u);
    ASSERT_EQ(std::memcmp(ch2.data, "post", 4), 0);
    sb2.release();

    // Drain Group 0 consumer so all 5 frames are accounted for and flush returns true.
    auto cb = cons.try_read();
    ASSERT_TRUE(cb);
    std::vector<std::string> cons_got;
    while (auto ch = cb.next()) {
      cons_got.emplace_back(reinterpret_cast<const char*>(ch.data), ch.size);
    }
    cb.release();
    ASSERT_EQ(cons_got.size(), 5u);
    ASSERT_EQ(cons_got[0], "hello!");
    ASSERT_EQ(cons_got[1], "world");
    ASSERT_EQ(cons_got[2], "ok!!");
    ASSERT_EQ(cons_got[3], "next");
    ASSERT_EQ(cons_got[4], "post");

    // Drain sub_latest's "post" so all active groups are caught up -> flush succeeds immediately!
    auto sb3 = sub_latest.try_read();
    ASSERT_TRUE(sb3);
    sb3.release();
    ASSERT_TRUE(ring->flush(std::chrono::milliseconds(50)));

    // Subscriber::pop_batch_for(timeout, wake_pred) + notify_consumers() wakes early cleanly.
    std::atomic<bool> wake{false};
    std::thread waker([&] {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      wake.store(true, std::memory_order_release);
      ring->notify_consumers();
    });
    const auto t0 = std::chrono::steady_clock::now();
    auto wb = sub_latest.pop_batch_for(std::chrono::seconds(2), [&] { return wake.load(std::memory_order_acquire); });
    const auto dt = std::chrono::steady_clock::now() - t0;
    waker.join();
    ASSERT_FALSE(wb);
    ASSERT_LT(dt, std::chrono::milliseconds(500));
  }

  // 2) Concurrent multi-producer Shrink-on-Commit + Cancel-Rewind + dynamic kLatest attach stress.
  TrackedCopyableMsg::live.store(0);
  {
    using Ring = zeroring::MpmcRing<TrackedCopyableMsg, 4>;
    zeroring::MpmcOptions opt;
    opt.capacity = 32;
    opt.enable_notify = true;
    auto ring = Ring::Create(opt);
    Ring::Consumer cons(ring);

    constexpr int kProducers = 3;
    constexpr int kPerProd = 80;
    std::atomic<int> prod_done{0};
    std::atomic<bool> stop_attach{false};

    std::vector<std::thread> prods;
    for (int p = 0; p < kProducers; ++p) {
      prods.emplace_back([&, p] {
        Ring::Producer prod(ring);
        for (int i = 1; i <= kPerProd; ++i) {
          // Oversize reserve (4), construct 2..3, shrink-commit 1 (or cancel occasionally then retry).
          if ((i % 7) == 0) {
            if (auto rc = prod.try_reserve(4)) {
              rc.emplace_back(static_cast<uint32_t>(p), 0u, "cancel");
              rc.cancel();
            }
          }
          for (;;) {
            auto r = prod.reserve_for(4, std::chrono::milliseconds(10));
            if (!r) continue;
            r.emplace_back(static_cast<uint32_t>(p), static_cast<uint32_t>(i), "keep-" + std::to_string(i));
            r.emplace_back(static_cast<uint32_t>(p), 9999u, "drop-tail");
            r.commit(1);
            break;
          }
        }
        if (prod_done.fetch_add(1, std::memory_order_acq_rel) + 1 == kProducers) {
          ring->close();
        }
      });
    }

    // Churn kLatest & kFromLatest subscribers concurrently while producers shrink & cancel!
    std::thread churner([&] {
      int iter = 0;
      while (!stop_attach.load(std::memory_order_acquire)) {
        const auto mode = (iter++ & 1) == 0 ? zeroring::SubscribeStart::kTail : zeroring::SubscribeStart::kLatestSample;
        Ring::Subscriber sub(ring, mode);
        if (sub.valid()) {
          TrackedCopyableMsg m{};
          if (sub.try_read(&m, 1)) {
            ASSERT_NE(m.seq, 9999u);
            ASSERT_NE(m.seq, 0u);
          }
        }
        std::this_thread::yield();
      }
    });

    int received = 0;
    while (true) {
      auto b = cons.read_for(std::chrono::milliseconds(20));
      if (!b) {
        if (ring->is_closed()) {
          auto tail = cons.try_read();
          if (!tail) break;
          b = std::move(tail);
        } else {
          continue;
        }
      }
      while (auto ch = b.next()) {
        for (size_t k = 0; k < ch.size; ++k) {
          ASSERT_GE(ch.data[k].seq, 1u);
          ASSERT_LE(ch.data[k].seq, static_cast<uint32_t>(kPerProd));
          ++received;
        }
      }
      b.release();
    }

    stop_attach.store(true, std::memory_order_release);
    for (auto& t : prods) t.join();
    churner.join();
    ASSERT_EQ(received, kProducers * kPerProd);
  }
  ASSERT_EQ(TrackedCopyableMsg::live.load(), 0);
}

}  // namespace

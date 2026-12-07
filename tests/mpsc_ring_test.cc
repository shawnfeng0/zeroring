#include "zeroring/mpsc_ring.h"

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
#include <vector>

#include "zeroring/sharded_mpsc_ring.h"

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

struct TrackedItem {
  static std::atomic<int> live;

  int value{0};
  std::string tag{};

  TrackedItem() = delete;
  TrackedItem(int v, std::string t) : value(v), tag(std::move(t)) { live.fetch_add(1, std::memory_order_relaxed); }
  TrackedItem(const TrackedItem&) = delete;
  TrackedItem& operator=(const TrackedItem&) = delete;

  TrackedItem(TrackedItem&& other) noexcept : value(other.value), tag(std::move(other.tag)) {
    other.value = -1;
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedItem& operator=(TrackedItem&& other) noexcept {
    if (this != &other) {
      value = other.value;
      tag = std::move(other.tag);
      other.value = -1;
    }
    return *this;
  }
  ~TrackedItem() { live.fetch_sub(1, std::memory_order_relaxed); }
};

std::atomic<int> TrackedItem::live{0};

TEST(MpscRingTest, VariableByteStreamAndZeroWasteFraming) {
  zeroring::MpscOptions opt;
  opt.capacity_bytes = 256;
  opt.enable_notify = false;

  auto ring = zeroring::ByteMpscRing::Create(opt);
  ASSERT_EQ(ring->capacity_bytes(), 256u);

  zeroring::ByteMpscRing::Producer prod(ring);
  zeroring::ByteMpscRing::Consumer cons(ring);

  // Pack odd-sized byte messages (1B, 5B, 13B, 37B) into a 256B buffer.
  // With 4B inline headers + 4B alignment:
  //   1B -> 8B, 5B -> 12B, 13B -> 20B, 37B -> 44B (total 84B; fits 3x in 256B!).
  const std::vector<size_t> lengths = {1, 5, 13, 37, 1, 5, 13, 37, 2, 19};
  std::vector<std::vector<uint8_t>> expected;

  for (size_t idx = 0; idx < lengths.size(); ++idx) {
    const size_t len = lengths[idx];
    std::vector<uint8_t> msg(len);
    for (size_t b = 0; b < len; ++b) {
      msg[b] = static_cast<uint8_t>((idx * 31u + b * 7u + 3u) & 0xFFu);
    }
    ASSERT_TRUE(prod.try_write_bytes(msg.data(), msg.size()));
    expected.push_back(std::move(msg));
  }

  size_t recv_idx = 0;
  while (auto batch = cons.try_read()) {
    while (auto chunk = batch.next()) {
      ASSERT_LT(recv_idx, expected.size());
      ASSERT_EQ(chunk.size, expected[recv_idx].size());
      ASSERT_EQ(std::memcmp(chunk.data, expected[recv_idx].data(), chunk.size), 0);
      ++recv_idx;
    }
    batch.release();
  }
  ASSERT_EQ(recv_idx, expected.size());
}

TEST(MpscRingTest, AdversarialHeaderSpoofingPayloadNeverCorruptsNextLap) {
  // Every payload word equals valid kStateCommitted (0x40000004) or kStateSkip (0x80000010)
  // bit patterns. Without consumer release-zeroing, subsequent laps at shifted offsets would
  // misinterpret stale payload words as committed/skip headers.
  zeroring::MpscOptions opt;
  opt.capacity_bytes = 128;
  opt.enable_notify = false;

  zeroring::MpscRing<uint8_t> ring(opt);
  zeroring::MpscRing<uint8_t>::Producer prod(ring);
  zeroring::MpscRing<uint8_t>::Consumer cons(ring);

  constexpr std::array<uint32_t, 4> kSpoofWords = {
      0x40000004u,  // looks like COMMITTED | 4
      0x40000011u,  // looks like COMMITTED | 17
      0x80000008u,  // looks like SKIP | 8
      0x80000010u,  // looks like SKIP | 16
  };

  for (uint32_t lap = 0; lap < 2000; ++lap) {
    // Vary length (5..43 bytes) every iteration so frame headers land on EVERY 4B offset!
    const size_t len = 5u + ((lap * 11u) % 39u);
    std::vector<uint8_t> payload(len);
    for (size_t i = 0; i < len; ++i) {
      const uint32_t w = kSpoofWords[((lap + i / 4u) & 3u)];
      payload[i] = static_cast<uint8_t>((w >> ((i & 3u) * 8u)) & 0xFFu);
    }

    ASSERT_TRUE(prod.try_write_bytes(payload.data(), payload.size()));

    auto batch = cons.try_read();
    ASSERT_TRUE(batch);
    ASSERT_EQ(batch.size(), len);
    auto ch = batch.next();
    ASSERT_TRUE(ch);
    ASSERT_EQ(ch.size, len);
    ASSERT_EQ(std::memcmp(ch.data, payload.data(), len), 0);
    ASSERT_FALSE(batch.next());
    batch.release();

    // Immediately verify ring reports empty (no phantom spoofed frame at next offset!).
    ASSERT_FALSE(cons.try_read());
  }
}

TEST(MpscRingTest, FullArenaSkipAndFullArenaCommittedNeverInfiniteLoop) {
  using Geom = zeroring::detail::FrameGeometry<uint32_t>;
  constexpr size_t kOneElemFrame = Geom::FrameBytesConst(1);
  constexpr size_t kCap = kOneElemFrame * 8u;  // 64B (4B align) or 128B (8B align)

  zeroring::MpscOptions opt;
  opt.capacity_bytes = kCap;
  opt.enable_notify = false;

  zeroring::MpscRing<uint32_t> ring(opt);
  ASSERT_EQ(ring.capacity_bytes(), kCap);
  zeroring::MpscRing<uint32_t>::Producer prod(ring);
  zeroring::MpscRing<uint32_t>::Consumer cons(ring);

  // 1a) Uncontended cancel rewinds `write_pos_` immediately (never fills the arena).
  for (int i = 0; i < 16; ++i) {
    auto r = prod.try_reserve(1);
    ASSERT_TRUE(r);
    r.cancel();
  }
  ASSERT_TRUE(ring.empty());

  // 1b) Fill 100% of arena with SKIP frames via 7 in-flight reservations + standalone wrap SKIP.
  std::vector<zeroring::MpscRing<uint32_t>::Reservation> held;
  held.reserve(7);
  for (int i = 0; i < 7; ++i) {
    auto r = prod.try_reserve(1);
    ASSERT_TRUE(r);
    held.push_back(std::move(r));
  }
  // Reserve max_frame_elements (fb == kCap -> to_end + fb > kCap): emits standalone SKIP at tail.
  ASSERT_FALSE(prod.try_reserve(ring.max_frame_elements()));
  // Cancelling the 7 earlier reservations is contended (`write_pos_ == kCap`), so all kCap bytes become SKIPs!
  for (auto& r : held) {
    r.cancel();
  }
  held.clear();
  ASSERT_FALSE(prod.try_reserve(1));
  // Consumer must sweep all kCap bytes of SKIPs in one bounded pass and return empty.
  ASSERT_FALSE(cons.try_read());
  ASSERT_TRUE(ring.empty());

  // 2) Fill 100% of arena with COMMITTED frames (8 * kOneElemFrame = kCap).
  for (uint32_t i = 0; i < 8; ++i) {
    ASSERT_TRUE(prod.try_push(100u + i));
  }
  ASSERT_FALSE(prod.try_push(999u));

  auto batch = cons.try_read();
  ASSERT_TRUE(batch);
  ASSERT_EQ(batch.size(), 8u);
  uint32_t expected = 100u;
  while (auto ch = batch.next()) {
    ASSERT_EQ(ch.size, 1u);
    ASSERT_EQ(ch.data[0], expected++);
  }
  ASSERT_EQ(expected, 108u);
  batch.release();
  ASSERT_FALSE(cons.try_read());
}

TEST(MpscRingTest, HugeFrameGreaterThanHalfArenaWrapsViaStandaloneSkip) {
  zeroring::MpscOptions opt;
  opt.capacity_bytes = 128;
  opt.enable_notify = true;

  auto ring = zeroring::ByteMpscRing::Create(opt);
  zeroring::ByteMpscRing::Producer prod(ring);
  zeroring::ByteMpscRing::Consumer cons(ring);

  // Advance cursor to offset 48 (near middle of 128B buffer).
  std::array<uint8_t, 44> warm{};
  warm.fill(0x11);
  ASSERT_TRUE(prod.try_write_bytes(warm.data(), warm.size()));  // 4 + 44 = 48B
  {
    auto b = cons.try_read();
    ASSERT_TRUE(b);
    b.release();
  }

  // Now request a 96-byte payload (4 + 96 = 100B > 64B = capacity/2, and > to_end = 80B).
  // Concurrent consumer drains the standalone SKIP and then receives the 96B frame!
  std::thread writer([&] {
    std::array<uint8_t, 96> big{};
    for (size_t i = 0; i < big.size(); ++i) big[i] = static_cast<uint8_t>(i ^ 0x5Au);
    ASSERT_TRUE(prod.write_bytes_for(big.data(), big.size(), std::chrono::milliseconds(500)));
    ring->close();
  });

  std::vector<uint8_t> received;
  while (true) {
    auto b = cons.read_for(std::chrono::milliseconds(50));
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
      const auto* ptr = reinterpret_cast<const uint8_t*>(ch.data);
      received.insert(received.end(), ptr, ptr + ch.size);
    }
    b.release();
  }
  writer.join();

  ASSERT_EQ(received.size(), 96u);
  for (size_t i = 0; i < received.size(); ++i) {
    ASSERT_EQ(received[i], static_cast<uint8_t>(i ^ 0x5Au));
  }
}

TEST(MpscRingTest, TryPopThenReadHandoffDestroysExactObjects) {
  TrackedItem::live.store(0, std::memory_order_relaxed);
  {
    zeroring::MpscOptions opt;
    opt.capacity = 16;
    opt.enable_notify = false;
    zeroring::MpscRing<TrackedItem> ring(opt);
    zeroring::MpscRing<TrackedItem>::Producer prod(ring);
    zeroring::MpscRing<TrackedItem>::Consumer cons(ring);

    {
      auto r = prod.try_reserve(4);
      ASSERT_TRUE(r);
      r.emplace_back(10, "a");
      r.emplace_back(20, "b");
      r.emplace_back(30, "c");
      r.emplace_back(40, "d");
      r.commit(4);
    }
    ASSERT_EQ(TrackedItem::live.load(), 4);

    // Pop 1 item from the 4-item frame, then switch to batch read() for the remaining 3!
    {
      TrackedItem first(0, "");
      ASSERT_TRUE(cons.try_pop(first));
      ASSERT_EQ(first.value, 10);
      ASSERT_EQ(first.tag, "a");
    }

    auto batch = cons.try_read();
    ASSERT_TRUE(batch);
    ASSERT_EQ(batch.size(), 3u);
    auto ch = batch.next();
    ASSERT_TRUE(ch);
    ASSERT_EQ(ch.size, 3u);
    ASSERT_EQ(ch.data[0].value, 20);
    ASSERT_EQ(ch.data[1].value, 30);
    ASSERT_EQ(ch.data[2].value, 40);
    batch.release();
    ASSERT_EQ(TrackedItem::live.load(), 0);
  }
  ASSERT_EQ(TrackedItem::live.load(), 0);
}

TEST(MpscStaticBufferTest, ZeroHeapAllocationsForMpscFrameAndShardedMpsc) {
  FailingMemoryResource fail_mr;

  // 1) MpscRing with static external buffer
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 1024;
    opt.enable_notify = false;
    opt.memory = &fail_mr;

    const size_t need = zeroring::ByteMpscRing::RequiredBufferBytes(opt);
    ASSERT_EQ(need, 1024u);
    alignas(std::max_align_t) std::array<std::byte, 1024> static_buf{};
    opt.external_buffer = static_buf.data();
    opt.external_bytes = static_buf.size();

    zeroring::ByteMpscRing ring(opt);
    zeroring::ByteMpscRing::Producer prod(ring);
    zeroring::ByteMpscRing::Consumer cons(ring);

    for (uint32_t i = 0; i < 200; ++i) {
      ASSERT_TRUE(prod.try_write_pod(i));
      auto b = cons.try_read();
      ASSERT_TRUE(b);
      ASSERT_EQ(b.size(), sizeof(uint32_t));
      uint32_t out = 0;
      auto ch = b.next();
      ASSERT_TRUE(ch);
      std::memcpy(&out, ch.data, sizeof(uint32_t));
      ASSERT_EQ(out, i);
      b.release();
    }
    ASSERT_EQ(fail_mr.alloc_attempts.load(), 0u);
  }

  // 2) ShardedMpscRing with static external buffer
  {
    using Ring = zeroring::ShardedMpscRing<uint32_t, 4>;
    zeroring::ShardedMpscOptions opt;
    opt.shard_capacity = 32;
    opt.num_shards = 4;
    opt.enable_notify = false;
    opt.memory = &fail_mr;

    const size_t need = Ring::RequiredBufferBytes(opt);
    alignas(std::max_align_t) std::vector<std::byte> static_buf(need);
    opt.external_buffer = static_buf.data();
    opt.external_bytes = static_buf.size();

    Ring ring(opt);
    Ring::Producer p0(ring);
    Ring::Producer p1(ring);
    Ring::Consumer cons(ring);
    ASSERT_TRUE(p0.valid());
    ASSERT_TRUE(p1.valid());

    for (uint32_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(p0.try_push(i * 2u));
      ASSERT_TRUE(p1.try_push(i * 2u + 1u));
      uint32_t a = 0;
      uint32_t b = 0;
      ASSERT_TRUE(cons.try_pop(a));
      ASSERT_TRUE(cons.try_pop(b));
      ASSERT_EQ(a + b, i * 4u + 1u);
    }
    ASSERT_EQ(fail_mr.alloc_attempts.load(), 0u);
  }
}

TEST(ShardedMpscRingTest, HighProducerChurnReusesShardsWithoutDroppingUnreadItems) {
  using Ring = zeroring::ShardedMpscRing<uint64_t, 4>;
  zeroring::ShardedMpscOptions opt;
  opt.shard_capacity = 256;
  opt.num_shards = 4;
  opt.enable_notify = true;

  auto ring = Ring::Create(opt);

  // 64 sequential short-lived producer waves of 4 concurrent threads each (256 producer lifetimes!)
  // sharing just 4 shards while consumer drains asynchronously.
  constexpr size_t kWaves = 32;
  constexpr size_t kThreadsPerWave = 4;
  constexpr size_t kMsgsPerThread = 25;
  constexpr size_t kTotal = kWaves * kThreadsPerWave * kMsgsPerThread;

  std::atomic<uint64_t> expected_sum{0};
  std::atomic<uint64_t> actual_sum{0};
  std::atomic<size_t> actual_count{0};

  std::thread consumer_thread([&] {
    Ring::Consumer cons(ring);
    uint64_t sum = 0;
    size_t cnt = 0;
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
          sum += ch.data[i];
          ++cnt;
        }
      }
      b.release();
    }
    actual_sum.store(sum, std::memory_order_release);
    actual_count.store(cnt, std::memory_order_release);
  });

  for (size_t w = 0; w < kWaves; ++w) {
    std::vector<std::thread> wave;
    for (size_t t = 0; t < kThreadsPerWave; ++t) {
      wave.emplace_back([&, w, t] {
        Ring::Producer prod(ring);
        ASSERT_TRUE(prod.valid());
        uint64_t local_sum = 0;
        for (size_t m = 0; m < kMsgsPerThread; ++m) {
          const uint64_t v = static_cast<uint64_t>((w * kThreadsPerWave + t) * kMsgsPerThread + m + 1);
          prod.push(v);
          local_sum += v;
        }
        expected_sum.fetch_add(local_sum, std::memory_order_relaxed);
      });
    }
    for (auto& th : wave) th.join();
  }
  ring->close();
  consumer_thread.join();

  ASSERT_EQ(actual_count.load(std::memory_order_acquire), kTotal);
  ASSERT_EQ(actual_sum.load(std::memory_order_acquire), expected_sum.load(std::memory_order_acquire));
}

TEST(MpscConcurrentStressTest, EightProducersVariableLengthBinaryFramesExactOrderAndChecksum) {
  constexpr size_t kProducers = 8;
  constexpr size_t kPerProducer = 5000;
  constexpr size_t kTotal = kProducers * kPerProducer;

  zeroring::MpscOptions opt;
  opt.capacity_bytes = 32768;  // Compact 32 KiB arena under heavy 8P1C wrap pressure!
  opt.enable_notify = true;
  auto ring = zeroring::ByteMpscRing::Create(opt);

  struct Header {
    uint32_t prod_id;
    uint32_t seq;
    uint32_t payload_len;
    uint32_t checksum;
  };

  std::atomic<size_t> finished_producers{0};
  std::vector<std::thread> producers;
  for (size_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p] {
      zeroring::ByteMpscRing::Producer prod(ring);
      std::array<uint8_t, 256> buf{};
      for (uint32_t seq = 0; seq < kPerProducer; ++seq) {
        const uint32_t body_len = 1u + ((p * 17u + seq * 13u) % 180u);  // 1..180 bytes (arbitrary unaligned)
        const size_t total_len = sizeof(Header) + body_len;
        uint32_t csum = 0;
        for (uint32_t b = 0; b < body_len; ++b) {
          const uint8_t byte_val = static_cast<uint8_t>((p * 37u + seq + b * 5u) & 0xFFu);
          buf[sizeof(Header) + b] = byte_val;
          csum = csum * 33u + byte_val;
        }
        Header hdr{static_cast<uint32_t>(p), seq, body_len, csum};
        std::memcpy(buf.data(), &hdr, sizeof(Header));
        prod.write_bytes(buf.data(), total_len);
      }
      if (finished_producers.fetch_add(1, std::memory_order_acq_rel) + 1 == kProducers) {
        ring->close();
      }
    });
  }

  std::array<uint32_t, kProducers> next_expected_seq{};
  size_t total_received = 0;

  zeroring::ByteMpscRing::Consumer cons(ring);
  while (true) {
    auto batch = cons.read_for(std::chrono::milliseconds(20));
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
      ASSERT_GE(ch.size, sizeof(Header));
      Header hdr{};
      std::memcpy(&hdr, ch.data, sizeof(Header));
      ASSERT_LT(hdr.prod_id, kProducers);
      ASSERT_EQ(hdr.seq, next_expected_seq[hdr.prod_id]);
      ASSERT_EQ(ch.size, sizeof(Header) + hdr.payload_len);

      const auto* body = reinterpret_cast<const uint8_t*>(ch.data) + sizeof(Header);
      uint32_t csum = 0;
      for (uint32_t b = 0; b < hdr.payload_len; ++b) {
        csum = csum * 33u + body[b];
      }
      ASSERT_EQ(csum, hdr.checksum);
      ++next_expected_seq[hdr.prod_id];
      ++total_received;
    }
    batch.release();
  }

  for (auto& t : producers) t.join();
  ASSERT_EQ(total_received, kTotal);
  for (size_t p = 0; p < kProducers; ++p) {
    ASSERT_EQ(next_expected_seq[p], kPerProducer);
  }
}

TEST(ShardedMpscRingTest, ReservationOutlivingProducerKeepsShardPinnedSafely) {
  using Ring = zeroring::ShardedMpscRing<uint32_t, 1>;
  zeroring::ShardedMpscOptions opt;
  opt.shard_capacity = 16;
  opt.num_shards = 1;
  Ring ring(opt);
  Ring::Consumer cons(ring);

  Ring::Reservation lingering;
  {
    Ring::Producer p1(ring);
    ASSERT_TRUE(p1.valid());
    lingering = p1.try_reserve(2);
    ASSERT_TRUE(lingering);
    lingering.emplace_back(42u);
    lingering.emplace_back(43u);
    // Destroy p1 while `lingering` Reservation is still alive!
  }

  // While `lingering` is uncommitted, shard 0 MUST remain pinned (p2 must not steal it).
  {
    Ring::Producer p2(ring);
    ASSERT_FALSE(p2.valid());
  }

  lingering.commit(2);

  // Now shard 0 is completely free for p3!
  Ring::Producer p3(ring);
  ASSERT_TRUE(p3.valid());
  ASSERT_TRUE(p3.try_push(44u));

  uint32_t v = 0;
  ASSERT_TRUE(cons.try_pop(v));
  ASSERT_EQ(v, 42u);
  ASSERT_TRUE(cons.try_pop(v));
  ASSERT_EQ(v, 43u);
  ASSERT_TRUE(cons.try_pop(v));
  ASSERT_EQ(v, 44u);
}

TEST(MpscRingTest, ShrinkOnCommitAndCancelRewindImmediateSpaceReclamation) {
  // 1) Byte stream: reserve 75% of 128B arena, dirty the whole buffer, commit only 8B.
  //    Tail CAS rewind must reclaim the unused 84B immediately AND zero them so no spoofed header appears!
  zeroring::MpscOptions opt;
  opt.capacity_bytes = 128;
  opt.enable_notify = true;
  zeroring::ByteMpscRing ring(opt);
  zeroring::ByteMpscRing::Producer prod(ring);
  zeroring::ByteMpscRing::Consumer cons(ring);

  {
    auto r1 = prod.try_reserve(92);  // 4B hdr + 92B = 96B (75% of 128B)
    ASSERT_TRUE(r1);
    // Deliberately fill entire reserved region with 0xFF (would look like kFrameKindDataConsumed if unzeroed!).
    std::memset(r1.raw_bytes().data, 0xFF, r1.raw_bytes().size);
    const char msg1[8] = {'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H'};
    std::memcpy(r1.raw_bytes().data, msg1, sizeof(msg1));
    r1.commit(sizeof(msg1));  // Shrinks 96B -> 12B, rewinding 84B immediately!
    ASSERT_EQ(r1.committed(), 8u);
  }

  // Without consumer reading anything yet, a second 92B reservation (96B) MUST succeed!
  // (96B + 12B = 108B <= 128B; without Shrink-on-Commit, 96B + 96B = 192B would fail!)
  {
    auto r2 = prod.try_reserve(92);
    ASSERT_TRUE(r2);
    std::memset(r2.raw_bytes().data, 0xAA, r2.raw_bytes().size);
    const char msg2[4] = {'W', 'X', 'Y', 'Z'};
    std::memcpy(r2.raw_bytes().data, msg2, sizeof(msg2));
    r2.commit(sizeof(msg2));  // Shrinks 96B -> 8B!
  }

  // 2) Contended partial commit (Producer B reserves before Producer A commits) falls back cleanly to trailing SKIP.
  {
    auto ra = prod.try_reserve(32);  // 36B
    auto rb = prod.try_reserve(8);   // 12B (advances write_pos_ past ra)
    ASSERT_TRUE(ra);
    ASSERT_TRUE(rb);
    std::memcpy(ra.raw_bytes().data, "1234", 4);
    std::memcpy(rb.raw_bytes().data, "56789012", 8);
    ra.commit(4);  // Contended -> emits trailing SKIP
    rb.commit(8);
  }

  // 3) Uncontended commit(0) & cancel() rewind without leaving dead bytes behind.
  // Remaining arena is 40B (8B align) or 60B (4B align); two consecutive 32B reserves require >=72B,
  // so the second reservation MUST fail unless commit(0) rewound `write_pos_`.
  {
    auto r0 = prod.try_reserve(32);
    ASSERT_TRUE(r0);
    std::memset(r0.raw_bytes().data, 0xCC, r0.raw_bytes().size);
    r0.commit(0);
    auto rc = prod.try_reserve(32);
    ASSERT_TRUE(rc);
    std::memset(rc.raw_bytes().data, 0xDD, rc.raw_bytes().size);
    rc.cancel();
  }

  auto batch = cons.try_read();
  ASSERT_TRUE(batch);
  std::vector<std::string> got;
  while (auto ch = batch.next()) {
    got.emplace_back(reinterpret_cast<const char*>(ch.data), ch.size);
  }
  batch.release();
  ASSERT_EQ(got.size(), 4u);
  ASSERT_EQ(got[0], "ABCDEFGH");
  ASSERT_EQ(got[1], "WXYZ");
  ASSERT_EQ(got[2], "1234");
  ASSERT_EQ(got[3], "56789012");
  ASSERT_TRUE(ring.empty());

  // 4) Non-trivial tracked objects: construct 4, commit 1 (destroys 3 + rewinds), plus cancel (destroys all).
  struct TrackedObj {
    std::atomic<int>* live{nullptr};
    int val{0};
    TrackedObj(std::atomic<int>* counter, int v) : live(counter), val(v) {
      live->fetch_add(1, std::memory_order_relaxed);
    }
    TrackedObj(TrackedObj&& o) noexcept : live(o.live), val(o.val) {
      o.val = -1;
      if (live != nullptr) live->fetch_add(1, std::memory_order_relaxed);
    }
    TrackedObj& operator=(TrackedObj&& o) noexcept {
      val = o.val;
      o.val = -1;
      return *this;
    }
    ~TrackedObj() {
      if (live != nullptr) live->fetch_sub(1, std::memory_order_relaxed);
    }
  };
  std::atomic<int> live_count{0};
  {
    zeroring::MpscOptions topt;
    topt.capacity = 8;
    zeroring::MpscRing<TrackedObj> tring(topt);
    zeroring::MpscRing<TrackedObj>::Producer tp(tring);
    zeroring::MpscRing<TrackedObj>::Consumer tc(tring);

    auto r = tp.try_reserve(4);
    ASSERT_TRUE(r);
    for (int i = 0; i < 4; ++i) r.emplace_back(&live_count, 10 + i);
    ASSERT_EQ(live_count.load(std::memory_order_relaxed), 4);
    r.commit(1);
    ASSERT_EQ(live_count.load(std::memory_order_relaxed), 1);

    auto r_cancel = tp.try_reserve(3);
    ASSERT_TRUE(r_cancel);
    for (int i = 0; i < 3; ++i) r_cancel.emplace_back(&live_count, 20 + i);
    ASSERT_EQ(live_count.load(std::memory_order_relaxed), 4);
    r_cancel.cancel();
    ASSERT_EQ(live_count.load(std::memory_order_relaxed), 1);

    TrackedObj out(&live_count, 0);
    ASSERT_TRUE(tc.try_pop(out));
    ASSERT_EQ(out.val, 10);
    ASSERT_TRUE(tring.empty());
  }
  ASSERT_EQ(live_count.load(std::memory_order_relaxed), 0);
}

TEST(MpscRingTest, FlushHandlesConcurrentShrinkOnCommitAndWakePredEarlyWake) {
  zeroring::MpscOptions opt;
  opt.capacity_bytes = 256;
  opt.enable_notify = true;
  auto ring = zeroring::ByteMpscRing::Create(opt);
  zeroring::ByteMpscRing::Producer prod(ring);
  zeroring::ByteMpscRing::Consumer cons(ring);

  // 1) Hold an oversized reservation [0, 100), start flush(500ms) on another thread,
  //    then Shrink-on-Commit to 8B and consume -> flush MUST clamp target and return true promptly!
  auto r = prod.try_reserve(96);
  ASSERT_TRUE(r);
  std::memcpy(r.raw_bytes().data, "shrunk!!", 8);

  std::atomic<bool> flush_started{false};
  std::atomic<bool> flush_ok{false};
  std::thread flusher([&] {
    flush_started.store(true, std::memory_order_release);
    flush_ok.store(ring->flush(std::chrono::milliseconds(500)), std::memory_order_release);
  });
  while (!flush_started.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(5));

  r.commit(8);  // Rewinds write_pos_ from 100 -> 12!
  auto b = cons.read_for(std::chrono::milliseconds(200));
  ASSERT_TRUE(b);
  auto ch = b.next();
  ASSERT_EQ(ch.size, 8u);
  ASSERT_EQ(std::memcmp(ch.data, "shrunk!!", 8), 0);
  b.release();

  flusher.join();
  ASSERT_TRUE(flush_ok.load(std::memory_order_acquire));

  // 2) pop_batch_for(timeout, wake_pred) + notify_consumers() wakes immediately without waiting for timeout.
  std::atomic<bool> wake_flag{false};
  std::thread waker([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    wake_flag.store(true, std::memory_order_release);
    ring->notify_consumers();
  });
  const auto t0 = std::chrono::steady_clock::now();
  auto empty_b = cons.pop_batch_for(std::chrono::seconds(2), [&] { return wake_flag.load(std::memory_order_acquire); });
  const auto elapsed = std::chrono::steady_clock::now() - t0;
  waker.join();
  ASSERT_FALSE(empty_b);
  ASSERT_LT(elapsed, std::chrono::milliseconds(500));

  // 3) Simultaneous push + wake_flag = true + notify_consumers() still delivers the pushed frame!
  wake_flag.store(false, std::memory_order_release);
  std::thread push_and_wake([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    ASSERT_TRUE(prod.try_write_bytes("tail", 4));
    wake_flag.store(true, std::memory_order_release);
    ring->notify_consumers();
  });
  auto final_b = cons.pop_batch_for(std::chrono::seconds(2), [&] { return wake_flag.load(std::memory_order_acquire); });
  push_and_wake.join();
  ASSERT_TRUE(final_b);
  auto ch2 = final_b.next();
  ASSERT_EQ(ch2.size, 4u);
  ASSERT_EQ(std::memcmp(ch2.data, "tail", 4), 0);
  final_b.release();
}

TEST(MpscRingTest, DisableShrinkOnCommitUsesSkipAndRelaxedCas) {
  zeroring::MpscOptions opt;
  opt.capacity_bytes = 256;
  opt.enable_notify = true;
  opt.enable_shrink_on_commit = false;
  zeroring::ByteMpscRing ring(opt);
  zeroring::ByteMpscRing::Producer prod(ring);
  zeroring::ByteMpscRing::Consumer cons(ring);

  // Partial commit emits trailing SKIP instead of rewinding `write_pos_`.
  {
    auto r1 = prod.try_reserve(160);
    ASSERT_TRUE(r1);
    std::memcpy(r1.raw_bytes().data, "hello", 5);
    r1.commit(5);
    // Because shrink is disabled, 160B+ stays occupied until consumer drains; a second 160B reserve fails.
    ASSERT_FALSE(prod.try_reserve(160));
  }
  // Cancel also emits SKIP rather than rewinding.
  {
    auto r2 = prod.try_reserve(32);
    ASSERT_TRUE(r2);
    r2.cancel();
  }
  // Exact write still succeeds in remaining space.
  ASSERT_TRUE(prod.try_write_bytes("world", 5));

  auto batch = cons.try_read();
  ASSERT_TRUE(batch);
  std::vector<std::string> got;
  while (auto ch = batch.next()) {
    got.emplace_back(reinterpret_cast<const char*>(ch.data), ch.size);
  }
  batch.release();
  ASSERT_EQ(got.size(), 2u);
  ASSERT_EQ(got[0], "hello");
  ASSERT_EQ(got[1], "world");
  ASSERT_TRUE(ring.empty());
}

}  // namespace

#include "zeroring/slot_pubsub_ring.h"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <thread>
#include <vector>

#include "wrap_test_hook.h"
#include "zeroring/static_storage.h"

using namespace std::chrono_literals;

namespace {

using Hook = zeroring::detail::WrapTestHook;

struct Odd3 {
  uint8_t a{0};
  uint8_t b{0};
  uint8_t c{0};
};

struct alignas(64) OverAligned64 {
  uint64_t seq{0};
  uint64_t tag{0};
};

uint32_t Crc32Simple(const uint8_t* data, size_t len) noexcept {
  uint32_t crc = 0x811C9DC5u;
  for (size_t i = 0; i < len; ++i) {
    crc = (crc ^ data[i]) * 0x01000193u;
  }
  return crc;
}

TEST(SlotPubSubRingTest, ExactSizeofAndZeroLockLayout) {
  using Ring64 = zeroring::SlotPubSubRing<uint64_t>;
  using VarRing = zeroring::ByteSlotPubSubRing;

  static_assert(sizeof(Ring64::Publisher) == sizeof(void*), "Publisher handle must be pointer-sized");
  static_assert(sizeof(VarRing::Publisher) == sizeof(void*), "VarLen Publisher handle must be pointer-sized");
  static_assert(sizeof(Ring64::Subscriber) == sizeof(void*) + 8u, "Subscriber handle must be Core* + 8B");
  static_assert(sizeof(VarRing::Subscriber) == sizeof(void*) + 8u, "VarLen Subscriber handle must be Core* + 8B");

  ASSERT_EQ(sizeof(Ring64), sizeof(zeroring::detail::SlotPubSubRingCore));
  ASSERT_EQ(sizeof(VarRing), sizeof(zeroring::detail::SlotPubSubRingCore));

#if !ZERORING_ENABLE_TELEMETRY
#if ZERORING_SINGLE_CORE
#if ZERORING_HAS_PMR
  if constexpr (sizeof(void*) == 8u) {
    ASSERT_EQ(sizeof(zeroring::detail::SlotPubSubRingCore), 40u);
  }
#else
  if constexpr (sizeof(void*) == 8u) {
    ASSERT_EQ(sizeof(zeroring::detail::SlotPubSubRingCore), 32u);
  } else {
    ASSERT_EQ(sizeof(zeroring::detail::SlotPubSubRingCore), 20u);
  }
#endif
#else
  if constexpr (sizeof(void*) == 8u) {
    ASSERT_EQ(sizeof(zeroring::detail::SlotPubSubRingCore), 128u);
  }
#endif
#endif

  zeroring::SlotPubSubOptions opt_fixed;
  opt_fixed.capacity = 8u;
  ASSERT_EQ(zeroring::SlotPubSubRing<Odd3>::RequiredBufferBytes(opt_fixed),
            zeroring::SlotPubSubRing<Odd3>::StaticRequiredBytes(8u));
  ASSERT_EQ(zeroring::SlotPubSubRing<OverAligned64>::RequiredBufferBytes(opt_fixed),
            zeroring::SlotPubSubRing<OverAligned64>::StaticRequiredBytes(8u));

  zeroring::SlotPubSubOptions opt_var;
  opt_var.capacity = 16u;
  opt_var.granule_bytes = 32u;
  ASSERT_EQ(VarRing::RequiredBufferBytes(opt_var), VarRing::StaticRequiredBytes(16u, 32u));
}

TEST(SlotPubSubRingTest, FixedBasicOrderMinCapOdd3AndOverAligned) {
  // Minimum capacity=1 rounds up to 2 physical slots cleanly.
  {
    zeroring::SlotPubSubOptions opt;
    opt.capacity = 1u;
    opt.enable_notify = false;
    auto ring = zeroring::SlotPubSubRing<uint32_t>::Create(opt);
    ASSERT_EQ(ring->capacity(), 2u);

    zeroring::SlotPubSubRing<uint32_t>::Publisher pub(ring);
    zeroring::SlotPubSubRing<uint32_t>::Subscriber sub_tail(ring, zeroring::SubscribeStart::kTail);

    ASSERT_FALSE(sub_tail.has_data());
    ASSERT_TRUE(pub.try_publish(10u));
    ASSERT_TRUE(pub.try_publish(20u));
    ASSERT_TRUE(pub.try_publish(30u));

    // Attach kOldestAvailable and kLatestSample after 3 publishes into 2 slots.
    zeroring::SlotPubSubRing<uint32_t>::Subscriber sub_oldest(ring, zeroring::SubscribeStart::kOldestAvailable);
    zeroring::SlotPubSubRing<uint32_t>::Subscriber sub_latest(ring, zeroring::SubscribeStart::kLatestSample);

    uint32_t v = 0u;
    ASSERT_TRUE(sub_oldest.try_pop(v));
    ASSERT_EQ(v, 20u);
    ASSERT_TRUE(sub_oldest.try_pop(v));
    ASSERT_EQ(v, 30u);
    ASSERT_FALSE(sub_oldest.try_pop(v));

    ASSERT_TRUE(sub_latest.try_pop(v));
    ASSERT_EQ(v, 30u);
    ASSERT_FALSE(sub_latest.try_pop(v));

    // sub_tail skipped item 10 due to 2-slot overwrite; reads 20 then 30 with dropped()==1.
    uint32_t drop = 0u;
    ASSERT_TRUE(sub_tail.has_data());
    ASSERT_TRUE(sub_tail.try_pop(v, &drop));
    ASSERT_EQ(v, 20u);
    ASSERT_EQ(drop, 1u);
    ASSERT_EQ(sub_tail.dropped(), 1u);
    ASSERT_TRUE(sub_tail.try_pop(v, &drop));
    ASSERT_EQ(v, 30u);
    ASSERT_EQ(drop, 0u);
  }

  // try_pop_latest + Subscriber move safety.
  {
    zeroring::SlotPubSubOptions opt;
    opt.capacity = 8u;
    opt.enable_notify = false;
    zeroring::SlotPubSubRing<uint32_t> ring(opt);
    zeroring::SlotPubSubRing<uint32_t>::Publisher pub(ring);
    zeroring::SlotPubSubRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kTail);

    ASSERT_TRUE(pub.try_publish(100u));
    ASSERT_TRUE(pub.try_publish(200u));
    ASSERT_TRUE(pub.try_publish(300u));

    uint32_t v = 0u;
    uint32_t drop = 0u;
    ASSERT_TRUE(sub.try_pop_latest(v, &drop));
    ASSERT_EQ(v, 300u);
    ASSERT_EQ(drop, 2u);
    ASSERT_FALSE(sub.has_data());
    ASSERT_FALSE(sub.try_pop(v));

    zeroring::SlotPubSubRing<uint32_t>::Subscriber moved(std::move(sub));
    ASSERT_FALSE(sub.valid());
    ASSERT_TRUE(moved.valid());
    ASSERT_TRUE(pub.try_publish(400u));
    ASSERT_TRUE(moved.try_pop(v));
    ASSERT_EQ(v, 400u);
  }

  // Odd3 (3-byte) & alignas(64) over-aligned payloads without out-of-bounds write or misalignment.
  {
    zeroring::SlotPubSubOptions opt;
    opt.capacity = 8u;
    opt.enable_notify = false;
    zeroring::SlotPubSubRing<Odd3> odd_ring(opt);
    zeroring::SlotPubSubRing<Odd3>::Publisher pub(odd_ring);
    zeroring::SlotPubSubRing<Odd3>::Subscriber sub(odd_ring, zeroring::SubscribeStart::kTail);

    for (uint8_t i = 0; i < 16u; ++i) {
      Odd3 in{i, static_cast<uint8_t>(i + 1u), static_cast<uint8_t>(i ^ 0x5Au)};
      ASSERT_TRUE(pub.try_publish(in));
      std::array<uint8_t, 8> guarded{};
      guarded.fill(0xCCu);
      Odd3 out{};
      ASSERT_TRUE(sub.try_pop(out));
      std::memcpy(guarded.data(), &out, sizeof(Odd3));
      ASSERT_EQ(guarded[0], i);
      ASSERT_EQ(guarded[1], static_cast<uint8_t>(i + 1u));
      ASSERT_EQ(guarded[2], static_cast<uint8_t>(i ^ 0x5Au));
      ASSERT_EQ(guarded[3], 0xCCu);
    }

    zeroring::SlotPubSubRing<OverAligned64> aligned_ring(opt);
    zeroring::SlotPubSubRing<OverAligned64>::Publisher apub(aligned_ring);
    zeroring::SlotPubSubRing<OverAligned64>::Subscriber asub(aligned_ring, zeroring::SubscribeStart::kTail);
    for (uint64_t i = 1u; i <= 12u; ++i) {
      ASSERT_TRUE(apub.try_publish(OverAligned64{i, i * 17u}));
      OverAligned64 out{};
      ASSERT_TRUE(asub.try_pop(out));
      ASSERT_EQ(out.seq, i);
      ASSERT_EQ(out.tag, i * 17u);
    }
  }
}

TEST(SlotPubSubRingTest, VarLenMultiSlotBasicWrapAndTruncation) {
  zeroring::SlotPubSubOptions opt;
  opt.capacity = 16u;
  opt.granule_bytes = 32u;
  opt.enable_notify = false;

  auto ring = zeroring::ByteSlotPubSubRing::Create(opt);
  ASSERT_EQ(ring->capacity(), 16u);
  ASSERT_EQ(ring->granule_bytes(), 32u);
  ASSERT_EQ(ring->max_frame_bytes(), 8u * 32u - 4u);  // 252 B

  zeroring::ByteSlotPubSubRing::Publisher pub(ring);
  zeroring::ByteSlotPubSubRing::Subscriber sub(ring, zeroring::SubscribeStart::kTail);

  uint8_t dummy[300]{};
  ASSERT_FALSE(pub.try_write_bytes(dummy, 0u));
  ASSERT_FALSE(pub.try_write_bytes(dummy, ring->max_frame_bytes() + 1u));

  // Alternating small (1-slot) and large (up to max_frame_bytes=252, K=8 slots) across many wraps.
  const size_t sizes[] = {8u, 28u, 100u, 200u, 12u, 252u, 60u, 19u};
  for (uint32_t iter = 0u; iter < 64u; ++iter) {
    const size_t sz = sizes[iter % (sizeof(sizes) / sizeof(sizes[0]))];
    std::vector<uint8_t> frame(sz);
    for (size_t i = 0; i < sz; ++i) {
      frame[i] = static_cast<uint8_t>((iter * 31u + i * 7u) & 0xFFu);
    }
    ASSERT_TRUE(pub.try_write_bytes(frame.data(), sz));

    // Small buffer triggers truncated without advancing cursor.
    if (sz > 10u) {
      std::array<uint8_t, 10> tiny{};
      const auto trunc = sub.try_read_bytes(tiny.data(), tiny.size());
      ASSERT_FALSE(trunc);
      ASSERT_TRUE(trunc.truncated);
      ASSERT_EQ(trunc.required, sz);
      ASSERT_TRUE(sub.has_data());
    }

    std::vector<uint8_t> out(sz);
    const auto ok = sub.try_read_bytes(out.data(), out.size());
    ASSERT_TRUE(ok);
    ASSERT_FALSE(ok.truncated);
    ASSERT_EQ(ok.count, sz);
    ASSERT_EQ(std::memcmp(out.data(), frame.data(), sz), 0);
    ASSERT_FALSE(sub.has_data());
  }

  // Publish mixed frames without reading and verify kOldestAvailable + try_read_latest_bytes.
  for (uint32_t iter = 0u; iter < 5u; ++iter) {
    const size_t sz = (iter == 2u) ? 180u : 20u;
    std::vector<uint8_t> msg(sz, static_cast<uint8_t>(0x40u + iter));
    msg[0] = static_cast<uint8_t>(iter);
    ASSERT_TRUE(pub.try_write_bytes(msg.data(), msg.size()));
  }

  zeroring::ByteSlotPubSubRing::Subscriber sub_latest_test(ring, zeroring::SubscribeStart::kOldestAvailable);
  std::array<uint8_t, 256> buf{};
  const auto first = sub_latest_test.try_read_bytes(buf.data(), buf.size());
  ASSERT_TRUE(first);

  const auto latest = sub_latest_test.try_read_latest_bytes(buf.data(), buf.size());
  ASSERT_TRUE(latest);
  ASSERT_EQ(latest.count, 20u);
  ASSERT_EQ(buf[0], 4u);
  ASSERT_FALSE(sub_latest_test.has_data());

  // Fresh subscriber with kLatestSample immediately jumps to frame 4 (skipping tail Cont slots if any).
  zeroring::ByteSlotPubSubRing::Subscriber sub_init_latest(ring, zeroring::SubscribeStart::kLatestSample);
  const auto init_res = sub_init_latest.try_read_bytes(buf.data(), buf.size());
  ASSERT_TRUE(init_res);
  ASSERT_EQ(init_res.count, 20u);
  ASSERT_EQ(buf[0], 4u);
}

TEST(SlotPubSubRingTest, DeterministicWritingSupersededPreemption) {
  // Part A: Fixed-size ring preemption simulation.
  {
    zeroring::SlotPubSubOptions opt;
    opt.capacity = 8u;
    opt.enable_notify = false;
    auto ring = zeroring::SlotPubSubRing<uint32_t>::Create(opt);
    zeroring::SlotPubSubRing<uint32_t>::Publisher pub(ring);
    zeroring::SlotPubSubRing<uint32_t>::Subscriber sub_early(ring, zeroring::SubscribeStart::kTail);

    // Slow writer claims slot 0 (seq = 8) and freezes in kStateWriting.
    Hook::seed_slot_pubsub(*ring, 9u);
    auto& slot0 = Hook::slot_pubsub_ver_at(*ring, 0u);
    slot0.store(zeroring::detail::SlotPubSubRingCore::MakeVer(
                    8u, zeroring::detail::SlotPubSubRingCore::kStateWriting),
                std::memory_order_release);

    // Concurrent faster writes wrap past slot 0 (seq = 16 -> marks slot 0 kStateWritingSuperseded and skips it!).
    for (uint32_t v = 1u; v <= 12u; ++v) {
      ASSERT_TRUE(pub.try_publish(1000u + v));
    }

    const uint32_t s0_ver = slot0.load(std::memory_order_acquire);
    ASSERT_EQ(zeroring::detail::SlotPubSubRingCore::VerState(s0_ver),
              zeroring::detail::SlotPubSubRingCore::kStateWritingSuperseded);

    // Reader must advance cleanly without spinning or stalling on superseded slot 0!
    uint32_t got = 0u;
    size_t count = 0u;
    while (sub_early.try_pop(got)) {
      ASSERT_GE(got, 1001u);
      ASSERT_LE(got, 1012u);
      ++count;
    }
    ASSERT_GE(count, 6u);
    ASSERT_EQ(got, 1012u);

    // Slow writer completes its memcpy late, fails CAS, and runs fetch_and(~kStateMask).
    slot0.fetch_and(~zeroring::detail::SlotPubSubRingCore::kStateMask, std::memory_order_release);
    ASSERT_EQ(zeroring::detail::SlotPubSubRingCore::VerState(slot0.load(std::memory_order_acquire)),
              zeroring::detail::SlotPubSubRingCore::kStateFree);

    // Slot 0 is now unlocked and reusable again on the next wrap.
    for (uint32_t v = 13u; v <= 24u; ++v) {
      ASSERT_TRUE(pub.try_publish(1000u + v));
    }
    while (sub_early.try_pop(got)) {
      ++count;
    }
    ASSERT_EQ(got, 1024u);
  }

  // Part B: Multi-slot var-len preemption rollback around frozen kStateWriting slot.
  {
    zeroring::SlotPubSubOptions opt;
    opt.capacity = 16u;
    opt.granule_bytes = 32u;
    opt.enable_notify = false;
    auto ring = zeroring::ByteSlotPubSubRing::Create(opt);
    zeroring::ByteSlotPubSubRing::Publisher pub(ring);

    // Freeze slot 3 in kStateWriting (seq = 19) with write_seq_ = 20.
    Hook::seed_slot_pubsub(*ring, 20u);
    auto& slot3 = Hook::slot_pubsub_ver_at(*ring, 3u);
    slot3.store(zeroring::detail::SlotPubSubRingCore::MakeVer(
                    19u, zeroring::detail::SlotPubSubRingCore::kStateWriting),
                std::memory_order_release);

    zeroring::ByteSlotPubSubRing::Subscriber sub(ring, zeroring::SubscribeStart::kTail);

    // Publish 16 multi-slot (~80B, K=3) frames wrapping cleanly around frozen slot 3 (rolled back & skipped cleanly).
    for (uint32_t m = 1u; m <= 16u; ++m) {
      std::array<uint8_t, 80> msg{};
      std::memcpy(msg.data(), &m, sizeof(m));
      for (size_t i = 4u; i < msg.size(); ++i) {
        msg[i] = static_cast<uint8_t>((m * 7u + i) & 0xFFu);
      }
      ASSERT_TRUE(pub.try_write_bytes(msg.data(), msg.size()));
    }

    ASSERT_EQ(zeroring::detail::SlotPubSubRingCore::VerState(slot3.load(std::memory_order_acquire)),
              zeroring::detail::SlotPubSubRingCore::kStateWritingSuperseded);

    std::array<uint8_t, 128> out{};
    uint32_t last_m = 0u;
    size_t read_cnt = 0u;
    while (auto res = sub.try_read_bytes(out.data(), out.size())) {
      ASSERT_EQ(res.count, 80u);
      uint32_t m = 0u;
      std::memcpy(&m, out.data(), sizeof(m));
      ASSERT_GT(m, last_m);
      for (size_t i = 4u; i < res.count; ++i) {
        ASSERT_EQ(out[i], static_cast<uint8_t>((m * 7u + i) & 0xFFu));
      }
      last_m = m;
      ++read_cnt;
    }
    ASSERT_GT(read_cnt, 0u);
    ASSERT_EQ(last_m, 16u);
  }
}

TEST(SlotPubSubRingTest, Wraparound29BitAnd32BitSeqRollover) {
  // 1. Fixed mode crossing 29-bit VerSeq (0x1FFFFFFF -> 0x00000000) and full 32-bit write_seq_ rollover.
  const uint32_t kSeeds[] = {0x1FFFFFFBu, 0xFFFFFFFCu};
  for (uint32_t base : kSeeds) {
    zeroring::SlotPubSubOptions opt;
    opt.capacity = 8u;
    opt.enable_notify = false;
    auto ring = zeroring::SlotPubSubRing<uint64_t>::Create(opt);
    Hook::seed_slot_pubsub(*ring, base);

    zeroring::SlotPubSubRing<uint64_t>::Publisher pub(ring);
    zeroring::SlotPubSubRing<uint64_t>::Subscriber sub_tail(ring, zeroring::SubscribeStart::kTail);

    for (uint64_t i = 1u; i <= 32u; ++i) {
      ASSERT_TRUE(pub.try_publish(i));
    }

    zeroring::SlotPubSubRing<uint64_t>::Subscriber sub_old(ring, zeroring::SubscribeStart::kOldestAvailable);
    zeroring::SlotPubSubRing<uint64_t>::Subscriber sub_lat(ring, zeroring::SubscribeStart::kLatestSample);

    uint64_t val = 0u;
    uint64_t prev = 0u;
    size_t cnt_tail = 0u;
    while (sub_tail.try_pop(val)) {
      ASSERT_GT(val, prev);
      prev = val;
      ++cnt_tail;
    }
    ASSERT_EQ(cnt_tail, 8u);
    ASSERT_EQ(prev, 32u);
    ASSERT_EQ(sub_tail.dropped(), 24u);

    size_t cnt_old = 0u;
    prev = 0u;
    while (sub_old.try_pop(val)) {
      ASSERT_GT(val, prev);
      prev = val;
      ++cnt_old;
    }
    ASSERT_EQ(cnt_old, 8u);
    ASSERT_EQ(prev, 32u);

    ASSERT_TRUE(sub_lat.try_pop(val));
    ASSERT_EQ(val, 32u);
    ASSERT_FALSE(sub_lat.has_data());

    // Continue pushing in sync across boundary cleanly.
    ASSERT_TRUE(pub.try_publish(33u));
    ASSERT_TRUE(sub_tail.try_pop_latest(val));
    ASSERT_EQ(val, 33u);
  }

  // 2. Var-len multi-slot crossing 29-bit VerSeq rollover.
  {
    zeroring::SlotPubSubOptions opt;
    opt.capacity = 16u;
    opt.granule_bytes = 32u;
    opt.enable_notify = false;
    auto ring = zeroring::ByteSlotPubSubRing::Create(opt);
    Hook::seed_slot_pubsub(*ring, 0x1FFFFFFDu);

    zeroring::ByteSlotPubSubRing::Publisher pub(ring);
    zeroring::ByteSlotPubSubRing::Subscriber sub(ring, zeroring::SubscribeStart::kTail);

    for (uint32_t i = 1u; i <= 32u; ++i) {
      const size_t len = 12u + ((i * 29u) % 140u);
      std::vector<uint8_t> msg(len);
      std::memcpy(msg.data(), &i, sizeof(i));
      for (size_t b = 4u; b < len; ++b) {
        msg[b] = static_cast<uint8_t>((i + b * 11u) & 0xFFu);
      }
      ASSERT_TRUE(pub.try_write_bytes(msg.data(), len));

      std::array<uint8_t, 256> out{};
      const auto r = sub.try_read_bytes(out.data(), out.size());
      ASSERT_TRUE(r);
      ASSERT_EQ(r.count, len);
      ASSERT_EQ(std::memcmp(out.data(), msg.data(), len), 0);
    }
  }
}

TEST(SlotPubSubRingTest, ConcurrentMultiWriterFixedStress) {
  struct Packet {
    uint32_t writer_id;
    uint32_t seq;
    uint32_t crc;
    std::array<uint32_t, 5> payload;
  };

  zeroring::SlotPubSubOptions opt;
  opt.capacity = 32u;
  opt.enable_notify = false;
  auto ring = zeroring::SlotPubSubRing<Packet>::Create(opt);

  constexpr size_t kWriters = 8u;
  constexpr size_t kSubscribers = 6u;
  constexpr uint32_t kPerWriter = 4000u;

  std::atomic<size_t> writers_done{0u};
  std::atomic<size_t> total_reads{0u};

  std::vector<std::thread> subs;
  for (size_t s = 0u; s < kSubscribers; ++s) {
    subs.emplace_back([&, s]() {
      const bool use_latest = (s >= 4u);
      const auto start = (s & 1u) ? zeroring::SubscribeStart::kOldestAvailable : zeroring::SubscribeStart::kTail;
      zeroring::SlotPubSubRing<Packet>::Subscriber sub(ring, start);
      std::array<int64_t, kWriters> last_seq{};
      last_seq.fill(-1);
      size_t local_ok = 0u;

      while (true) {
        Packet p{};
        const bool got = use_latest ? sub.try_pop_latest(p) : sub.try_pop(p);
        if (!got) {
          if (writers_done.load(std::memory_order_acquire) == kWriters) {
            if (!(use_latest ? sub.try_pop_latest(p) : sub.try_pop(p))) {
              break;
            }
          } else {
            if ((s & 1u) != 0u) {
              std::this_thread::yield();
            } else {
              zeroring::CpuRelax();
            }
            continue;
          }
        }
        ASSERT_LT(p.writer_id, kWriters);
        ASSERT_GT(static_cast<int64_t>(p.seq), last_seq[p.writer_id]);
        last_seq[p.writer_id] = static_cast<int64_t>(p.seq);
        const uint32_t expected_crc =
            Crc32Simple(reinterpret_cast<const uint8_t*>(p.payload.data()), sizeof(p.payload)) ^ p.writer_id ^ p.seq;
        ASSERT_EQ(p.crc, expected_crc);
        ++local_ok;
      }
      total_reads.fetch_add(local_ok, std::memory_order_relaxed);
    });
  }

  std::vector<std::thread> writers;
  for (size_t w = 0u; w < kWriters; ++w) {
    writers.emplace_back([&, w]() {
      zeroring::SlotPubSubRing<Packet>::Publisher pub(ring);
      for (uint32_t seq = 0u; seq < kPerWriter; ++seq) {
        Packet p{};
        p.writer_id = static_cast<uint32_t>(w);
        p.seq = seq;
        for (size_t k = 0u; k < p.payload.size(); ++k) {
          p.payload[k] = static_cast<uint32_t>(w * 100003u + seq * 131u + k * 17u);
        }
        p.crc = Crc32Simple(reinterpret_cast<const uint8_t*>(p.payload.data()), sizeof(p.payload)) ^ p.writer_id ^ p.seq;
        (void)pub.try_publish(p);
      }
      writers_done.fetch_add(1u, std::memory_order_release);
    });
  }

  for (auto& t : writers) t.join();
  ring->close();
  for (auto& t : subs) t.join();
  ASSERT_GT(total_reads.load(), 0u);
}

TEST(SlotPubSubRingTest, ConcurrentMultiWriterVarLenMultiSlotStress) {
  struct VarHdr {
    uint32_t writer_id;
    uint32_t seq;
    uint32_t len;
    uint32_t crc;
  };

  zeroring::SlotPubSubOptions opt;
  opt.capacity = 64u;
  opt.granule_bytes = 32u;
  opt.enable_notify = false;
  auto ring = zeroring::ByteSlotPubSubRing::Create(opt);

  constexpr size_t kWriters = 4u;
  constexpr size_t kSubscribers = 4u;
  constexpr uint32_t kPerWriter = 3000u;

  std::atomic<size_t> writers_done{0u};
  std::atomic<size_t> total_reads{0u};

  std::vector<std::thread> subs;
  for (size_t s = 0u; s < kSubscribers; ++s) {
    subs.emplace_back([&, s]() {
      const bool use_latest = (s >= 2u);
      zeroring::ByteSlotPubSubRing::Subscriber sub(ring, zeroring::SubscribeStart::kTail);
      std::array<uint8_t, 512> buf{};
      std::array<int64_t, kWriters> last_seq{};
      last_seq.fill(-1);
      size_t local_ok = 0u;

      while (true) {
        auto res = use_latest ? sub.try_read_latest_bytes(buf.data(), buf.size())
                              : sub.try_read_bytes(buf.data(), buf.size());
        ASSERT_FALSE(res.truncated);
        if (!res) {
          if (writers_done.load(std::memory_order_acquire) == kWriters) {
            res = use_latest ? sub.try_read_latest_bytes(buf.data(), buf.size())
                             : sub.try_read_bytes(buf.data(), buf.size());
            if (!res) break;
          } else {
            if ((s & 1u) != 0u) {
              std::this_thread::yield();
            } else {
              zeroring::CpuRelax();
            }
            continue;
          }
        }
        ASSERT_GE(res.count, sizeof(VarHdr));
        VarHdr hdr{};
        std::memcpy(&hdr, buf.data(), sizeof(VarHdr));
        ASSERT_LT(hdr.writer_id, kWriters);
        ASSERT_EQ(res.count, sizeof(VarHdr) + hdr.len);
        ASSERT_GT(static_cast<int64_t>(hdr.seq), last_seq[hdr.writer_id]);
        last_seq[hdr.writer_id] = static_cast<int64_t>(hdr.seq);
        const uint32_t actual_crc = Crc32Simple(buf.data() + sizeof(VarHdr), hdr.len);
        ASSERT_EQ(actual_crc, hdr.crc);
        ++local_ok;
      }
      total_reads.fetch_add(local_ok, std::memory_order_relaxed);
    });
  }

  std::vector<std::thread> writers;
  for (size_t w = 0u; w < kWriters; ++w) {
    writers.emplace_back([&, w]() {
      zeroring::ByteSlotPubSubRing::Publisher pub(ring);
      std::array<uint8_t, 320> pkt{};
      for (uint32_t seq = 0u; seq < kPerWriter; ++seq) {
        const uint32_t plen = ((seq % 9u) == 0u) ? 260u : (4u + ((w * 29u + seq * 13u) % 44u));
        for (uint32_t i = 0u; i < plen; ++i) {
          pkt[sizeof(VarHdr) + i] = static_cast<uint8_t>((w * 71u + seq * 17u + i * 5u) & 0xFFu);
        }
        const uint32_t crc = Crc32Simple(pkt.data() + sizeof(VarHdr), plen);
        VarHdr hdr{static_cast<uint32_t>(w), seq, plen, crc};
        std::memcpy(pkt.data(), &hdr, sizeof(VarHdr));
        (void)pub.try_write_bytes(pkt.data(), sizeof(VarHdr) + plen);
      }
      writers_done.fetch_add(1u, std::memory_order_release);
    });
  }

  for (auto& t : writers) t.join();
  ring->close();
  for (auto& t : subs) t.join();
  ASSERT_GT(total_reads.load(), 0u);
}

TEST(SlotPubSubRingTest, StaticSlotPubSubRingAndNotifyHooks) {
  zeroring::RingNotifyBinding fixed_notify;
  zeroring::SlotPubSubOptions opt;
  opt.notify_hooks = fixed_notify.hooks();

  zeroring::StaticSlotPubSubRing<uint64_t, 8> static_fixed(opt);
  zeroring::StaticSlotPubSubRing<uint64_t, 8>::Publisher fpub(static_fixed);
  zeroring::StaticSlotPubSubRing<uint64_t, 8>::Subscriber fsub(static_fixed, zeroring::SubscribeStart::kTail);

  std::thread producer([&]() {
    std::this_thread::sleep_for(15ms);
    ASSERT_TRUE(fpub.try_publish(777ULL));
    std::this_thread::sleep_for(15ms);
    static_fixed->close();
  });

  uint64_t out = 0u;
  ASSERT_TRUE(fsub.pop_for(out, 500ms));
  ASSERT_EQ(out, 777ULL);
  ASSERT_FALSE(fsub.pop(out));  // Unblocks cleanly on close() after drain!
  producer.join();

  zeroring::RingNotifyBinding var_notify;
  zeroring::SlotPubSubOptions vopt;
  vopt.notify_hooks = var_notify.hooks();
  zeroring::StaticByteSlotPubSubRing<32, 32> static_var(vopt);
  zeroring::StaticByteSlotPubSubRing<32, 32>::Publisher vpub(static_var);
  zeroring::StaticByteSlotPubSubRing<32, 32>::Subscriber vsub(static_var, zeroring::SubscribeStart::kTail);

  std::thread vproducer([&]() {
    std::this_thread::sleep_for(15ms);
    const std::array<uint8_t, 72> msg{42u};
    ASSERT_TRUE(vpub.try_write_bytes(msg.data(), msg.size()));
    std::this_thread::sleep_for(15ms);
    static_var->close();
  });

  std::array<uint8_t, 128> vout{};
  const auto vr = vsub.read_bytes_for(vout.data(), vout.size(), 500ms);
  ASSERT_TRUE(vr);
  ASSERT_EQ(vr.count, 72u);
  ASSERT_EQ(vout[0], 42u);
  const auto vr_closed = vsub.read_bytes(vout.data(), vout.size());
  ASSERT_FALSE(vr_closed);
  vproducer.join();
}

}  // namespace

#include "zeroring/pubsub_ring.h"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <thread>
#include <vector>

namespace {

TEST(PubSubDropOldestTest, VariableLengthBroadcastFastAndSlowSubscribersWithDropReport) {
  zeroring::PubSubOptions opt;
  opt.capacity_bytes = 512;
  opt.enable_notify = false;

  auto ring = zeroring::BytePubSubRing::Create(opt);
  zeroring::BytePubSubRing::Publisher pub(ring);

  // Fast subscriber keeps up; slow subscriber falls behind by multiple laps.
  zeroring::BytePubSubRing::Subscriber fast_sub(ring, zeroring::SubscribeStart::kTail);
  zeroring::BytePubSubRing::Subscriber slow_sub(ring, zeroring::SubscribeStart::kTail);

  constexpr uint32_t kTotalMsgs = 200;
  uint32_t fast_received = 0;

  for (uint32_t seq = 0; seq < kTotalMsgs; ++seq) {
    const size_t body_len = 8u + (seq % 47u);  // 8..54 bytes arbitrary variable length
    std::vector<uint8_t> frame(4u + body_len);
    std::memcpy(frame.data(), &seq, sizeof(seq));
    for (size_t b = 0; b < body_len; ++b) {
      frame[4u + b] = static_cast<uint8_t>((seq * 13u + b * 7u) & 0xFFu);
    }

    ASSERT_TRUE(pub.try_write_bytes(frame.data(), frame.size()));

    // Fast subscriber reads immediately -> zero drops!
    std::array<uint8_t, 128> out{};
    const auto res = fast_sub.try_read_bytes(out.data(), out.size());
    ASSERT_TRUE(res);
    ASSERT_EQ(res.count, frame.size());
    ASSERT_EQ(res.dropped_bytes, 0u);
    ASSERT_EQ(std::memcmp(out.data(), frame.data(), frame.size()), 0);
    ++fast_received;
  }
  ASSERT_EQ(fast_received, kTotalMsgs);
  ASSERT_EQ(fast_sub.dropped_bytes(), 0u);

  // Now slow_sub wakes up after ~6 KB was written through a 512B ring (~12 laps!).
  std::array<uint8_t, 128> slow_buf{};
  uint32_t last_seq = 0;
  bool first_slow = true;
  size_t slow_count = 0;

  while (auto res = slow_sub.try_read_bytes(slow_buf.data(), slow_buf.size())) {
    ASSERT_GE(res.count, 12u);
    uint32_t seq = 0;
    std::memcpy(&seq, slow_buf.data(), sizeof(seq));
    const size_t expected_len = 4u + 8u + (seq % 47u);
    ASSERT_EQ(res.count, expected_len);
    for (size_t b = 0; b < expected_len - 4u; ++b) {
      ASSERT_EQ(slow_buf[4u + b], static_cast<uint8_t>((seq * 13u + b * 7u) & 0xFFu));
    }
    if (first_slow) {
      ASSERT_GT(res.dropped_bytes, 0u);
      first_slow = false;
    } else {
      ASSERT_EQ(seq, last_seq + 1u);
    }
    last_seq = seq;
    ++slow_count;
  }

  // Must have recovered multiple buffered frames at the end of the stream, ending at kTotalMsgs - 1!
  ASSERT_GE(slow_count, 3u);
  ASSERT_EQ(last_seq, kTotalMsgs - 1u);
  ASSERT_GT(slow_sub.dropped_bytes(), 0u);
}

TEST(PubSubDropOldestTest, AdversarialPayloadPatternsAndTruncationRetry) {
  zeroring::PubSubOptions opt;
  opt.capacity_bytes = 256;
  opt.enable_notify = false;

  zeroring::PubSubRing<uint8_t> ring(opt);
  zeroring::PubSubRing<uint8_t>::Publisher pub(ring);
  zeroring::PubSubRing<uint8_t>::Subscriber sub(ring);

  // Fill payloads with bit patterns mimicking every possible (lap_mod_8 << 28) | len and kSkipBit.
  for (uint32_t lap = 0; lap < 1500; ++lap) {
    const size_t len = 9u + ((lap * 19u) % 61u);
    std::vector<uint8_t> msg(len);
    for (size_t i = 0; i < len; ++i) {
      const uint32_t fake_hdr = ((lap & 7u) << 28u) | 16u;
      msg[i] = static_cast<uint8_t>((fake_hdr >> ((i & 3u) * 8u)) & 0xFFu);
    }
    ASSERT_TRUE(pub.try_write_bytes(msg.data(), msg.size()));

    // First attempt with a too-small buffer (4 bytes) -> must report truncated without advancing cursor!
    std::array<uint8_t, 4> tiny{};
    const auto trunc = sub.try_read(tiny.data(), tiny.size());
    ASSERT_FALSE(trunc);
    ASSERT_TRUE(trunc.truncated);
    ASSERT_EQ(trunc.required, len);

    // Retry with adequate buffer -> succeeds with exact bytes!
    std::vector<uint8_t> full(trunc.required);
    const auto ok = sub.try_read(full.data(), full.size());
    ASSERT_TRUE(ok);
    ASSERT_FALSE(ok.truncated);
    ASSERT_EQ(ok.count, len);
    ASSERT_EQ(std::memcmp(full.data(), msg.data(), len), 0);
    ASSERT_FALSE(sub.try_read(full.data(), full.size()));
  }
}

TEST(PubSubDropOldestTest, ConcurrentMultiWriterAndSixSubscribersSeqlockIntegrityUnderOverwrite) {
  // Heavy overwrite stress: 2 writers + 6 subscribers at wildly different speeds on a small 2 KiB ring.
  // Verifies ZERO torn payloads ever pass Seqlock validation (including under Clang TSan!).
  zeroring::PubSubOptions opt;
  opt.capacity_bytes = 2048;
  opt.enable_notify = false;

  auto ring = zeroring::ByteMultiPubSubRing::Create(opt);

  struct PacketHeader {
    uint32_t writer_id;
    uint32_t seq;
    uint32_t payload_len;
    uint32_t crc;
  };

  constexpr size_t kWriters = 2;
  constexpr size_t kSubscribers = 6;
  constexpr uint32_t kMsgsPerWriter = 15000;
  std::atomic<size_t> writers_done{0};

  std::vector<std::thread> sub_threads;
  std::atomic<size_t> total_verified_packets{0};

  for (size_t s = 0; s < kSubscribers; ++s) {
    sub_threads.emplace_back([&, s] {
      zeroring::ByteMultiPubSubRing::Subscriber sub(ring, zeroring::SubscribeStart::kTail);
      std::array<uint8_t, 256> buf{};
      std::array<int64_t, kWriters> last_seq{{-1, -1}};
      size_t local_ok = 0;

      while (true) {
        auto res = sub.try_read_bytes(buf.data(), buf.size());
        if (!res) {
          if (writers_done.load(std::memory_order_acquire) == kWriters) {
            res = sub.try_read_bytes(buf.data(), buf.size());
            if (!res) break;
          } else {
            if ((s & 1u) != 0u) {
              // Deliberately make odd subscribers slower to force heavy overwrite + anchor resync!
              std::this_thread::yield();
            } else {
              zeroring::CpuRelax();
            }
            continue;
          }
        }

        ASSERT_GE(res.count, sizeof(PacketHeader));
        PacketHeader hdr{};
        std::memcpy(&hdr, buf.data(), sizeof(PacketHeader));
        ASSERT_LT(hdr.writer_id, kWriters);
        ASSERT_EQ(res.count, sizeof(PacketHeader) + hdr.payload_len);

        // Per-writer sequence MUST strictly increase even across drops!
        ASSERT_GT(static_cast<int64_t>(hdr.seq), last_seq[hdr.writer_id]);
        last_seq[hdr.writer_id] = static_cast<int64_t>(hdr.seq);

        uint32_t crc = 0x811C9DC5u;
        for (uint32_t i = 0; i < hdr.payload_len; ++i) {
          crc = (crc ^ buf[sizeof(PacketHeader) + i]) * 0x01000193u;
        }
        ASSERT_EQ(crc, hdr.crc);
        ++local_ok;
      }
      total_verified_packets.fetch_add(local_ok, std::memory_order_relaxed);
    });
  }

  std::vector<std::thread> writer_threads;
  for (size_t w = 0; w < kWriters; ++w) {
    writer_threads.emplace_back([&, w] {
      zeroring::ByteMultiPubSubRing::Publisher pub(ring);
      std::array<uint8_t, 192> pkt{};
      for (uint32_t seq = 0; seq < kMsgsPerWriter; ++seq) {
        const uint32_t plen = 4u + ((w * 29u + seq * 17u) % 120u);
        uint32_t crc = 0x811C9DC5u;
        for (uint32_t i = 0; i < plen; ++i) {
          const uint8_t b = static_cast<uint8_t>((w * 53u + seq * 7u + i * 3u) & 0xFFu);
          pkt[sizeof(PacketHeader) + i] = b;
          crc = (crc ^ b) * 0x01000193u;
        }
        PacketHeader hdr{static_cast<uint32_t>(w), seq, plen, crc};
        std::memcpy(pkt.data(), &hdr, sizeof(PacketHeader));
        ASSERT_TRUE(pub.try_write_bytes(pkt.data(), sizeof(PacketHeader) + plen));
      }
      writers_done.fetch_add(1, std::memory_order_release);
    });
  }

  for (auto& t : writer_threads) t.join();
  ring->close();
  for (auto& t : sub_threads) t.join();
  ASSERT_GT(total_verified_packets.load(), 0u);
}

}  // namespace

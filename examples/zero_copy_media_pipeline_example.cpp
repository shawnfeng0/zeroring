#include <array>
#include <cstdint>
#include <iostream>

#include "zeroring/chunk_pool.h"
#include "zeroring/latest_buffer.h"

// Demonstrates large-payload zero-copy pipelines without copying frame bytes:
// 1. ZeroCopyBroadcast<CameraFrame>: slow subscriber pins Frame #1 while publisher overwrites
//    dozens of newer frames; ChunkPool automatically skips the pinned chunk with zero byte copies.
// 2. LatestBuffer<ImuSnapshot, 3>: wait-free keep-last(1) zero-copy N-Buffer for latest state.

struct CameraFrame {
  uint64_t frame_id{0};
  uint32_t width{1920};
  uint32_t height{1080};
  std::array<uint8_t, 4096> preview_bytes{};
};

struct ImuSnapshot {
  uint64_t timestamp_us{0};
  float roll{0.0f};
  float pitch{0.0f};
  float yaw{0.0f};
};

int main() {
  // 1. ZeroCopyBroadcast over ChunkPool (Iceoryx-style loan / publish / pin)
  {
    zeroring::ZeroCopyBroadcast<CameraFrame>::Options opt;
    opt.ring_capacity = 4;
    opt.extra_chunks = 4;  // 8 total pooled chunks
    opt.chunk_elements = 1;

    auto topic = zeroring::ZeroCopyBroadcast<CameraFrame>::Create(opt);
    zeroring::ZeroCopyBroadcast<CameraFrame>::Subscriber ai_detector(*topic);
    zeroring::ZeroCopyBroadcast<CameraFrame>::Subscriber recorder(*topic);

    // Publish frame 1 and let ai_detector pin it for heavy inference
    {
      auto lease = topic->allocate();
      lease.emplace_back();
      lease.data()->frame_id = 1;
      lease.data()->preview_bytes[0] = 0xAB;
      topic->publish(std::move(lease));
    }

    auto pinned = ai_detector.try_read();
    const CameraFrame* pinned_ptr = pinned.data();
    auto rec1 = recorder.try_read();
    std::cout << "[ZeroCopyBroadcast] shared address match=" << (rec1.data() == pinned_ptr ? "true" : "false")
              << " frame_id=" << pinned->frame_id << "\n";
    rec1.reset();

    // Publish 20 more frames while ai_detector still holds Frame #1
    for (uint64_t id = 2; id <= 21; ++id) {
      auto lease = topic->allocate();
      lease.emplace_back();
      lease.data()->frame_id = id;
      lease.data()->preview_bytes[0] = static_cast<uint8_t>(id);
      topic->publish(std::move(lease));

      auto fast = recorder.try_read();
      (void)fast;
    }

    std::cout << "[ZeroCopyBroadcast] pinned frame still intact after 20 overwrites: id=" << pinned->frame_id
              << " byte0=0x" << std::hex << static_cast<int>(pinned->preview_bytes[0]) << std::dec << "\n";
    pinned.reset();

    uint64_t dropped = 0;
    auto resumed = ai_detector.try_read(&dropped);
    std::cout << "[ZeroCopyBroadcast] ai_detector resumed at frame_id=" << resumed->frame_id << " (skipped " << dropped
              << " older frames)\n";
  }

  // 2. LatestBuffer<ImuSnapshot, 3>: wait-free keep-last(1) zero-copy state sharing
  {
    auto imu_state = zeroring::LatestBuffer<ImuSnapshot, 3>::Create();
    for (uint64_t i = 1; i <= 50; ++i) {
      imu_state->write(ImuSnapshot{i * 1000ULL, 0.1f * static_cast<float>(i), -0.05f, 1.57f});
    }
    if (auto snap = imu_state->read_latest()) {
      std::cout << "[LatestBuffer] latest IMU ts=" << snap->timestamp_us << "us roll=" << snap->roll << "\n";
    }
  }

  return 0;
}

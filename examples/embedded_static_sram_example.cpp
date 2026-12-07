#include <cstddef>
#include <cstdint>
#include <cstdio>

#include "zeroring/latest_buffer.h"
#include "zeroring/static_storage.h"

// Embedded / MCU Zero-Heap Static SRAM Integration Template:
// - Uses `StaticMpscRing`, `StaticSpscRing`, `StaticChunkPool`, `StaticZeroCopyBroadcast`,
//   and `LatestBuffer` directly in static/stack SRAM with ZERO heap allocation.
// - Compiles cleanly with `-DZERORING_NO_HEAP=1 -fno-exceptions -fno-rtti` and links with
//   ZERO `malloc`/`free`/`operator new` and ZERO `__atomic_*_8` symbols on Cortex-M3/M4.
// - Safe with all 4 native RTOS backends (Zephyr, Apache NuttX, FreeRTOS, Keil RTX5) and bare-metal.

namespace {

struct SensorFrame {
  uint32_t tick;
  int16_t accel[3];
};

// Global static-storage rings: exact compile-time SRAM footprint, zero dynamic allocation.
zeroring::StaticMpscRing<std::byte, 2048> g_log_ring([] {
  zeroring::MpscOptions opt;
  opt.enable_notify = false;  // Safe in bare-metal and RTOS task/ISR paths
  return opt;
}());

zeroring::StaticSpscRing<SensorFrame, 16> g_sensor_ring;
zeroring::StaticChunkPool<SensorFrame, 4, 1> g_frame_pool;
zeroring::StaticZeroCopyBroadcast<SensorFrame, 4, 4, 1> g_frame_topic;
zeroring::LatestBuffer<SensorFrame, 2> g_latest_imu;

}  // namespace

int main() {
  // 1. Variable-length byte logger in static SRAM
  {
    zeroring::MpscRing<std::byte>::Producer prod(g_log_ring);
    zeroring::MpscRing<std::byte>::Consumer cons(g_log_ring);

    if (auto res = prod.try_reserve(64)) {
      auto raw = res.raw_bytes();
      const int n = std::snprintf(reinterpret_cast<char*>(raw.data), raw.size, "boot ok sram=%uB",
                                  static_cast<unsigned>(g_log_ring.arena_bytes()));
      res.commit(n > 0 ? static_cast<size_t>(n) : 0u);
    }

    if (auto b = cons.try_read()) {
      while (auto ch = b.next()) {
        std::printf("[StaticSRAM Log] %.*s\n", static_cast<int>(ch.size), reinterpret_cast<const char*>(ch.data));
      }
      b.release();
    }
  }

  // 2. Static SPSC sensor stream
  {
    zeroring::SpscRing<SensorFrame>::Producer prod(g_sensor_ring);
    zeroring::SpscRing<SensorFrame>::Consumer cons(g_sensor_ring);
    (void)prod.try_push(SensorFrame{42u, {2, -1, 982}});
    SensorFrame out{};
    if (cons.try_pop(out)) {
      std::printf("[StaticSRAM SPSC] tick=%u az=%d (arena=%uB)\n", static_cast<unsigned>(out.tick),
                  static_cast<int>(out.accel[2]), static_cast<unsigned>(g_sensor_ring.arena_bytes()));
    }
  }

  // 3. Static ChunkPool + StaticZeroCopyBroadcast
  {
    auto lease = g_frame_pool->allocate();
    if (lease) {
      lease.emplace_back(SensorFrame{100u, {1, -2, 980}});
      auto shared = std::move(lease).share();
      std::printf("[StaticSRAM Pool] tick=%u az=%d (pool_arena=%uB)\n", static_cast<unsigned>(shared->tick),
                  static_cast<int>(shared->accel[2]), static_cast<unsigned>(g_frame_pool.arena_bytes()));
    }

    zeroring::ZeroCopyBroadcast<SensorFrame>::Subscriber sub(g_frame_topic, zeroring::SubscribeStart::kOldestAvailable);
    if (auto tlease = g_frame_topic->allocate()) {
      tlease.emplace_back(SensorFrame{150u, {3, -4, 979}});
      (void)g_frame_topic->publish(std::move(tlease));
    }
    if (auto got = sub.try_read()) {
      std::printf("[StaticSRAM ZCB] tick=%u az=%d (topic_arena=%uB)\n", static_cast<unsigned>(got->tick),
                  static_cast<int>(got->accel[2]), static_cast<unsigned>(g_frame_topic.arena_bytes()));
    }
  }

  // 4. Static LatestBuffer (wait-free keep_last(1))
  {
    g_latest_imu.write(SensorFrame{200u, {0, 0, 981}});
    if (auto g = g_latest_imu.read_latest()) {
      std::printf("[StaticSRAM Latest] tick=%u az=%d (sizeof=%uB)\n", static_cast<unsigned>(g->tick),
                  static_cast<int>(g->accel[2]), static_cast<unsigned>(sizeof(g_latest_imu)));
    }
  }

  return 0;
}

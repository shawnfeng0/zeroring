#include <cstdint>
#include <iostream>
#include <string>

#include "zeroring/mpmc_ring.h"
#include "zeroring/pubsub_ring.h"

// Demonstrates both broadcast patterns in zeroring:
// 1. zeroring::PubSubRing<T>: wait-free 0-RMW Seqlock telemetry broadcast (drop-oldest) with exact dropped_bytes.
// 2. zeroring::MpmcRing<T>: backpressured zero-copy broadcast of non-trivial C++ objects to multiple subscribers.

struct ImuSample {
  uint64_t seq;
  float ax;
  float ay;
  float az;
};

struct DiagnosticEvent {
  uint32_t code;
  std::string detail;

  DiagnosticEvent() = delete;
  DiagnosticEvent(uint32_t c, std::string d) : code(c), detail(std::move(d)) {}
};

int main() {
  // 1. Wait-free 0-RMW Seqlock telemetry broadcast (1..N Publishers -> unlimited Subscribers)
  {
    using TelemetryBus = zeroring::PubSubRing<ImuSample>;
    zeroring::PubSubOptions opt;
    opt.capacity_bytes = 512;
    auto bus = TelemetryBus::Create(opt);

    TelemetryBus::Publisher pub(bus);
    TelemetryBus::Subscriber fast_sub(bus, zeroring::SubscribeStart::kOldestAvailable);
    TelemetryBus::Subscriber slow_sub(bus, zeroring::SubscribeStart::kOldestAvailable);

    size_t fast_rx = 0;
    for (uint64_t i = 1; i <= 60; ++i) {
      pub.publish(ImuSample{i, 0.01f * static_cast<float>(i), 0.0f, 9.81f});
      ImuSample out{};
      if (fast_sub.try_read(&out, 1)) {
        ++fast_rx;
      }
    }

    ImuSample slow_first{};
    const auto res = slow_sub.try_read(&slow_first, 1);
    std::cout << "[PubSubRing Seqlock] fast_sub=" << fast_rx << " samples; slow_sub resumed at seq=" << slow_first.seq
              << " (dropped_bytes=" << res.dropped_bytes << ")\n";
  }

  // 2. Reliable zero-copy broadcast of non-trivial objects via MpmcRing
  {
    using EventBus = zeroring::MpmcRing<DiagnosticEvent, 4>;
    zeroring::MpmcOptions opt;
    opt.capacity = 16;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    auto bus = EventBus::Create(opt);

    EventBus::Publisher pub(bus);
    EventBus::Subscriber sub_a(bus, zeroring::SubscribeStart::kOldestAvailable);
    EventBus::Subscriber sub_b(bus, zeroring::SubscribeStart::kOldestAvailable);

    if (!pub.try_emplace(200u, "camera calibrated") || !pub.try_emplace(201u, "lidar locked")) {
      return 1;
    }

    auto drain = [](const char* name, EventBus::Subscriber& s) {
      while (auto b = s.try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            std::cout << "  [" << name << "] code=" << ch.data[i].code << " detail=" << ch.data[i].detail << "\n";
          }
        }
        b.release();
      }
    };
    std::cout << "[MpmcRing Broadcast] zero-copy non-trivial broadcast:\n";
    drain("SubA", sub_a);
    drain("SubB", sub_b);
  }

  return 0;
}

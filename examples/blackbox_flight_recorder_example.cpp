#include <cstddef>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <string_view>

#include "zeroring/mpmc_ring.h"

// Demonstrates a black-box flight recorder / multi-sink logger using MpmcRing<std::byte>:
// - OverflowPolicy::kDropOldest automatically evicts oldest records when the ring fills,
//   guaranteeing the latest pre-crash records are always retained.
// - Multiple independent Subscribers (e.g., live UART monitor + post-crash Flash dump)
//   share one single contiguous byte arena with zero duplicate copies.

int main() {
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = 512;  // Intentionally small ring to showcase oldest-frame eviction
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
  opt.enable_notify = false;

  using RecorderRing = zeroring::MpmcRing<std::byte>;
  auto ring = RecorderRing::Create(opt);

  // Sink 1: live monitor consuming records continuously
  RecorderRing::Subscriber live_monitor(ring, zeroring::SubscribeStart::kOldestAvailable);
  // Sink 2: crash-dump black-box that stays idle until a fault triggers a dump
  RecorderRing::Subscriber crash_dumper(ring, zeroring::SubscribeStart::kOldestAvailable);

  RecorderRing::Producer flight_ctrl(ring);

  size_t live_seen = 0;
  for (int tick = 1; tick <= 40; ++tick) {
    if (auto res = flight_ctrl.try_reserve(64)) {
      auto raw = res.raw_bytes();
      const int n =
          std::snprintf(reinterpret_cast<char*>(raw.data), raw.size, "tick=%02d alt=%.1fm", tick, 100.0 + tick * 0.5);
      res.commit(n > 0 ? static_cast<size_t>(n) : 0u);
    }

    // Live monitor drains every tick without blocking crash_dumper
    while (auto b = live_monitor.try_read()) {
      while (auto ch = b.next()) {
        (void)ch;
        ++live_seen;
      }
      b.release();
    }
  }

  std::cout << "[BlackBox] live_monitor received all " << live_seen << " records\n";
  std::cout << "[BlackBox] Fault triggered! Dumping latest retained pre-crash records:\n";

  size_t dump_count = 0;
  while (auto b = crash_dumper.try_read()) {
    while (auto ch = b.next()) {
      std::string_view rec(reinterpret_cast<const char*>(ch.data), ch.size);
      std::cout << "  " << rec << "\n";
      ++dump_count;
    }
    b.release();
  }

  std::cout << "[BlackBox] crash_dumper recovered " << dump_count << " latest records (older frames evicted cleanly)\n";
  return 0;
}

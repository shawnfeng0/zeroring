#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

namespace zeroring {
namespace bench {

inline bool PinCurrentThreadToCpu(size_t logical_idx) noexcept {
#if defined(__linux__)
  struct CpuList {
    int cpus[256]{};
    size_t count{0u};
    CpuList() noexcept {
      cpu_set_t avail;
      CPU_ZERO(&avail);
      if (::sched_getaffinity(0, sizeof(avail), &avail) == 0) {
        for (int c = 0; c < CPU_SETSIZE && count < 256u; ++c) {
          if (CPU_ISSET(c, &avail)) cpus[count++] = c;
        }
      }
    }
  };
  // Capture the process's full initial affinity set once before any call shrinks
  // the calling thread's mask (otherwise forked children / spawned threads would
  // inherit a 1-CPU mask and pin onto the same core as the parent).
  static const CpuList kInitialCpus{};
  if (kInitialCpus.count == 0u) return false;
  cpu_set_t mask;
  CPU_ZERO(&mask);
  CPU_SET(kInitialCpus.cpus[logical_idx % kInitialCpus.count], &mask);
  return ::pthread_setaffinity_np(::pthread_self(), sizeof(mask), &mask) == 0;
#else
  (void)logical_idx;
  return false;
#endif
}

using Clock = std::chrono::steady_clock;

struct CaseConfig {
  size_t producers;
  size_t consumers;
};

template <size_t PayloadBytes>
struct BenchMessage {
  static_assert(PayloadBytes >= 16, "Payload must be at least 16 bytes for sequence and timestamp");

  uint64_t sequence{};
  uint64_t send_ns{};
  std::array<uint8_t, PayloadBytes - 16> payload{};
};

inline uint64_t NowNs() noexcept {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count());
}

inline double PercentileUs(std::vector<uint64_t> samples_ns, const double percentile,
                           const double empty_value = std::numeric_limits<double>::quiet_NaN()) {
  if (samples_ns.empty()) {
    return empty_value;
  }
  const auto idx = static_cast<size_t>((percentile / 100.0) * static_cast<double>(samples_ns.size() - 1));
  std::nth_element(samples_ns.begin(), samples_ns.begin() + static_cast<std::ptrdiff_t>(idx), samples_ns.end());
  return static_cast<double>(samples_ns[idx]) / 1000.0;
}

inline void MergeSamples(const std::vector<std::vector<uint64_t>>& local_samples, std::vector<uint64_t>* merged) {
  size_t total = 0;
  for (const auto& samples : local_samples) {
    total += samples.size();
  }
  merged->clear();
  merged->reserve(total);
  for (const auto& samples : local_samples) {
    merged->insert(merged->end(), samples.begin(), samples.end());
  }
}

}  // namespace bench
}  // namespace zeroring

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "bench_common.h"
#include "zeroring/chunk_pool.h"
#include "zeroring/latest_buffer.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/pubsub_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/spsc_ring.h"

namespace {

using zeroring::bench::Clock;
using zeroring::bench::MergeSamples;
using zeroring::bench::NowNs;
using zeroring::bench::PercentileUs;

std::atomic<uint64_t> g_sink{0};
bool g_pin_threads = false;

inline void MaybePinThread(size_t idx) noexcept {
  if (g_pin_threads) {
    (void)zeroring::bench::PinCurrentThreadToCpu(idx);
  }
}

struct Msg64 {
  uint64_t seq{};
  uint64_t send_ns{};
  uint32_t prod_id{};
  uint32_t len{64};
  std::array<uint8_t, 40> body{};
};
static_assert(sizeof(Msg64) == 64 && std::is_trivially_copyable_v<Msg64>);

struct Box512 {
  uint64_t seq{};
  uint64_t send_ns{};
  uint32_t prod_id{};
  uint32_t logical_len{};
  std::array<uint8_t, 512 - 24> body{};
};
static_assert(sizeof(Box512) == 512 && std::is_trivially_copyable_v<Box512>);

template <size_t Bytes>
struct Blob {
  uint64_t seq{};
  uint64_t send_ns{};
  std::array<uint8_t, Bytes - 16> body{};
};
using Blob4K = Blob<4096>;
using Blob32K = Blob<32768>;
static_assert(sizeof(Blob4K) == 4096 && std::is_trivially_copyable_v<Blob4K>);
static_assert(sizeof(Blob32K) == 32768 && std::is_trivially_copyable_v<Blob32K>);

struct VarHeader {
  uint64_t seq{};
  uint64_t send_ns{};
  uint32_t prod_id{};
  uint32_t len{};
};
static_assert(sizeof(VarHeader) == 24 && std::is_trivially_copyable_v<VarHeader>);

struct BenchRow {
  std::string scenario;
  std::string candidate;
  double mops_s{0.0};
  double mib_s{0.0};
  double p50_us{std::numeric_limits<double>::quiet_NaN()};
  double p99_us{std::numeric_limits<double>::quiet_NaN()};
  double mem_kib{0.0};
  std::string notes;
};

struct StartGate {
  std::atomic<uint32_t> ready{0};
  std::atomic<bool> go{false};

  void wait_for_start() noexcept {
    ready.fetch_add(1u, std::memory_order_release);
    while (!go.load(std::memory_order_acquire)) {
      zeroring::CpuRelax();
    }
  }

  void release_when_ready(uint32_t total_threads) noexcept {
    while (ready.load(std::memory_order_acquire) < total_threads) {
      std::this_thread::yield();
    }
    go.store(true, std::memory_order_release);
  }
};

void BusySpinNs(uint64_t duration_ns) noexcept {
  const uint64_t end = NowNs() + duration_ns;
  while (NowNs() < end) {
    zeroring::CpuRelax();
  }
}

uint64_t ChecksumStridedBytes(const std::byte* data, size_t len) noexcept {
  uint64_t s = 0;
  for (size_t off = 0; off < len; off += 256) {
    s += static_cast<uint8_t>(data[off]);
  }
  if (len > 0) {
    s += static_cast<uint8_t>(data[len - 1]);
  }
  return s;
}

template <size_t Bytes>
uint64_t ChecksumBlob(const Blob<Bytes>& b) noexcept {
  uint64_t s = b.seq;
  for (size_t off = 0; off < b.body.size(); off += 256) {
    s += b.body[off];
  }
  s += b.body.back();
  return s;
}

void PrintTable(const std::string& title, const std::vector<BenchRow>& rows, const std::string& lat_unit = "us") {
  std::cout << "\n### " << title << "\n\n";
  std::cout << "| Candidate | Throughput (Mops/s) | Bandwidth (MiB/s) | P50 (" << lat_unit << ") | P99 (" << lat_unit
            << ") | Mem (KiB) | Notes |\n";
  std::cout << "| :--- | ---: | ---: | ---: | ---: | ---: | :--- |\n";
  for (const auto& r : rows) {
    std::cout << "| " << r.candidate << " | " << std::fixed << std::setprecision(2) << r.mops_s << " | " << std::fixed
              << std::setprecision(1) << r.mib_s << " | ";
    if (std::isnan(r.p50_us)) {
      std::cout << "- | - | ";
    } else {
      const int prec = (lat_unit == "ns") ? 0 : 2;
      std::cout << std::fixed << std::setprecision(prec) << r.p50_us << " | " << std::fixed << std::setprecision(prec)
                << r.p99_us << " | ";
    }
    std::cout << std::fixed << std::setprecision(1) << r.mem_kib << " | " << r.notes << " |\n";
  }
}

constexpr size_t kSampleStride = 128;

// =============================================================================
// Scenario 1A: 1P1C Fixed 64B Firehose (2M msgs, ~512 KiB budget)
// =============================================================================
template <typename RingT, typename OptionsT, bool PopOneByOne = false, size_t PushBatch = 1>
BenchRow Run1P1CFixed64(const std::string& name, const OptionsT& opt, size_t total_msgs, double mem_kib) {
  auto ring = RingT::Create(opt);
  StartGate gate;
  std::vector<uint64_t> samples;
  samples.reserve(total_msgs / kSampleStride + 32);
  std::atomic<uint64_t> csum{0};

  std::thread prod([&] {
    typename RingT::Producer p(ring);
    gate.wait_for_start();
    if constexpr (PushBatch > 1) {
      std::array<Msg64, PushBatch> buf{};
      size_t sent = 0;
      while (sent < total_msgs) {
        const size_t n = std::min(PushBatch, total_msgs - sent);
        const uint64_t ts = ((sent % kSampleStride) == 0) ? NowNs() : 0u;
        for (size_t k = 0; k < n; ++k) {
          buf[k].seq = sent + k;
          buf[k].send_ns = (k == 0) ? ts : 0u;
          buf[k].body[0] = static_cast<uint8_t>((sent + k) & 0xFFu);
        }
        while (!p.try_push_batch(buf.data(), n)) {
          zeroring::CpuRelax();
        }
        sent += n;
      }
    } else {
      for (size_t i = 0; i < total_msgs; ++i) {
        Msg64 m{};
        m.seq = i;
        m.send_ns = (i % kSampleStride == 0) ? NowNs() : 0u;
        m.body[0] = static_cast<uint8_t>(i & 0xFFu);
        while (!p.try_push(m)) {
          zeroring::CpuRelax();
        }
      }
    }
  });

  std::thread cons([&] {
    typename RingT::Consumer c(ring);
    gate.wait_for_start();
    uint64_t local_sum = 0;
    size_t got = 0;
    if constexpr (PopOneByOne) {
      Msg64 m{};
      while (got < total_msgs) {
        if (c.try_pop(m)) {
          if (m.send_ns != 0u) samples.push_back(NowNs() - m.send_ns);
          local_sum += m.seq + m.body[0];
          ++got;
        } else {
          zeroring::CpuRelax();
        }
      }
    } else {
      while (got < total_msgs) {
        if (auto b = c.try_read()) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const auto& m = ch.data[i];
              if (m.send_ns != 0u) samples.push_back(NowNs() - m.send_ns);
              local_sum += m.seq + m.body[0];
            }
            got += ch.size;
          }
        } else {
          zeroring::CpuRelax();
        }
      }
    }
    csum.store(local_sum, std::memory_order_relaxed);
    g_sink.fetch_add(local_sum, std::memory_order_relaxed);
  });

  gate.release_when_ready(2);
  const auto t0 = Clock::now();
  prod.join();
  cons.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();

  BenchRow row;
  row.scenario = "1A_1P1C_Fixed64";
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_msgs) * sizeof(Msg64)) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "csum=" + std::to_string(csum.load() & 0xFFFFu);
  return row;
}

// =============================================================================
// Scenario 1A-RTT: 1P1C Empty-Queue Ping-Pong Wire Latency (100k RTTs)
// =============================================================================
template <typename RingT, typename OptionsT>
BenchRow Run1P1CPingPong(const std::string& name, const OptionsT& opt, size_t rtts, double mem_kib) {
  auto q_ab = RingT::Create(opt);
  auto q_ba = RingT::Create(opt);
  StartGate gate;
  std::vector<uint64_t> hop_ns;
  hop_ns.reserve(rtts);

  constexpr size_t kWarmup = 2000;
  std::thread pong([&] {
    typename RingT::Consumer c(q_ab);
    typename RingT::Producer p(q_ba);
    gate.wait_for_start();
    for (size_t i = 0; i < rtts + kWarmup; ++i) {
      Msg64 m{};
      for (;;) {
        if (auto b = c.try_read()) {
          if (auto ch = b.next()) {
            m = ch.data[0];
            break;
          }
        }
        zeroring::CpuRelax();
      }
      while (!p.try_push(m)) {
        zeroring::CpuRelax();
      }
    }
  });

  double sec = 0.0;
  std::thread ping([&] {
    typename RingT::Producer p(q_ab);
    typename RingT::Consumer c(q_ba);
    gate.wait_for_start();
    auto t_start = Clock::now();
    uint64_t sum = 0;
    for (size_t i = 0; i < rtts + kWarmup; ++i) {
      if (i == kWarmup) t_start = Clock::now();
      Msg64 m{};
      m.seq = i;
      const uint64_t t0 = NowNs();
      while (!p.try_push(m)) zeroring::CpuRelax();
      for (;;) {
        if (auto b = c.try_read()) {
          if (auto ch = b.next()) {
            sum += ch.data[0].seq;
            break;
          }
        }
        zeroring::CpuRelax();
      }
      const uint64_t rtt = NowNs() - t0;
      if (i >= kWarmup) hop_ns.push_back(rtt / 2u);
    }
    sec = std::chrono::duration<double>(Clock::now() - t_start).count();
    g_sink.fetch_add(sum, std::memory_order_relaxed);
  });

  gate.release_when_ready(2);
  ping.join();
  pong.join();

  std::sort(hop_ns.begin(), hop_ns.end());
  auto pct_ns = [&](double p) -> double {
    if (hop_ns.empty()) return 0.0;
    const size_t idx =
        std::min(hop_ns.size() - 1, static_cast<size_t>((p / 100.0) * static_cast<double>(hop_ns.size() - 1)));
    return static_cast<double>(hop_ns[idx]);
  };

  BenchRow row;
  row.scenario = "1A_RTT";
  row.candidate = name;
  row.mops_s = static_cast<double>(rtts * 2) / sec / 1e6;
  row.mib_s = (static_cast<double>(rtts * 2) * sizeof(Msg64)) / sec / (1024.0 * 1024.0);
  row.p50_us = pct_ns(50.0);  // Printed in ns
  row.p99_us = pct_ns(99.0);  // Printed in ns
  row.mem_kib = mem_kib;
  std::ostringstream oss;
  oss << "P99.9=" << static_cast<uint64_t>(pct_ns(99.9)) << "ns (1-way RTT/2)";
  row.notes = oss.str();
  return row;
}

// =============================================================================
// Scenario 1B: 1P1C Variable 32..512B (1M frames, ~512 KiB, all zero-copy reserve)
// =============================================================================
constexpr std::array<uint32_t, 5> kVarSizes512 = {32, 64, 128, 256, 512};

BenchRow Run1P1CVarSpsc(size_t total_msgs, size_t arena_bytes) {
  zeroring::SpscOptions opt;
  opt.capacity = arena_bytes;
  opt.enable_notify = false;
  auto ring = zeroring::SpscRing<std::byte>::Create(opt);
  const double mem_kib =
      static_cast<double>(sizeof(*ring) + zeroring::SpscRing<std::byte>::RequiredBufferBytes(opt)) / 1024.0;

  StartGate gate;
  std::vector<uint64_t> samples;
  samples.reserve(total_msgs / kSampleStride + 32);
  std::atomic<uint64_t> total_bytes{0};
  std::atomic<uint64_t> csum{0};

  std::thread prod([&] {
    zeroring::SpscRing<std::byte>::Producer p(ring);
    gate.wait_for_start();
    uint64_t bytes_sent = 0;
    for (size_t i = 0; i < total_msgs; ++i) {
      const uint32_t sz = kVarSizes512[i % kVarSizes512.size()];
      const uint32_t frame_sz = static_cast<uint32_t>(sizeof(uint32_t) + sz);
      auto res = p.try_reserve(frame_sz);
      while (!res) {
        zeroring::CpuRelax();
        res = p.try_reserve(frame_sz);
      }
      auto raw = res.raw_bytes();
      std::memcpy(raw.data, &sz, sizeof(uint32_t));
      VarHeader hdr{i, (i % kSampleStride == 0) ? NowNs() : 0u, 0u, sz};
      std::memcpy(raw.data + sizeof(uint32_t), &hdr, sizeof(VarHeader));
      raw.data[sizeof(uint32_t) + sz - 1] = static_cast<std::byte>(i & 0xFFu);
      res.commit(frame_sz);
      bytes_sent += sz;
    }
    total_bytes.store(bytes_sent, std::memory_order_relaxed);
  });

  std::thread cons([&] {
    zeroring::SpscRing<std::byte>::Consumer c(ring);
    gate.wait_for_start();
    uint64_t local_sum = 0;
    size_t got = 0;
    while (got < total_msgs) {
      if (auto b = c.try_read()) {
        while (auto ch = b.next()) {
          size_t off = 0;
          while (off < ch.size) {
            uint32_t sz = 0;
            std::memcpy(&sz, ch.data + off, sizeof(uint32_t));
            VarHeader hdr{};
            std::memcpy(&hdr, ch.data + off + sizeof(uint32_t), sizeof(VarHeader));
            if (hdr.send_ns != 0u) samples.push_back(NowNs() - hdr.send_ns);
            local_sum += hdr.seq + static_cast<uint8_t>(ch.data[off + sizeof(uint32_t) + sz - 1]);
            off += sizeof(uint32_t) + sz;
            ++got;
          }
        }
      } else {
        zeroring::CpuRelax();
      }
    }
    csum.store(local_sum, std::memory_order_relaxed);
    g_sink.fetch_add(local_sum, std::memory_order_relaxed);
  });

  gate.release_when_ready(2);
  const auto t0 = Clock::now();
  prod.join();
  cons.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();

  BenchRow row;
  row.scenario = "1B_1P1C_Var32_512";
  row.candidate = "SpscRing<byte> (manual 4B len)";
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = static_cast<double>(total_bytes.load()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "avg=198B, csum=" + std::to_string(csum.load() & 0xFFFFu);
  return row;
}

template <typename RingT, typename OptionsT>
BenchRow Run1P1CVarFrame(const std::string& name, size_t total_msgs, size_t arena_bytes) {
  OptionsT opt;
  opt.capacity_bytes = arena_bytes;
  opt.enable_notify = false;
  auto ring = RingT::Create(opt);
  const double mem_kib = static_cast<double>(sizeof(*ring) + RingT::RequiredBufferBytes(opt)) / 1024.0;

  StartGate gate;
  std::vector<uint64_t> samples;
  samples.reserve(total_msgs / kSampleStride + 32);
  std::atomic<uint64_t> total_bytes{0};
  std::atomic<uint64_t> csum{0};

  std::thread prod([&] {
    typename RingT::Producer p(ring);
    gate.wait_for_start();
    uint64_t bytes_sent = 0;
    for (size_t i = 0; i < total_msgs; ++i) {
      const uint32_t sz = kVarSizes512[i % kVarSizes512.size()];
      auto res = p.try_reserve(sz);
      while (!res) {
        zeroring::CpuRelax();
        res = p.try_reserve(sz);
      }
      auto raw = res.raw_bytes();
      VarHeader hdr{i, (i % kSampleStride == 0) ? NowNs() : 0u, 0u, sz};
      std::memcpy(raw.data, &hdr, sizeof(VarHeader));
      raw.data[sz - 1] = static_cast<std::byte>(i & 0xFFu);
      res.commit(sz);
      bytes_sent += sz;
    }
    total_bytes.store(bytes_sent, std::memory_order_relaxed);
  });

  std::thread cons([&] {
    typename RingT::Consumer c(ring);
    gate.wait_for_start();
    uint64_t local_sum = 0;
    size_t got = 0;
    while (got < total_msgs) {
      if (auto b = c.try_read()) {
        while (auto ch = b.next()) {
          VarHeader hdr{};
          std::memcpy(&hdr, ch.data, sizeof(VarHeader));
          if (hdr.send_ns != 0u) samples.push_back(NowNs() - hdr.send_ns);
          local_sum += hdr.seq + static_cast<uint8_t>(ch.data[ch.size - 1]);
          ++got;
        }
      } else {
        zeroring::CpuRelax();
      }
    }
    csum.store(local_sum, std::memory_order_relaxed);
    g_sink.fetch_add(local_sum, std::memory_order_relaxed);
  });

  gate.release_when_ready(2);
  const auto t0 = Clock::now();
  prod.join();
  cons.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();

  BenchRow row;
  row.scenario = "1B_1P1C_Var32_512";
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = static_cast<double>(total_bytes.load()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "avg=198B, csum=" + std::to_string(csum.load() & 0xFFFFu);
  return row;
}

// =============================================================================
// Scenario 2: MPSC 4P1C (Fixed 64B & Variable 32..256B, all zero-copy reserve)
// =============================================================================
template <typename RingT, typename OptionsT>
BenchRow RunMpscFixed64(const std::string& name, const OptionsT& opt, size_t producers, size_t msgs_per_prod,
                        double mem_kib) {
  auto ring = RingT::Create(opt);
  const size_t total_msgs = producers * msgs_per_prod;
  StartGate gate;
  std::vector<uint64_t> samples;
  samples.reserve(total_msgs / kSampleStride + 32);
  std::atomic<uint64_t> csum{0};

  std::vector<std::thread> pthreads;
  pthreads.reserve(producers);
  for (size_t p_idx = 0; p_idx < producers; ++p_idx) {
    pthreads.emplace_back([&, p_idx] {
      MaybePinThread(p_idx);
      typename RingT::Producer p(ring);
      gate.wait_for_start();
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        Msg64 m{};
        m.seq = i;
        m.prod_id = static_cast<uint32_t>(p_idx);
        m.send_ns = (i % kSampleStride == 0) ? NowNs() : 0u;
        m.body[0] = static_cast<uint8_t>((i + p_idx) & 0xFFu);
        while (!p.try_push(m)) {
          zeroring::CpuRelax();
        }
      }
    });
  }

  std::thread cons([&] {
    typename RingT::Consumer c(ring);
    gate.wait_for_start();
    uint64_t local_sum = 0;
    size_t got = 0;
    while (got < total_msgs) {
      if (auto b = c.try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            const auto& m = ch.data[i];
            if (m.send_ns != 0u) samples.push_back(NowNs() - m.send_ns);
            local_sum += m.seq + m.body[0];
          }
          got += ch.size;
        }
      } else {
        zeroring::CpuRelax();
      }
    }
    csum.store(local_sum, std::memory_order_relaxed);
    g_sink.fetch_add(local_sum, std::memory_order_relaxed);
  });

  gate.release_when_ready(static_cast<uint32_t>(producers + 1));
  const auto t0 = Clock::now();
  for (auto& t : pthreads) t.join();
  cons.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();

  BenchRow row;
  row.scenario = "2A_MPSC_4P1C_Fixed64";
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_msgs) * sizeof(Msg64)) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "csum=" + std::to_string(csum.load() & 0xFFFFu);
  return row;
}

constexpr std::array<uint32_t, 4> kVarSizes256 = {32, 64, 128, 256};

BenchRow RunMpscVarSharded(size_t producers, size_t msgs_per_prod, size_t shard_bytes) {
  zeroring::ShardedMpscOptions opt;
  opt.shard_capacity = shard_bytes;
  opt.num_shards = producers;
  opt.enable_notify = false;
  using Ring = zeroring::ShardedMpscRing<std::byte, 4>;
  auto ring = Ring::Create(opt);
  const double mem_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

  const size_t total_msgs = producers * msgs_per_prod;
  StartGate gate;
  std::vector<uint64_t> samples;
  samples.reserve(total_msgs / kSampleStride + 32);
  std::atomic<uint64_t> total_bytes{0};
  std::atomic<uint64_t> csum{0};

  std::vector<std::thread> pthreads;
  for (size_t p_idx = 0; p_idx < producers; ++p_idx) {
    pthreads.emplace_back([&, p_idx] {
      Ring::Producer p(ring);
      gate.wait_for_start();
      uint64_t sent = 0;
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        const uint32_t sz = kVarSizes256[(i + p_idx) % kVarSizes256.size()];
        const uint32_t frame_sz = static_cast<uint32_t>(sizeof(uint32_t) + sz);
        auto res = p.try_reserve(frame_sz);
        while (!res) {
          zeroring::CpuRelax();
          res = p.try_reserve(frame_sz);
        }
        auto raw = res.raw_bytes();
        std::memcpy(raw.data, &sz, sizeof(uint32_t));
        VarHeader hdr{i, (i % kSampleStride == 0) ? NowNs() : 0u, static_cast<uint32_t>(p_idx), sz};
        std::memcpy(raw.data + sizeof(uint32_t), &hdr, sizeof(VarHeader));
        raw.data[sizeof(uint32_t) + sz - 1] = static_cast<std::byte>(i & 0xFFu);
        res.commit(frame_sz);
        sent += sz;
      }
      total_bytes.fetch_add(sent, std::memory_order_relaxed);
    });
  }

  std::thread cons([&] {
    Ring::Consumer c(ring);
    gate.wait_for_start();
    uint64_t local_sum = 0;
    size_t got = 0;
    while (got < total_msgs) {
      if (auto b = c.try_read()) {
        while (auto ch = b.next()) {
          size_t off = 0;
          while (off < ch.size) {
            uint32_t sz = 0;
            std::memcpy(&sz, ch.data + off, sizeof(uint32_t));
            VarHeader hdr{};
            std::memcpy(&hdr, ch.data + off + sizeof(uint32_t), sizeof(VarHeader));
            if (hdr.send_ns != 0u) samples.push_back(NowNs() - hdr.send_ns);
            local_sum += hdr.seq + static_cast<uint8_t>(ch.data[off + sizeof(uint32_t) + sz - 1]);
            off += sizeof(uint32_t) + sz;
            ++got;
          }
        }
      } else {
        zeroring::CpuRelax();
      }
    }
    csum.store(local_sum, std::memory_order_relaxed);
    g_sink.fetch_add(local_sum, std::memory_order_relaxed);
  });

  gate.release_when_ready(static_cast<uint32_t>(producers + 1));
  const auto t0 = Clock::now();
  for (auto& t : pthreads) t.join();
  cons.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();

  BenchRow row;
  row.scenario = "2B_MPSC_4P1C_Var32_256";
  row.candidate = "ShardedMpscRing<byte,4> (manual 4B len)";
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = static_cast<double>(total_bytes.load()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "per-producer FIFO only, csum=" + std::to_string(csum.load() & 0xFFFFu);
  return row;
}

template <typename RingT, typename OptionsT>
BenchRow RunMpscVarFrame(const std::string& name, size_t producers, size_t msgs_per_prod, size_t arena_bytes) {
  OptionsT opt;
  opt.capacity_bytes = arena_bytes;
  opt.enable_notify = false;
  auto ring = RingT::Create(opt);
  const double mem_kib = static_cast<double>(sizeof(*ring) + RingT::RequiredBufferBytes(opt)) / 1024.0;

  const size_t total_msgs = producers * msgs_per_prod;
  StartGate gate;
  std::vector<uint64_t> samples;
  samples.reserve(total_msgs / kSampleStride + 32);
  std::atomic<uint64_t> total_bytes{0};
  std::atomic<uint64_t> csum{0};

  std::vector<std::thread> pthreads;
  for (size_t p_idx = 0; p_idx < producers; ++p_idx) {
    pthreads.emplace_back([&, p_idx] {
      MaybePinThread(p_idx);
      typename RingT::Producer p(ring);
      gate.wait_for_start();
      uint64_t sent = 0;
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        const uint32_t sz = kVarSizes256[(i + p_idx) % kVarSizes256.size()];
        auto res = p.try_reserve(sz);
        while (!res) {
          zeroring::CpuRelax();
          res = p.try_reserve(sz);
        }
        auto raw = res.raw_bytes();
        VarHeader hdr{i, (i % kSampleStride == 0) ? NowNs() : 0u, static_cast<uint32_t>(p_idx), sz};
        std::memcpy(raw.data, &hdr, sizeof(VarHeader));
        raw.data[sz - 1] = static_cast<std::byte>(i & 0xFFu);
        res.commit(sz);
        sent += sz;
      }
      total_bytes.fetch_add(sent, std::memory_order_relaxed);
    });
  }

  std::thread cons([&] {
    typename RingT::Consumer c(ring);
    gate.wait_for_start();
    uint64_t local_sum = 0;
    size_t got = 0;
    while (got < total_msgs) {
      if (auto b = c.try_read()) {
        while (auto ch = b.next()) {
          VarHeader hdr{};
          std::memcpy(&hdr, ch.data, sizeof(VarHeader));
          if (hdr.send_ns != 0u) samples.push_back(NowNs() - hdr.send_ns);
          local_sum += hdr.seq + static_cast<uint8_t>(ch.data[ch.size - 1]);
          ++got;
        }
      } else {
        zeroring::CpuRelax();
      }
    }
    csum.store(local_sum, std::memory_order_relaxed);
    g_sink.fetch_add(local_sum, std::memory_order_relaxed);
  });

  gate.release_when_ready(static_cast<uint32_t>(producers + 1));
  const auto t0 = Clock::now();
  for (auto& t : pthreads) t.join();
  cons.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();

  BenchRow row;
  row.scenario = "2B_MPSC_4P1C_Var32_256";
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = static_cast<double>(total_bytes.load()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "native frames, global order, csum=" + std::to_string(csum.load() & 0xFFFFu);
  return row;
}

// =============================================================================
// Scenario 3: MPMC Competing Work Queue (No oversubscription: 2P2C & 3P3C)
// =============================================================================
template <typename RingT, typename OptionsT, size_t PushBatch = 1>
BenchRow RunMpmcFixed64(const std::string& scenario, const std::string& name, const OptionsT& opt, size_t producers,
                        size_t consumers, size_t msgs_per_prod, double mem_kib) {
  auto ring = RingT::Create(opt);
  const size_t total_msgs = producers * msgs_per_prod;
  StartGate gate;
  std::atomic<size_t> consumed{0};
  std::atomic<uint64_t> csum{0};
  std::vector<std::vector<uint64_t>> local_samples(consumers);

  std::vector<std::thread> pthreads, cthreads;
  for (size_t p_idx = 0; p_idx < producers; ++p_idx) {
    pthreads.emplace_back([&, p_idx] {
      MaybePinThread(p_idx);
      typename RingT::Producer p(ring);
      gate.wait_for_start();
      if constexpr (PushBatch > 1) {
        size_t sent = 0;
        while (sent < msgs_per_prod) {
          const size_t n = std::min(PushBatch, msgs_per_prod - sent);
          auto res = p.try_reserve(n);
          while (!res) {
            zeroring::CpuRelax();
            res = p.try_reserve(n);
          }
          const uint64_t ts = ((sent % kSampleStride) == 0) ? NowNs() : 0u;
          Msg64* dst = res.raw_objects();
          for (size_t k = 0; k < n; ++k) {
            dst[k].seq = sent + k;
            dst[k].prod_id = static_cast<uint32_t>(p_idx);
            dst[k].send_ns = (k == 0) ? ts : 0u;
            dst[k].body[0] = static_cast<uint8_t>((sent + k) & 0xFFu);
          }
          res.commit(n);
          sent += n;
        }
      } else {
        for (size_t i = 0; i < msgs_per_prod; ++i) {
          Msg64 m{};
          m.seq = i;
          m.prod_id = static_cast<uint32_t>(p_idx);
          m.send_ns = (i % kSampleStride == 0) ? NowNs() : 0u;
          m.body[0] = static_cast<uint8_t>(i & 0xFFu);
          while (!p.try_push(m)) {
            zeroring::CpuRelax();
          }
        }
      }
    });
  }

  for (size_t c_idx = 0; c_idx < consumers; ++c_idx) {
    local_samples[c_idx].reserve(total_msgs / consumers / kSampleStride + 32);
    cthreads.emplace_back([&, c_idx] {
      MaybePinThread(producers + c_idx);
      typename RingT::Consumer c(ring);
      gate.wait_for_start();
      uint64_t local_sum = 0;
      auto& samp = local_samples[c_idx];
      while (consumed.load(std::memory_order_relaxed) < total_msgs) {
        if (auto b = c.try_read()) {
          size_t batch_cnt = 0;
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const auto& m = ch.data[i];
              if (m.send_ns != 0u) samp.push_back(NowNs() - m.send_ns);
              local_sum += m.seq + m.body[0];
            }
            batch_cnt += ch.size;
          }
          consumed.fetch_add(batch_cnt, std::memory_order_relaxed);
        } else {
          zeroring::CpuRelax();
        }
      }
      csum.fetch_add(local_sum, std::memory_order_relaxed);
      g_sink.fetch_add(local_sum, std::memory_order_relaxed);
    });
  }

  gate.release_when_ready(static_cast<uint32_t>(producers + consumers));
  const auto t0 = Clock::now();
  for (auto& t : pthreads) t.join();
  for (auto& t : cthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();

  std::vector<uint64_t> merged;
  MergeSamples(local_samples, &merged);

  BenchRow row;
  row.scenario = scenario;
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_msgs) * sizeof(Msg64)) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(merged, 50.0);
  row.p99_us = PercentileUs(merged, 99.0);
  row.mem_kib = mem_kib;
  row.notes =
      std::to_string(producers) + "P" + std::to_string(consumers) + "C, push_batch=" + std::to_string(PushBatch);
  return row;
}

// Scenario 3B: Wide variable payload 32B..4KiB (avg ~644B), 3P3C (6 threads, 0 oversubscription)
// Realistic network / RPC packet distribution: mostly small control msgs + occasional 4KiB payload.
constexpr std::array<uint32_t, 8> kVarSizesWide4K = {32, 64, 64, 128, 128, 256, 512, 4096};

BenchRow RunMpmcVarFrame3P3CWide(size_t msgs_per_prod, size_t arena_bytes) {
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = arena_bytes;
  opt.enable_notify = false;
  auto ring = zeroring::ByteMpmcRing::Create(opt);
  const double mem_kib = static_cast<double>(sizeof(*ring) + zeroring::ByteMpmcRing::RequiredBufferBytes(opt)) / 1024.0;

  constexpr size_t P = 3, C = 3;
  const size_t total_msgs = P * msgs_per_prod;
  StartGate gate;
  std::atomic<size_t> consumed{0};
  std::atomic<uint64_t> total_bytes{0};
  std::vector<std::vector<uint64_t>> local_samples(C);
  std::array<std::byte, 4096> pattern{};
  for (size_t i = 0; i < pattern.size(); ++i) pattern[i] = static_cast<std::byte>((i * 7 + 3) & 0xFFu);

  std::vector<std::thread> pthreads, cthreads;
  for (size_t p_idx = 0; p_idx < P; ++p_idx) {
    pthreads.emplace_back([&, p_idx] {
      zeroring::ByteMpmcRing::Producer p(ring);
      gate.wait_for_start();
      uint64_t sent = 0;
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        const uint32_t sz = kVarSizesWide4K[(i + p_idx) % kVarSizesWide4K.size()];
        auto res = p.try_reserve(sz);
        while (!res) {
          zeroring::CpuRelax();
          res = p.try_reserve(sz);
        }
        auto raw = res.raw_bytes();
        std::memcpy(raw.data + sizeof(VarHeader), pattern.data(), sz - sizeof(VarHeader));
        VarHeader hdr{i, (i % kSampleStride == 0) ? NowNs() : 0u, static_cast<uint32_t>(p_idx), sz};
        std::memcpy(raw.data, &hdr, sizeof(VarHeader));
        res.commit(sz);
        sent += sz;
      }
      total_bytes.fetch_add(sent, std::memory_order_relaxed);
    });
  }
  for (size_t c_idx = 0; c_idx < C; ++c_idx) {
    local_samples[c_idx].reserve(total_msgs / C / kSampleStride + 32);
    cthreads.emplace_back([&, c_idx] {
      zeroring::ByteMpmcRing::Consumer c(ring);
      gate.wait_for_start();
      auto& samp = local_samples[c_idx];
      uint64_t sum = 0;
      while (consumed.load(std::memory_order_relaxed) < total_msgs) {
        if (auto b = c.try_read()) {
          size_t cnt = 0;
          while (auto ch = b.next()) {
            VarHeader hdr{};
            std::memcpy(&hdr, ch.data, sizeof(VarHeader));
            if (hdr.send_ns != 0u) samp.push_back(NowNs() - hdr.send_ns);
            sum += hdr.seq + ChecksumStridedBytes(ch.data, ch.size);
            ++cnt;
          }
          consumed.fetch_add(cnt, std::memory_order_relaxed);
        } else {
          zeroring::CpuRelax();
        }
      }
      g_sink.fetch_add(sum, std::memory_order_relaxed);
    });
  }

  gate.release_when_ready(P + C);
  const auto t0 = Clock::now();
  for (auto& t : pthreads) t.join();
  for (auto& t : cthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();

  std::vector<uint64_t> merged;
  MergeSamples(local_samples, &merged);

  BenchRow row;
  row.scenario = "3B_MPMC_3P3C_Var32_4K";
  row.candidate = "MpmcRing<byte> (native var)";
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = static_cast<double>(total_bytes.load()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(merged, 50.0);
  row.p99_us = PercentileUs(merged, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "avg=660B, ~750 frames in 512KiB";
  return row;
}

// =============================================================================
// Scenario 4: Reliable Broadcast kWaitAllReaders (1P4S, 2P4S, Kafka Hybrid 6T)
// =============================================================================
template <typename RingT, typename OptionsT>
BenchRow RunWaitAllBroadcast(const std::string& scenario, const std::string& name, const OptionsT& opt, size_t pubs,
                             size_t subs, size_t msgs_per_pub, double mem_kib) {
  auto ring = RingT::Create(opt);
  const size_t total_msgs = pubs * msgs_per_pub;

  std::vector<std::unique_ptr<typename RingT::Subscriber>> sub_handles;
  sub_handles.reserve(subs);
  for (size_t s = 0; s < subs; ++s) {
    sub_handles.push_back(
        std::make_unique<typename RingT::Subscriber>(ring, zeroring::SubscribeStart::kOldestAvailable));
  }

  StartGate gate;
  std::vector<std::vector<uint64_t>> local_samples(subs);
  std::vector<std::thread> pthreads, sthreads;

  for (size_t p_idx = 0; p_idx < pubs; ++p_idx) {
    pthreads.emplace_back([&, p_idx] {
      typename RingT::Publisher pub(ring);
      gate.wait_for_start();
      for (size_t i = 0; i < msgs_per_pub; ++i) {
        Msg64 m{};
        m.seq = i;
        m.prod_id = static_cast<uint32_t>(p_idx);
        m.send_ns = (i % kSampleStride == 0) ? NowNs() : 0u;
        m.body[0] = static_cast<uint8_t>(i & 0xFFu);
        while (!pub.try_publish(m)) {
          zeroring::CpuRelax();
        }
      }
    });
  }

  for (size_t s_idx = 0; s_idx < subs; ++s_idx) {
    local_samples[s_idx].reserve(total_msgs / kSampleStride + 32);
    sthreads.emplace_back([&, s_idx] {
      auto& sub = *sub_handles[s_idx];
      auto& samp = local_samples[s_idx];
      gate.wait_for_start();
      size_t got = 0;
      uint64_t sum = 0;
      while (got < total_msgs) {
        if (auto b = sub.try_read()) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              const auto& m = ch.data[i];
              if (m.send_ns != 0u) samp.push_back(NowNs() - m.send_ns);
              sum += m.seq + m.body[0];
            }
            got += ch.size;
          }
        } else {
          zeroring::CpuRelax();
        }
      }
      g_sink.fetch_add(sum, std::memory_order_relaxed);
    });
  }

  gate.release_when_ready(static_cast<uint32_t>(pubs + subs));
  const auto t0 = Clock::now();
  for (auto& t : pthreads) t.join();
  for (auto& t : sthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();

  std::vector<uint64_t> merged;
  MergeSamples(local_samples, &merged);

  BenchRow row;
  row.scenario = scenario;
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_msgs) * sizeof(Msg64) * subs) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(merged, 50.0);
  row.p99_us = PercentileUs(merged, 99.0);
  row.mem_kib = mem_kib;
  row.notes = std::to_string(pubs) + "P" + std::to_string(subs) +
              "S, fanout=" + std::to_string(static_cast<int>(row.mops_s * subs)) + "M delivered/s";
  return row;
}

BenchRow RunKafkaHybridMpmcFrame(size_t total_msgs, size_t arena_bytes) {
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = arena_bytes;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  opt.enable_notify = false;
  auto ring = zeroring::MpmcRing<Msg64>::Create(opt);
  const double mem_kib =
      static_cast<double>(sizeof(*ring) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt)) / 1024.0;

  // 1P + 2 competing groups (2 workers each = 4 workers) + 1 independent subscriber = 6 threads (0 oversubscription).
  // Total logical streams delivered = 3 full stream copies!
  std::vector<std::unique_ptr<zeroring::MpmcRing<Msg64>::Consumer>> g1_workers, g2_workers;
  for (int i = 0; i < 2; ++i) {
    g1_workers.push_back(
        std::make_unique<zeroring::MpmcRing<Msg64>::Consumer>(ring, 1u, zeroring::SubscribeStart::kOldestAvailable));
    g2_workers.push_back(
        std::make_unique<zeroring::MpmcRing<Msg64>::Consumer>(ring, 2u, zeroring::SubscribeStart::kOldestAvailable));
  }
  auto sub1 = std::make_unique<zeroring::MpmcRing<Msg64>::Subscriber>(ring, zeroring::SubscribeStart::kOldestAvailable);

  StartGate gate;
  std::atomic<size_t> g1_got{0}, g2_got{0};
  std::vector<std::vector<uint64_t>> local_samples(5);
  std::vector<std::thread> threads;

  threads.emplace_back([&] {
    zeroring::MpmcRing<Msg64>::Producer p(ring);
    gate.wait_for_start();
    for (size_t i = 0; i < total_msgs; ++i) {
      Msg64 m{};
      m.seq = i;
      m.send_ns = (i % kSampleStride == 0) ? NowNs() : 0u;
      m.body[0] = static_cast<uint8_t>(i & 0xFFu);
      while (!p.try_push(m)) zeroring::CpuRelax();
    }
  });

  auto spawn_group_worker = [&](zeroring::MpmcRing<Msg64>::Consumer& c, std::atomic<size_t>& ctr, size_t idx) {
    threads.emplace_back([&, idx] {
      auto& samp = local_samples[idx];
      gate.wait_for_start();
      uint64_t sum = 0;
      while (ctr.load(std::memory_order_relaxed) < total_msgs) {
        if (auto b = c.try_read()) {
          size_t cnt = 0;
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              if (ch.data[i].send_ns != 0u) samp.push_back(NowNs() - ch.data[i].send_ns);
              sum += ch.data[i].seq + ch.data[i].body[0];
            }
            cnt += ch.size;
          }
          ctr.fetch_add(cnt, std::memory_order_relaxed);
        } else {
          zeroring::CpuRelax();
        }
      }
      g_sink.fetch_add(sum, std::memory_order_relaxed);
    });
  };
  spawn_group_worker(*g1_workers[0], g1_got, 0);
  spawn_group_worker(*g1_workers[1], g1_got, 1);
  spawn_group_worker(*g2_workers[0], g2_got, 2);
  spawn_group_worker(*g2_workers[1], g2_got, 3);

  threads.emplace_back([&] {
    auto& samp = local_samples[4];
    gate.wait_for_start();
    size_t got = 0;
    uint64_t sum = 0;
    while (got < total_msgs) {
      if (auto b = sub1->try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            if (ch.data[i].send_ns != 0u) samp.push_back(NowNs() - ch.data[i].send_ns);
            sum += ch.data[i].seq + ch.data[i].body[0];
          }
          got += ch.size;
        }
      } else {
        zeroring::CpuRelax();
      }
    }
    g_sink.fetch_add(sum, std::memory_order_relaxed);
  });

  gate.release_when_ready(6);
  const auto t0 = Clock::now();
  for (auto& t : threads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();

  std::vector<uint64_t> merged;
  MergeSamples(local_samples, &merged);

  BenchRow row;
  row.scenario = "4C_KafkaHybrid";
  row.candidate = "MpmcRing (2x2 Groups + 1 Sub)";
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_msgs) * sizeof(Msg64) * 3.0) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(merged, 50.0);
  row.p99_us = PercentileUs(merged, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "6T (0 oversub), 3x logical fanout (unique)";
  return row;
}

// =============================================================================
// Scenario 5: DropOldest Broadcast (5A Fast / 5B 1 Slow Reader / 5C Large 4K & 32K)
// =============================================================================
BenchRow RunDropOldestPubSub64(const std::string& scenario, size_t total_publishes, size_t arena_bytes,
                               uint64_t slow_reader_ns) {
  zeroring::PubSubOptions opt;
  opt.capacity_bytes = arena_bytes;
  opt.enable_notify = false;
  using Ring = zeroring::PubSubRing<Msg64>;
  auto ring = Ring::Create(opt);
  const double mem_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

  constexpr size_t S = 4;
  std::atomic<bool> done{false};
  std::atomic<uint64_t> fast_reads{0}, slow_reads{0};
  std::vector<uint64_t> pub_lat;
  pub_lat.reserve(total_publishes / kSampleStride + 32);
  StartGate gate;

  std::vector<std::thread> sthreads;
  for (size_t s = 0; s < S; ++s) {
    sthreads.emplace_back([&, s] {
      typename Ring::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);
      gate.wait_for_start();
      Msg64 out{};
      uint64_t local_cnt = 0, sum = 0;
      while (!done.load(std::memory_order_acquire)) {
        if (sub.try_read(&out, 1)) {
          sum += out.seq + out.body[0];
          ++local_cnt;
          if (s == 0 && slow_reader_ns > 0) BusySpinNs(slow_reader_ns);
        } else {
          zeroring::CpuRelax();
        }
      }
      if (s == 0 && slow_reader_ns > 0) {
        slow_reads.store(local_cnt, std::memory_order_relaxed);
      } else {
        while (sub.try_read(&out, 1)) {
          sum += out.seq;
          ++local_cnt;
        }
        fast_reads.fetch_add(local_cnt, std::memory_order_relaxed);
      }
      g_sink.fetch_add(sum, std::memory_order_relaxed);
    });
  }

  std::thread prod([&] {
    typename Ring::Publisher pub(ring);
    gate.wait_for_start();
    for (size_t i = 0; i < total_publishes; ++i) {
      Msg64 m{};
      m.seq = i;
      m.body[0] = static_cast<uint8_t>(i & 0xFFu);
      const bool samp = (i % kSampleStride == 0);
      const uint64_t t0_ns = samp ? NowNs() : 0u;
      pub.publish(m);
      if (samp) pub_lat.push_back(NowNs() - t0_ns);
    }
    done.store(true, std::memory_order_release);
  });

  gate.release_when_ready(S + 1);
  const auto t0 = Clock::now();
  prod.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  for (auto& t : sthreads) t.join();

  BenchRow row;
  row.scenario = scenario;
  row.candidate = "PubSubRing<kDropOldest> (try_read)";
  row.mops_s = static_cast<double>(total_publishes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_publishes) * sizeof(Msg64)) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(pub_lat, 50.0);
  row.p99_us = PercentileUs(pub_lat, 99.0);
  row.mem_kib = mem_kib;
  std::ostringstream oss;
  oss << "0 pub-retries, fast_avg=" << std::fixed << std::setprecision(0)
      << (100.0 * static_cast<double>(fast_reads.load()) /
          static_cast<double>(total_publishes * (slow_reader_ns > 0 ? (S - 1) : S)))
      << "%";
  if (slow_reader_ns > 0) oss << ", slow=" << slow_reads.load();
  row.notes = oss.str();
  return row;
}

BenchRow RunDropOldestMpmcFrame64(const std::string& scenario, size_t total_publishes, size_t arena_bytes,
                                  uint64_t slow_reader_ns, bool slow_holds_subbatch) {
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = arena_bytes;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
  opt.enable_notify = false;
  using Ring = zeroring::MpmcRing<Msg64>;
  auto ring = Ring::Create(opt);
  const double mem_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

  constexpr size_t S = 4;
  std::vector<std::unique_ptr<Ring::Subscriber>> sub_handles;
  for (size_t s = 0; s < S; ++s) {
    sub_handles.push_back(std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kOldestAvailable));
  }

  std::atomic<bool> done{false};
  std::atomic<uint64_t> fast_reads{0}, slow_reads{0}, pub_retries{0}, max_stall_ns{0};
  std::vector<uint64_t> pub_lat;
  pub_lat.reserve(total_publishes / kSampleStride + 32);
  StartGate gate;

  std::vector<std::thread> sthreads;
  for (size_t s = 0; s < S; ++s) {
    sthreads.emplace_back([&, s] {
      auto& sub = *sub_handles[s];
      gate.wait_for_start();
      Msg64 out{};
      uint64_t local_cnt = 0, sum = 0;
      while (!done.load(std::memory_order_acquire)) {
        if (s == 0 && slow_reader_ns > 0 && slow_holds_subbatch) {
          // Hold SubBatch hazard pin while processing each message at the EXACT same `slow_reader_ns` per msg!
          if (auto b = sub.try_read()) {
            while (auto ch = b.next()) {
              for (size_t i = 0; i < ch.size; ++i) {
                sum += ch.data[i].seq + ch.data[i].body[0];
                ++local_cnt;
                BusySpinNs(slow_reader_ns);
                if (done.load(std::memory_order_relaxed)) break;
              }
              if (done.load(std::memory_order_relaxed)) break;
            }
          } else {
            zeroring::CpuRelax();
          }
        } else {
          if (sub.try_read(&out, 1)) {
            sum += out.seq + out.body[0];
            ++local_cnt;
            if (s == 0 && slow_reader_ns > 0) BusySpinNs(slow_reader_ns);
          } else {
            zeroring::CpuRelax();
          }
        }
      }
      if (s == 0 && slow_reader_ns > 0) {
        slow_reads.store(local_cnt, std::memory_order_relaxed);
      } else {
        while (sub.try_read(&out, 1)) {
          sum += out.seq;
          ++local_cnt;
        }
        fast_reads.fetch_add(local_cnt, std::memory_order_relaxed);
      }
      g_sink.fetch_add(sum, std::memory_order_relaxed);
    });
  }

  std::thread prod([&] {
    typename Ring::Publisher pub(ring);
    gate.wait_for_start();
    uint64_t retries = 0;
    uint64_t local_max_stall = 0;
    for (size_t i = 0; i < total_publishes; ++i) {
      Msg64 m{};
      m.seq = i;
      m.body[0] = static_cast<uint8_t>(i & 0xFFu);
      const bool samp = (i % kSampleStride == 0);
      const uint64_t t0_ns = samp ? NowNs() : 0u;
      if (!pub.try_publish(m)) {
        const uint64_t stall_start = samp ? t0_ns : NowNs();
        do {
          ++retries;
          zeroring::CpuRelax();
        } while (!pub.try_publish(m));
        const uint64_t stall_dur = NowNs() - stall_start;
        if (stall_dur > local_max_stall) local_max_stall = stall_dur;
        if (samp) pub_lat.push_back(stall_dur);
      } else if (samp) {
        pub_lat.push_back(NowNs() - t0_ns);
      }
    }
    pub_retries.store(retries, std::memory_order_relaxed);
    max_stall_ns.store(local_max_stall, std::memory_order_relaxed);
    done.store(true, std::memory_order_release);
  });

  gate.release_when_ready(S + 1);
  const auto t0 = Clock::now();
  prod.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  for (auto& t : sthreads) t.join();

  BenchRow row;
  row.scenario = scenario;
  row.candidate =
      slow_holds_subbatch ? "MpmcRing<kDropOldest> (slow holds SubBatch!)" : "MpmcRing<kDropOldest> (try_read)";
  row.mops_s = static_cast<double>(total_publishes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_publishes) * sizeof(Msg64)) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(pub_lat, 50.0);
  row.p99_us = PercentileUs(pub_lat, 99.0);
  row.mem_kib = mem_kib;
  std::ostringstream oss;
  oss << "retries=" << pub_retries.load() << ", max_stall=" << std::fixed << std::setprecision(1)
      << (static_cast<double>(max_stall_ns.load()) / 1000.0) << "us" << ", fast_avg=" << std::fixed
      << std::setprecision(0)
      << (100.0 * static_cast<double>(fast_reads.load()) /
          static_cast<double>(total_publishes * (slow_reader_ns > 0 ? (S - 1) : S)))
      << "%";
  if (slow_reader_ns > 0) oss << ", slow=" << slow_reads.load();
  row.notes = oss.str();
  return row;
}

// Scenario 5C: Large Frames (4 KiB & 32 KiB) DropOldest 1P4S — Full Payload Write + Strided Read Checksum
template <size_t FrameBytes>
BenchRow RunLargeZeroCopyBroadcast(const std::string& scenario, size_t total_publishes, size_t ring_cap) {
  zeroring::ZeroCopyBroadcast<std::byte>::Options opt;
  opt.ring_capacity = ring_cap;
  opt.extra_chunks = 16;
  opt.chunk_elements = FrameBytes;
  auto topic = zeroring::ZeroCopyBroadcast<std::byte>::Create(opt);
  const double mem_kib =
      static_cast<double>(sizeof(*topic) + (opt.ring_capacity + opt.extra_chunks) * FrameBytes) / 1024.0;

  std::vector<std::byte> src(FrameBytes);
  for (size_t i = 0; i < FrameBytes; ++i) src[i] = static_cast<std::byte>((i * 13 + 5) & 0xFFu);

  constexpr size_t S = 4;
  std::atomic<bool> done{false};
  std::atomic<uint64_t> total_sub_reads{0};
  std::vector<uint64_t> pub_lat;
  pub_lat.reserve(total_publishes / kSampleStride + 32);
  StartGate gate;

  std::vector<std::thread> sthreads;
  for (size_t s = 0; s < S; ++s) {
    sthreads.emplace_back([&] {
      zeroring::ZeroCopyBroadcast<std::byte>::Subscriber sub(topic, zeroring::SubscribeStart::kOldestAvailable);
      gate.wait_for_start();
      uint64_t cnt = 0, csum = 0;
      while (!done.load(std::memory_order_acquire)) {
        if (auto sc = sub.try_read()) {
          csum += ChecksumStridedBytes(sc.data(), sc.size());
          ++cnt;
        } else {
          zeroring::CpuRelax();
        }
      }
      total_sub_reads.fetch_add(cnt, std::memory_order_relaxed);
      g_sink.fetch_add(csum, std::memory_order_relaxed);
    });
  }

  std::thread prod([&] {
    gate.wait_for_start();
    for (size_t i = 0; i < total_publishes; ++i) {
      src[0] = static_cast<std::byte>(i & 0xFFu);
      src[FrameBytes - 1] = static_cast<std::byte>((i >> 8) & 0xFFu);
      const bool samp = (i % kSampleStride == 0);
      const uint64_t t0_ns = samp ? NowNs() : 0u;
      auto lease = topic->allocate();
      while (!lease) {
        zeroring::CpuRelax();
        lease = topic->allocate();
      }
      // Fair full-frame write (once, directly into pool chunk; 0 copies on reader side!)
      std::memcpy(lease.data(), src.data(), FrameBytes);
      lease.set_size(FrameBytes);
      topic->publish(std::move(lease));
      if (samp) pub_lat.push_back(NowNs() - t0_ns);
    }
    done.store(true, std::memory_order_release);
  });

  gate.release_when_ready(S + 1);
  const auto t0 = Clock::now();
  prod.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  for (auto& t : sthreads) t.join();

  BenchRow row;
  row.scenario = scenario;
  row.candidate = "ZeroCopyBroadcast<byte> (ChunkPool)";
  row.mops_s = static_cast<double>(total_publishes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_publishes) * FrameBytes) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(pub_lat, 50.0);
  row.p99_us = PercentileUs(pub_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "0-copy read, sub_reads=" + std::to_string(total_sub_reads.load());
  return row;
}

template <size_t FrameBytes>
BenchRow RunLargePubSubDropOldest(const std::string& scenario, size_t total_publishes, size_t arena_bytes) {
  zeroring::PubSubOptions opt;
  opt.capacity_bytes = arena_bytes;
  opt.enable_notify = false;
  using Ring = zeroring::PubSubRing<std::byte>;
  auto ring = Ring::Create(opt);
  const double mem_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

  std::vector<std::byte> src(FrameBytes);
  for (size_t i = 0; i < FrameBytes; ++i) src[i] = static_cast<std::byte>((i * 13 + 5) & 0xFFu);

  constexpr size_t S = 4;
  std::atomic<bool> done{false};
  std::atomic<uint64_t> total_sub_reads{0};
  std::vector<uint64_t> pub_lat;
  pub_lat.reserve(total_publishes / kSampleStride + 32);
  StartGate gate;

  std::vector<std::thread> sthreads;
  for (size_t s = 0; s < S; ++s) {
    sthreads.emplace_back([&] {
      typename Ring::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);
      std::vector<std::byte> dst(FrameBytes);
      gate.wait_for_start();
      uint64_t cnt = 0, csum = 0;
      while (!done.load(std::memory_order_acquire)) {
        if (sub.try_read(dst.data(), dst.size())) {
          csum += ChecksumStridedBytes(dst.data(), dst.size());
          ++cnt;
        } else {
          zeroring::CpuRelax();
        }
      }
      total_sub_reads.fetch_add(cnt, std::memory_order_relaxed);
      g_sink.fetch_add(csum, std::memory_order_relaxed);
    });
  }

  std::thread prod([&] {
    typename Ring::Publisher pub(ring);
    gate.wait_for_start();
    for (size_t i = 0; i < total_publishes; ++i) {
      src[0] = static_cast<std::byte>(i & 0xFFu);
      src[FrameBytes - 1] = static_cast<std::byte>((i >> 8) & 0xFFu);
      const bool samp = (i % kSampleStride == 0);
      const uint64_t t0_ns = samp ? NowNs() : 0u;
      (void)pub.try_write_bytes(src.data(), src.size());
      if (samp) pub_lat.push_back(NowNs() - t0_ns);
    }
    done.store(true, std::memory_order_release);
  });

  gate.release_when_ready(S + 1);
  const auto t0 = Clock::now();
  prod.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  for (auto& t : sthreads) t.join();

  BenchRow row;
  row.scenario = scenario;
  row.candidate = "PubSubRing<byte,kDropOldest> (copy-out)";
  row.mops_s = static_cast<double>(total_publishes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_publishes) * FrameBytes) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(pub_lat, 50.0);
  row.p99_us = PercentileUs(pub_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "Seqlock copy-out, sub_reads=" + std::to_string(total_sub_reads.load());
  return row;
}

template <size_t FrameBytes>
BenchRow RunLargeMpmcFrameDropOldest(const std::string& scenario, size_t total_publishes, size_t arena_bytes) {
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = arena_bytes;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
  opt.enable_notify = false;
  using Ring = zeroring::ByteMpmcRing;
  auto ring = Ring::Create(opt);
  const double mem_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

  std::vector<std::byte> src(FrameBytes);
  for (size_t i = 0; i < FrameBytes; ++i) src[i] = static_cast<std::byte>((i * 13 + 5) & 0xFFu);

  constexpr size_t S = 4;
  std::vector<std::unique_ptr<Ring::Subscriber>> subs;
  for (size_t s = 0; s < S; ++s) {
    subs.push_back(std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kOldestAvailable));
  }
  std::atomic<bool> done{false};
  std::atomic<uint64_t> total_sub_reads{0};
  std::vector<uint64_t> pub_lat;
  pub_lat.reserve(total_publishes / kSampleStride + 32);
  StartGate gate;

  std::vector<std::thread> sthreads;
  for (size_t s = 0; s < S; ++s) {
    sthreads.emplace_back([&, s] {
      auto& sub = *subs[s];
      std::vector<std::byte> dst(FrameBytes);
      gate.wait_for_start();
      uint64_t cnt = 0, csum = 0;
      while (!done.load(std::memory_order_acquire)) {
        if (sub.try_read(dst.data(), dst.size())) {
          csum += ChecksumStridedBytes(dst.data(), dst.size());
          ++cnt;
        } else {
          zeroring::CpuRelax();
        }
      }
      total_sub_reads.fetch_add(cnt, std::memory_order_relaxed);
      g_sink.fetch_add(csum, std::memory_order_relaxed);
    });
  }

  std::thread prod([&] {
    typename Ring::Publisher pub(ring);
    gate.wait_for_start();
    for (size_t i = 0; i < total_publishes; ++i) {
      src[0] = static_cast<std::byte>(i & 0xFFu);
      src[FrameBytes - 1] = static_cast<std::byte>((i >> 8) & 0xFFu);
      const bool samp = (i % kSampleStride == 0);
      const uint64_t t0_ns = samp ? NowNs() : 0u;
      while (!pub.try_write_bytes(src.data(), src.size())) zeroring::CpuRelax();
      if (samp) pub_lat.push_back(NowNs() - t0_ns);
    }
    done.store(true, std::memory_order_release);
  });

  gate.release_when_ready(S + 1);
  const auto t0 = Clock::now();
  prod.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  for (auto& t : sthreads) t.join();

  BenchRow row;
  row.scenario = scenario;
  row.candidate = "MpmcRing<byte,kDropOldest> (copy-out)";
  row.mops_s = static_cast<double>(total_publishes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_publishes) * FrameBytes) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(pub_lat, 50.0);
  row.p99_us = PercentileUs(pub_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "evict+copy-out, sub_reads=" + std::to_string(total_sub_reads.load());
  return row;
}

// =============================================================================
// Scenario 6: Keep-Last(1) State Sharing (1W4R, 64B / 4KiB / 32KiB — Fair Full Write)
// =============================================================================
template <typename StateT>
uint64_t ChecksumState(const StateT& st) noexcept {
  if constexpr (std::is_same_v<StateT, Msg64>) {
    return st.seq + st.body[0] + st.body.back();
  } else {
    return ChecksumBlob(st);
  }
}

template <typename StateT>
BenchRow RunKeepLastLatestBuffer(const std::string& scenario, size_t total_writes) {
  auto lb = zeroring::LatestBuffer<StateT, 4>::Create();
  const double mem_kib = static_cast<double>(sizeof(*lb)) / 1024.0;

  constexpr size_t R = 4;
  std::atomic<bool> done{false};
  std::atomic<uint64_t> reads{0};
  std::vector<uint64_t> write_lat;
  write_lat.reserve(total_writes / kSampleStride + 32);
  StartGate gate;

  std::vector<std::thread> rthreads;
  for (size_t r = 0; r < R; ++r) {
    rthreads.emplace_back([&] {
      gate.wait_for_start();
      uint64_t cnt = 0, csum = 0;
      while (!done.load(std::memory_order_acquire)) {
        if (auto g = lb->read_latest()) {
          csum += ChecksumState(*g);
          ++cnt;
        } else {
          zeroring::CpuRelax();
        }
      }
      reads.fetch_add(cnt, std::memory_order_relaxed);
      g_sink.fetch_add(csum, std::memory_order_relaxed);
    });
  }

  std::thread writer([&] {
    StateT src{};
    for (size_t i = 0; i < src.body.size(); ++i) src.body[i] = static_cast<uint8_t>((i * 5 + 1) & 0xFFu);
    gate.wait_for_start();
    for (size_t i = 0; i < total_writes; ++i) {
      src.seq = i;
      src.body[0] = static_cast<uint8_t>(i & 0xFFu);
      const bool samp = (i % kSampleStride == 0);
      const uint64_t t0_ns = samp ? NowNs() : 0u;
      lb->write(src);
      if (samp) write_lat.push_back(NowNs() - t0_ns);
    }
    done.store(true, std::memory_order_release);
  });

  gate.release_when_ready(R + 1);
  const auto t0 = Clock::now();
  writer.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  for (auto& t : rthreads) t.join();

  BenchRow row;
  row.scenario = scenario;
  row.candidate = "LatestBuffer<T,4> (0-copy ReadGuard)";
  row.mops_s = static_cast<double>(total_writes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_writes) * sizeof(StateT)) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(write_lat, 50.0);
  row.p99_us = PercentileUs(write_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "reader_reads=" + std::to_string(reads.load());
  return row;
}

template <typename StateT>
BenchRow RunKeepLastPubSub(const std::string& scenario, size_t total_writes) {
  zeroring::PubSubOptions opt;
  opt.capacity = 8;
  opt.enable_notify = false;
  using Ring = zeroring::PubSubRing<StateT>;
  auto ring = Ring::Create(opt);
  const double mem_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

  constexpr size_t R = 4;
  std::atomic<bool> done{false};
  std::atomic<uint64_t> reads{0};
  std::vector<uint64_t> write_lat;
  write_lat.reserve(total_writes / kSampleStride + 32);
  StartGate gate;

  std::vector<std::thread> rthreads;
  for (size_t r = 0; r < R; ++r) {
    rthreads.emplace_back([&] {
      typename Ring::Subscriber sub(ring, zeroring::SubscribeStart::kTail);
      StateT dst{};
      gate.wait_for_start();
      uint64_t cnt = 0, csum = 0;
      while (!done.load(std::memory_order_acquire)) {
        if (sub.try_read(&dst, 1)) {
          csum += ChecksumState(dst);
          ++cnt;
        } else {
          zeroring::CpuRelax();
        }
      }
      reads.fetch_add(cnt, std::memory_order_relaxed);
      g_sink.fetch_add(csum, std::memory_order_relaxed);
    });
  }

  std::thread writer([&] {
    typename Ring::Publisher pub(ring);
    StateT src{};
    for (size_t i = 0; i < src.body.size(); ++i) src.body[i] = static_cast<uint8_t>((i * 5 + 1) & 0xFFu);
    gate.wait_for_start();
    for (size_t i = 0; i < total_writes; ++i) {
      src.seq = i;
      src.body[0] = static_cast<uint8_t>(i & 0xFFu);
      const bool samp = (i % kSampleStride == 0);
      const uint64_t t0_ns = samp ? NowNs() : 0u;
      pub.publish(src);
      if (samp) write_lat.push_back(NowNs() - t0_ns);
    }
    done.store(true, std::memory_order_release);
  });

  gate.release_when_ready(R + 1);
  const auto t0 = Clock::now();
  writer.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  for (auto& t : rthreads) t.join();

  BenchRow row;
  row.scenario = scenario;
  row.candidate = "PubSubRing<T,kDropOldest> (copy-out)";
  row.mops_s = static_cast<double>(total_writes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_writes) * sizeof(StateT)) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(write_lat, 50.0);
  row.p99_us = PercentileUs(write_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "reader_reads=" + std::to_string(reads.load());
  return row;
}

template <typename StateT>
BenchRow RunKeepLastZeroCopy(const std::string& scenario, size_t total_writes) {
  typename zeroring::ZeroCopyBroadcast<StateT>::Options opt;
  opt.ring_capacity = 4;
  opt.extra_chunks = 8;
  opt.chunk_elements = 1;
  auto topic = zeroring::ZeroCopyBroadcast<StateT>::Create(opt);
  const double mem_kib =
      static_cast<double>(sizeof(*topic) + (opt.ring_capacity + opt.extra_chunks) * sizeof(StateT)) / 1024.0;

  constexpr size_t R = 4;
  std::atomic<bool> done{false};
  std::atomic<uint64_t> reads{0};
  std::vector<uint64_t> write_lat;
  write_lat.reserve(total_writes / kSampleStride + 32);
  StartGate gate;

  std::vector<std::thread> rthreads;
  for (size_t r = 0; r < R; ++r) {
    rthreads.emplace_back([&] {
      typename zeroring::ZeroCopyBroadcast<StateT>::Subscriber sub(topic, zeroring::SubscribeStart::kTail);
      gate.wait_for_start();
      uint64_t cnt = 0, csum = 0;
      while (!done.load(std::memory_order_acquire)) {
        if (auto sc = sub.try_read()) {
          csum += ChecksumState(*sc.data());
          ++cnt;
        } else {
          zeroring::CpuRelax();
        }
      }
      reads.fetch_add(cnt, std::memory_order_relaxed);
      g_sink.fetch_add(csum, std::memory_order_relaxed);
    });
  }

  std::thread writer([&] {
    StateT src{};
    for (size_t i = 0; i < src.body.size(); ++i) src.body[i] = static_cast<uint8_t>((i * 5 + 1) & 0xFFu);
    gate.wait_for_start();
    for (size_t i = 0; i < total_writes; ++i) {
      src.seq = i;
      src.body[0] = static_cast<uint8_t>(i & 0xFFu);
      const bool samp = (i % kSampleStride == 0);
      const uint64_t t0_ns = samp ? NowNs() : 0u;
      auto lease = topic->allocate();
      while (!lease) {
        zeroring::CpuRelax();
        lease = topic->allocate();
      }
      *lease.data() = src;
      lease.set_size(1);
      topic->publish(std::move(lease));
      if (samp) write_lat.push_back(NowNs() - t0_ns);
    }
    done.store(true, std::memory_order_release);
  });

  gate.release_when_ready(R + 1);
  const auto t0 = Clock::now();
  writer.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  for (auto& t : rthreads) t.join();

  BenchRow row;
  row.scenario = scenario;
  row.candidate = "ZeroCopyBroadcast<T> (ChunkPool)";
  row.mops_s = static_cast<double>(total_writes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_writes) * sizeof(StateT)) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(write_lat, 50.0);
  row.p99_us = PercentileUs(write_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "reader_reads=" + std::to_string(reads.load());
  return row;
}

// =============================================================================
// Scenario 7: Blocking Wakeup (enable_notify=true), WaitStrategy & Hot-Path Cost
// =============================================================================
template <typename RingT, typename OptionsT>
BenchRow RunColdWakeup1P1C(const std::string& scenario, const std::string& name, OptionsT opt, size_t msgs,
                           uint64_t interval_us, double mem_kib) {
  opt.telemetry = zeroring::TelemetryLevel::kDetailed;
  auto ring = RingT::Create(opt);
  constexpr size_t kWarmup = 20;
  const size_t total = msgs + kWarmup;
  StartGate gate;
  std::vector<uint64_t> lat_ns;
  lat_ns.reserve(msgs);

  std::thread prod([&] {
    typename RingT::Producer p(ring);
    gate.wait_for_start();
    for (size_t i = 0; i < total; ++i) {
      if (interval_us >= 50) {
        std::this_thread::sleep_for(std::chrono::microseconds(interval_us));
      } else if (interval_us > 0) {
        BusySpinNs(interval_us * 1000u);
      }
      Msg64 m{};
      m.seq = i;
      m.send_ns = NowNs();
      m.body[0] = static_cast<uint8_t>(i & 0xFFu);
      while (!p.try_push(m)) {
        zeroring::CpuRelax();
      }
    }
  });

  std::thread cons([&] {
    typename RingT::Consumer c(ring);
    gate.wait_for_start();
    size_t got = 0;
    uint64_t sum = 0;
    while (got < total) {
      if (auto b = c.read_for(std::chrono::milliseconds(100))) {
        const uint64_t recv_ns = NowNs();
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            const auto& m = ch.data[i];
            if (got >= kWarmup) {
              lat_ns.push_back(recv_ns >= m.send_ns ? (recv_ns - m.send_ns) : 0u);
            }
            sum += m.seq + m.body[0];
            ++got;
          }
        }
      }
    }
    g_sink.fetch_add(sum, std::memory_order_relaxed);
  });

  gate.release_when_ready(2);
  const auto t0 = Clock::now();
  prod.join();
  cons.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  const auto st = ring->stats();

  BenchRow row;
  row.scenario = scenario;
  row.candidate = name;
  row.mops_s = static_cast<double>(msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(msgs) * sizeof(Msg64)) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(lat_ns, 50.0);
  row.p99_us = PercentileUs(lat_ns, 99.0);
  row.mem_kib = mem_kib;
  std::ostringstream oss;
  oss << "max=" << std::fixed << std::setprecision(1) << PercentileUs(lat_ns, 100.0) << "us, parks=" << st.wait_parks;
  row.notes = oss.str();
  return row;
}

template <typename RingT, typename OptionsT, bool CopyOutReadFor>
BenchRow RunColdWakeup1P4S(const std::string& scenario, const std::string& name, OptionsT opt, size_t msgs,
                           uint64_t interval_us, double mem_kib) {
  opt.telemetry = zeroring::TelemetryLevel::kDetailed;
  auto ring = RingT::Create(opt);
  constexpr size_t S = 4;
  constexpr size_t kWarmup = 20;
  const size_t total = msgs + kWarmup;

  std::vector<std::unique_ptr<typename RingT::Subscriber>> subs;
  subs.reserve(S);
  for (size_t s = 0; s < S; ++s) {
    subs.push_back(std::make_unique<typename RingT::Subscriber>(ring, zeroring::SubscribeStart::kOldestAvailable));
  }

  StartGate gate;
  std::vector<std::vector<uint64_t>> local_lat(S);
  std::vector<std::thread> sthreads;

  for (size_t s = 0; s < S; ++s) {
    local_lat[s].reserve(msgs);
    sthreads.emplace_back([&, s] {
      auto& sub = *subs[s];
      auto& samp = local_lat[s];
      gate.wait_for_start();
      size_t got = 0;
      uint64_t sum = 0;
      if constexpr (CopyOutReadFor) {
        Msg64 m{};
        while (got < total) {
          if (sub.read_for(&m, 1, std::chrono::milliseconds(100))) {
            const uint64_t recv_ns = NowNs();
            if (got >= kWarmup) {
              samp.push_back(recv_ns >= m.send_ns ? (recv_ns - m.send_ns) : 0u);
            }
            sum += m.seq + m.body[0];
            ++got;
          }
        }
      } else {
        while (got < total) {
          if (auto b = sub.read_for(std::chrono::milliseconds(100))) {
            const uint64_t recv_ns = NowNs();
            while (auto ch = b.next()) {
              for (size_t i = 0; i < ch.size; ++i) {
                const auto& m = ch.data[i];
                if (got >= kWarmup) {
                  samp.push_back(recv_ns >= m.send_ns ? (recv_ns - m.send_ns) : 0u);
                }
                sum += m.seq + m.body[0];
                ++got;
              }
            }
          }
        }
      }
      g_sink.fetch_add(sum, std::memory_order_relaxed);
    });
  }

  std::thread prod([&] {
    typename RingT::Publisher pub(ring);
    gate.wait_for_start();
    for (size_t i = 0; i < total; ++i) {
      std::this_thread::sleep_for(std::chrono::microseconds(interval_us));
      Msg64 m{};
      m.seq = i;
      m.send_ns = NowNs();
      m.body[0] = static_cast<uint8_t>(i & 0xFFu);
      if constexpr (CopyOutReadFor) {
        pub.publish(m);
      } else {
        while (!pub.try_publish(m)) zeroring::CpuRelax();
      }
    }
  });

  gate.release_when_ready(S + 1);
  const auto t0 = Clock::now();
  prod.join();
  for (auto& t : sthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  const auto st = ring->stats();

  std::vector<uint64_t> merged;
  MergeSamples(local_lat, &merged);

  BenchRow row;
  row.scenario = scenario;
  row.candidate = name;
  row.mops_s = static_cast<double>(msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(msgs) * sizeof(Msg64) * S) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(merged, 50.0);
  row.p99_us = PercentileUs(merged, 99.0);
  row.mem_kib = mem_kib;
  std::ostringstream oss;
  oss << "max=" << std::fixed << std::setprecision(1) << PercentileUs(merged, 100.0) << "us, parks=" << st.wait_parks
      << " (4 subs)";
  row.notes = oss.str();
  return row;
}

std::string FormatNotifyDelta(double off_mops, double on_mops) {
  const double pct = (off_mops > 0.0) ? ((on_mops - off_mops) / off_mops * 100.0) : 0.0;
  std::ostringstream oss;
  oss << "notify=ON vs OFF: " << (pct >= 0.0 ? "+" : "") << std::fixed << std::setprecision(1) << pct << "%";
  return oss.str();
}

BenchRow RunDropOldestPubSub64WithNotify(const std::string& scenario, const std::string& name, size_t total_publishes,
                                         size_t arena_bytes, bool enable_notify) {
  zeroring::PubSubOptions opt;
  opt.capacity_bytes = arena_bytes;
  opt.enable_notify = enable_notify;
  using Ring = zeroring::PubSubRing<Msg64>;
  auto ring = Ring::Create(opt);
  const double mem_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

  constexpr size_t S = 4;
  std::atomic<bool> done{false};
  std::vector<uint64_t> pub_lat;
  pub_lat.reserve(total_publishes / kSampleStride + 32);
  StartGate gate;

  std::vector<std::thread> sthreads;
  for (size_t s = 0; s < S; ++s) {
    sthreads.emplace_back([&] {
      typename Ring::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);
      gate.wait_for_start();
      Msg64 out{};
      uint64_t sum = 0;
      while (!done.load(std::memory_order_acquire)) {
        if (sub.try_read(&out, 1)) {
          sum += out.seq + out.body[0];
        } else {
          zeroring::CpuRelax();
        }
      }
      g_sink.fetch_add(sum, std::memory_order_relaxed);
    });
  }

  std::thread prod([&] {
    typename Ring::Publisher pub(ring);
    gate.wait_for_start();
    for (size_t i = 0; i < total_publishes; ++i) {
      Msg64 m{};
      m.seq = i;
      m.body[0] = static_cast<uint8_t>(i & 0xFFu);
      const bool samp = (i % kSampleStride == 0);
      const uint64_t t0_ns = samp ? NowNs() : 0u;
      pub.publish(m);
      if (samp) pub_lat.push_back(NowNs() - t0_ns);
    }
    done.store(true, std::memory_order_release);
  });

  gate.release_when_ready(S + 1);
  const auto t0 = Clock::now();
  prod.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  for (auto& t : sthreads) t.join();

  BenchRow row;
  row.scenario = scenario;
  row.candidate = name;
  row.mops_s = static_cast<double>(total_publishes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_publishes) * sizeof(Msg64)) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(pub_lat, 50.0);
  row.p99_us = PercentileUs(pub_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes = enable_notify ? "notify=ON" : "notify=OFF (baseline)";
  return row;
}

// =============================================================================
// Scenario 8: Non-Trivial & Move-Only C++ Objects (RAII Leak-Verified)
// =============================================================================
// Zero-contention thread-local RAII leak verifier: 1-cycle inc/dec on hot path,
// automatically flushes delta to global atomic when each thread exits (plus main thread flush).
std::atomic<int64_t> g_moveonly_live{0};
std::atomic<int64_t> g_nontriv_live{0};

struct TlLeakCounter {
  int64_t delta{0};
  std::atomic<int64_t>* global{nullptr};
  explicit TlLeakCounter(std::atomic<int64_t>* g) noexcept : global(g) {}
  ~TlLeakCounter() noexcept { flush(); }
  void flush() noexcept {
    if (delta != 0 && global != nullptr) {
      global->fetch_add(delta, std::memory_order_relaxed);
      delta = 0;
    }
  }
};

TlLeakCounter& TlMoveOnly() noexcept {
  thread_local TlLeakCounter c(&g_moveonly_live);
  return c;
}
TlLeakCounter& TlNonTriv() noexcept {
  thread_local TlLeakCounter c(&g_nontriv_live);
  return c;
}

// 64B move-only RAII object with non-trivial destructor & zero heap allocation.
// Isolates pure queue move-construct + destroy overhead from allocator contention.
struct MoveOnlyHandle {
  uint64_t seq{};
  uint64_t send_ns{};
  uint32_t prod_id{};
  bool active{false};
  std::array<uint8_t, 40> body{};

  MoveOnlyHandle() noexcept = default;
  MoveOnlyHandle(uint64_t s, uint64_t ns, uint32_t pid, uint8_t tag) noexcept
      : seq(s), send_ns(ns), prod_id(pid), active(true) {
    body[0] = tag;
    ++TlMoveOnly().delta;
  }
  MoveOnlyHandle(const MoveOnlyHandle&) = delete;
  MoveOnlyHandle& operator=(const MoveOnlyHandle&) = delete;

  MoveOnlyHandle(MoveOnlyHandle&& other) noexcept
      : seq(other.seq), send_ns(other.send_ns), prod_id(other.prod_id), active(other.active), body(other.body) {
    other.active = false;
  }
  MoveOnlyHandle& operator=(MoveOnlyHandle&& other) noexcept {
    if (this != &other) {
      if (active) --TlMoveOnly().delta;
      seq = other.seq;
      send_ns = other.send_ns;
      prod_id = other.prod_id;
      active = other.active;
      body = other.body;
      other.active = false;
    }
    return *this;
  }
  ~MoveOnlyHandle() noexcept {
    if (active) {
      --TlMoveOnly().delta;
    }
  }
};
static_assert(!std::is_trivially_copyable_v<MoveOnlyHandle>);
static_assert(!std::is_trivially_destructible_v<MoveOnlyHandle>);
static_assert(!std::is_copy_constructible_v<MoveOnlyHandle>);

// Realistic heap-owning C++ business object (std::string > SSO + std::vector<uint8_t>).
template <size_t PayloadBytes>
struct NonTrivialMsg {
  uint64_t seq{};
  uint64_t send_ns{};
  std::string topic;
  std::vector<uint8_t> payload;
  bool tracked{false};

  NonTrivialMsg() = default;
  NonTrivialMsg(uint64_t s, uint64_t ns, uint8_t fill)
      : seq(s),
        send_ns(ns),
        topic("zeroring.telemetry.topic.channel.payload.v010.00"),
        payload(PayloadBytes, fill),
        tracked(true) {
    topic.back() = static_cast<char>('0' + (s % 10u));
    ++TlNonTriv().delta;
  }
  NonTrivialMsg(const NonTrivialMsg& o)
      : seq(o.seq), send_ns(o.send_ns), topic(o.topic), payload(o.payload), tracked(o.tracked) {
    if (tracked) ++TlNonTriv().delta;
  }
  NonTrivialMsg& operator=(const NonTrivialMsg& o) {
    if (this != &o) {
      if (tracked) --TlNonTriv().delta;
      seq = o.seq;
      send_ns = o.send_ns;
      topic = o.topic;
      payload = o.payload;
      tracked = o.tracked;
      if (tracked) ++TlNonTriv().delta;
    }
    return *this;
  }
  NonTrivialMsg(NonTrivialMsg&& o) noexcept
      : seq(o.seq), send_ns(o.send_ns), topic(std::move(o.topic)), payload(std::move(o.payload)), tracked(o.tracked) {
    o.tracked = false;
  }
  NonTrivialMsg& operator=(NonTrivialMsg&& o) noexcept {
    if (this != &o) {
      if (tracked) --TlNonTriv().delta;
      seq = o.seq;
      send_ns = o.send_ns;
      topic = std::move(o.topic);
      payload = std::move(o.payload);
      tracked = o.tracked;
      o.tracked = false;
    }
    return *this;
  }
  ~NonTrivialMsg() noexcept {
    if (tracked) --TlNonTriv().delta;
  }
};
using HeapMsg256 = NonTrivialMsg<256>;
using HeapState4K = NonTrivialMsg<4096>;
static_assert(!std::is_trivially_copyable_v<HeapMsg256>);
static_assert(!std::is_trivially_destructible_v<HeapMsg256>);

template <typename ObjT>
uint64_t ChecksumNonTrivial(const ObjT& obj) noexcept {
  if constexpr (std::is_same_v<ObjT, MoveOnlyHandle>) {
    return obj.seq + obj.body[0];
  } else {
    uint64_t s = obj.seq + static_cast<uint8_t>(obj.topic.empty() ? 0 : obj.topic.back());
    if (!obj.payload.empty()) {
      s += obj.payload.front() + obj.payload.back();
    }
    return s;
  }
}

template <typename ObjT>
size_t LogicalBytesOf() noexcept {
  if constexpr (std::is_same_v<ObjT, MoveOnlyHandle>) {
    return sizeof(MoveOnlyHandle);
  } else if constexpr (std::is_same_v<ObjT, HeapMsg256>) {
    return 48 + 256;
  } else {
    return 48 + 4096;
  }
}

template <typename ObjT>
int64_t LiveCountOf() noexcept {
  if constexpr (std::is_same_v<ObjT, MoveOnlyHandle>) {
    TlMoveOnly().flush();
    return g_moveonly_live.load(std::memory_order_acquire);
  } else {
    TlNonTriv().flush();
    return g_nontriv_live.load(std::memory_order_acquire);
  }
}

template <typename ObjT>
void ResetLiveCount() noexcept {
  if constexpr (std::is_same_v<ObjT, MoveOnlyHandle>) {
    TlMoveOnly().delta = 0;
    g_moveonly_live.store(0, std::memory_order_release);
  } else {
    TlNonTriv().delta = 0;
    g_nontriv_live.store(0, std::memory_order_release);
  }
}

template <typename RingT, typename OptionsT, typename ObjT, bool PopOneByOne = false>
BenchRow RunNonTrivial1P1C(const std::string& scenario, const std::string& name, const OptionsT& opt, size_t total_msgs,
                           double mem_kib) {
  ResetLiveCount<ObjT>();
  double sec = 0.0;
  std::vector<uint64_t> samples;
  samples.reserve(total_msgs / kSampleStride + 32);
  {
    auto ring = RingT::Create(opt);
    StartGate gate;

    std::thread prod([&] {
      typename RingT::Producer p(ring);
      gate.wait_for_start();
      for (size_t i = 0; i < total_msgs; ++i) {
        const uint64_t ts = (i % kSampleStride == 0) ? NowNs() : 0u;
        if constexpr (std::is_same_v<ObjT, MoveOnlyHandle>) {
          while (!p.try_emplace(i, ts, 0u, static_cast<uint8_t>(i & 0xFFu))) {
            zeroring::CpuRelax();
          }
        } else {
          ObjT msg(i, ts, static_cast<uint8_t>(i & 0xFFu));
          while (!p.try_push(std::move(msg))) {
            zeroring::CpuRelax();
          }
        }
      }
    });

    std::thread cons([&] {
      typename RingT::Consumer c(ring);
      gate.wait_for_start();
      size_t got = 0;
      uint64_t sum = 0;
      if constexpr (PopOneByOne) {
        ObjT obj{};
        while (got < total_msgs) {
          if (c.try_pop(obj)) {
            if (obj.send_ns != 0u) samples.push_back(NowNs() - obj.send_ns);
            sum += ChecksumNonTrivial(obj);
            ++got;
          } else {
            zeroring::CpuRelax();
          }
        }
      } else {
        while (got < total_msgs) {
          if (auto b = c.try_read()) {
            while (auto ch = b.next()) {
              for (size_t i = 0; i < ch.size; ++i) {
                const auto& obj = ch.data[i];
                if (obj.send_ns != 0u) samples.push_back(NowNs() - obj.send_ns);
                sum += ChecksumNonTrivial(obj);
              }
              got += ch.size;
            }
          } else {
            zeroring::CpuRelax();
          }
        }
      }
      g_sink.fetch_add(sum, std::memory_order_relaxed);
    });

    gate.release_when_ready(2);
    const auto t0 = Clock::now();
    prod.join();
    cons.join();
    sec = std::chrono::duration<double>(Clock::now() - t0).count();
  }

  BenchRow row;
  row.scenario = scenario;
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_msgs) * LogicalBytesOf<ObjT>()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "leaks=" + std::to_string(LiveCountOf<ObjT>());
  return row;
}

template <typename RingT, typename OptionsT, typename ObjT>
BenchRow RunNonTrivialMulti(const std::string& scenario, const std::string& name, const OptionsT& opt, size_t producers,
                            size_t consumers, size_t msgs_per_prod, double mem_kib) {
  ResetLiveCount<ObjT>();
  const size_t total_msgs = producers * msgs_per_prod;
  double sec = 0.0;
  std::vector<uint64_t> merged;
  {
    auto ring = RingT::Create(opt);
    StartGate gate;
    std::atomic<size_t> consumed{0};
    std::vector<std::vector<uint64_t>> local_samples(consumers);
    std::vector<std::thread> pthreads, cthreads;

    for (size_t p_idx = 0; p_idx < producers; ++p_idx) {
      pthreads.emplace_back([&, p_idx] {
        typename RingT::Producer p(ring);
        gate.wait_for_start();
        for (size_t i = 0; i < msgs_per_prod; ++i) {
          const uint64_t ts = (i % kSampleStride == 0) ? NowNs() : 0u;
          if constexpr (std::is_same_v<ObjT, MoveOnlyHandle>) {
            while (!p.try_emplace(i, ts, static_cast<uint32_t>(p_idx), static_cast<uint8_t>(i & 0xFFu))) {
              zeroring::CpuRelax();
            }
          } else {
            ObjT msg(i, ts, static_cast<uint8_t>((i + p_idx) & 0xFFu));
            while (!p.try_push(std::move(msg))) {
              zeroring::CpuRelax();
            }
          }
        }
      });
    }

    for (size_t c_idx = 0; c_idx < consumers; ++c_idx) {
      local_samples[c_idx].reserve(total_msgs / consumers / kSampleStride + 32);
      cthreads.emplace_back([&, c_idx] {
        typename RingT::Consumer c(ring);
        gate.wait_for_start();
        auto& samp = local_samples[c_idx];
        uint64_t sum = 0;
        while (consumed.load(std::memory_order_relaxed) < total_msgs) {
          if (auto b = c.try_read()) {
            size_t cnt = 0;
            while (auto ch = b.next()) {
              for (size_t i = 0; i < ch.size; ++i) {
                const auto& obj = ch.data[i];
                if (obj.send_ns != 0u) samp.push_back(NowNs() - obj.send_ns);
                sum += ChecksumNonTrivial(obj);
              }
              cnt += ch.size;
            }
            consumed.fetch_add(cnt, std::memory_order_relaxed);
          } else {
            zeroring::CpuRelax();
          }
        }
        g_sink.fetch_add(sum, std::memory_order_relaxed);
      });
    }

    gate.release_when_ready(static_cast<uint32_t>(producers + consumers));
    const auto t0 = Clock::now();
    for (auto& t : pthreads) t.join();
    for (auto& t : cthreads) t.join();
    sec = std::chrono::duration<double>(Clock::now() - t0).count();
    MergeSamples(local_samples, &merged);
  }

  BenchRow row;
  row.scenario = scenario;
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_msgs) * LogicalBytesOf<ObjT>()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(merged, 50.0);
  row.p99_us = PercentileUs(merged, 99.0);
  row.mem_kib = mem_kib;
  row.notes =
      std::to_string(producers) + "P" + std::to_string(consumers) + "C, leaks=" + std::to_string(LiveCountOf<ObjT>());
  return row;
}

template <typename RingT, typename OptionsT, typename ObjT>
BenchRow RunNonTrivialBroadcastWaitAll(const std::string& name, const OptionsT& opt, size_t total_msgs,
                                       double mem_kib) {
  ResetLiveCount<ObjT>();
  constexpr size_t S = 4;
  double sec = 0.0;
  std::vector<uint64_t> merged;
  {
    auto ring = RingT::Create(opt);
    std::vector<std::unique_ptr<typename RingT::Subscriber>> subs;
    for (size_t s = 0; s < S; ++s) {
      subs.push_back(std::make_unique<typename RingT::Subscriber>(ring, zeroring::SubscribeStart::kOldestAvailable));
    }

    StartGate gate;
    std::vector<std::vector<uint64_t>> local_samples(S);
    std::vector<std::thread> sthreads;
    for (size_t s = 0; s < S; ++s) {
      local_samples[s].reserve(total_msgs / kSampleStride + 32);
      sthreads.emplace_back([&, s] {
        auto& sub = *subs[s];
        auto& samp = local_samples[s];
        gate.wait_for_start();
        size_t got = 0;
        uint64_t sum = 0;
        while (got < total_msgs) {
          if (auto b = sub.try_read()) {
            while (auto ch = b.next()) {
              for (size_t i = 0; i < ch.size; ++i) {
                const auto& m = ch.data[i];
                if (m.send_ns != 0u) samp.push_back(NowNs() - m.send_ns);
                sum += ChecksumNonTrivial(m);
              }
              got += ch.size;
            }
          } else {
            zeroring::CpuRelax();
          }
        }
        g_sink.fetch_add(sum, std::memory_order_relaxed);
      });
    }

    std::thread prod([&] {
      typename RingT::Publisher pub(ring);
      gate.wait_for_start();
      for (size_t i = 0; i < total_msgs; ++i) {
        const uint64_t ts = (i % kSampleStride == 0) ? NowNs() : 0u;
        ObjT msg(i, ts, static_cast<uint8_t>(i & 0xFFu));
        while (!pub.try_publish(std::move(msg))) {
          zeroring::CpuRelax();
        }
      }
    });

    gate.release_when_ready(S + 1);
    const auto t0 = Clock::now();
    prod.join();
    for (auto& t : sthreads) t.join();
    sec = std::chrono::duration<double>(Clock::now() - t0).count();
    MergeSamples(local_samples, &merged);
  }

  BenchRow row;
  row.scenario = "8C_NonTriv_Broadcast";
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_msgs) * LogicalBytesOf<ObjT>() * S) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(merged, 50.0);
  row.p99_us = PercentileUs(merged, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "0-copy read (0 clones), delivered=" + std::to_string(total_msgs * S) +
              ", leaks=" + std::to_string(LiveCountOf<ObjT>());
  return row;
}

template <typename ObjT>
BenchRow RunNonTrivialBroadcastZeroCopy(const std::string& name, size_t total_msgs) {
  ResetLiveCount<ObjT>();
  constexpr size_t S = 4;
  double sec = 0.0;
  double mem_kib = 0.0;
  uint64_t sub_reads = 0;
  std::vector<uint64_t> pub_lat;
  pub_lat.reserve(total_msgs / kSampleStride + 32);
  {
    typename zeroring::ZeroCopyBroadcast<ObjT>::Options opt;
    opt.ring_capacity = 256;
    opt.extra_chunks = 64;
    opt.chunk_elements = 1;
    auto topic = zeroring::ZeroCopyBroadcast<ObjT>::Create(opt);
    mem_kib = static_cast<double>(sizeof(*topic) + (opt.ring_capacity + opt.extra_chunks) * sizeof(ObjT)) / 1024.0;

    std::atomic<bool> done{false};
    std::atomic<uint64_t> reads{0};
    StartGate gate;
    std::vector<std::thread> sthreads;
    for (size_t s = 0; s < S; ++s) {
      sthreads.emplace_back([&] {
        typename zeroring::ZeroCopyBroadcast<ObjT>::Subscriber sub(topic, zeroring::SubscribeStart::kOldestAvailable);
        gate.wait_for_start();
        uint64_t cnt = 0, sum = 0;
        while (!done.load(std::memory_order_acquire)) {
          if (auto sc = sub.try_read()) {
            sum += ChecksumNonTrivial(*sc.data());
            ++cnt;
          } else {
            zeroring::CpuRelax();
          }
        }
        reads.fetch_add(cnt, std::memory_order_relaxed);
        g_sink.fetch_add(sum, std::memory_order_relaxed);
      });
    }

    std::thread prod([&] {
      gate.wait_for_start();
      for (size_t i = 0; i < total_msgs; ++i) {
        const bool samp = (i % kSampleStride == 0);
        const uint64_t t0_ns = samp ? NowNs() : 0u;
        auto lease = topic->allocate();
        while (!lease) {
          zeroring::CpuRelax();
          lease = topic->allocate();
        }
        lease.emplace_back(i, t0_ns, static_cast<uint8_t>(i & 0xFFu));
        topic->publish(std::move(lease));
        if (samp) pub_lat.push_back(NowNs() - t0_ns);
      }
      done.store(true, std::memory_order_release);
    });

    gate.release_when_ready(S + 1);
    const auto t0 = Clock::now();
    prod.join();
    sec = std::chrono::duration<double>(Clock::now() - t0).count();
    for (auto& t : sthreads) t.join();
    sub_reads = reads.load();
  }

  BenchRow row;
  row.scenario = "8C_NonTriv_Broadcast";
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(sub_reads) * LogicalBytesOf<ObjT>()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(pub_lat, 50.0);
  row.p99_us = PercentileUs(pub_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "0-copy read, delivered=" + std::to_string(sub_reads) + ", leaks=" + std::to_string(LiveCountOf<ObjT>());
  return row;
}

template <typename ObjT>
BenchRow RunNonTrivialBroadcastMpmcDropOldestCopy(const std::string& name, size_t total_msgs) {
  ResetLiveCount<ObjT>();
  constexpr size_t S = 4;
  double sec = 0.0;
  double mem_kib = 0.0;
  uint64_t sub_reads = 0;
  std::vector<uint64_t> pub_lat;
  pub_lat.reserve(total_msgs / kSampleStride + 32);
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 256 * 1024;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.enable_notify = false;
    using Ring = zeroring::MpmcRing<ObjT>;
    auto ring = Ring::Create(opt);
    mem_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

    std::vector<std::unique_ptr<typename Ring::Subscriber>> subs;
    for (size_t s = 0; s < S; ++s) {
      subs.push_back(std::make_unique<typename Ring::Subscriber>(ring, zeroring::SubscribeStart::kOldestAvailable));
    }

    std::atomic<bool> done{false};
    std::atomic<uint64_t> reads{0};
    StartGate gate;
    std::vector<std::thread> sthreads;
    for (size_t s = 0; s < S; ++s) {
      sthreads.emplace_back([&, s] {
        auto& sub = *subs[s];
        ObjT dst{};
        gate.wait_for_start();
        uint64_t cnt = 0, sum = 0;
        while (!done.load(std::memory_order_acquire)) {
          if (sub.try_read(&dst, 1)) {
            sum += ChecksumNonTrivial(dst);
            ++cnt;
          } else {
            zeroring::CpuRelax();
          }
        }
        reads.fetch_add(cnt, std::memory_order_relaxed);
        g_sink.fetch_add(sum, std::memory_order_relaxed);
      });
    }

    std::thread prod([&] {
      typename Ring::Publisher pub(ring);
      gate.wait_for_start();
      for (size_t i = 0; i < total_msgs; ++i) {
        const bool samp = (i % kSampleStride == 0);
        const uint64_t t0_ns = samp ? NowNs() : 0u;
        ObjT msg(i, t0_ns, static_cast<uint8_t>(i & 0xFFu));
        while (!pub.try_publish(std::move(msg))) zeroring::CpuRelax();
        if (samp) pub_lat.push_back(NowNs() - t0_ns);
      }
      done.store(true, std::memory_order_release);
    });

    gate.release_when_ready(S + 1);
    const auto t0 = Clock::now();
    prod.join();
    sec = std::chrono::duration<double>(Clock::now() - t0).count();
    for (auto& t : sthreads) t.join();
    sub_reads = reads.load();
  }

  BenchRow row;
  row.scenario = "8C_NonTriv_Broadcast";
  row.candidate = name;
  row.mops_s = static_cast<double>(total_msgs) / sec / 1e6;
  row.mib_s = (static_cast<double>(sub_reads) * LogicalBytesOf<ObjT>()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(pub_lat, 50.0);
  row.p99_us = PercentileUs(pub_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes =
      "deep-copy read, delivered=" + std::to_string(sub_reads) + ", leaks=" + std::to_string(LiveCountOf<ObjT>());
  return row;
}

BenchRow RunNonTrivialKeepLastLatestBuffer(size_t total_writes) {
  ResetLiveCount<HeapState4K>();
  constexpr size_t R = 4;
  double sec = 0.0;
  double mem_kib = 0.0;
  uint64_t total_reads = 0;
  std::vector<uint64_t> write_lat;
  write_lat.reserve(total_writes / kSampleStride + 32);
  {
    auto lb = zeroring::LatestBuffer<HeapState4K, 4>::Create();
    mem_kib = static_cast<double>(sizeof(*lb)) / 1024.0;
    std::atomic<bool> done{false};
    std::atomic<uint64_t> reads{0};
    StartGate gate;
    std::vector<std::thread> rthreads;
    for (size_t r = 0; r < R; ++r) {
      rthreads.emplace_back([&] {
        gate.wait_for_start();
        uint64_t cnt = 0, sum = 0;
        while (!done.load(std::memory_order_acquire)) {
          if (auto g = lb->read_latest()) {
            sum += ChecksumNonTrivial(*g);
            ++cnt;
          } else {
            zeroring::CpuRelax();
          }
        }
        reads.fetch_add(cnt, std::memory_order_relaxed);
        g_sink.fetch_add(sum, std::memory_order_relaxed);
      });
    }

    std::thread writer([&] {
      gate.wait_for_start();
      for (size_t i = 0; i < total_writes; ++i) {
        const bool samp = (i % kSampleStride == 0);
        const uint64_t t0_ns = samp ? NowNs() : 0u;
        lb->emplace(i, t0_ns, static_cast<uint8_t>(i & 0xFFu));
        if (samp) write_lat.push_back(NowNs() - t0_ns);
      }
      done.store(true, std::memory_order_release);
    });

    gate.release_when_ready(R + 1);
    const auto t0 = Clock::now();
    writer.join();
    sec = std::chrono::duration<double>(Clock::now() - t0).count();
    for (auto& t : rthreads) t.join();
    total_reads = reads.load();
  }

  BenchRow row;
  row.scenario = "8D_NonTriv_KeepLast";
  row.candidate = "LatestBuffer<HeapState4K,4> (0-copy ReadGuard)";
  row.mops_s = static_cast<double>(total_writes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_writes) * LogicalBytesOf<HeapState4K>()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(write_lat, 50.0);
  row.p99_us = PercentileUs(write_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "reads=" + std::to_string(total_reads) + ", leaks=" + std::to_string(LiveCountOf<HeapState4K>());
  return row;
}

BenchRow RunNonTrivialKeepLastZeroCopy(size_t total_writes) {
  ResetLiveCount<HeapState4K>();
  constexpr size_t R = 4;
  double sec = 0.0;
  double mem_kib = 0.0;
  uint64_t total_reads = 0;
  std::vector<uint64_t> write_lat;
  write_lat.reserve(total_writes / kSampleStride + 32);
  {
    zeroring::ZeroCopyBroadcast<HeapState4K>::Options opt;
    opt.ring_capacity = 4;
    opt.extra_chunks = 8;
    opt.chunk_elements = 1;
    auto topic = zeroring::ZeroCopyBroadcast<HeapState4K>::Create(opt);
    mem_kib =
        static_cast<double>(sizeof(*topic) + (opt.ring_capacity + opt.extra_chunks) * sizeof(HeapState4K)) / 1024.0;
    std::atomic<bool> done{false};
    std::atomic<uint64_t> reads{0};
    StartGate gate;
    std::vector<std::thread> rthreads;
    for (size_t r = 0; r < R; ++r) {
      rthreads.emplace_back([&] {
        zeroring::ZeroCopyBroadcast<HeapState4K>::Subscriber sub(topic, zeroring::SubscribeStart::kTail);
        gate.wait_for_start();
        uint64_t cnt = 0, sum = 0;
        while (!done.load(std::memory_order_acquire)) {
          if (auto sc = sub.try_read()) {
            sum += ChecksumNonTrivial(*sc.data());
            ++cnt;
          } else {
            zeroring::CpuRelax();
          }
        }
        reads.fetch_add(cnt, std::memory_order_relaxed);
        g_sink.fetch_add(sum, std::memory_order_relaxed);
      });
    }

    std::thread writer([&] {
      gate.wait_for_start();
      for (size_t i = 0; i < total_writes; ++i) {
        const bool samp = (i % kSampleStride == 0);
        const uint64_t t0_ns = samp ? NowNs() : 0u;
        auto lease = topic->allocate();
        while (!lease) {
          zeroring::CpuRelax();
          lease = topic->allocate();
        }
        lease.emplace_back(i, t0_ns, static_cast<uint8_t>(i & 0xFFu));
        topic->publish(std::move(lease));
        if (samp) write_lat.push_back(NowNs() - t0_ns);
      }
      done.store(true, std::memory_order_release);
    });

    gate.release_when_ready(R + 1);
    const auto t0 = Clock::now();
    writer.join();
    sec = std::chrono::duration<double>(Clock::now() - t0).count();
    for (auto& t : rthreads) t.join();
    total_reads = reads.load();
  }

  BenchRow row;
  row.scenario = "8D_NonTriv_KeepLast";
  row.candidate = "ZeroCopyBroadcast<HeapState4K> (0-copy SharedChunk)";
  row.mops_s = static_cast<double>(total_writes) / sec / 1e6;
  row.mib_s = (static_cast<double>(total_writes) * LogicalBytesOf<HeapState4K>()) / sec / (1024.0 * 1024.0);
  row.p50_us = PercentileUs(write_lat, 50.0);
  row.p99_us = PercentileUs(write_lat, 99.0);
  row.mem_kib = mem_kib;
  row.notes = "reads=" + std::to_string(total_reads) + ", leaks=" + std::to_string(LiveCountOf<HeapState4K>());
  return row;
}

bool MatchFilter(const std::string& filter, const std::string& name) {
  return filter.empty() || name.find(filter) != std::string::npos;
}

}  // namespace

int main(int argc, char** argv) {
  std::string filter;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg.rfind("--filter=", 0) == 0) {
      filter = arg.substr(9);
    } else if (arg == "--pin") {
      g_pin_threads = true;
    }
  }

  std::cout << "# zeroring v0.1.0 Scenario-Driven Selection Benchmark\n";
  std::cout << "Hardware threads: " << std::thread::hardware_concurrency()
            << ", kCacheLineSize=" << zeroring::kCacheLineSize << ", pin=" << (g_pin_threads ? "ON" : "OFF") << "\n";

  // ---------------------------------------------------------------------------
  // Scenario 1: 1P1C Pipeline (Firehose + Ping-Pong RTT + Variable)
  // ---------------------------------------------------------------------------
  if (MatchFilter(filter, "1A")) {
    std::vector<BenchRow> rows;
    constexpr size_t N = 2000000;
    {
      zeroring::SpscOptions opt;
      opt.capacity = 8192;
      opt.enable_notify = false;
      const double mem =
          static_cast<double>(sizeof(zeroring::SpscRing<Msg64>) + zeroring::SpscRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(Run1P1CFixed64<zeroring::SpscRing<Msg64>, zeroring::SpscOptions, false, 64>(
          "SpscRing (batch64 push + batch read)", opt, N, mem));
      rows.push_back(Run1P1CFixed64<zeroring::SpscRing<Msg64>, zeroring::SpscOptions, false, 1>(
          "SpscRing (1-by-1 push + batch read)", opt, N, mem));
      rows.push_back(Run1P1CFixed64<zeroring::SpscRing<Msg64>, zeroring::SpscOptions, true, 1>(
          "SpscRing (1-by-1 push + 1-by-1 pop)", opt, N, mem));
    }
    {
      zeroring::MpscOptions opt;
      opt.capacity_bytes = 512 * 1024;
      opt.enable_notify = false;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpscRing<Msg64>) + zeroring::MpscRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(Run1P1CFixed64<zeroring::MpscRing<Msg64>, zeroring::MpscOptions, false, 64>(
          "MpscRing (batch64 push + batch read)", opt, N, mem));
      rows.push_back(Run1P1CFixed64<zeroring::MpscRing<Msg64>, zeroring::MpscOptions, false, 1>(
          "MpscRing (1-by-1 push + batch read)", opt, N, mem));
    }
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 512 * 1024;
      opt.enable_notify = false;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpmcRing<Msg64>) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(Run1P1CFixed64<zeroring::MpmcRing<Msg64>, zeroring::MpmcOptions, false, 1>(
          "MpmcRing (1-by-1 push + batch read)", opt, N, mem));
    }
    PrintTable("Scenario 1A: 1P1C Point-to-Point — Fixed 64B Firehose (2M msgs, ~512 KiB)", rows);
  }

  if (MatchFilter(filter, "1RTT")) {
    std::vector<BenchRow> rows;
    constexpr size_t RTTs = 100000;
    {
      zeroring::SpscOptions opt;
      opt.capacity = 256;
      opt.enable_notify = false;
      const double mem =
          static_cast<double>(sizeof(zeroring::SpscRing<Msg64>) + zeroring::SpscRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(Run1P1CPingPong<zeroring::SpscRing<Msg64>>("SpscRing", opt, RTTs, mem));
    }
    {
      zeroring::MpscOptions opt;
      opt.capacity_bytes = 32 * 1024;
      opt.enable_notify = false;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpscRing<Msg64>) + zeroring::MpscRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(Run1P1CPingPong<zeroring::MpscRing<Msg64>>("MpscRing", opt, RTTs, mem));
    }
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 32 * 1024;
      opt.enable_notify = false;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpmcRing<Msg64>) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(Run1P1CPingPong<zeroring::MpmcRing<Msg64>>("MpmcRing", opt, RTTs, mem));
    }
    PrintTable("Scenario 1A-RTT: 1P1C Empty-Queue Ping-Pong Hop Latency (100k RTTs, 0 queue bloat)", rows, "ns");
  }

  if (MatchFilter(filter, "1B")) {
    std::vector<BenchRow> rows;
    constexpr size_t N = 1000000;
    rows.push_back(Run1P1CVarSpsc(N, 512 * 1024));
    rows.push_back(Run1P1CVarFrame<zeroring::ByteMpscRing, zeroring::MpscOptions>("MpscRing<byte> (native 0-copy)", N,
                                                                                  512 * 1024));
    rows.push_back(Run1P1CVarFrame<zeroring::ByteMpmcRing, zeroring::MpmcOptions>("MpmcRing<byte> (native 0-copy)", N,
                                                                                  512 * 1024));
    PrintTable("Scenario 1B: 1P1C Point-to-Point — Variable 32..512B (1M frames, ~512 KiB, 0-copy reserve)", rows);
  }

  // ---------------------------------------------------------------------------
  // Scenario 2: MPSC 4P1C Logging & Telemetry Aggregation (5 threads, 0 oversub)
  // ---------------------------------------------------------------------------
  if (MatchFilter(filter, "2A")) {
    std::vector<BenchRow> rows;
    constexpr size_t P = 4, N = 500000;  // 2M total msgs
    {
      zeroring::ShardedMpscOptions opt;
      opt.shard_capacity = 2048;
      opt.num_shards = 4;
      opt.enable_notify = false;
      using Ring = zeroring::ShardedMpscRing<Msg64, 4>;
      const double mem = static_cast<double>(sizeof(Ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
      rows.push_back(RunMpscFixed64<Ring>("ShardedMpscRing<Msg64,4>", opt, P, N, mem));
    }
    {
      zeroring::MpscOptions opt;
      opt.capacity_bytes = 512 * 1024;
      opt.enable_notify = false;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpscRing<Msg64>) + zeroring::MpscRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(RunMpscFixed64<zeroring::MpscRing<Msg64>>("MpscRing<Msg64>", opt, P, N, mem));
    }
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 512 * 1024;
      opt.enable_notify = false;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpmcRing<Msg64>) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(RunMpscFixed64<zeroring::MpmcRing<Msg64>>("MpmcRing<Msg64>", opt, P, N, mem));
    }
    PrintTable("Scenario 2A: MPSC 4P1C Aggregation — Fixed 64B (2M msgs, ~512 KiB)", rows);
  }

  if (MatchFilter(filter, "2B")) {
    std::vector<BenchRow> rows;
    constexpr size_t P = 4, N = 250000;  // 1M total frames
    rows.push_back(RunMpscVarSharded(P, N, 128 * 1024));
    rows.push_back(RunMpscVarFrame<zeroring::ByteMpscRing, zeroring::MpscOptions>("MpscRing<byte> (native 0-copy)", P,
                                                                                  N, 512 * 1024));
    rows.push_back(RunMpscVarFrame<zeroring::ByteMpmcRing, zeroring::MpmcOptions>("MpmcRing<byte> (native 0-copy)", P,
                                                                                  N, 512 * 1024));
    PrintTable("Scenario 2B: MPSC 4P1C Logging — Variable 32..256B (1M frames, 512 KiB, 0-copy reserve)", rows);
  }

  // ---------------------------------------------------------------------------
  // Scenario 3: MPMC Competing Work Queue (Zero oversubscription: 2P2C & 3P3C)
  // ---------------------------------------------------------------------------
  if (MatchFilter(filter, "3A")) {
    std::vector<BenchRow> rows;
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 512 * 1024;
      opt.enable_notify = false;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpmcRing<Msg64>) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(RunMpmcFixed64<zeroring::MpmcRing<Msg64>, zeroring::MpmcOptions, 1>(
          "3A", "MpmcRing (2P2C, 1-by-1)", opt, 2, 2, 500000, mem));
      rows.push_back(RunMpmcFixed64<zeroring::MpmcRing<Msg64>, zeroring::MpmcOptions, 1>(
          "3A", "MpmcRing (3P3C, 1-by-1)", opt, 3, 3, 400000, mem));
      rows.push_back(RunMpmcFixed64<zeroring::MpmcRing<Msg64>, zeroring::MpmcOptions, 16>(
          "3A", "MpmcRing (3P3C, batch16)", opt, 3, 3, 400000, mem));
    }
    PrintTable("Scenario 3A: MPMC Work Queue — Fixed 64B (2P2C 1M & 3P3C 1.2M, ~512 KiB, 0 oversub)", rows);
  }

  if (MatchFilter(filter, "3B")) {
    std::vector<BenchRow> rows;
    rows.push_back(RunMpmcVarFrame3P3CWide(150000, 512 * 1024));
    PrintTable("Scenario 3B: MPMC 3P3C — Wide Variable 32B..4KiB (450k frames, avg 660B, ~512 KiB)", rows);
  }

  // ---------------------------------------------------------------------------
  // Scenario 4: Reliable Broadcast (kWaitAllReaders) + Kafka Hybrid (0 oversub)
  // ---------------------------------------------------------------------------
  if (MatchFilter(filter, "4")) {
    std::vector<BenchRow> rows;
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 512 * 1024;
      opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
      opt.enable_notify = false;
      using Ring = zeroring::MpmcRing<Msg64>;
      const double mem = static_cast<double>(sizeof(Ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
      rows.push_back(RunWaitAllBroadcast<Ring>("4A", "MpmcRing<kWaitAll> (1P4S)", opt, 1, 4, 600000, mem));
    }
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 512 * 1024;
      opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
      opt.enable_notify = false;
      using Ring = zeroring::MpmcRing<Msg64>;
      const double mem = static_cast<double>(sizeof(Ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
      rows.push_back(RunWaitAllBroadcast<Ring>("4B", "MpmcRing<kWaitAll> (2P4S)", opt, 2, 4, 300000, mem));
    }
    rows.push_back(RunKafkaHybridMpmcFrame(500000, 512 * 1024));
    PrintTable("Scenario 4: Reliable Broadcast (kWaitAllReaders) & Kafka Hybrid (64B, 512 KiB, 0 oversub)", rows);
  }

  // ---------------------------------------------------------------------------
  // Scenario 5: DropOldest Broadcast (5A Fast / 5B 1 Slow Reader / 5C Large 4K & 32K)
  // ---------------------------------------------------------------------------
  if (MatchFilter(filter, "5A")) {
    std::vector<BenchRow> rows;
    rows.push_back(RunDropOldestPubSub64("5A", 500000, 256 * 1024, 0));
    rows.push_back(RunDropOldestMpmcFrame64("5A", 500000, 256 * 1024, 0, false));
    PrintTable("Scenario 5A: DropOldest 1P4S — 64B POD, All Fast Readers (500k, 256 KiB)", rows);
  }

  if (MatchFilter(filter, "5B")) {
    std::vector<BenchRow> rows;
    // 32 KiB ring (~450 frames); slow reader does 10us/msg (same work across all 3 rows!)
    rows.push_back(RunDropOldestPubSub64("5B", 150000, 32 * 1024, 10000));
    rows.push_back(RunDropOldestMpmcFrame64("5B", 150000, 32 * 1024, 10000, false));
    rows.push_back(RunDropOldestMpmcFrame64("5B", 150000, 32 * 1024, 10000, true));
    PrintTable("Scenario 5B: DropOldest 1P4S — 64B POD, 3 Fast + 1 Slow (10us/msg, 150k, 32 KiB)", rows);
  }

  if (MatchFilter(filter, "5C")) {
    {
      std::vector<BenchRow> rows;
      rows.push_back(RunLargeZeroCopyBroadcast<4096>("5C_4K", 120000, 64));
      rows.push_back(RunLargePubSubDropOldest<4096>("5C_4K", 120000, 512 * 1024));
      rows.push_back(RunLargeMpmcFrameDropOldest<4096>("5C_4K", 120000, 512 * 1024));
      PrintTable("Scenario 5C-1: DropOldest 1P4S — 4 KiB Frames (120k publishes, full write + strided read)", rows);
    }
    {
      std::vector<BenchRow> rows;
      rows.push_back(RunLargeZeroCopyBroadcast<32768>("5C_32K", 40000, 32));
      rows.push_back(RunLargePubSubDropOldest<32768>("5C_32K", 40000, 2048 * 1024));
      rows.push_back(RunLargeMpmcFrameDropOldest<32768>("5C_32K", 40000, 2048 * 1024));
      PrintTable("Scenario 5C-2: DropOldest 1P4S — 32 KiB Frames (40k publishes, full write + strided read)", rows);
    }
  }

  // ---------------------------------------------------------------------------
  // Scenario 6: Keep-Last(1) Latest State Sharing (1W4R, Fair Full Write + Checksum)
  // ---------------------------------------------------------------------------
  if (MatchFilter(filter, "6A")) {
    std::vector<BenchRow> rows;
    rows.push_back(RunKeepLastLatestBuffer<Msg64>("6A", 500000));
    rows.push_back(RunKeepLastPubSub<Msg64>("6A", 500000));
    PrintTable("Scenario 6A: Keep-Last(1) 1W4R — Small 64B IMU State (500k writes)", rows);
  }

  if (MatchFilter(filter, "6B")) {
    {
      std::vector<BenchRow> rows;
      rows.push_back(RunKeepLastLatestBuffer<Blob4K>("6B_4K", 200000));
      rows.push_back(RunKeepLastZeroCopy<Blob4K>("6B_4K", 200000));
      rows.push_back(RunKeepLastPubSub<Blob4K>("6B_4K", 200000));
      PrintTable("Scenario 6B-1: Keep-Last(1) 1W4R — 4 KiB Snapshot (200k writes, full write + read checksum)", rows);
    }
    {
      std::vector<BenchRow> rows;
      rows.push_back(RunKeepLastLatestBuffer<Blob32K>("6B_32K", 60000));
      rows.push_back(RunKeepLastZeroCopy<Blob32K>("6B_32K", 60000));
      rows.push_back(RunKeepLastPubSub<Blob32K>("6B_32K", 60000));
      PrintTable("Scenario 6B-2: Keep-Last(1) 1W4R — 32 KiB Snapshot (60k writes, full write + read checksum)", rows);
    }
  }

  // ---------------------------------------------------------------------------
  // Scenario 7: Blocking Wakeup (enable_notify=true), WaitStrategy & Hot-Path Cost
  // ---------------------------------------------------------------------------
  if (MatchFilter(filter, "7A")) {
    std::vector<BenchRow> rows;
    constexpr size_t N = 600;
    constexpr uint64_t kIntervalUs = 500;
    {
      zeroring::SpscOptions opt;
      opt.capacity = 256;
      opt.enable_notify = true;
      opt.wait_strategy = zeroring::WaitStrategy::kPark;
      opt.spin_limit = 0;
      const double mem =
          static_cast<double>(sizeof(zeroring::SpscRing<Msg64>) + zeroring::SpscRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(RunColdWakeup1P1C<zeroring::SpscRing<Msg64>>("7A", "SpscRing (1P1C, kPark, notify=ON)", opt, N,
                                                                  kIntervalUs, mem));
      opt.enable_notify = false;
      rows.push_back(RunColdWakeup1P1C<zeroring::SpscRing<Msg64>>("7A", "SpscRing (1P1C, kPark, notify=OFF 50us poll)",
                                                                  opt, N, kIntervalUs, mem));
    }
    {
      zeroring::ShardedMpscOptions opt;
      opt.shard_capacity = 64;
      opt.num_shards = 4;
      opt.enable_notify = true;
      opt.wait_strategy = zeroring::WaitStrategy::kPark;
      opt.spin_limit = 0;
      using Ring = zeroring::ShardedMpscRing<Msg64, 4>;
      const double mem = static_cast<double>(sizeof(Ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
      rows.push_back(
          RunColdWakeup1P1C<Ring>("7A", "ShardedMpscRing<4> (1P1C, kPark, notify=ON)", opt, N, kIntervalUs, mem));
    }
    {
      zeroring::MpscOptions opt;
      opt.capacity_bytes = 32 * 1024;
      opt.enable_notify = true;
      opt.wait_strategy = zeroring::WaitStrategy::kPark;
      opt.spin_limit = 0;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpscRing<Msg64>) + zeroring::MpscRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(RunColdWakeup1P1C<zeroring::MpscRing<Msg64>>("7A", "MpscRing (1P1C, kPark, notify=ON)", opt, N,
                                                                  kIntervalUs, mem));
    }
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 32 * 1024;
      opt.enable_notify = true;
      opt.wait_strategy = zeroring::WaitStrategy::kPark;
      opt.spin_limit = 0;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpmcRing<Msg64>) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      rows.push_back(RunColdWakeup1P1C<zeroring::MpmcRing<Msg64>>("7A", "MpmcRing (1P1C, kPark, notify=ON)", opt, N,
                                                                  kIntervalUs, mem));
    }
    {
      zeroring::PubSubOptions opt;
      opt.capacity_bytes = 32 * 1024;
      opt.enable_notify = true;
      opt.wait_strategy = zeroring::WaitStrategy::kPark;
      opt.spin_limit = 0;
      using Ring = zeroring::PubSubRing<Msg64>;
      const double mem = static_cast<double>(sizeof(Ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
      rows.push_back(RunColdWakeup1P4S<Ring, zeroring::PubSubOptions, true>("7A", "PubSubRing (1P4S, kPark, notify=ON)",
                                                                            opt, N, kIntervalUs, mem));
    }
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 32 * 1024;
      opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
      opt.enable_notify = true;
      opt.wait_strategy = zeroring::WaitStrategy::kPark;
      opt.spin_limit = 0;
      using Ring = zeroring::MpmcRing<Msg64>;
      const double mem = static_cast<double>(sizeof(Ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
      rows.push_back(RunColdWakeup1P4S<Ring, zeroring::MpmcOptions, false>(
          "7A", "MpmcRing<kWaitAll> (1P4S, kPark, notify=ON)", opt, N, kIntervalUs, mem));
    }
    PrintTable("Scenario 7A: Cold Blocking Wakeup Latency (500us interval, 600 msgs, true kernel park)", rows);
  }

  if (MatchFilter(filter, "7B")) {
    std::vector<BenchRow> rows;
    constexpr size_t N = 15000;
    constexpr uint64_t kIntervalUs = 3;
    {
      zeroring::SpscOptions opt;
      opt.capacity = 256;
      const double mem =
          static_cast<double>(sizeof(zeroring::SpscRing<Msg64>) + zeroring::SpscRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      opt.wait_strategy = zeroring::WaitStrategy::kSpinThenPark;
      opt.spin_limit = 16;
      opt.enable_notify = true;
      rows.push_back(RunColdWakeup1P1C<zeroring::SpscRing<Msg64>>("7B", "SpscRing (kSpinThenPark spin=16, notify=ON)",
                                                                  opt, N, kIntervalUs, mem));
      opt.wait_strategy = zeroring::WaitStrategy::kSpinThenPark;
      opt.spin_limit = 64;
      opt.enable_notify = true;
      rows.push_back(RunColdWakeup1P1C<zeroring::SpscRing<Msg64>>("7B", "SpscRing (kSpinThenPark spin=64, notify=ON)",
                                                                  opt, N, kIntervalUs, mem));
      opt.wait_strategy = zeroring::WaitStrategy::kSpinThenPark;
      opt.spin_limit = 1024;
      opt.enable_notify = true;
      rows.push_back(RunColdWakeup1P1C<zeroring::SpscRing<Msg64>>("7B", "SpscRing (kSpinThenPark spin=1024, notify=ON)",
                                                                  opt, N, kIntervalUs, mem));
      opt.wait_strategy = zeroring::WaitStrategy::kPark;
      opt.spin_limit = 0;
      opt.enable_notify = true;
      rows.push_back(RunColdWakeup1P1C<zeroring::SpscRing<Msg64>>("7B", "SpscRing (kPark spin=0, notify=ON)", opt, N,
                                                                  kIntervalUs, mem));
    }
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 32 * 1024;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpmcRing<Msg64>) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      opt.wait_strategy = zeroring::WaitStrategy::kSpinThenPark;
      opt.spin_limit = 16;
      opt.enable_notify = true;
      rows.push_back(RunColdWakeup1P1C<zeroring::MpmcRing<Msg64>>("7B", "MpmcRing (kSpinThenPark spin=16, notify=ON)",
                                                                  opt, N, kIntervalUs, mem));
      opt.wait_strategy = zeroring::WaitStrategy::kSpinThenPark;
      opt.spin_limit = 64;
      opt.enable_notify = true;
      rows.push_back(RunColdWakeup1P1C<zeroring::MpmcRing<Msg64>>("7B", "MpmcRing (kSpinThenPark spin=64, notify=ON)",
                                                                  opt, N, kIntervalUs, mem));
      opt.wait_strategy = zeroring::WaitStrategy::kSpinThenPark;
      opt.spin_limit = 1024;
      opt.enable_notify = true;
      rows.push_back(RunColdWakeup1P1C<zeroring::MpmcRing<Msg64>>("7B", "MpmcRing (kSpinThenPark spin=1024, notify=ON)",
                                                                  opt, N, kIntervalUs, mem));
      opt.wait_strategy = zeroring::WaitStrategy::kPark;
      opt.spin_limit = 0;
      opt.enable_notify = true;
      rows.push_back(RunColdWakeup1P1C<zeroring::MpmcRing<Msg64>>("7B", "MpmcRing (kPark spin=0, notify=ON)", opt, N,
                                                                  kIntervalUs, mem));
    }
    PrintTable("Scenario 7B: Bursty 3us Paced Traffic — WaitStrategy Tradeoff (15k msgs)", rows);
  }

  if (MatchFilter(filter, "7C")) {
    std::vector<BenchRow> rows;
    auto push_pair = [&](BenchRow off_row, BenchRow on_row) {
      off_row.notes = "notify=OFF (baseline)";
      on_row.notes = FormatNotifyDelta(off_row.mops_s, on_row.mops_s);
      rows.push_back(std::move(off_row));
      rows.push_back(std::move(on_row));
    };
    {
      zeroring::SpscOptions opt;
      opt.capacity = 8192;
      const double mem =
          static_cast<double>(sizeof(zeroring::SpscRing<Msg64>) + zeroring::SpscRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      opt.enable_notify = false;
      auto r_off = Run1P1CFixed64<zeroring::SpscRing<Msg64>, zeroring::SpscOptions, false, 1>(
          "SpscRing 1P1C (1-by-1, notify=OFF)", opt, 2000000, mem);
      opt.enable_notify = true;
      auto r_on = Run1P1CFixed64<zeroring::SpscRing<Msg64>, zeroring::SpscOptions, false, 1>(
          "SpscRing 1P1C (1-by-1, notify=ON)", opt, 2000000, mem);
      push_pair(std::move(r_off), std::move(r_on));

      opt.enable_notify = false;
      auto b_off = Run1P1CFixed64<zeroring::SpscRing<Msg64>, zeroring::SpscOptions, false, 64>(
          "SpscRing 1P1C (batch64, notify=OFF)", opt, 2000000, mem);
      opt.enable_notify = true;
      auto b_on = Run1P1CFixed64<zeroring::SpscRing<Msg64>, zeroring::SpscOptions, false, 64>(
          "SpscRing 1P1C (batch64, notify=ON)", opt, 2000000, mem);
      push_pair(std::move(b_off), std::move(b_on));
    }
    {
      zeroring::ShardedMpscOptions opt;
      opt.shard_capacity = 2048;
      opt.num_shards = 4;
      using Ring = zeroring::ShardedMpscRing<Msg64, 4>;
      const double mem = static_cast<double>(sizeof(Ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
      opt.enable_notify = false;
      auto r_off = RunMpscFixed64<Ring>("ShardedMpscRing 4P1C (notify=OFF)", opt, 4, 500000, mem);
      opt.enable_notify = true;
      auto r_on = RunMpscFixed64<Ring>("ShardedMpscRing 4P1C (notify=ON)", opt, 4, 500000, mem);
      push_pair(std::move(r_off), std::move(r_on));
    }
    {
      zeroring::MpscOptions opt;
      opt.capacity_bytes = 512 * 1024;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpscRing<Msg64>) + zeroring::MpscRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      opt.enable_notify = false;
      auto r_off = RunMpscFixed64<zeroring::MpscRing<Msg64>>("MpscRing 4P1C (notify=OFF)", opt, 4, 250000, mem);
      opt.enable_notify = true;
      auto r_on = RunMpscFixed64<zeroring::MpscRing<Msg64>>("MpscRing 4P1C (notify=ON)", opt, 4, 250000, mem);
      push_pair(std::move(r_off), std::move(r_on));
    }
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 512 * 1024;
      const double mem =
          static_cast<double>(sizeof(zeroring::MpmcRing<Msg64>) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt)) /
          1024.0;
      opt.enable_notify = false;
      auto r_off =
          RunMpmcFixed64<zeroring::MpmcRing<Msg64>>("7C", "MpmcRing 3P3C (notify=OFF)", opt, 3, 3, 300000, mem);
      opt.enable_notify = true;
      auto r_on = RunMpmcFixed64<zeroring::MpmcRing<Msg64>>("7C", "MpmcRing 3P3C (notify=ON)", opt, 3, 3, 300000, mem);
      push_pair(std::move(r_off), std::move(r_on));
    }
    {
      auto r_off = RunDropOldestPubSub64WithNotify("7C", "PubSubRing 1P4S (notify=OFF)", 400000, 256 * 1024, false);
      auto r_on = RunDropOldestPubSub64WithNotify("7C", "PubSubRing 1P4S (notify=ON)", 400000, 256 * 1024, true);
      push_pair(std::move(r_off), std::move(r_on));
    }
    PrintTable("Scenario 7C: Hot-Path Overhead of enable_notify=true (seq_cst fence cost, 0 sleepers)", rows);
  }

  // ---------------------------------------------------------------------------
  // Scenario 8: Non-Trivial & Move-Only C++ Objects (RAII + Heap Ownership)
  // ---------------------------------------------------------------------------
  if (MatchFilter(filter, "8A")) {
    {
      std::vector<BenchRow> rows;
      constexpr size_t N = 1000000;
      {
        zeroring::SpscOptions opt;
        opt.capacity = 8192;
        opt.enable_notify = false;
        const double mem = static_cast<double>(sizeof(zeroring::SpscRing<MoveOnlyHandle>) +
                                               zeroring::SpscRing<MoveOnlyHandle>::RequiredBufferBytes(opt)) /
                           1024.0;
        rows.push_back(
            RunNonTrivial1P1C<zeroring::SpscRing<MoveOnlyHandle>, zeroring::SpscOptions, MoveOnlyHandle, false>(
                "8A", "SpscRing<MoveOnlyHandle> (batch read)", opt, N, mem));
        rows.push_back(
            RunNonTrivial1P1C<zeroring::SpscRing<MoveOnlyHandle>, zeroring::SpscOptions, MoveOnlyHandle, true>(
                "8A", "SpscRing<MoveOnlyHandle> (1-by-1 pop)", opt, N, mem));
      }
      {
        zeroring::MpscOptions opt;
        opt.capacity_bytes = 512 * 1024;
        opt.enable_notify = false;
        const double mem = static_cast<double>(sizeof(zeroring::MpscRing<MoveOnlyHandle>) +
                                               zeroring::MpscRing<MoveOnlyHandle>::RequiredBufferBytes(opt)) /
                           1024.0;
        rows.push_back(
            RunNonTrivial1P1C<zeroring::MpscRing<MoveOnlyHandle>, zeroring::MpscOptions, MoveOnlyHandle, false>(
                "8A", "MpscRing<MoveOnlyHandle>", opt, N, mem));
      }
      {
        zeroring::MpmcOptions opt;
        opt.capacity_bytes = 512 * 1024;
        opt.enable_notify = false;
        const double mem = static_cast<double>(sizeof(zeroring::MpmcRing<MoveOnlyHandle>) +
                                               zeroring::MpmcRing<MoveOnlyHandle>::RequiredBufferBytes(opt)) /
                           1024.0;
        rows.push_back(
            RunNonTrivial1P1C<zeroring::MpmcRing<MoveOnlyHandle>, zeroring::MpmcOptions, MoveOnlyHandle, false>(
                "8A", "MpmcRing<MoveOnlyHandle>", opt, N, mem));
      }
      PrintTable("Scenario 8A-1: 1P1C Move-Only RAII Handle (no malloc, 64B, 1M msgs, pure move+~T cost)", rows);
    }
    {
      std::vector<BenchRow> rows;
      constexpr size_t N = 300000;
      {
        zeroring::SpscOptions opt;
        opt.capacity = 4096;
        opt.enable_notify = false;
        const double mem = static_cast<double>(sizeof(zeroring::SpscRing<HeapMsg256>) +
                                               zeroring::SpscRing<HeapMsg256>::RequiredBufferBytes(opt)) /
                           1024.0;
        rows.push_back(RunNonTrivial1P1C<zeroring::SpscRing<HeapMsg256>, zeroring::SpscOptions, HeapMsg256, false>(
            "8A", "SpscRing<HeapMsg256>", opt, N, mem));
      }
      {
        zeroring::MpscOptions opt;
        opt.capacity_bytes = 512 * 1024;
        opt.enable_notify = false;
        const double mem = static_cast<double>(sizeof(zeroring::MpscRing<HeapMsg256>) +
                                               zeroring::MpscRing<HeapMsg256>::RequiredBufferBytes(opt)) /
                           1024.0;
        rows.push_back(RunNonTrivial1P1C<zeroring::MpscRing<HeapMsg256>, zeroring::MpscOptions, HeapMsg256, false>(
            "8A", "MpscRing<HeapMsg256>", opt, N, mem));
      }
      {
        zeroring::MpmcOptions opt;
        opt.capacity_bytes = 512 * 1024;
        opt.enable_notify = false;
        const double mem = static_cast<double>(sizeof(zeroring::MpmcRing<HeapMsg256>) +
                                               zeroring::MpmcRing<HeapMsg256>::RequiredBufferBytes(opt)) /
                           1024.0;
        rows.push_back(RunNonTrivial1P1C<zeroring::MpmcRing<HeapMsg256>, zeroring::MpmcOptions, HeapMsg256, false>(
            "8A", "MpmcRing<HeapMsg256>", opt, N, mem));
      }
      PrintTable("Scenario 8A-2: 1P1C Heap Non-Trivial (string 48B + vector 256B, 300k msgs, move-only transfer)",
                 rows);
    }
  }

  if (MatchFilter(filter, "8B")) {
    {
      std::vector<BenchRow> rows;
      {
        zeroring::ShardedMpscOptions opt;
        opt.shard_capacity = 2048;
        opt.num_shards = 4;
        opt.enable_notify = false;
        using Ring = zeroring::ShardedMpscRing<MoveOnlyHandle, 4>;
        const double mem = static_cast<double>(sizeof(Ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
        rows.push_back(RunNonTrivialMulti<Ring, zeroring::ShardedMpscOptions, MoveOnlyHandle>(
            "8B", "ShardedMpscRing<MoveOnlyHandle,4>", opt, 4, 1, 250000, mem));
      }
      {
        zeroring::MpscOptions opt;
        opt.capacity_bytes = 512 * 1024;
        opt.enable_notify = false;
        const double mem = static_cast<double>(sizeof(zeroring::MpscRing<MoveOnlyHandle>) +
                                               zeroring::MpscRing<MoveOnlyHandle>::RequiredBufferBytes(opt)) /
                           1024.0;
        rows.push_back(RunNonTrivialMulti<zeroring::MpscRing<MoveOnlyHandle>, zeroring::MpscOptions, MoveOnlyHandle>(
            "8B", "MpscRing<MoveOnlyHandle>", opt, 4, 1, 250000, mem));
      }
      {
        zeroring::MpmcOptions opt;
        opt.capacity_bytes = 512 * 1024;
        opt.enable_notify = false;
        const double mem = static_cast<double>(sizeof(zeroring::MpmcRing<MoveOnlyHandle>) +
                                               zeroring::MpmcRing<MoveOnlyHandle>::RequiredBufferBytes(opt)) /
                           1024.0;
        rows.push_back(RunNonTrivialMulti<zeroring::MpmcRing<MoveOnlyHandle>, zeroring::MpmcOptions, MoveOnlyHandle>(
            "8B", "MpmcRing<MoveOnlyHandle>", opt, 4, 1, 250000, mem));
      }
      PrintTable("Scenario 8B-1: MPSC 4P1C Move-Only RAII Handle (1M msgs, ~512 KiB)", rows);
    }
    {
      std::vector<BenchRow> rows;
      {
        zeroring::MpmcOptions opt;
        opt.capacity_bytes = 512 * 1024;
        opt.enable_notify = false;
        const double mem = static_cast<double>(sizeof(zeroring::MpmcRing<MoveOnlyHandle>) +
                                               zeroring::MpmcRing<MoveOnlyHandle>::RequiredBufferBytes(opt)) /
                           1024.0;
        rows.push_back(RunNonTrivialMulti<zeroring::MpmcRing<MoveOnlyHandle>, zeroring::MpmcOptions, MoveOnlyHandle>(
            "8B", "MpmcRing<MoveOnlyHandle> (3P3C)", opt, 3, 3, 300000, mem));
      }
      {
        zeroring::MpmcOptions opt;
        opt.capacity_bytes = 512 * 1024;
        opt.enable_notify = false;
        const double mem = static_cast<double>(sizeof(zeroring::MpmcRing<HeapMsg256>) +
                                               zeroring::MpmcRing<HeapMsg256>::RequiredBufferBytes(opt)) /
                           1024.0;
        rows.push_back(RunNonTrivialMulti<zeroring::MpmcRing<HeapMsg256>, zeroring::MpmcOptions, HeapMsg256>(
            "8B", "MpmcRing<HeapMsg256> (3P3C, malloc)", opt, 3, 3, 100000, mem));
      }
      PrintTable("Scenario 8B-2: MPMC 3P3C Non-Trivial Work Queue (MoveOnlyHandle 900k & HeapMsg256 300k)", rows);
    }
  }

  if (MatchFilter(filter, "8C")) {
    {
      std::vector<BenchRow> rows;
      constexpr size_t N = 150000;
      {
        zeroring::MpmcOptions opt;
        opt.capacity_bytes = 512 * 1024;
        opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
        opt.enable_notify = false;
        using Ring = zeroring::MpmcRing<HeapMsg256>;
        const double mem = static_cast<double>(sizeof(Ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
        rows.push_back(RunNonTrivialBroadcastWaitAll<Ring, zeroring::MpmcOptions, HeapMsg256>(
            "MpmcRing<HeapMsg256,kWaitAll> (0-copy read)", opt, N, mem));
      }
      rows.push_back(
          RunNonTrivialBroadcastZeroCopy<HeapMsg256>("ZeroCopyBroadcast<HeapMsg256> (DropOldest 0-copy)", N));
      rows.push_back(
          RunNonTrivialBroadcastMpmcDropOldestCopy<HeapMsg256>("MpmcRing<HeapMsg256,kDropOldest> (try_read clone)", N));
      PrintTable("Scenario 8C-1: 1P4S Non-Trivial Broadcast — Small (string 48B + vector 256B, 150k msgs)", rows);
    }
    {
      std::vector<BenchRow> rows;
      constexpr size_t N = 80000;
      {
        zeroring::MpmcOptions opt;
        opt.capacity_bytes = 512 * 1024;
        opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
        opt.enable_notify = false;
        using Ring = zeroring::MpmcRing<HeapState4K>;
        const double mem = static_cast<double>(sizeof(Ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
        rows.push_back(RunNonTrivialBroadcastWaitAll<Ring, zeroring::MpmcOptions, HeapState4K>(
            "MpmcRing<HeapState4K,kWaitAll> (0-copy read)", opt, N, mem));
      }
      rows.push_back(
          RunNonTrivialBroadcastZeroCopy<HeapState4K>("ZeroCopyBroadcast<HeapState4K> (DropOldest 0-copy)", N));
      rows.push_back(RunNonTrivialBroadcastMpmcDropOldestCopy<HeapState4K>(
          "MpmcRing<HeapState4K,kDropOldest> (try_read clone)", N));
      PrintTable("Scenario 8C-2: 1P4S Non-Trivial Broadcast — 4KiB (string 48B + vector 4KiB, 80k msgs)", rows);
    }
  }

  if (MatchFilter(filter, "8D")) {
    std::vector<BenchRow> rows;
    constexpr size_t N = 100000;
    rows.push_back(RunNonTrivialKeepLastLatestBuffer(N));
    rows.push_back(RunNonTrivialKeepLastZeroCopy(N));
    PrintTable("Scenario 8D: 1W4R Keep-Last(1) Non-Trivial 4KiB Snapshot (string+vector<4KiB>, 100k writes)", rows);
  }

  return 0;
}

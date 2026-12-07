#include <concurrentqueue.h>
#include <rigtorp/MPMCQueue.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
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
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/sharded_mpsc_ring.h"

namespace {

using zeroring::bench::Clock;
using zeroring::bench::NowNs;

double PercentileUs(std::vector<uint64_t> samples_ns, double p) {
  return zeroring::bench::PercentileUs(std::move(samples_ns), p, 0.0);
}

constexpr std::array<size_t, 4> kVarSizes = {32, 64, 128, 256};

struct FixedRecord64 {
  uint64_t seq{};
  uint64_t send_ns{};
  uint32_t prod_id{};
  uint32_t len{64};
  std::array<uint8_t, 40> body{};
};
static_assert(sizeof(FixedRecord64) == 64);

struct FixedRecord256 {
  uint64_t seq{};
  uint64_t send_ns{};
  uint32_t prod_id{};
  uint32_t len{256};
  std::array<uint8_t, 232> body{};
};
static_assert(sizeof(FixedRecord256) == 256);

struct BenchRow {
  std::string workload;
  std::string queue_name;
  size_t producers{};
  size_t total_msgs{};
  size_t logical_bytes{};
  double memory_kib{};
  double mops_s{};
  double logical_mib_s{};
  double p50_us{};
  double p99_us{};
  std::string status{"OK"};
};

// =============================================================================
// Workload 1: Fixed 64B Log Record (1x1, 2x1, 4x1, 8x1)
// =============================================================================

BenchRow RunMpscFrameFixed64(size_t producers, size_t msgs_per_prod, size_t slot_budget) {
  BenchRow row{"fixed-64B", "MpscRing", producers, producers * msgs_per_prod, producers * msgs_per_prod * 64};

  zeroring::MpscOptions opt;
  // Same logical slot budget (~68B per 64B frame, rounded to pow2 -> e.g. 8192 * 64B = 512 KiB).
  opt.capacity_bytes = slot_budget * sizeof(FixedRecord64);
  opt.enable_notify = false;
  auto ring = zeroring::ByteMpscRing::Create(opt);
  row.memory_kib = static_cast<double>(sizeof(*ring) + ring->capacity_bytes()) / 1024.0;

  std::atomic<size_t> done_p{0};
  std::atomic<uint64_t> csum{0};
  std::vector<uint64_t> samples;
  samples.reserve(row.total_msgs / 64 + 16);

  const auto t0 = Clock::now();
  std::vector<std::thread> pthreads;
  for (size_t p = 0; p < producers; ++p) {
    pthreads.emplace_back([&, p] {
      zeroring::ByteMpscRing::Producer prod(ring);
      FixedRecord64 rec{};
      rec.prod_id = static_cast<uint32_t>(p);
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        rec.seq = i;
        rec.send_ns = ((i & 63u) == 0u) ? NowNs() : 0u;
        rec.body[0] = static_cast<uint8_t>((p + i) & 0xFFu);
        while (!prod.try_write_bytes(&rec, sizeof(rec))) {
          zeroring::CpuRelax();
        }
      }
      if (done_p.fetch_add(1, std::memory_order_acq_rel) + 1 == producers) ring->close();
    });
  }

  size_t consumed = 0;
  uint64_t local_sum = 0;
  zeroring::ByteMpscRing::Consumer cons(ring);
  while (consumed < row.total_msgs) {
    auto b = cons.try_read();
    if (!b) {
      zeroring::CpuRelax();
      continue;
    }
    while (auto ch = b.next()) {
      const auto* rec = reinterpret_cast<const FixedRecord64*>(ch.data);
      local_sum += rec->body[0];
      if (rec->send_ns != 0u) samples.push_back(NowNs() - rec->send_ns);
      ++consumed;
    }
    b.release();
  }
  for (auto& t : pthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  csum.store(local_sum, std::memory_order_relaxed);
  row.mops_s = (static_cast<double>(row.total_msgs) / 1e6) / sec;
  row.logical_mib_s = (static_cast<double>(row.logical_bytes) / (1024.0 * 1024.0)) / sec;
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  return row;
}

BenchRow RunShardedMpscFixed64(size_t producers, size_t msgs_per_prod, size_t slot_budget) {
  using Ring = zeroring::ShardedMpscRing<FixedRecord64, 16>;
  BenchRow row{"fixed-64B", "ShardedMpscRing", producers, producers * msgs_per_prod, producers * msgs_per_prod * 64};

  zeroring::ShardedMpscOptions opt;
  opt.num_shards = producers;
  opt.shard_capacity = std::max<size_t>(256, slot_budget / producers);
  opt.enable_notify = false;
  auto ring = Ring::Create(opt);
  row.memory_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

  std::atomic<size_t> done_p{0};
  std::vector<uint64_t> samples;
  samples.reserve(row.total_msgs / 64 + 16);

  const auto t0 = Clock::now();
  std::vector<std::thread> pthreads;
  for (size_t p = 0; p < producers; ++p) {
    pthreads.emplace_back([&, p] {
      Ring::Producer prod(ring);
      FixedRecord64 rec{};
      rec.prod_id = static_cast<uint32_t>(p);
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        rec.seq = i;
        rec.send_ns = ((i & 63u) == 0u) ? NowNs() : 0u;
        rec.body[0] = static_cast<uint8_t>((p + i) & 0xFFu);
        while (!prod.try_push(rec)) {
          zeroring::CpuRelax();
        }
      }
      if (done_p.fetch_add(1, std::memory_order_acq_rel) + 1 == producers) ring->close();
    });
  }

  size_t consumed = 0;
  uint64_t local_sum = 0;
  Ring::Consumer cons(ring);
  while (consumed < row.total_msgs) {
    auto b = cons.try_read();
    if (!b) {
      zeroring::CpuRelax();
      continue;
    }
    while (auto ch = b.next()) {
      for (size_t i = 0; i < ch.size; ++i) {
        const auto& rec = ch.data[i];
        local_sum += rec.body[0];
        if (rec.send_ns != 0u) samples.push_back(NowNs() - rec.send_ns);
        ++consumed;
      }
    }
    b.release();
  }
  for (auto& t : pthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  if (local_sum == 0xFFFFFFFFFFFFFFFFULL) row.status = "DUMMY";
  row.mops_s = (static_cast<double>(row.total_msgs) / 1e6) / sec;
  row.logical_mib_s = (static_cast<double>(row.logical_bytes) / (1024.0 * 1024.0)) / sec;
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  return row;
}

BenchRow RunRigtorpFixed64(size_t producers, size_t msgs_per_prod, size_t slot_budget) {
  BenchRow row{"fixed-64B", "rigtorp::MPMCQueue", producers, producers * msgs_per_prod, producers * msgs_per_prod * 64};

  rigtorp::MPMCQueue<FixedRecord64> q(slot_budget);
  // rigtorp aligns each Slot<T> to 64B cacheline: Slot<64B> = 128B per slot!
  row.memory_kib = static_cast<double>(sizeof(q) + slot_budget * 128) / 1024.0;

  std::vector<uint64_t> samples;
  samples.reserve(row.total_msgs / 64 + 16);

  const auto t0 = Clock::now();
  std::vector<std::thread> pthreads;
  for (size_t p = 0; p < producers; ++p) {
    pthreads.emplace_back([&, p] {
      FixedRecord64 rec{};
      rec.prod_id = static_cast<uint32_t>(p);
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        rec.seq = i;
        rec.send_ns = ((i & 63u) == 0u) ? NowNs() : 0u;
        rec.body[0] = static_cast<uint8_t>((p + i) & 0xFFu);
        while (!q.try_push(rec)) {
          zeroring::CpuRelax();
        }
      }
    });
  }

  size_t consumed = 0;
  uint64_t local_sum = 0;
  FixedRecord64 out{};
  while (consumed < row.total_msgs) {
    if (!q.try_pop(out)) {
      zeroring::CpuRelax();
      continue;
    }
    local_sum += out.body[0];
    if (out.send_ns != 0u) samples.push_back(NowNs() - out.send_ns);
    ++consumed;
  }
  for (auto& t : pthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  if (local_sum == 0xFFFFFFFFFFFFFFFFULL) row.status = "DUMMY";
  row.mops_s = (static_cast<double>(row.total_msgs) / 1e6) / sec;
  row.logical_mib_s = (static_cast<double>(row.logical_bytes) / (1024.0 * 1024.0)) / sec;
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  return row;
}

BenchRow RunConcurrentQueueFixed64(size_t producers, size_t msgs_per_prod, size_t slot_budget) {
  BenchRow row{"fixed-64B", "ConcurrentQueue", producers, producers * msgs_per_prod, producers * msgs_per_prod * 64};

  moodycamel::ConcurrentQueue<FixedRecord64> q(slot_budget);
  row.memory_kib = static_cast<double>(sizeof(q) + slot_budget * sizeof(FixedRecord64)) / 1024.0;

  std::vector<uint64_t> samples;
  samples.reserve(row.total_msgs / 64 + 16);

  const auto t0 = Clock::now();
  std::vector<std::thread> pthreads;
  for (size_t p = 0; p < producers; ++p) {
    pthreads.emplace_back([&, p] {
      moodycamel::ProducerToken ptok(q);
      FixedRecord64 rec{};
      rec.prod_id = static_cast<uint32_t>(p);
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        rec.seq = i;
        rec.send_ns = ((i & 63u) == 0u) ? NowNs() : 0u;
        rec.body[0] = static_cast<uint8_t>((p + i) & 0xFFu);
        q.enqueue(ptok, rec);
      }
    });
  }

  size_t consumed = 0;
  uint64_t local_sum = 0;
  moodycamel::ConsumerToken ctok(q);
  std::array<FixedRecord64, 64> bulk{};
  while (consumed < row.total_msgs) {
    const size_t n = q.try_dequeue_bulk(ctok, bulk.data(), bulk.size());
    if (n == 0) {
      zeroring::CpuRelax();
      continue;
    }
    for (size_t i = 0; i < n; ++i) {
      local_sum += bulk[i].body[0];
      if (bulk[i].send_ns != 0u) samples.push_back(NowNs() - bulk[i].send_ns);
    }
    consumed += n;
  }
  for (auto& t : pthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  row.memory_kib = static_cast<double>(sizeof(q) + slot_budget * sizeof(FixedRecord64)) / 1024.0;
  if (local_sum == 0xFFFFFFFFFFFFFFFFULL) row.status = "DUMMY";
  row.mops_s = (static_cast<double>(row.total_msgs) / 1e6) / sec;
  row.logical_mib_s = (static_cast<double>(row.logical_bytes) / (1024.0 * 1024.0)) / sec;
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  return row;
}

// =============================================================================
// Workload 2: Variable-Length Log Stream (32 / 64 / 128 / 256B, avg 120B)
// Compares RAM footprint + throughput for equal 4096-message burst capacity!
// =============================================================================

size_t VarBytesFor(size_t prod_id, size_t idx) noexcept { return kVarSizes[(prod_id + idx) & 3u]; }

BenchRow RunMpscFrameVar(size_t producers, size_t msgs_per_prod, size_t msg_budget) {
  BenchRow row{"var-32..256B", "MpscRing", producers, producers * msgs_per_prod, 0};

  // Average msg is 120B + 4B header = 124B -> 4096 * 128B = 512 KiB holds >4096 avg msgs with ZERO SlotMeta[]!
  zeroring::MpscOptions opt;
  opt.capacity_bytes = msg_budget * 128;
  opt.enable_notify = false;
  auto ring = zeroring::ByteMpscRing::Create(opt);
  row.memory_kib = static_cast<double>(sizeof(*ring) + ring->capacity_bytes()) / 1024.0;

  std::atomic<size_t> total_bytes{0};
  std::vector<uint64_t> samples;
  samples.reserve(row.total_msgs / 64 + 16);

  const auto t0 = Clock::now();
  std::vector<std::thread> pthreads;
  for (size_t p = 0; p < producers; ++p) {
    pthreads.emplace_back([&, p] {
      zeroring::ByteMpscRing::Producer prod(ring);
      size_t local_b = 0;
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        const size_t sz = VarBytesFor(p, i);
        auto res = prod.try_reserve(sz);
        while (!res) {
          zeroring::CpuRelax();
          res = prod.try_reserve(sz);
        }
        auto* words = reinterpret_cast<uint64_t*>(res.raw_bytes().data);
        words[0] = i;
        words[1] = ((i & 63u) == 0u) ? NowNs() : 0u;
        words[2] = sz;
        words[3] = (p + 1u) * 131u + i;
        res.commit(sz);
        local_b += sz;
      }
      total_bytes.fetch_add(local_b, std::memory_order_relaxed);
    });
  }

  size_t consumed = 0;
  uint64_t csum = 0;
  zeroring::ByteMpscRing::Consumer cons(ring);
  while (consumed < row.total_msgs) {
    auto b = cons.try_read();
    if (!b) {
      zeroring::CpuRelax();
      continue;
    }
    while (auto ch = b.next()) {
      const auto* words = reinterpret_cast<const uint64_t*>(ch.data);
      if (words[2] != ch.size) row.status = "FAIL_LEN";
      csum += words[3];
      if (words[1] != 0u) samples.push_back(NowNs() - words[1]);
      ++consumed;
    }
    b.release();
  }
  for (auto& t : pthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  if (csum == 0u) row.status = "FAIL_CSUM";
  row.logical_bytes = total_bytes.load(std::memory_order_relaxed);
  row.mops_s = (static_cast<double>(row.total_msgs) / 1e6) / sec;
  row.logical_mib_s = (static_cast<double>(row.logical_bytes) / (1024.0 * 1024.0)) / sec;
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  return row;
}

BenchRow RunShardedMpscVar(size_t producers, size_t msgs_per_prod, size_t msg_budget) {
  using Ring = zeroring::ShardedMpscRing<uint64_t, 16>;
  BenchRow row{"var-32..256B", "ShardedMpscRing", producers, producers * msgs_per_prod, 0};

  // Same total 512 KiB arena split across `producers` SPSC shards!
  zeroring::ShardedMpscOptions opt;
  opt.num_shards = producers;
  opt.shard_capacity = std::max<size_t>(128, (msg_budget * 16) / producers);  // 16 uint64_t = 128B avg
  opt.enable_notify = false;
  auto ring = Ring::Create(opt);
  row.memory_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

  std::atomic<size_t> total_bytes{0};
  std::vector<uint64_t> samples;
  samples.reserve(row.total_msgs / 64 + 16);

  const auto t0 = Clock::now();
  std::vector<std::thread> pthreads;
  for (size_t p = 0; p < producers; ++p) {
    pthreads.emplace_back([&, p] {
      Ring::Producer prod(ring);
      size_t local_b = 0;
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        const size_t sz = VarBytesFor(p, i);
        const size_t words_n = sz / sizeof(uint64_t);
        auto res = prod.try_reserve(words_n);
        while (!res) {
          zeroring::CpuRelax();
          res = prod.try_reserve(words_n);
        }
        uint64_t* w = res.raw_objects();
        w[0] = words_n;  // inline stream length header (8B)
        w[1] = ((i & 63u) == 0u) ? NowNs() : 0u;
        w[2] = sz;
        w[3] = (p + 1u) * 131u + i;
        res.commit(words_n);
        local_b += sz;
      }
      total_bytes.fetch_add(local_b, std::memory_order_relaxed);
    });
  }

  size_t consumed = 0;
  uint64_t csum = 0;
  Ring::Consumer cons(ring);
  while (consumed < row.total_msgs) {
    auto b = cons.try_read();
    if (!b) {
      zeroring::CpuRelax();
      continue;
    }
    while (auto ch = b.next()) {
      size_t pos = 0;
      while (pos < ch.size) {
        const size_t words_n = static_cast<size_t>(ch.data[pos]);
        if (words_n < 4 || pos + words_n > ch.size) {
          row.status = "FAIL_LEN";
          break;
        }
        if (ch.data[pos + 1] != 0u) samples.push_back(NowNs() - ch.data[pos + 1]);
        csum += ch.data[pos + 3];
        pos += words_n;
        ++consumed;
      }
    }
    b.release();
  }
  for (auto& t : pthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  if (csum == 0u) row.status = "FAIL_CSUM";
  row.logical_bytes = total_bytes.load(std::memory_order_relaxed);
  row.mops_s = (static_cast<double>(row.total_msgs) / 1e6) / sec;
  row.logical_mib_s = (static_cast<double>(row.logical_bytes) / (1024.0 * 1024.0)) / sec;
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  return row;
}

BenchRow RunMpmcFrameVar(size_t producers, size_t msgs_per_prod, size_t msg_budget) {
  using Ring = zeroring::MpmcRing<uint64_t>;
  BenchRow row{"var-32..256B", "MpmcRing", producers, producers * msgs_per_prod, 0};

  // Single 512 KiB contiguous arena with 4B inline headers (ZERO SlotMeta[] array!).
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = msg_budget * 128;
  opt.enable_notify = false;
  auto ring = Ring::Create(opt);
  row.memory_kib = static_cast<double>(sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;

  std::atomic<size_t> total_bytes{0};
  std::vector<uint64_t> samples;
  samples.reserve(row.total_msgs / 64 + 16);

  const auto t0 = Clock::now();
  std::vector<std::thread> pthreads;
  for (size_t p = 0; p < producers; ++p) {
    pthreads.emplace_back([&, p] {
      Ring::Producer prod(ring);
      size_t local_b = 0;
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        const size_t sz = VarBytesFor(p, i);
        const size_t words_n = sz / sizeof(uint64_t);
        auto res = prod.try_reserve(words_n);
        while (!res) {
          zeroring::CpuRelax();
          res = prod.try_reserve(words_n);
        }
        uint64_t* w = res.raw_objects();
        w[0] = i;
        w[1] = ((i & 63u) == 0u) ? NowNs() : 0u;
        w[2] = sz;
        w[3] = (p + 1u) * 131u + i;
        res.commit(words_n);
        local_b += sz;
      }
      total_bytes.fetch_add(local_b, std::memory_order_relaxed);
    });
  }

  size_t consumed = 0;
  uint64_t csum = 0;
  Ring::Consumer cons(ring);
  while (consumed < row.total_msgs) {
    auto b = cons.try_read();
    if (!b) {
      zeroring::CpuRelax();
      continue;
    }
    while (auto ch = b.next()) {
      if (ch.data[2] != ch.size * sizeof(uint64_t)) row.status = "FAIL_LEN";
      if (ch.data[1] != 0u) samples.push_back(NowNs() - ch.data[1]);
      csum += ch.data[3];
      ++consumed;
    }
    b.release();
  }
  for (auto& t : pthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  if (csum == 0u) row.status = "FAIL_CSUM";
  row.logical_bytes = total_bytes.load(std::memory_order_relaxed);
  row.mops_s = (static_cast<double>(row.total_msgs) / 1e6) / sec;
  row.logical_mib_s = (static_cast<double>(row.logical_bytes) / (1024.0 * 1024.0)) / sec;
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  return row;
}

BenchRow RunRigtorpVar256(size_t producers, size_t msgs_per_prod, size_t msg_budget) {
  BenchRow row{"var-32..256B", "rigtorp(Fixed256)", producers, producers * msgs_per_prod, 0};

  // Fixed-slot queues MUST allocate max_size (256B + 64B turn padding = 320B per slot!)
  rigtorp::MPMCQueue<FixedRecord256> q(msg_budget);
  row.memory_kib = static_cast<double>(sizeof(q) + msg_budget * 320) / 1024.0;

  std::atomic<size_t> total_bytes{0};
  std::vector<uint64_t> samples;
  samples.reserve(row.total_msgs / 64 + 16);

  const auto t0 = Clock::now();
  std::vector<std::thread> pthreads;
  for (size_t p = 0; p < producers; ++p) {
    pthreads.emplace_back([&, p] {
      FixedRecord256 rec{};
      rec.prod_id = static_cast<uint32_t>(p);
      size_t local_b = 0;
      for (size_t i = 0; i < msgs_per_prod; ++i) {
        const size_t sz = VarBytesFor(p, i);
        rec.seq = i;
        rec.send_ns = ((i & 63u) == 0u) ? NowNs() : 0u;
        rec.len = static_cast<uint32_t>(sz);
        rec.body[0] = static_cast<uint8_t>((p + i) & 0xFFu);
        while (!q.try_push(rec)) {
          zeroring::CpuRelax();
        }
        local_b += sz;
      }
      total_bytes.fetch_add(local_b, std::memory_order_relaxed);
    });
  }

  size_t consumed = 0;
  uint64_t csum = 0;
  FixedRecord256 out{};
  while (consumed < row.total_msgs) {
    if (!q.try_pop(out)) {
      zeroring::CpuRelax();
      continue;
    }
    csum += out.body[0];
    if (out.send_ns != 0u) samples.push_back(NowNs() - out.send_ns);
    ++consumed;
  }
  for (auto& t : pthreads) t.join();
  const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
  if (csum == 0xFFFFFFFFFFFFFFFFULL) row.status = "DUMMY";
  row.logical_bytes = total_bytes.load(std::memory_order_relaxed);
  row.mops_s = (static_cast<double>(row.total_msgs) / 1e6) / sec;
  row.logical_mib_s = (static_cast<double>(row.logical_bytes) / (1024.0 * 1024.0)) / sec;
  row.p50_us = PercentileUs(samples, 50.0);
  row.p99_us = PercentileUs(samples, 99.0);
  return row;
}

}  // namespace

int main(int argc, char** argv) {
  size_t msgs_per_prod = 100000;
  size_t budget = 4096;
  for (int i = 1; i < argc; ++i) {
    std::string arg(argv[i]);
    if (arg.rfind("--messages=", 0) == 0) {
      msgs_per_prod = static_cast<size_t>(std::stoull(arg.substr(11)));
    } else if (arg.rfind("--capacity=", 0) == 0) {
      budget = static_cast<size_t>(std::stoull(arg.substr(11)));
    }
  }

  const std::vector<size_t> prod_counts = {1, 2, 4, 8};
  std::vector<BenchRow> rows;

  for (size_t p : prod_counts) {
    rows.push_back(RunMpscFrameFixed64(p, msgs_per_prod, budget));
    rows.push_back(RunShardedMpscFixed64(p, msgs_per_prod, budget));
    rows.push_back(RunRigtorpFixed64(p, msgs_per_prod, budget));
    rows.push_back(RunConcurrentQueueFixed64(p, msgs_per_prod, budget));
  }

  for (size_t p : prod_counts) {
    rows.push_back(RunMpscFrameVar(p, msgs_per_prod, budget));
    rows.push_back(RunShardedMpscVar(p, msgs_per_prod, budget));
    rows.push_back(RunMpmcFrameVar(p, msgs_per_prod, budget));
    rows.push_back(RunRigtorpVar256(p, msgs_per_prod, budget));
  }

  std::cout << std::left << std::setw(14) << "Workload" << std::setw(20) << "Queue" << std::setw(6) << "PxC"
            << std::right << std::setw(10) << "RAM(KiB)" << std::setw(12) << "M msgs/s" << std::setw(13) << "Log MiB/s"
            << std::setw(10) << "P50(us)" << std::setw(10) << "P99(us)" << "  Status\n";
  std::cout << std::string(103, '-') << "\n";
  std::cout << std::fixed << std::setprecision(2);
  for (const auto& r : rows) {
    std::cout << std::left << std::setw(14) << r.workload << std::setw(20) << r.queue_name << std::setw(6)
              << (std::to_string(r.producers) + "x1") << std::right << std::setw(10) << r.memory_kib << std::setw(12)
              << r.mops_s << std::setw(13) << r.logical_mib_s << std::setw(10) << r.p50_us << std::setw(10) << r.p99_us
              << "  " << r.status << "\n";
  }

  for (const auto& r : rows) {
    if (r.status != "OK") return 1;
  }
  return 0;
}

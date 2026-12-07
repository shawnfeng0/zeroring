#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "bench_common.h"
#include "zeroring/posix_shm.h"
#include "zeroring/shm_ring.h"

namespace {

using zeroring::bench::NowNs;
using zeroring::bench::PercentileUs;
using zeroring::bench::PinCurrentThreadToCpu;

bool g_pin = false;

struct alignas(8) ShmMsg64 {
  uint64_t seq;
  uint64_t send_ns;
  uint64_t payload[6];
};
static_assert(sizeof(ShmMsg64) == 64u);

struct ThroughputRow {
  std::string name;
  uint64_t count{0};
  double seconds{0.0};
  double mops{0.0};
  double mbps{0.0};
};

struct LatencyRow {
  std::string name;
  uint64_t samples{0};
  double p50_us{0.0};
  double p99_us{0.0};
  double p999_us{0.0};
};

void MaybePin(size_t idx) noexcept {
  if (g_pin) {
    (void)PinCurrentThreadToCpu(idx);
  }
}

void WaitChild(pid_t pid) {
  int status = 0;
  (void)::waitpid(pid, &status, 0);
}

// =============================================================================
// 1. Cross-Process Throughput Suite (`fork()` + `PosixShmRegion`)
// =============================================================================
ThroughputRow BenchShmSpscThroughput(uint64_t count) {
  const size_t bytes = zeroring::ShmSpscRing<ShmMsg64, 64>::RequiredBufferBytes(4096u);
  auto shm = zeroring::PosixShmRegion::CreateAnonymousShared(bytes);
  auto ring = zeroring::ShmSpscRing<ShmMsg64, 64>::CreateInPlace(shm.data(), shm.size(), 4096u);

  const uint64_t t0 = NowNs();
  const pid_t pid = ::fork();
  if (pid == 0) {
    MaybePin(1u);
    auto child_ring = zeroring::ShmSpscRing<ShmMsg64, 64>::AttachExisting(shm.data(), shm.size());
    zeroring::ShmSpscRing<ShmMsg64, 64>::Consumer cons(child_ring);
    uint64_t got = 0u;
    while (got < count) {
      if (auto b = cons.try_read()) {
        got += b.size();
        b.release();
      }
    }
    _exit(0);
  }

  MaybePin(0u);
  zeroring::ShmSpscRing<ShmMsg64, 64>::Producer prod(ring);
  ShmMsg64 msg{};
  for (uint64_t i = 1u; i <= count; ++i) {
    msg.seq = i;
    while (!prod.try_push(msg)) {
    }
  }
  WaitChild(pid);
  const double sec = static_cast<double>(NowNs() - t0) / 1e9;
  const double mops = (static_cast<double>(count) / sec) / 1e6;
  return {"ShmSpscRing (64B, 0-CAS, 1P1C)", count, sec, mops,
          (static_cast<double>(count) * 64.0 / sec) / (1024.0 * 1024.0)};
}

ThroughputRow BenchShmPubSubThroughput(uint64_t count) {
  const size_t bytes = zeroring::ShmPubSubRing<ShmMsg64, 64>::RequiredBufferBytes(256u * 1024u);
  auto shm = zeroring::PosixShmRegion::CreateAnonymousShared(bytes);
  auto ring = zeroring::ShmPubSubRing<ShmMsg64, 64>::CreateInPlace(shm.data(), shm.size(), 256u * 1024u);

  const uint64_t t0 = NowNs();
  const pid_t pid = ::fork();
  if (pid == 0) {
    MaybePin(1u);
    auto child_ring = zeroring::ShmPubSubRing<ShmMsg64, 64>::AttachReadOnly(shm.data(), shm.size());
    zeroring::ShmPubSubRing<ShmMsg64, 64>::Subscriber sub(child_ring, zeroring::SubscribeStart::kOldestAvailable);
    ShmMsg64 out{};
    while (!child_ring.is_closed()) {
      (void)sub.try_read(&out, 1u);
    }
    _exit(0);
  }

  MaybePin(0u);
  zeroring::ShmPubSubRing<ShmMsg64, 64>::Publisher pub(ring);
  ShmMsg64 msg{};
  for (uint64_t i = 1u; i <= count; ++i) {
    msg.seq = i;
    (void)pub.publish(msg);
  }
  ring.close();
  WaitChild(pid);
  const double sec = static_cast<double>(NowNs() - t0) / 1e9;
  const double mops = (static_cast<double>(count) / sec) / 1e6;
  return {"ShmPubSubRing (64B, 0-CAS, RO child)", count, sec, mops,
          (static_cast<double>(count) * 64.0 / sec) / (1024.0 * 1024.0)};
}

ThroughputRow BenchShmFramePoolThroughput(uint64_t count) {
  zeroring::ShmFramePoolOptions opt{4096u, 32u, 64u, 2u};
  const size_t bytes = zeroring::ShmFramePool<uint64_t, 64>::RequiredBufferBytes(opt);
  auto shm = zeroring::PosixShmRegion::CreateAnonymousShared(bytes);
  auto pool = zeroring::ShmFramePool<uint64_t, 64>::CreateInPlace(shm.data(), shm.size(), opt);

  const uint64_t t0 = NowNs();
  const pid_t pid = ::fork();
  if (pid == 0) {
    MaybePin(1u);
    auto cp = zeroring::ShmFramePool<uint64_t, 64>::AttachExisting(shm.data(), shm.size());
    zeroring::ShmFramePool<uint64_t, 64>::Reader r(cp, zeroring::SubscribeStart::kOldestAvailable);
    while (!cp.is_closed()) {
      if (auto v = r.try_take()) {
        v.release();
      }
    }
    _exit(0);
  }

  MaybePin(0u);
  zeroring::ShmFramePool<uint64_t, 64>::Writer w(pool, 1u);
  for (uint64_t i = 1u; i <= count; ++i) {
    auto res = w.try_reserve();
    while (!res) {
      res = w.try_reserve();
    }
    std::memcpy(res.data(), &i, sizeof(i));
    (void)res.commit(4096u, i);
  }
  pool.close();
  WaitChild(pid);
  const double sec = static_cast<double>(NowNs() - t0) / 1e9;
  const double mops = (static_cast<double>(count) / sec) / 1e6;
  return {"ShmFramePool (4KiB 0-copy, 1W1R)", count, sec, mops,
          (static_cast<double>(count) * 4096.0 / sec) / (1024.0 * 1024.0)};
}

ThroughputRow BenchShmMpmcSlotThroughput(uint64_t count) {
  zeroring::ShmMpmcSlotOptions opt{};
  opt.payload_size = 64u;
  opt.queue_depth = 2048u;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  const size_t bytes = zeroring::ShmMpmcSlotRing<uint64_t, 64>::RequiredBufferBytes(opt);
  auto shm = zeroring::PosixShmRegion::CreateAnonymousShared(bytes);
  auto ring = zeroring::ShmMpmcSlotRing<uint64_t, 64>::CreateInPlace(shm.data(), shm.size(), opt);

  // Pre-bind strict reader before fork? No, bind in child and signal via ready atomic in shared page!
  auto sync_shm = zeroring::PosixShmRegion::CreateAnonymousShared(64u);
  auto* ready = ::new (sync_shm.data()) std::atomic<uint32_t>(0u);

  const pid_t pid = ::fork();
  if (pid == 0) {
    MaybePin(1u);
    auto cr = zeroring::ShmMpmcSlotRing<uint64_t, 64>::AttachExisting(shm.data(), shm.size());
    zeroring::ShmMpmcSlotRing<uint64_t, 64>::Reader r(
        cr, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                       zeroring::DeliveryMode::kStrict,
                                                       zeroring::ConsumePolicy::kSequential, 2u));
    ready->store(1u, std::memory_order_release);
    ShmMsg64 out{};
    uint64_t got = 0u;
    while (got < count) {
      if (r.try_take(&out)) ++got;
    }
    _exit(0);
  }

  MaybePin(0u);
  while (ready->load(std::memory_order_acquire) == 0u) {
    std::this_thread::yield();
  }
  const uint64_t t0 = NowNs();
  zeroring::ShmMpmcSlotRing<uint64_t, 64>::Writer w(ring, 1u);
  ShmMsg64 msg{};
  for (uint64_t i = 1u; i <= count; ++i) {
    msg.seq = i;
    while (!w.try_publish(&msg, i)) {
    }
  }
  WaitChild(pid);
  const double sec = static_cast<double>(NowNs() - t0) / 1e9;
  const double mops = (static_cast<double>(count) / sec) / 1e6;
  return {"ShmMpmcSlotRing (64B, kWaitAll, 1W1R)", count, sec, mops,
          (static_cast<double>(count) * 64.0 / sec) / (1024.0 * 1024.0)};
}

ThroughputRow BenchShmMpmcVarThroughput(uint64_t count) {
  zeroring::ShmMpmcVarOptions opt{};
  opt.arena_bytes = 256u * 1024u;
  opt.max_payload_bytes = 256u;
  opt.queue_depth = 1024u;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  const size_t bytes = zeroring::ShmMpmcVarRing<uint64_t, 64>::RequiredBufferBytes(opt);
  auto shm = zeroring::PosixShmRegion::CreateAnonymousShared(bytes);
  auto ring = zeroring::ShmMpmcVarRing<uint64_t, 64>::CreateInPlace(shm.data(), shm.size(), opt);

  auto sync_shm = zeroring::PosixShmRegion::CreateAnonymousShared(64u);
  auto* ready = ::new (sync_shm.data()) std::atomic<uint32_t>(0u);

  const pid_t pid = ::fork();
  if (pid == 0) {
    MaybePin(1u);
    auto cr = zeroring::ShmMpmcVarRing<uint64_t, 64>::AttachExisting(shm.data(), shm.size());
    zeroring::ShmMpmcVarRing<uint64_t, 64>::Reader r(
        cr, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                       zeroring::DeliveryMode::kStrict,
                                                       zeroring::ConsumePolicy::kSequential, 2u));
    ready->store(1u, std::memory_order_release);
    uint64_t got = 0u;
    while (got < count) {
      if (auto v = r.try_take()) {
        v.release();
        ++got;
      }
    }
    _exit(0);
  }

  MaybePin(0u);
  while (ready->load(std::memory_order_acquire) == 0u) {
    std::this_thread::yield();
  }
  const uint64_t t0 = NowNs();
  zeroring::ShmMpmcVarRing<uint64_t, 64>::Writer w(ring, 1u);
  uint8_t buf[128]{};
  for (uint64_t i = 1u; i <= count; ++i) {
    const uint32_t sz = 32u + static_cast<uint32_t>((i & 3u) * 32u);
    while (!w.try_publish(buf, sz, i)) {
    }
  }
  WaitChild(pid);
  const double sec = static_cast<double>(NowNs() - t0) / 1e9;
  const double mops = (static_cast<double>(count) / sec) / 1e6;
  return {"ShmMpmcVarRing (32..128B, kWaitAll)", count, sec, mops,
          (static_cast<double>(count) * 80.0 / sec) / (1024.0 * 1024.0)};
}

// =============================================================================
// 2. Cross-Process Linux Futex One-Way Wakeup Latency (`kOnWaiter` vs `kAlways`)
// =============================================================================
#if defined(__linux__)
LatencyRow BenchShmSpscFutexLatency(const char* label, zeroring::ShmDoorbellMode mode, uint64_t samples) {
  const size_t bytes = zeroring::ShmSpscRing<ShmMsg64, 64>::RequiredBufferBytes(16u);
  auto shm = zeroring::PosixShmRegion::CreateAnonymousShared(bytes);
  auto ring = zeroring::ShmSpscRing<ShmMsg64, 64>::CreateInPlace(shm.data(), shm.size(), 16u);

  const size_t res_bytes = sizeof(uint64_t) * (samples + 16u);
  auto res_shm = zeroring::PosixShmRegion::CreateAnonymousShared(res_bytes);
  auto* lat_ns = static_cast<uint64_t*>(res_shm.data());

  const pid_t pid = ::fork();
  if (pid == 0) {
    MaybePin(1u);
    auto cr = zeroring::ShmSpscRing<ShmMsg64, 64>::AttachExisting(shm.data(), shm.size());
    zeroring::ShmSpscRing<ShmMsg64, 64>::Consumer cons(cr, zeroring::MakeShmFutexDoorbell(cr.prod_wake_bell()), mode);
    for (uint64_t i = 0u; i < samples; ++i) {
      ShmMsg64 out{};
      if (!zeroring::ShmPopBlocking(cons, out)) break;
      const uint64_t rx = NowNs();
      lat_ns[i] = (rx > out.send_ns) ? (rx - out.send_ns) : 0u;
    }
    _exit(0);
  }

  MaybePin(0u);
  zeroring::ShmSpscRing<ShmMsg64, 64>::Producer prod(ring, zeroring::MakeShmFutexDoorbell(ring.cons_wake_bell()), mode);
  for (uint64_t i = 0u; i < samples; ++i) {
    // Pause briefly so child reliably parks in Linux futex_wait before wakeup!
    std::this_thread::sleep_for(std::chrono::microseconds(120));
    ShmMsg64 msg{};
    msg.seq = i + 1u;
    msg.send_ns = NowNs();
    (void)zeroring::ShmPushBlocking(prod, msg);
  }
  WaitChild(pid);
  std::vector<uint64_t> vec(lat_ns, lat_ns + samples);
  return {label, samples, PercentileUs(vec, 50.0), PercentileUs(vec, 99.0), PercentileUs(vec, 99.9)};
}

LatencyRow BenchShmMpmcSlotFutexLatency(const char* label, zeroring::ShmDoorbellMode mode, uint64_t samples) {
  zeroring::ShmMpmcSlotOptions opt{};
  opt.payload_size = sizeof(ShmMsg64);
  opt.queue_depth = 16u;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  const size_t bytes = zeroring::ShmMpmcSlotRing<uint64_t, 64>::RequiredBufferBytes(opt);
  auto shm = zeroring::PosixShmRegion::CreateAnonymousShared(bytes);
  auto ring = zeroring::ShmMpmcSlotRing<uint64_t, 64>::CreateInPlace(shm.data(), shm.size(), opt);

  auto res_shm = zeroring::PosixShmRegion::CreateAnonymousShared(sizeof(uint64_t) * (samples + 16u));
  auto* lat_ns = static_cast<uint64_t*>(res_shm.data());
  auto sync_shm = zeroring::PosixShmRegion::CreateAnonymousShared(64u);
  auto* ready = ::new (sync_shm.data()) std::atomic<uint32_t>(0u);

  const pid_t pid = ::fork();
  if (pid == 0) {
    MaybePin(1u);
    auto cr = zeroring::ShmMpmcSlotRing<uint64_t, 64>::AttachExisting(shm.data(), shm.size());
    auto ropt = zeroring::ShmMpmcReaderOptions::Standalone(
        zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kStrict,
        zeroring::ConsumePolicy::kSequential, 2u, zeroring::MakeShmFutexDoorbell(cr.space_bell()), mode);
    zeroring::ShmMpmcSlotRing<uint64_t, 64>::Reader r(cr, ropt);
    ready->store(1u, std::memory_order_release);
    for (uint64_t i = 0u; i < samples; ++i) {
      ShmMsg64 out{};
      if (!zeroring::ShmTakeBlocking(r, &out)) break;
      const uint64_t rx = NowNs();
      lat_ns[i] = (rx > out.send_ns) ? (rx - out.send_ns) : 0u;
    }
    _exit(0);
  }

  MaybePin(0u);
  while (ready->load(std::memory_order_acquire) == 0u) {
    std::this_thread::yield();
  }
  zeroring::ShmMpmcSlotRing<uint64_t, 64>::Writer w(ring, 1u, zeroring::MakeShmFutexDoorbell(ring.wake_bell()), mode);
  for (uint64_t i = 0u; i < samples; ++i) {
    std::this_thread::sleep_for(std::chrono::microseconds(120));
    ShmMsg64 msg{};
    msg.seq = i + 1u;
    msg.send_ns = NowNs();
    (void)zeroring::ShmPublishBlocking(w, &msg, msg.seq);
  }
  WaitChild(pid);
  std::vector<uint64_t> vec(lat_ns, lat_ns + samples);
  return {label, samples, PercentileUs(vec, 50.0), PercentileUs(vec, 99.0), PercentileUs(vec, 99.9)};
}

LatencyRow BenchShmMpmcVarFutexLatency(const char* label, zeroring::ShmDoorbellMode mode, uint64_t samples) {
  zeroring::ShmMpmcVarOptions opt{};
  opt.arena_bytes = 4096u;
  opt.max_payload_bytes = 128u;
  opt.queue_depth = 16u;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  const size_t bytes = zeroring::ShmMpmcVarRing<uint64_t, 64>::RequiredBufferBytes(opt);
  auto shm = zeroring::PosixShmRegion::CreateAnonymousShared(bytes);
  auto ring = zeroring::ShmMpmcVarRing<uint64_t, 64>::CreateInPlace(shm.data(), shm.size(), opt);

  auto res_shm = zeroring::PosixShmRegion::CreateAnonymousShared(sizeof(uint64_t) * (samples + 16u));
  auto* lat_ns = static_cast<uint64_t*>(res_shm.data());
  auto sync_shm = zeroring::PosixShmRegion::CreateAnonymousShared(64u);
  auto* ready = ::new (sync_shm.data()) std::atomic<uint32_t>(0u);

  const pid_t pid = ::fork();
  if (pid == 0) {
    MaybePin(1u);
    auto cr = zeroring::ShmMpmcVarRing<uint64_t, 64>::AttachExisting(shm.data(), shm.size());
    auto ropt = zeroring::ShmMpmcReaderOptions::Standalone(
        zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kStrict,
        zeroring::ConsumePolicy::kSequential, 2u, zeroring::MakeShmFutexDoorbell(cr.space_bell()), mode);
    zeroring::ShmMpmcVarRing<uint64_t, 64>::Reader r(cr, ropt);
    ready->store(1u, std::memory_order_release);
    for (uint64_t i = 0u; i < samples; ++i) {
      auto v = zeroring::ShmTakeBlocking(r);
      if (!v) break;
      const uint64_t rx = NowNs();
      lat_ns[i] = (rx > v.meta()) ? (rx - v.meta()) : 0u;
      v.release();
    }
    _exit(0);
  }

  MaybePin(0u);
  while (ready->load(std::memory_order_acquire) == 0u) {
    std::this_thread::yield();
  }
  zeroring::ShmMpmcVarRing<uint64_t, 64>::Writer w(ring, 1u, zeroring::MakeShmFutexDoorbell(ring.wake_bell()), mode);
  uint8_t payload[64]{};
  for (uint64_t i = 0u; i < samples; ++i) {
    std::this_thread::sleep_for(std::chrono::microseconds(120));
    const uint64_t ts = NowNs();
    (void)zeroring::ShmPublishBlocking(w, payload, sizeof(payload), ts);
  }
  WaitChild(pid);
  std::vector<uint64_t> vec(lat_ns, lat_ns + samples);
  return {label, samples, PercentileUs(vec, 50.0), PercentileUs(vec, 99.0), PercentileUs(vec, 99.9)};
}
#endif

}  // namespace

int main(int argc, char** argv) {
  for (int i = 1; i < argc; ++i) {
    if (std::string(argv[i]) == "--pin") {
      g_pin = true;
    }
  }

  std::cout << "=== zeroring SHM Cross-Process IPC Benchmark (fork + PosixShmRegion, pin=" << (g_pin ? "ON" : "OFF")
            << ") ===\n\n";

  std::vector<ThroughputRow> t_rows;
  t_rows.push_back(BenchShmSpscThroughput(500000u));
  t_rows.push_back(BenchShmPubSubThroughput(500000u));
  t_rows.push_back(BenchShmFramePoolThroughput(200000u));
  t_rows.push_back(BenchShmMpmcSlotThroughput(200000u));
  t_rows.push_back(BenchShmMpmcVarThroughput(200000u));

  std::cout << "| Engine | Samples | Throughput (M/s) | Bandwidth (MiB/s) |\n";
  std::cout << "| :--- | ---: | ---: | ---: |\n";
  for (const auto& r : t_rows) {
    std::cout << "| " << r.name << " | " << r.count << " | " << std::fixed << std::setprecision(2) << r.mops << " | "
              << r.mbps << " |\n";
  }

#if defined(__linux__)
  std::cout << "\n=== Cross-Process Linux Futex One-Way Wakeup Latency (idle-sleeping child) ===\n\n";
  std::vector<LatencyRow> l_rows;
  l_rows.push_back(
      BenchShmSpscFutexLatency("ShmSpscRing (futex kOnWaiter)", zeroring::ShmDoorbellMode::kOnWaiter, 1500u));
  l_rows.push_back(BenchShmSpscFutexLatency("ShmSpscRing (futex kAlways)", zeroring::ShmDoorbellMode::kAlways, 1500u));
  l_rows.push_back(
      BenchShmMpmcSlotFutexLatency("ShmMpmcSlotRing (futex kOnWaiter)", zeroring::ShmDoorbellMode::kOnWaiter, 1500u));
  l_rows.push_back(
      BenchShmMpmcSlotFutexLatency("ShmMpmcSlotRing (futex kAlways)", zeroring::ShmDoorbellMode::kAlways, 1500u));
  l_rows.push_back(
      BenchShmMpmcVarFutexLatency("ShmMpmcVarRing (futex kOnWaiter)", zeroring::ShmDoorbellMode::kOnWaiter, 1500u));
  l_rows.push_back(
      BenchShmMpmcVarFutexLatency("ShmMpmcVarRing (futex kAlways)", zeroring::ShmDoorbellMode::kAlways, 1500u));

  std::cout << "| Engine / Mode | Samples | P50 (us) | P99 (us) | P99.9 (us) |\n";
  std::cout << "| :--- | ---: | ---: | ---: | ---: |\n";
  for (const auto& r : l_rows) {
    std::cout << "| " << r.name << " | " << r.samples << " | " << std::fixed << std::setprecision(2) << r.p50_us
              << " | " << r.p99_us << " | " << r.p999_us << " |\n";
  }
#endif

  return 0;
}

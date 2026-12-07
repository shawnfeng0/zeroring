#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <string_view>
#include <thread>
#include <vector>

#include "zeroring/mpsc_ring.h"

// Demonstrates RTOS / embedded async logging with MpscRing<std::byte>:
// - Zero stack temporary buffer on caller threads: formats directly into raw_bytes().
// - Partial commit(actual_len) avoids fixed-slot SRAM waste for variable-length log lines.
// - Non-blocking reserve() guarantees callers never stall if storage (Flash/SD) slows down.
// - Single flush thread drains contiguous log frames in batches.

namespace {

using LogRing = zeroring::MpscRing<std::byte>;

bool LogLine(LogRing::Producer& prod, std::atomic<uint64_t>& dropped, int worker_id, int seq, const char* msg) {
  constexpr size_t kMaxLineBytes = 128;
  auto res = prod.try_reserve(kMaxLineBytes);
  if (!res) {
    dropped.fetch_add(1, std::memory_order_relaxed);
    return false;
  }

  auto buf = res.raw_bytes();
  const int written = std::snprintf(reinterpret_cast<char*>(buf.data), buf.size, "[W%d #%03d] %s", worker_id, seq, msg);
  if (written <= 0) {
    res.cancel();
    return false;
  }
  const size_t actual = static_cast<size_t>(written) < buf.size ? static_cast<size_t>(written) : (buf.size - 1u);
  res.commit(actual);
  return true;
}

}  // namespace

int main() {
  zeroring::MpscOptions opt;
  opt.capacity_bytes = 8192;
  opt.enable_notify = true;
  opt.wait_strategy = zeroring::WaitStrategy::kPark;

  auto ring = LogRing::Create(opt);
  std::atomic<uint64_t> dropped{0};
  std::atomic<int> finished_workers{0};

  constexpr int kWorkers = 3;
  constexpr int kLinesPerWorker = 10;

  std::thread flush_thread([&] {
    LogRing::Consumer cons(ring);
    size_t flushed_lines = 0;
    size_t flushed_bytes = 0;

    while (true) {
      auto batch = cons.read_for(std::chrono::milliseconds(50));
      if (!batch) {
        if (finished_workers.load(std::memory_order_acquire) == kWorkers && ring->empty()) {
          break;
        }
        continue;
      }
      while (auto chunk = batch.next()) {
        std::string_view line(reinterpret_cast<const char*>(chunk.data), chunk.size);
        if (flushed_lines < 6) {
          std::cout << "  flushed: " << line << "\n";
        }
        ++flushed_lines;
        flushed_bytes += chunk.size;
      }
      batch.release();
    }

    std::cout << "[AsyncLogger] flushed_lines=" << flushed_lines << " flushed_bytes=" << flushed_bytes
              << " dropped=" << dropped.load(std::memory_order_relaxed) << "\n";
  });

  std::vector<std::thread> workers;
  workers.reserve(kWorkers);
  for (int w = 0; w < kWorkers; ++w) {
    workers.emplace_back([&, w] {
      LogRing::Producer prod(ring);
      for (int i = 0; i < kLinesPerWorker; ++i) {
        const char* tag = (i % 3 == 0) ? "sensor ok" : ((i % 3 == 1) ? "pid loop step" : "telemetry frame ready");
        LogLine(prod, dropped, w, i, tag);
      }
      if (finished_workers.fetch_add(1, std::memory_order_acq_rel) + 1 == kWorkers) {
        ring->close();
      }
    });
  }

  for (auto& t : workers) t.join();
  flush_thread.join();
  return 0;
}

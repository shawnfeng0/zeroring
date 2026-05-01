#include "zeroring/queue/spsc_ring.h"
#include "zeroring/queue/v3_queue.h"

#include <benchmark/benchmark.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

namespace {

// Benchmark legacy spsc::Mq with trivial types
static void BM_Legacy_SPSC_Push_Pop(benchmark::State& state) {
  auto queue = zeroring::spsc::Mq<int>::Create(1024);
  auto producer = zeroring::spsc::Producer<int>(queue);
  auto consumer = zeroring::spsc::Consumer<int>(queue);

  for (auto _ : state) {
    producer.TryPush(42);
    int out;
    consumer.TryPop(out);
  }
}

// Benchmark V3 SPSC with mutex-based implementation
static void BM_V3_SPSC_Mutex_Push_Pop(benchmark::State& state) {
  auto queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>::Create(
      zeroring::v3::QueueOptions{.meta_capacity = 1024});
  auto producer = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>::Producer(queue);
  auto consumer = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>::Consumer(queue);

  for (auto _ : state) {
    producer.try_push(42);
    int out;
    consumer.try_pop(out);
  }
}

// Batch benchmark for legacy SPSC
static void BM_Legacy_SPSC_Batch_RPC(benchmark::State& state) {
  auto queue = zeroring::spsc::Mq<int>::Create(4096);
  auto producer = zeroring::spsc::Producer<int>(queue);
  auto consumer = zeroring::spsc::Consumer<int>(queue);

  for (auto _ : state) {
    auto res = producer.Reserve(64);
    if (res) {
      for (int i = 0; i < 64; ++i) {
        res.data[i] = i;
      }
      producer.Commit(res, 64);
    }

    auto packet = consumer.Read();
    while (auto chunk = packet.next()) {
      benchmark::DoNotOptimize(chunk);
    }
  }
}

// Batch benchmark for V3 SPSC
static void BM_V3_SPSC_Mutex_Batch_RPC(benchmark::State& state) {
  auto queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>::Create(
      zeroring::v3::QueueOptions{.meta_capacity = 4096});
  auto producer = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>::Producer(queue);
  auto consumer = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>::Consumer(queue);

  for (auto _ : state) {
    auto res = producer.reserve(64);
    if (res) {
      for (int i = 0; i < 64; ++i) {
        res.emplace_back(i);
      }
      res.commit(64);
    }

    auto read = consumer.read();
    if (read) {
      while (auto chunk = read.next()) {
        benchmark::DoNotOptimize(chunk);
      }
      read.release();
    }
  }
}

}  // namespace

BENCHMARK(BM_Legacy_SPSC_Push_Pop)->Iterations(10000);
BENCHMARK(BM_V3_SPSC_Mutex_Push_Pop)->Iterations(10000);
BENCHMARK(BM_Legacy_SPSC_Batch_RPC)->Iterations(1000);
BENCHMARK(BM_V3_SPSC_Mutex_Batch_RPC)->Iterations(1000);




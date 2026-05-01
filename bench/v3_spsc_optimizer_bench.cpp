#include "zeroring/queue/spsc_ring.h"
#include "zeroring/queue/v3_queue.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <string>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct BenchOptions {
  size_t iters = 5'000'000;
  size_t batch_iters = 200'000;
  size_t batch_size = 64;
  size_t warmup = 2;
  size_t runs = 5;
  size_t capacity = 4096;
};

struct Metric {
  std::string name;
  double best_mops{0.0};
  double median_mops{0.0};
};

double Median(std::vector<double> v) {
  if (v.empty()) {
    return 0.0;
  }
  std::sort(v.begin(), v.end());
  return v[v.size() / 2];
}

template <typename Fn>
double RunOnce(Fn&& fn, const size_t ops) {
  const auto start = Clock::now();
  fn();
  const double sec = std::chrono::duration<double>(Clock::now() - start).count();
  if (sec <= 0.0) {
    return 0.0;
  }
  return static_cast<double>(ops) / sec / 1e6;
}

Metric RunLegacyPushPop(const BenchOptions& opt) {
  using Queue = zeroring::spsc::Mq<int>;
  const auto queue = Queue::Create(opt.capacity, false);
  zeroring::spsc::Producer<int> producer(queue);
  zeroring::spsc::Consumer<int> consumer(queue);

  for (size_t i = 0; i < opt.warmup; ++i) {
    for (size_t j = 0; j < opt.iters; ++j) {
      while (!producer.TryPush(static_cast<int>(j))) {
      }
      int out = 0;
      while (!consumer.TryPop(out)) {
      }
    }
  }

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(
        [&] {
          for (size_t j = 0; j < opt.iters; ++j) {
            while (!producer.TryPush(static_cast<int>(j))) {
            }
            int out = 0;
            while (!consumer.TryPop(out)) {
            }
          }
        },
        opt.iters));
  }

  Metric m;
  m.name = "legacy_push_pop";
  m.best_mops = *std::max_element(samples.begin(), samples.end());
  m.median_mops = Median(samples);
  return m;
}

Metric RunV3PushPop(const BenchOptions& opt) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;
  zeroring::v3::QueueOptions qopt;
  qopt.meta_capacity = opt.capacity;
  const auto queue = Queue::Create(qopt);
  typename Queue::Producer producer(queue);
  typename Queue::Consumer consumer(queue);

  for (size_t i = 0; i < opt.warmup; ++i) {
    for (size_t j = 0; j < opt.iters; ++j) {
      while (!producer.try_push(static_cast<int>(j))) {
      }
      int out = 0;
      while (!consumer.try_pop(out)) {
      }
    }
  }

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(
        [&] {
          for (size_t j = 0; j < opt.iters; ++j) {
            while (!producer.try_push(static_cast<int>(j))) {
            }
            int out = 0;
            while (!consumer.try_pop(out)) {
            }
          }
        },
        opt.iters));
  }

  Metric m;
  m.name = "v3_push_pop";
  m.best_mops = *std::max_element(samples.begin(), samples.end());
  m.median_mops = Median(samples);
  return m;
}

Metric RunLegacyBatch(const BenchOptions& opt) {
  using Queue = zeroring::spsc::Mq<int>;
  const auto queue = Queue::Create(opt.capacity, false);
  zeroring::spsc::Producer<int> producer(queue);
  zeroring::spsc::Consumer<int> consumer(queue);

  const size_t ops = opt.batch_iters * opt.batch_size;

  auto body = [&] {
    for (size_t i = 0; i < opt.batch_iters; ++i) {
      auto reservation = producer.ReserveOrWait(opt.batch_size);
      for (size_t j = 0; j < opt.batch_size; ++j) {
        reservation.data[j] = static_cast<int>(j);
      }
      producer.Commit(reservation, opt.batch_size);

      auto packet = consumer.Read();
      while (auto chunk = packet.next()) {
        (void)chunk;
      }
      consumer.Release(packet);
    }
  };

  for (size_t i = 0; i < opt.warmup; ++i) {
    body();
  }

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, ops));
  }

  Metric m;
  m.name = "legacy_batch";
  m.best_mops = *std::max_element(samples.begin(), samples.end());
  m.median_mops = Median(samples);
  return m;
}

Metric RunV3Batch(const BenchOptions& opt) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;
  zeroring::v3::QueueOptions qopt;
  qopt.meta_capacity = opt.capacity;
  const auto queue = Queue::Create(qopt);
  typename Queue::Producer producer(queue);
  typename Queue::Consumer consumer(queue);

  const size_t ops = opt.batch_iters * opt.batch_size;

  auto body = [&] {
    for (size_t i = 0; i < opt.batch_iters; ++i) {
      auto reservation = producer.reserve(opt.batch_size);
      while (!reservation) {
        reservation = producer.reserve(opt.batch_size);
      }
      int* ptr = reservation.raw_objects();
      if (ptr == nullptr) {
        reservation.cancel();
        continue;
      }
      for (size_t j = 0; j < opt.batch_size; ++j) {
        ptr[j] = static_cast<int>(j);
      }
      reservation.commit(opt.batch_size);

      auto batch = consumer.read();
      while (!batch) {
        batch = consumer.read();
      }
      while (auto chunk = batch.next()) {
        (void)chunk;
      }
      batch.release();
    }
  };

  for (size_t i = 0; i < opt.warmup; ++i) {
    body();
  }

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, ops));
  }

  Metric m;
  m.name = "v3_batch";
  m.best_mops = *std::max_element(samples.begin(), samples.end());
  m.median_mops = Median(samples);
  return m;
}

BenchOptions ParseArgs(const int argc, char** argv) {
  BenchOptions opt;
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg.rfind("--iters=", 0) == 0) {
      opt.iters = static_cast<size_t>(std::stoull(arg.substr(8)));
    } else if (arg.rfind("--batch-iters=", 0) == 0) {
      opt.batch_iters = static_cast<size_t>(std::stoull(arg.substr(14)));
    } else if (arg.rfind("--batch-size=", 0) == 0) {
      opt.batch_size = static_cast<size_t>(std::stoull(arg.substr(13)));
    } else if (arg.rfind("--capacity=", 0) == 0) {
      opt.capacity = static_cast<size_t>(std::stoull(arg.substr(11)));
    } else if (arg == "--help") {
      std::cout << "v3_spsc_optimizer_bench options:\n"
                << "  --iters=<N>        push/pop loop count (default: 5000000)\n"
                << "  --batch-iters=<N>  batch loop count (default: 200000)\n"
                << "  --batch-size=<N>   batch size (default: 64)\n"
                << "  --capacity=<N>     queue capacity (default: 4096)\n";
      std::exit(0);
    }
  }
  return opt;
}

void Print(const Metric& m) {
  std::cout << m.name << ",best_mops=" << std::fixed << std::setprecision(2) << m.best_mops
            << ",median_mops=" << m.median_mops << "\n";
}

}  // namespace

int main(int argc, char** argv) {
  const auto opt = ParseArgs(argc, argv);

  std::cout << "capacity=" << opt.capacity << ",iters=" << opt.iters << ",batch_iters=" << opt.batch_iters
            << ",batch_size=" << opt.batch_size << "\n";

  const auto legacy_pp = RunLegacyPushPop(opt);
  const auto v3_pp = RunV3PushPop(opt);
  const auto legacy_batch = RunLegacyBatch(opt);
  const auto v3_batch = RunV3Batch(opt);

  Print(legacy_pp);
  Print(v3_pp);
  Print(legacy_batch);
  Print(v3_batch);

  if (legacy_pp.best_mops > 0.0) {
    const double ratio = v3_pp.best_mops / legacy_pp.best_mops;
    std::cout << "push_pop_ratio_v3_over_legacy=" << std::fixed << std::setprecision(3) << ratio << "\n";
  }
  if (legacy_batch.best_mops > 0.0) {
    const double ratio = v3_batch.best_mops / legacy_batch.best_mops;
    std::cout << "batch_ratio_v3_over_legacy=" << std::fixed << std::setprecision(3) << ratio << "\n";
  }

  return 0;
}

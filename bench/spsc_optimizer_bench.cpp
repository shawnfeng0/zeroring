#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "zeroring/spsc_ring.h"

namespace {

using Clock = std::chrono::steady_clock;

struct BenchOptions {
  size_t iters = 5'000'000;
  size_t batch_iters = 200'000;
  size_t batch_size = 64;
  size_t warmup = 2;
  size_t runs = 5;
  size_t capacity = 4096;
  zeroring::WaitStrategy wait_strategy = zeroring::WaitStrategy::kPark;
  size_t spin_limit = 16;
  size_t park_us = 50;
  std::string csv_path;
  std::vector<std::string> only_metrics;
};

std::vector<std::string> SplitCsvList(const std::string& raw) {
  std::vector<std::string> out;
  size_t start = 0;
  while (start <= raw.size()) {
    size_t end = raw.find(',', start);
    if (end == std::string::npos) {
      end = raw.size();
    }
    const std::string token = raw.substr(start, end - start);
    if (!token.empty()) {
      out.push_back(token);
    }
    if (end == raw.size()) {
      break;
    }
    start = end + 1;
  }
  return out;
}

bool ShouldRunMetric(const BenchOptions& opt, const std::string& metric_name) {
  if (opt.only_metrics.empty()) {
    return true;
  }
  return std::find(opt.only_metrics.begin(), opt.only_metrics.end(), metric_name) != opt.only_metrics.end();
}

struct Metric {
  std::string name;
  double best_mops{0.0};
  double mean_mops{0.0};
  double stddev_mops{0.0};
  double p95_mops{0.0};
  double median_mops{0.0};
};

double Median(std::vector<double> v) {
  if (v.empty()) return 0.0;
  std::sort(v.begin(), v.end());
  return v[v.size() / 2];
}

double Mean(const std::vector<double>& v) {
  if (v.empty()) return 0.0;
  double sum = 0.0;
  for (double x : v) sum += x;
  return sum / static_cast<double>(v.size());
}

double StdDev(const std::vector<double>& v, const double mean) {
  if (v.size() <= 1) return 0.0;
  double acc = 0.0;
  for (double x : v) {
    const double d = x - mean;
    acc += d * d;
  }
  return std::sqrt(acc / static_cast<double>(v.size()));
}

double P95(std::vector<double> v) {
  if (v.empty()) return 0.0;
  std::sort(v.begin(), v.end());
  const size_t idx = (95 * v.size() + 99) / 100;
  const size_t pos = idx == 0 ? 0 : std::min(v.size() - 1, idx - 1);
  return v[pos];
}

Metric BuildMetric(std::string name, const std::vector<double>& samples) {
  Metric m;
  m.name = std::move(name);
  if (samples.empty()) return m;
  m.best_mops = *std::max_element(samples.begin(), samples.end());
  m.mean_mops = Mean(samples);
  m.stddev_mops = StdDev(samples, m.mean_mops);
  m.p95_mops = P95(samples);
  m.median_mops = Median(samples);
  return m;
}

void ApplySpscOptions(const BenchOptions& opt, zeroring::SpscOptions& sopt) {
  sopt.capacity = opt.capacity;
  sopt.wait_strategy = opt.wait_strategy;
  sopt.spin_limit = opt.spin_limit;
  sopt.park_duration = std::chrono::microseconds(opt.park_us);
  sopt.enable_notify = false;
}

inline void SpinBackoff(size_t& spins) {
  if (spins < 64) {
    ++spins;
    zeroring::CpuRelax();
    return;
  }
  std::this_thread::yield();
}

template <typename Fn>
double RunOnce(Fn&& fn, const size_t ops) {
  const auto start = Clock::now();
  fn();
  const double sec = std::chrono::duration<double>(Clock::now() - start).count();
  if (sec <= 0.0) return 0.0;
  return static_cast<double>(ops) / sec / 1e6;
}

Metric RunNativePushPop(const BenchOptions& opt) {
  using Queue = zeroring::SpscRing<int>;
  zeroring::SpscOptions sopt;
  ApplySpscOptions(opt, sopt);
  const auto queue = Queue::Create(sopt);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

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

  return BuildMetric("native_push_pop", samples);
}

Metric RunNativePushPopThreaded(const BenchOptions& opt) {
  using Queue = zeroring::SpscRing<int>;

  auto body = [&] {
    zeroring::SpscOptions sopt;
    ApplySpscOptions(opt, sopt);
    const auto queue = Queue::Create(sopt);
    std::atomic<bool> start{false};

    std::thread producer_thread([&] {
      Queue::Producer producer(queue);
      while (!start.load(std::memory_order_acquire)) {
      }
      for (size_t j = 0; j < opt.iters; ++j) {
        while (!producer.try_push(static_cast<int>(j))) {
        }
      }
    });

    std::thread consumer_thread([&] {
      Queue::Consumer consumer(queue);
      int out = 0;
      size_t seen = 0;
      while (!start.load(std::memory_order_acquire)) {
      }
      while (seen < opt.iters) {
        if (consumer.try_pop(out)) {
          ++seen;
        }
      }
    });

    start.store(true, std::memory_order_release);
    producer_thread.join();
    consumer_thread.join();
  };

  for (size_t i = 0; i < opt.warmup; ++i) body();

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, opt.iters));
  }

  return BuildMetric("native_push_pop_threaded", samples);
}

Metric RunBatchCompat(const BenchOptions& opt) {
  using Queue = zeroring::SpscRing<int>;
  zeroring::SpscOptions sopt;
  ApplySpscOptions(opt, sopt);
  const auto queue = Queue::Create(sopt);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  const size_t ops = opt.batch_iters * opt.batch_size;

  auto body = [&] {
    for (size_t i = 0; i < opt.batch_iters; ++i) {
      auto reservation = producer.try_reserve(opt.batch_size);
      while (!reservation) {
        reservation = producer.try_reserve(opt.batch_size);
      }
      int* ptr = reservation.raw_objects();
      for (size_t j = 0; j < opt.batch_size; ++j) {
        ptr[j] = static_cast<int>(j);
      }
      reservation.commit(opt.batch_size);

      auto batch = consumer.try_read();
      while (!batch) {
        batch = consumer.try_read();
      }
      while (auto chunk = batch.next()) {
        (void)chunk;
      }
      batch.release();
    }
  };

  for (size_t i = 0; i < opt.warmup; ++i) body();

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, ops));
  }

  return BuildMetric("spsc_batch_reserve_read", samples);
}

Metric RunBatchFast(const BenchOptions& opt) {
  using Queue = zeroring::SpscRing<int>;
  zeroring::SpscOptions sopt;
  ApplySpscOptions(opt, sopt);
  const auto queue = Queue::Create(sopt);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  const size_t ops = opt.batch_iters * opt.batch_size;
  std::vector<int> src(opt.batch_size);
  std::vector<int> dst(opt.batch_size);
  for (size_t j = 0; j < opt.batch_size; ++j) {
    src[j] = static_cast<int>(j);
  }

  auto body = [&] {
    for (size_t i = 0; i < opt.batch_iters; ++i) {
      while (!producer.try_push_batch(src.data(), opt.batch_size)) {
      }
      size_t seen = 0;
      while (seen < opt.batch_size) {
        seen += consumer.try_pop_batch(dst.data() + seen, opt.batch_size - seen);
      }
    }
  };

  for (size_t i = 0; i < opt.warmup; ++i) body();

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, ops));
  }

  return BuildMetric("spsc_batch_fast", samples);
}

Metric RunBatchThreadedCompat(const BenchOptions& opt) {
  using Queue = zeroring::SpscRing<int>;
  const size_t ops = opt.batch_iters * opt.batch_size;

  auto body = [&] {
    zeroring::SpscOptions sopt;
    ApplySpscOptions(opt, sopt);
    const auto queue = Queue::Create(sopt);
    std::atomic<bool> start{false};

    std::thread producer_thread([&] {
      Queue::Producer producer(queue);
      while (!start.load(std::memory_order_acquire)) {
      }
      for (size_t i = 0; i < opt.batch_iters; ++i) {
        size_t spins = 0;
        auto reservation = producer.try_reserve(opt.batch_size);
        while (!reservation) {
          SpinBackoff(spins);
          reservation = producer.try_reserve(opt.batch_size);
        }
        int* ptr = reservation.raw_objects();
        for (size_t j = 0; j < opt.batch_size; ++j) {
          ptr[j] = static_cast<int>(j);
        }
        reservation.commit(opt.batch_size);
      }
    });

    std::thread consumer_thread([&] {
      Queue::Consumer consumer(queue);
      size_t seen = 0;
      while (!start.load(std::memory_order_acquire)) {
      }
      while (seen < ops) {
        size_t spins = 0;
        auto batch = consumer.try_read();
        if (!batch) {
          SpinBackoff(spins);
          continue;
        }
        while (auto chunk = batch.next()) {
          seen += chunk.size;
        }
        batch.release();
      }
    });

    start.store(true, std::memory_order_release);
    producer_thread.join();
    consumer_thread.join();
  };

  for (size_t i = 0; i < opt.warmup; ++i) body();

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, ops));
  }

  return BuildMetric("spsc_batch_threaded_reserve_read", samples);
}

Metric RunBatchThreadedFast(const BenchOptions& opt) {
  using Queue = zeroring::SpscRing<int>;
  const size_t ops = opt.batch_iters * opt.batch_size;
  std::vector<int> src(opt.batch_size);
  for (size_t j = 0; j < opt.batch_size; ++j) {
    src[j] = static_cast<int>(j);
  }

  auto body = [&] {
    zeroring::SpscOptions sopt;
    ApplySpscOptions(opt, sopt);
    const auto queue = Queue::Create(sopt);
    std::atomic<bool> start{false};

    std::thread producer_thread([&] {
      Queue::Producer producer(queue);
      while (!start.load(std::memory_order_acquire)) {
      }
      for (size_t i = 0; i < opt.batch_iters; ++i) {
        while (!producer.try_push_batch(src.data(), opt.batch_size)) {
        }
      }
    });

    std::thread consumer_thread([&] {
      Queue::Consumer consumer(queue);
      std::vector<int> dst(opt.batch_size);
      size_t seen = 0;
      while (!start.load(std::memory_order_acquire)) {
      }
      while (seen < ops) {
        const size_t got = consumer.try_pop_batch(dst.data(), opt.batch_size);
        if (got == 0) continue;
        seen += got;
      }
    });

    start.store(true, std::memory_order_release);
    producer_thread.join();
    consumer_thread.join();
  };

  for (size_t i = 0; i < opt.warmup; ++i) body();

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, ops));
  }

  return BuildMetric("spsc_batch_threaded_fast", samples);
}

BenchOptions ParseArgs(const int argc, char** argv) {
  BenchOptions opt;
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg.rfind("--iters=", 0) == 0) {
      opt.iters = static_cast<size_t>(std::stoull(arg.substr(8)));
    } else if (arg.rfind("--warmup=", 0) == 0) {
      opt.warmup = static_cast<size_t>(std::stoull(arg.substr(9)));
    } else if (arg.rfind("--runs=", 0) == 0) {
      opt.runs = static_cast<size_t>(std::stoull(arg.substr(7)));
    } else if (arg.rfind("--batch-iters=", 0) == 0) {
      opt.batch_iters = static_cast<size_t>(std::stoull(arg.substr(14)));
    } else if (arg.rfind("--batch-size=", 0) == 0) {
      opt.batch_size = static_cast<size_t>(std::stoull(arg.substr(13)));
    } else if (arg.rfind("--capacity=", 0) == 0) {
      opt.capacity = static_cast<size_t>(std::stoull(arg.substr(11)));
    } else if (arg.rfind("--wait-strategy=", 0) == 0) {
      const std::string v = arg.substr(16);
      if (v == "spin" || v == "hybrid" || v == "spinthenpark") {
        opt.wait_strategy = zeroring::WaitStrategy::kSpinThenPark;
      } else {
        opt.wait_strategy = zeroring::WaitStrategy::kPark;
      }
    } else if (arg.rfind("--spin-limit=", 0) == 0) {
      opt.spin_limit = static_cast<size_t>(std::stoull(arg.substr(13)));
    } else if (arg.rfind("--park-us=", 0) == 0) {
      opt.park_us = static_cast<size_t>(std::stoull(arg.substr(10)));
    } else if (arg.rfind("--csv=", 0) == 0) {
      opt.csv_path = arg.substr(6);
    } else if (arg.rfind("--only=", 0) == 0) {
      opt.only_metrics = SplitCsvList(arg.substr(7));
    } else if (arg == "--help") {
      std::cout << "spsc_optimizer_bench options:\n"
                << "  --iters=<N>        push/pop loop count (default: 5000000)\n"
                << "  --warmup=<N>       warmup rounds per case (default: 2)\n"
                << "  --runs=<N>         measured rounds per case (default: 5)\n"
                << "  --batch-iters=<N>  batch loop count (default: 200000)\n"
                << "  --batch-size=<N>   batch size (default: 64)\n"
                << "  --capacity=<N>     queue capacity (default: 4096)\n"
                << "  --wait-strategy=<park|spin> (default: park)\n"
                << "  --spin-limit=<N>   spin iterations for spin strategy (default: 16)\n"
                << "  --park-us=<N>      park duration in microseconds (default: 50)\n"
                << "  --csv=<PATH>       append metrics as CSV rows\n"
                << "  --only=<a,b,c>     run only selected metric names\n";
      std::exit(0);
    }
  }
  return opt;
}

void Print(const Metric& m) {
  std::cout << m.name << ",best_mops=" << std::fixed << std::setprecision(2) << m.best_mops
            << ",mean_mops=" << m.mean_mops << ",stddev_mops=" << m.stddev_mops << ",p95_mops=" << m.p95_mops
            << ",median_mops=" << m.median_mops << "\n";
}

void MaybeAppendCsv(const BenchOptions& opt, const char* wait_name, const std::vector<Metric>& metrics) {
  if (opt.csv_path.empty()) return;

  const bool needs_header = !std::ifstream(opt.csv_path).good();
  std::ofstream out(opt.csv_path, std::ios::app);
  if (!out.is_open()) {
    std::cerr << "failed_to_open_csv=" << opt.csv_path << "\n";
    return;
  }

  if (needs_header) {
    out << "metric,best_mops,mean_mops,stddev_mops,p95_mops,median_mops,"
           "warmup,runs,iters,batch_iters,batch_size,capacity,wait_strategy,spin_limit,park_us\n";
  }

  for (const auto& m : metrics) {
    out << m.name << "," << m.best_mops << "," << m.mean_mops << "," << m.stddev_mops << "," << m.p95_mops << ","
        << m.median_mops << "," << opt.warmup << "," << opt.runs << "," << opt.iters << "," << opt.batch_iters << ","
        << opt.batch_size << "," << opt.capacity << "," << wait_name << "," << opt.spin_limit << "," << opt.park_us
        << "\n";
  }
}

}  // namespace

int main(int argc, char** argv) {
  const auto opt = ParseArgs(argc, argv);

  const char* wait_name = "park";
  switch (opt.wait_strategy) {
    case zeroring::WaitStrategy::kSpinThenPark:
      wait_name = "spin";
      break;
    case zeroring::WaitStrategy::kPark:
    default:
      wait_name = "park";
      break;
  }

  std::cout << "capacity=" << opt.capacity << ",warmup=" << opt.warmup << ",runs=" << opt.runs << ",iters=" << opt.iters
            << ",batch_iters=" << opt.batch_iters << ",batch_size=" << opt.batch_size << ",wait_strategy=" << wait_name
            << ",spin_limit=" << opt.spin_limit << ",park_us=" << opt.park_us << "\n";

  std::vector<Metric> collected;
  if (ShouldRunMetric(opt, "native_push_pop")) collected.push_back(RunNativePushPop(opt));
  if (ShouldRunMetric(opt, "native_push_pop_threaded")) collected.push_back(RunNativePushPopThreaded(opt));
  if (ShouldRunMetric(opt, "spsc_batch_reserve_read")) collected.push_back(RunBatchCompat(opt));
  if (ShouldRunMetric(opt, "spsc_batch_fast")) collected.push_back(RunBatchFast(opt));
  if (ShouldRunMetric(opt, "spsc_batch_threaded_reserve_read")) collected.push_back(RunBatchThreadedCompat(opt));
  if (ShouldRunMetric(opt, "spsc_batch_threaded_fast")) collected.push_back(RunBatchThreadedFast(opt));

  for (const auto& metric : collected) {
    Print(metric);
  }

  MaybeAppendCsv(opt, wait_name, collected);
  return 0;
}

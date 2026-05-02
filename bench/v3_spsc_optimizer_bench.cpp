#include "zeroring/queue/spsc_ring.h"
#include "zeroring/queue/v3_queue.h"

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

namespace {

using Clock = std::chrono::steady_clock;

struct BenchOptions {
  size_t iters = 5'000'000;
  size_t batch_iters = 200'000;
  size_t batch_size = 64;
  size_t warmup = 2;
  size_t runs = 5;
  size_t capacity = 4096;
  zeroring::v3::WaitStrategy wait_strategy = zeroring::v3::WaitStrategy::kHybridSpinThenPark;
  size_t spin_limit = 64;
  size_t yield_after = 0;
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
  return std::find(opt.only_metrics.begin(), opt.only_metrics.end(), metric_name) !=
         opt.only_metrics.end();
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
  if (v.empty()) {
    return 0.0;
  }
  std::sort(v.begin(), v.end());
  return v[v.size() / 2];
}

double Mean(const std::vector<double>& v) {
  if (v.empty()) {
    return 0.0;
  }
  double sum = 0.0;
  for (double x : v) {
    sum += x;
  }
  return sum / static_cast<double>(v.size());
}

double StdDev(const std::vector<double>& v, const double mean) {
  if (v.size() <= 1) {
    return 0.0;
  }
  double acc = 0.0;
  for (double x : v) {
    const double d = x - mean;
    acc += d * d;
  }
  return std::sqrt(acc / static_cast<double>(v.size()));
}

double P95(std::vector<double> v) {
  if (v.empty()) {
    return 0.0;
  }
  std::sort(v.begin(), v.end());
  const size_t idx = (95 * v.size() + 99) / 100;
  const size_t pos = idx == 0 ? 0 : std::min(v.size() - 1, idx - 1);
  return v[pos];
}

Metric BuildMetric(std::string name, const std::vector<double>& samples) {
  Metric m;
  m.name = std::move(name);
  if (samples.empty()) {
    return m;
  }
  m.best_mops = *std::max_element(samples.begin(), samples.end());
  m.mean_mops = Mean(samples);
  m.stddev_mops = StdDev(samples, m.mean_mops);
  m.p95_mops = P95(samples);
  m.median_mops = Median(samples);
  return m;
}

void ApplyV3QueueOptions(const BenchOptions& opt, zeroring::v3::QueueOptions& qopt) {
  qopt.meta_capacity = opt.capacity;
  qopt.wait_strategy = opt.wait_strategy;
  qopt.spin_limit = opt.spin_limit;
  qopt.yield_after = opt.yield_after;
  qopt.park_duration = std::chrono::microseconds(opt.park_us);
}

inline void SpinBackoff(size_t& spins) {
  if (spins < 64) {
    ++spins;
#if defined(__aarch64__) || defined(__arm__)
    __asm__ __volatile__("yield" ::: "memory");
#elif defined(__x86_64__) || defined(__i386__)
    __asm__ __volatile__("pause" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
    return;
  }
  std::this_thread::yield();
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

  return BuildMetric("legacy_push_pop", samples);
}

Metric RunV3PushPop(const BenchOptions& opt) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;
  zeroring::v3::QueueOptions qopt;
  ApplyV3QueueOptions(opt, qopt);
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

  return BuildMetric("v3_push_pop", samples);
}

Metric RunLegacyPushPopThreaded(const BenchOptions& opt) {
  using Queue = zeroring::spsc::Mq<int>;

  auto body = [&] {
    const auto queue = Queue::Create(opt.capacity, false);
    std::atomic<bool> start{false};

    std::thread producer_thread([&] {
      zeroring::spsc::Producer<int> producer(queue);
      while (!start.load(std::memory_order_acquire)) {
      }
      for (size_t j = 0; j < opt.iters; ++j) {
        while (!producer.TryPush(static_cast<int>(j))) {
        }
      }
    });

    std::thread consumer_thread([&] {
      zeroring::spsc::Consumer<int> consumer(queue);
      int out = 0;
      size_t seen = 0;
      while (!start.load(std::memory_order_acquire)) {
      }
      while (seen < opt.iters) {
        if (consumer.TryPop(out)) {
          ++seen;
        }
      }
    });

    start.store(true, std::memory_order_release);
    producer_thread.join();
    consumer_thread.join();
  };

  for (size_t i = 0; i < opt.warmup; ++i) {
    body();
  }

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, opt.iters));
  }

  return BuildMetric("legacy_push_pop_threaded", samples);
}

Metric RunV3PushPopThreaded(const BenchOptions& opt) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  auto body = [&] {
    zeroring::v3::QueueOptions qopt;
    ApplyV3QueueOptions(opt, qopt);
    const auto queue = Queue::Create(qopt);
    std::atomic<bool> start{false};

    std::thread producer_thread([&] {
      typename Queue::Producer producer(queue);
      while (!start.load(std::memory_order_acquire)) {
      }
      for (size_t j = 0; j < opt.iters; ++j) {
        while (!producer.try_push(static_cast<int>(j))) {
        }
      }
    });

    std::thread consumer_thread([&] {
      typename Queue::Consumer consumer(queue);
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

  for (size_t i = 0; i < opt.warmup; ++i) {
    body();
  }

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, opt.iters));
  }

  return BuildMetric("v3_push_pop_threaded", samples);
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

  return BuildMetric("legacy_batch", samples);
}

Metric RunV3BatchCompat(const BenchOptions& opt) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;
  zeroring::v3::QueueOptions qopt;
  ApplyV3QueueOptions(opt, qopt);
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

  return BuildMetric("v3_batch_compat", samples);
}

Metric RunV3BatchFast(const BenchOptions& opt) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;
  zeroring::v3::QueueOptions qopt;
  ApplyV3QueueOptions(opt, qopt);
  const auto queue = Queue::Create(qopt);
  typename Queue::Producer producer(queue);
  typename Queue::Consumer consumer(queue);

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

  for (size_t i = 0; i < opt.warmup; ++i) {
    body();
  }

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, ops));
  }

  return BuildMetric("v3_batch_fast", samples);
}

Metric RunLegacyBatchThreaded(const BenchOptions& opt) {
  using Queue = zeroring::spsc::Mq<int>;
  const size_t ops = opt.batch_iters * opt.batch_size;

  auto body = [&] {
    const auto queue = Queue::Create(opt.capacity, false);
    std::atomic<bool> start{false};

    std::thread producer_thread([&] {
      zeroring::spsc::Producer<int> producer(queue);
      while (!start.load(std::memory_order_acquire)) {
      }
      for (size_t i = 0; i < opt.batch_iters; ++i) {
        auto reservation = producer.ReserveOrWait(opt.batch_size);
        for (size_t j = 0; j < opt.batch_size; ++j) {
          reservation.data[j] = static_cast<int>(j);
        }
        producer.Commit(reservation, opt.batch_size);
      }
    });

    std::thread consumer_thread([&] {
      zeroring::spsc::Consumer<int> consumer(queue);
      size_t seen = 0;
      while (!start.load(std::memory_order_acquire)) {
      }
      while (seen < ops) {
        auto packet = consumer.Read();
        if (!packet) {
          continue;
        }
        while (auto chunk = packet.next()) {
          seen += chunk.size;
        }
        consumer.Release(packet);
      }
    });

    start.store(true, std::memory_order_release);
    producer_thread.join();
    consumer_thread.join();
  };

  for (size_t i = 0; i < opt.warmup; ++i) {
    body();
  }

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, ops));
  }

  return BuildMetric("legacy_batch_threaded", samples);
}

Metric RunV3BatchThreadedCompat(const BenchOptions& opt) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;
  const size_t ops = opt.batch_iters * opt.batch_size;

  auto body = [&] {
    zeroring::v3::QueueOptions qopt;
    ApplyV3QueueOptions(opt, qopt);
    const auto queue = Queue::Create(qopt);
    std::atomic<bool> start{false};

    std::thread producer_thread([&] {
      typename Queue::Producer producer(queue);
      while (!start.load(std::memory_order_acquire)) {
      }
      for (size_t i = 0; i < opt.batch_iters; ++i) {
        size_t spins = 0;
        auto reservation = producer.reserve(opt.batch_size);
        while (!reservation) {
          SpinBackoff(spins);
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
      }
    });

    std::thread consumer_thread([&] {
      typename Queue::Consumer consumer(queue);
      size_t seen = 0;
      while (!start.load(std::memory_order_acquire)) {
      }
      while (seen < ops) {
        size_t spins = 0;
        auto batch = consumer.read();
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

  for (size_t i = 0; i < opt.warmup; ++i) {
    body();
  }

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, ops));
  }

  return BuildMetric("v3_batch_threaded_compat", samples);
}

Metric RunV3BatchThreadedFast(const BenchOptions& opt) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;
  const size_t ops = opt.batch_iters * opt.batch_size;
  std::vector<int> src(opt.batch_size);
  for (size_t j = 0; j < opt.batch_size; ++j) {
    src[j] = static_cast<int>(j);
  }

  auto body = [&] {
    zeroring::v3::QueueOptions qopt;
    ApplyV3QueueOptions(opt, qopt);
    const auto queue = Queue::Create(qopt);
    std::atomic<bool> start{false};

    std::thread producer_thread([&] {
      typename Queue::Producer producer(queue);
      while (!start.load(std::memory_order_acquire)) {
      }
      for (size_t i = 0; i < opt.batch_iters; ++i) {
        while (!producer.try_push_batch(src.data(), opt.batch_size)) {
        }
      }
    });

    std::thread consumer_thread([&] {
      typename Queue::Consumer consumer(queue);
      std::vector<int> dst(opt.batch_size);
      size_t seen = 0;
      while (!start.load(std::memory_order_acquire)) {
      }
      while (seen < ops) {
        const size_t got = consumer.try_pop_batch(dst.data(), opt.batch_size);
        if (got == 0) {
          continue;
        }
        seen += got;
      }
    });

    start.store(true, std::memory_order_release);
    producer_thread.join();
    consumer_thread.join();
  };

  for (size_t i = 0; i < opt.warmup; ++i) {
    body();
  }

  std::vector<double> samples;
  samples.reserve(opt.runs);
  for (size_t i = 0; i < opt.runs; ++i) {
    samples.push_back(RunOnce(body, ops));
  }

  return BuildMetric("v3_batch_threaded_fast", samples);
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
      if (v == "busyspin") {
        opt.wait_strategy = zeroring::v3::WaitStrategy::kBusySpin;
      } else if (v == "yield") {
        opt.wait_strategy = zeroring::v3::WaitStrategy::kYield;
      } else if (v == "park") {
        opt.wait_strategy = zeroring::v3::WaitStrategy::kPark;
      } else {
        opt.wait_strategy = zeroring::v3::WaitStrategy::kHybridSpinThenPark;
      }
    } else if (arg.rfind("--spin-limit=", 0) == 0) {
      opt.spin_limit = static_cast<size_t>(std::stoull(arg.substr(13)));
    } else if (arg.rfind("--yield-after=", 0) == 0) {
      opt.yield_after = static_cast<size_t>(std::stoull(arg.substr(14)));
    } else if (arg.rfind("--park-us=", 0) == 0) {
      opt.park_us = static_cast<size_t>(std::stoull(arg.substr(10)));
    } else if (arg.rfind("--csv=", 0) == 0) {
      opt.csv_path = arg.substr(6);
    } else if (arg.rfind("--only=", 0) == 0) {
      opt.only_metrics = SplitCsvList(arg.substr(7));
    } else if (arg == "--help") {
      std::cout << "v3_spsc_optimizer_bench options:\n"
                << "  --iters=<N>        push/pop loop count (default: 5000000)\n"
                << "  --warmup=<N>       warmup rounds per case (default: 2)\n"
                << "  --runs=<N>         measured rounds per case (default: 5)\n"
                << "  --batch-iters=<N>  batch loop count (default: 200000)\n"
                << "  --batch-size=<N>   batch size (default: 64)\n"
                << "  --capacity=<N>     queue capacity (default: 4096)\n"
                << "  --wait-strategy=<hybrid|busyspin|yield|park> (default: hybrid)\n"
                << "  --spin-limit=<N>   spin iterations for hybrid strategy (default: 64)\n"
                << "  --yield-after=<N>  yield iterations after spin in hybrid strategy (default: 0)\n"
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
            << ",mean_mops=" << m.mean_mops << ",stddev_mops=" << m.stddev_mops
            << ",p95_mops=" << m.p95_mops << ",median_mops=" << m.median_mops
            << "\n";
}

void MaybeAppendCsv(const BenchOptions& opt,
                    const char* wait_name,
                    const std::vector<Metric>& metrics) {
  if (opt.csv_path.empty()) {
    return;
  }

  const bool needs_header = !std::ifstream(opt.csv_path).good();
  std::ofstream out(opt.csv_path, std::ios::app);
  if (!out.is_open()) {
    std::cerr << "failed_to_open_csv=" << opt.csv_path << "\n";
    return;
  }

  if (needs_header) {
    out << "metric,best_mops,mean_mops,stddev_mops,p95_mops,median_mops,"
           "warmup,runs,iters,batch_iters,batch_size,capacity,wait_strategy,spin_limit,yield_after,park_us\n";
  }

  for (const auto& m : metrics) {
    out << m.name << ","
        << m.best_mops << ","
        << m.mean_mops << ","
        << m.stddev_mops << ","
        << m.p95_mops << ","
        << m.median_mops << ","
        << opt.warmup << ","
        << opt.runs << ","
        << opt.iters << ","
        << opt.batch_iters << ","
        << opt.batch_size << ","
        << opt.capacity << ","
        << wait_name << ","
        << opt.spin_limit << ","
        << opt.yield_after << ","
        << opt.park_us << "\n";
  }
}

}  // namespace

int main(int argc, char** argv) {
  const auto opt = ParseArgs(argc, argv);

  const char* wait_name = "hybrid";
  switch (opt.wait_strategy) {
    case zeroring::v3::WaitStrategy::kBusySpin:
      wait_name = "busyspin";
      break;
    case zeroring::v3::WaitStrategy::kYield:
      wait_name = "yield";
      break;
    case zeroring::v3::WaitStrategy::kPark:
      wait_name = "park";
      break;
    case zeroring::v3::WaitStrategy::kHybridSpinThenPark:
    default:
      wait_name = "hybrid";
      break;
  }

  std::cout << "capacity=" << opt.capacity << ",warmup=" << opt.warmup << ",runs=" << opt.runs
             << ",iters=" << opt.iters << ",batch_iters=" << opt.batch_iters
             << ",batch_size=" << opt.batch_size << ",wait_strategy=" << wait_name
             << ",spin_limit=" << opt.spin_limit << ",yield_after=" << opt.yield_after
             << ",park_us=" << opt.park_us << "\n";

  Metric legacy_pp{"legacy_push_pop"};
  Metric v3_pp{"v3_push_pop"};
  Metric legacy_pp_threaded{"legacy_push_pop_threaded"};
  Metric v3_pp_threaded{"v3_push_pop_threaded"};
  Metric legacy_batch{"legacy_batch"};
  Metric v3_batch_compat{"v3_batch_compat"};
  Metric v3_batch_fast{"v3_batch_fast"};
  Metric legacy_batch_threaded{"legacy_batch_threaded"};
  Metric v3_batch_threaded_compat{"v3_batch_threaded_compat"};
  Metric v3_batch_threaded_fast{"v3_batch_threaded_fast"};

  bool has_legacy_pp = false;
  bool has_v3_pp = false;
  bool has_legacy_pp_threaded = false;
  bool has_v3_pp_threaded = false;
  bool has_legacy_batch = false;
  bool has_v3_batch_compat = false;
  bool has_v3_batch_fast = false;
  bool has_legacy_batch_threaded = false;
  bool has_v3_batch_threaded_compat = false;
  bool has_v3_batch_threaded_fast = false;

  std::vector<Metric> collected;
  if (ShouldRunMetric(opt, "legacy_push_pop")) {
    legacy_pp = RunLegacyPushPop(opt);
    has_legacy_pp = true;
    collected.push_back(legacy_pp);
  }
  if (ShouldRunMetric(opt, "v3_push_pop")) {
    v3_pp = RunV3PushPop(opt);
    has_v3_pp = true;
    collected.push_back(v3_pp);
  }
  if (ShouldRunMetric(opt, "legacy_push_pop_threaded")) {
    legacy_pp_threaded = RunLegacyPushPopThreaded(opt);
    has_legacy_pp_threaded = true;
    collected.push_back(legacy_pp_threaded);
  }
  if (ShouldRunMetric(opt, "v3_push_pop_threaded")) {
    v3_pp_threaded = RunV3PushPopThreaded(opt);
    has_v3_pp_threaded = true;
    collected.push_back(v3_pp_threaded);
  }
  if (ShouldRunMetric(opt, "legacy_batch")) {
    legacy_batch = RunLegacyBatch(opt);
    has_legacy_batch = true;
    collected.push_back(legacy_batch);
  }
  if (ShouldRunMetric(opt, "v3_batch_compat")) {
    v3_batch_compat = RunV3BatchCompat(opt);
    has_v3_batch_compat = true;
    collected.push_back(v3_batch_compat);
  }
  if (ShouldRunMetric(opt, "v3_batch_fast")) {
    v3_batch_fast = RunV3BatchFast(opt);
    has_v3_batch_fast = true;
    collected.push_back(v3_batch_fast);
  }
  if (ShouldRunMetric(opt, "legacy_batch_threaded")) {
    legacy_batch_threaded = RunLegacyBatchThreaded(opt);
    has_legacy_batch_threaded = true;
    collected.push_back(legacy_batch_threaded);
  }
  if (ShouldRunMetric(opt, "v3_batch_threaded_compat")) {
    v3_batch_threaded_compat = RunV3BatchThreadedCompat(opt);
    has_v3_batch_threaded_compat = true;
    collected.push_back(v3_batch_threaded_compat);
  }
  if (ShouldRunMetric(opt, "v3_batch_threaded_fast")) {
    v3_batch_threaded_fast = RunV3BatchThreadedFast(opt);
    has_v3_batch_threaded_fast = true;
    collected.push_back(v3_batch_threaded_fast);
  }

  for (const auto& metric : collected) {
    Print(metric);
  }

  MaybeAppendCsv(opt, wait_name, collected);

  if (has_legacy_pp && has_v3_pp && legacy_pp.best_mops > 0.0) {
    const double ratio = v3_pp.best_mops / legacy_pp.best_mops;
    std::cout << "push_pop_ratio_v3_over_legacy=" << std::fixed << std::setprecision(3) << ratio << "\n";
  }
  if (has_legacy_pp_threaded && has_v3_pp_threaded && legacy_pp_threaded.best_mops > 0.0) {
    const double ratio = v3_pp_threaded.best_mops / legacy_pp_threaded.best_mops;
    std::cout << "push_pop_threaded_ratio_v3_over_legacy=" << std::fixed << std::setprecision(3) << ratio << "\n";
  }
  if (has_legacy_batch && legacy_batch.best_mops > 0.0) {
    if (has_v3_batch_compat) {
      const double compat_ratio = v3_batch_compat.best_mops / legacy_batch.best_mops;
      std::cout << "batch_ratio_v3_compat_over_legacy=" << std::fixed << std::setprecision(3)
                << compat_ratio << "\n";
    }
    if (has_v3_batch_fast) {
      const double fast_ratio = v3_batch_fast.best_mops / legacy_batch.best_mops;
      std::cout << "batch_ratio_v3_fast_over_legacy=" << std::fixed << std::setprecision(3)
                << fast_ratio << "\n";
    }
  }
  if (has_legacy_batch_threaded && legacy_batch_threaded.best_mops > 0.0) {
    if (has_v3_batch_threaded_compat) {
      const double compat_ratio =
          v3_batch_threaded_compat.best_mops / legacy_batch_threaded.best_mops;
      std::cout << "batch_threaded_ratio_v3_compat_over_legacy=" << std::fixed
                << std::setprecision(3) << compat_ratio << "\n";
    }
    if (has_v3_batch_threaded_fast) {
      const double fast_ratio =
          v3_batch_threaded_fast.best_mops / legacy_batch_threaded.best_mops;
      std::cout << "batch_threaded_ratio_v3_fast_over_legacy=" << std::fixed
                << std::setprecision(3) << fast_ratio << "\n";
    }
  }

  return 0;
}

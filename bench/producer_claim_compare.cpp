#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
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

namespace {

using zeroring::bench::BenchMessage;
using zeroring::bench::CaseConfig;
using zeroring::bench::Clock;
using zeroring::bench::MergeSamples;
using zeroring::bench::NowNs;
using zeroring::bench::PercentileUs;

struct BenchOptions {
  size_t messages_per_producer = 50000;
  size_t queue_capacity = 32768;
  size_t sample_stride = 256;
  std::vector<size_t> reserve_sizes{1, 2, 4, 8, 16, 32};
  std::string config_filter;
};

struct CaseResult {
  std::string queue_name;
  size_t reserve_size{};
  size_t producers{};
  size_t consumers{};
  size_t total_messages{};
  std::uint64_t reserve_attempts{};
  std::uint64_t reserve_failures{};
  double failures_per_message{};
  double throughput_mps{};
  double p50_us{std::numeric_limits<double>::quiet_NaN()};
  double p99_us{std::numeric_limits<double>::quiet_NaN()};
  std::string status{"OK"};
};

std::vector<size_t> ParseSizeList(const std::string& text) {
  std::vector<size_t> values;
  std::stringstream ss(text);
  std::string token;
  while (std::getline(ss, token, ',')) {
    if (token.empty()) continue;
    const auto value = static_cast<size_t>(std::stoull(token));
    if (value == 0) {
      std::cerr << "--reserve-sizes expects positive integers\n";
      std::exit(2);
    }
    values.push_back(value);
  }
  if (values.empty()) {
    std::cerr << "--reserve-sizes must contain at least one value\n";
    std::exit(2);
  }
  return values;
}

template <typename Queue>
struct QueueRunner;

template <typename Message>
struct QueueRunner<zeroring::MpmcRing<Message>> {
  using Queue = zeroring::MpmcRing<Message>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  static std::shared_ptr<Queue> Create(const BenchOptions& opt, const size_t) {
    zeroring::MpmcOptions qopt;
    qopt.capacity = opt.queue_capacity;
    qopt.enable_notify = false;
    return Queue::Create(qopt);
  }
};

template <typename Queue, typename Message>
CaseResult RunCase(const BenchOptions& opt, const CaseConfig cfg, const size_t reserve_size,
                   const std::string& queue_name) {
  using Runner = QueueRunner<Queue>;
  using Producer = typename Runner::Producer;
  using Consumer = typename Runner::Consumer;

  CaseResult result;
  result.queue_name = queue_name;
  result.reserve_size = reserve_size;
  result.producers = cfg.producers;
  result.consumers = cfg.consumers;
  result.total_messages = cfg.producers * opt.messages_per_producer;

  const auto queue = Runner::Create(opt, reserve_size);
  std::atomic<std::uint64_t> consumed{0};
  std::atomic<size_t> active_producers{cfg.producers};
  std::atomic<std::uint64_t> reserve_attempts{0};
  std::atomic<std::uint64_t> reserve_failures{0};

  std::vector<std::vector<std::uint64_t>> local_samples(cfg.consumers);

  const auto start_time = Clock::now();

  std::vector<std::thread> producers;
  producers.reserve(cfg.producers);
  for (size_t producer_id = 0; producer_id < cfg.producers; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      Producer producer(queue);
      std::uint64_t local_attempts = 0;
      std::uint64_t local_failures = 0;
      size_t produced = 0;
      while (produced < opt.messages_per_producer) {
        const auto remaining = opt.messages_per_producer - produced;
        const auto claim = std::min(reserve_size, remaining);
        typename Queue::Reservation reservation;
        for (;;) {
          reservation = producer.try_reserve(claim);
          if (reservation) {
            break;
          }
          ++local_attempts;
          ++local_failures;
          std::this_thread::yield();
        }
        ++local_attempts;
        const auto real_size = std::min(claim, reservation.capacity());
        if (real_size == 0) {
          ++local_failures;
          reservation.cancel();
          continue;
        }
        Message* out = reservation.raw_objects();
        for (size_t i = 0; i < real_size; ++i) {
          auto& msg = out[i];
          msg.sequence = producer_id * opt.messages_per_producer + produced + i;
          msg.send_ns = NowNs();
        }
        reservation.commit(real_size);
        produced += real_size;
      }
      reserve_attempts.fetch_add(local_attempts, std::memory_order_relaxed);
      reserve_failures.fetch_add(local_failures, std::memory_order_relaxed);
      active_producers.fetch_sub(1, std::memory_order_release);
    });
  }

  std::vector<std::thread> consumers;
  consumers.reserve(cfg.consumers);
  for (size_t consumer_id = 0; consumer_id < cfg.consumers; ++consumer_id) {
    consumers.emplace_back([&, consumer_id] {
      Consumer consumer(queue);
      auto& samples = local_samples[consumer_id];
      while (true) {
        if (active_producers.load(std::memory_order_acquire) == 0 &&
            consumed.load(std::memory_order_acquire) >= result.total_messages) {
          break;
        }

        auto batch = consumer.try_read();
        if (!batch) {
          std::this_thread::yield();
          continue;
        }

        while (auto packet = batch.next()) {
          for (size_t i = 0; i < packet.size; ++i) {
            const auto now_ns = NowNs();
            const auto processed = consumed.fetch_add(1, std::memory_order_relaxed) + 1;
            if ((processed % opt.sample_stride) == 0) {
              samples.push_back(now_ns - packet.data[i].send_ns);
            }
          }
        }
        batch.release();
      }
    });
  }

  for (auto& t : producers) t.join();
  for (auto& t : consumers) t.join();

  const auto elapsed_s = std::chrono::duration<double>(Clock::now() - start_time).count();
  const auto consumed_total = consumed.load(std::memory_order_relaxed);
  result.reserve_attempts = reserve_attempts.load(std::memory_order_relaxed);
  result.reserve_failures = reserve_failures.load(std::memory_order_relaxed);
  result.failures_per_message =
      static_cast<double>(result.reserve_failures) / static_cast<double>(result.total_messages);

  if (consumed_total != result.total_messages) {
    result.status = "FAIL_COUNT_MISMATCH";
    return result;
  }

  result.throughput_mps = static_cast<double>(result.total_messages) / elapsed_s;

  std::vector<std::uint64_t> merged_samples;
  MergeSamples(local_samples, &merged_samples);
  result.p50_us = PercentileUs(merged_samples, 50.0);
  result.p99_us = PercentileUs(merged_samples, 99.0);
  return result;
}

std::vector<CaseConfig> BuildConfigs(const BenchOptions& opt) {
  if (opt.config_filter.empty()) {
    return {{1, 1}, {4, 1}, {4, 4}, {8, 1}, {8, 8}, {16, 1}};
  }

  std::vector<CaseConfig> configs;
  std::stringstream ss(opt.config_filter);
  std::string token;
  while (std::getline(ss, token, ',')) {
    const auto pos = token.find('x');
    if (pos == std::string::npos) {
      std::cerr << "Invalid config token: " << token << " (expected PxC, e.g. 8x1)\n";
      std::exit(2);
    }

    const auto producers = static_cast<size_t>(std::stoull(token.substr(0, pos)));
    const auto consumers = static_cast<size_t>(std::stoull(token.substr(pos + 1)));
    if (producers == 0 || consumers == 0) {
      std::cerr << "Invalid config token: " << token << " (producer/consumer counts must be > 0)\n";
      std::exit(2);
    }
    configs.push_back({producers, consumers});
  }

  if (configs.empty()) {
    std::cerr << "No valid configs parsed from --configs\n";
    std::exit(2);
  }
  return configs;
}

BenchOptions ParseArgs(const int argc, char** argv, std::string* csv_out) {
  BenchOptions opt;
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg.rfind("--messages=", 0) == 0) {
      opt.messages_per_producer = static_cast<size_t>(std::stoull(arg.substr(std::string("--messages=").size())));
    } else if (arg.rfind("--capacity=", 0) == 0) {
      opt.queue_capacity = static_cast<size_t>(std::stoull(arg.substr(std::string("--capacity=").size())));
    } else if (arg.rfind("--sample-stride=", 0) == 0) {
      opt.sample_stride = static_cast<size_t>(std::stoull(arg.substr(std::string("--sample-stride=").size())));
      if (opt.sample_stride == 0) opt.sample_stride = 1;
    } else if (arg.rfind("--reserve-sizes=", 0) == 0) {
      opt.reserve_sizes = ParseSizeList(arg.substr(std::string("--reserve-sizes=").size()));
    } else if (arg.rfind("--configs=", 0) == 0) {
      opt.config_filter = arg.substr(std::string("--configs=").size());
    } else if (arg.rfind("--csv=", 0) == 0) {
      *csv_out = arg.substr(std::string("--csv=").size());
    } else if (arg == "--help") {
      std::cout << "producer_claim_compare options:\n"
                << "  --messages=<N>         messages per producer (default: 50000)\n"
                << "  --capacity=<N>         queue capacity in payload elements (default: 32768)\n"
                << "  --sample-stride=<N>    sample one latency every N messages (default: 256)\n"
                << "  --reserve-sizes=<a,b>  comma-separated reserve sizes (default: 1,2,4,8,16,32)\n"
                << "  --configs=<PxC,...>    benchmark configs, e.g. 4x1,8x8\n"
                << "  --csv=<path>           optional csv output path\n";
      std::exit(0);
    } else {
      std::cerr << "Unknown argument: " << arg << "\n";
      std::exit(2);
    }
  }
  return opt;
}

void PrintCsv(std::ostream& os, const std::vector<CaseResult>& results) {
  os << "queue,reserve_size,producers,consumers,total_messages,throughput_mps,reserve_attempts,"
        "reserve_failures,failures_per_message,p50_us,p99_us,status\n";
  os << std::fixed << std::setprecision(2);
  for (const auto& r : results) {
    os << r.queue_name << ',' << r.reserve_size << ',' << r.producers << ',' << r.consumers << ',' << r.total_messages
       << ',' << r.throughput_mps << ',' << r.reserve_attempts << ',' << r.reserve_failures << ','
       << r.failures_per_message << ',' << r.p50_us << ',' << r.p99_us << ',' << r.status << '\n';
  }
}

}  // namespace

int main(int argc, char** argv) {
  std::string csv_out;
  const auto opt = ParseArgs(argc, argv, &csv_out);
  const auto configs = BuildConfigs(opt);

  using Message = BenchMessage<64>;

  std::vector<CaseResult> results;
  results.reserve(opt.reserve_sizes.size() * configs.size());

  for (const auto reserve_size : opt.reserve_sizes) {
    for (const auto cfg : configs) {
      results.push_back(RunCase<zeroring::MpmcRing<Message>, Message>(opt, cfg, reserve_size, "mpmc_frame"));
    }
  }

  PrintCsv(std::cout, results);
  if (!csv_out.empty()) {
    std::ofstream ofs(csv_out);
    if (!ofs) {
      std::cerr << "Failed to open csv output file: " << csv_out << "\n";
      return 2;
    }
    PrintCsv(ofs, results);
    std::cout << "CSV written to: " << csv_out << "\n";
  }

  for (const auto& r : results) {
    if (r.status != "OK") {
      std::cerr << "Benchmark encountered failure case: queue=" << r.queue_name << " reserve=" << r.reserve_size
                << " cfg=" << r.producers << 'x' << r.consumers << " status=" << r.status << "\n";
      return 1;
    }
  }
  return 0;
}

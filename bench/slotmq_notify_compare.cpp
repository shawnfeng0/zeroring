#include "zeroring/queue/mpmc_slot_ring.h"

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
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct BenchOptions {
  size_t messages_per_producer = 40000;
  size_t sample_stride = 64;
  std::vector<size_t> reserve_sizes{2, 4, 8};
  std::vector<size_t> capacities{32, 64, 128};
  std::vector<std::pair<size_t, size_t>> configs{{4, 4}, {8, 8}};
  bool compare_notify_off = true;
};

struct CaseResult {
  std::string mode;
  size_t reserve_size{};
  size_t capacity{};
  size_t producers{};
  size_t consumers{};
  size_t total_messages{};
  double throughput_mps{};
  double p50_us{std::numeric_limits<double>::quiet_NaN()};
  double p99_us{std::numeric_limits<double>::quiet_NaN()};
};

template <size_t PayloadBytes>
struct BenchMessage {
  static_assert(PayloadBytes >= 16, "Payload must be at least 16 bytes");

  uint64_t sequence{};
  uint64_t send_ns{};
  std::array<uint8_t, PayloadBytes - 16> payload{};
};

uint64_t NowNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count());
}

double PercentileUs(std::vector<uint64_t> samples_ns, const double p) {
  if (samples_ns.empty()) return std::numeric_limits<double>::quiet_NaN();
  const auto idx = static_cast<size_t>((p / 100.0) * static_cast<double>(samples_ns.size() - 1));
  std::nth_element(samples_ns.begin(), samples_ns.begin() + static_cast<std::ptrdiff_t>(idx), samples_ns.end());
  return static_cast<double>(samples_ns[idx]) / 1000.0;
}

void MergeSamples(const std::vector<std::vector<uint64_t>>& local_samples, std::vector<uint64_t>* merged) {
  size_t total = 0;
  for (const auto& samples : local_samples) total += samples.size();
  merged->clear();
  merged->reserve(total);
  for (const auto& samples : local_samples) {
    merged->insert(merged->end(), samples.begin(), samples.end());
  }
}

std::vector<size_t> ParseSizeList(const std::string& raw) {
  std::vector<size_t> values;
  size_t start = 0;
  while (start < raw.size()) {
    const auto comma = raw.find(',', start);
    const auto token = raw.substr(start, comma == std::string::npos ? std::string::npos : comma - start);
    if (!token.empty()) {
      values.push_back(static_cast<size_t>(std::stoull(token)));
    }
    if (comma == std::string::npos) break;
    start = comma + 1;
  }
  return values;
}

std::vector<std::pair<size_t, size_t>> ParseConfigs(const std::string& raw) {
  std::vector<std::pair<size_t, size_t>> configs;
  size_t start = 0;
  while (start < raw.size()) {
    const auto comma = raw.find(',', start);
    const auto token = raw.substr(start, comma == std::string::npos ? std::string::npos : comma - start);
    if (!token.empty()) {
      const auto x = token.find('x');
      if (x == std::string::npos) {
        throw std::invalid_argument("invalid config token: " + token);
      }
      configs.emplace_back(static_cast<size_t>(std::stoull(token.substr(0, x))),
                           static_cast<size_t>(std::stoull(token.substr(x + 1))));
    }
    if (comma == std::string::npos) break;
    start = comma + 1;
  }
  return configs;
}

BenchOptions ParseArgs(const int argc, char** argv, std::string* csv_out) {
  BenchOptions opt;
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg.rfind("--messages=", 0) == 0) {
      opt.messages_per_producer = static_cast<size_t>(std::stoull(arg.substr(std::string("--messages=").size())));
    } else if (arg.rfind("--sample-stride=", 0) == 0) {
      opt.sample_stride = static_cast<size_t>(std::stoull(arg.substr(std::string("--sample-stride=").size())));
      if (opt.sample_stride == 0) opt.sample_stride = 1;
    } else if (arg.rfind("--reserve-sizes=", 0) == 0) {
      opt.reserve_sizes = ParseSizeList(arg.substr(std::string("--reserve-sizes=").size()));
    } else if (arg.rfind("--capacities=", 0) == 0) {
      opt.capacities = ParseSizeList(arg.substr(std::string("--capacities=").size()));
    } else if (arg.rfind("--configs=", 0) == 0) {
      opt.configs = ParseConfigs(arg.substr(std::string("--configs=").size()));
    } else if (arg == "--notify-on-only") {
      opt.compare_notify_off = false;
    } else if (arg.rfind("--csv=", 0) == 0) {
      *csv_out = arg.substr(std::string("--csv=").size());
    } else if (arg == "--help") {
      std::cout
          << "slotmq_notify_compare options:\n"
          << "  --messages=<N>          messages per producer (default: 40000)\n"
          << "  --sample-stride=<N>     sample one latency every N messages (default: 64)\n"
          << "  --reserve-sizes=a,b,c   reserve sizes to test (default: 2,4,8)\n"
          << "  --capacities=a,b,c      queue capacities to test (default: 32,64,128)\n"
          << "  --configs=PxC,...       producer x consumer configs (default: 4x4,8x8)\n"
          << "  --notify-on-only        skip notify_off control cases\n"
          << "  --csv=<path>            optional csv output path\n";
      std::exit(0);
    }
  }
  return opt;
}

template <typename Message>
CaseResult RunCase(const BenchOptions& opt,
                   const size_t reserve_size,
                   const size_t capacity,
                   const std::pair<size_t, size_t> config,
                   const bool enable_notify) {
  using Queue = zeroring::mpmc::SlotMq<Message>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  CaseResult result;
  result.mode = enable_notify ? "notify_on" : "notify_off";
  result.reserve_size = reserve_size;
  result.capacity = capacity;
  result.producers = config.first;
  result.consumers = config.second;
  result.total_messages = config.first * opt.messages_per_producer;

  const auto queue = Queue::CreateWithPayload(capacity, reserve_size, enable_notify, true);
  std::atomic<uint64_t> consumed{0};
  std::atomic<size_t> active_producers{config.first};
  std::vector<std::vector<uint64_t>> local_samples(config.second);

  const auto start_time = Clock::now();

  std::vector<std::thread> producers;
  producers.reserve(config.first);
  for (size_t producer_id = 0; producer_id < config.first; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      Producer producer(queue);
      size_t produced = 0;
      while (produced < opt.messages_per_producer) {
        const auto remaining = opt.messages_per_producer - produced;
        const auto claim = std::min(reserve_size, remaining);
        auto reservation = producer.ReserveOrWait(claim);
        const auto real_size = std::min(claim, reservation.capacity);
        for (size_t i = 0; i < real_size; ++i) {
          auto& msg = reservation.data[i];
          msg.sequence = producer_id * opt.messages_per_producer + produced + i;
          msg.send_ns = NowNs();
          if constexpr (sizeof(msg.payload) > 0) {
            msg.payload[0] = static_cast<uint8_t>(producer_id);
          }
        }
        producer.Commit(reservation, real_size);
        produced += real_size;
      }
      producer.Flush();
      active_producers.fetch_sub(1, std::memory_order_release);
    });
  }

  std::vector<std::thread> consumers;
  consumers.reserve(config.second);
  for (size_t consumer_id = 0; consumer_id < config.second; ++consumer_id) {
    consumers.emplace_back([&, consumer_id] {
      Consumer consumer(queue);
      auto& samples = local_samples[consumer_id];
      while (true) {
        auto batch = consumer.ReadOrWait(std::chrono::milliseconds(50), [&] {
          return active_producers.load(std::memory_order_acquire) == 0 &&
                 consumed.load(std::memory_order_acquire) >= result.total_messages;
        });
        if (!batch) {
          if (active_producers.load(std::memory_order_acquire) == 0 &&
              consumed.load(std::memory_order_acquire) >= result.total_messages) {
            break;
          }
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
        consumer.Release(batch);
      }
    });
  }

  for (auto& producer : producers) producer.join();
  queue->Notify();
  for (auto& consumer : consumers) consumer.join();

  const auto elapsed_s = std::chrono::duration<double>(Clock::now() - start_time).count();
  result.throughput_mps = static_cast<double>(result.total_messages) / elapsed_s;

  std::vector<uint64_t> merged_samples;
  MergeSamples(local_samples, &merged_samples);
  result.p50_us = PercentileUs(merged_samples, 50.0);
  result.p99_us = PercentileUs(merged_samples, 99.0);
  return result;
}

void PrintCsv(std::ostream& os, const std::vector<CaseResult>& results) {
  os << "mode,reserve_size,capacity,producers,consumers,total_messages,throughput_mps,p50_us,p99_us\n";
  os << std::fixed << std::setprecision(2);
  for (const auto& r : results) {
    os << r.mode << ',' << r.reserve_size << ',' << r.capacity << ',' << r.producers << ',' << r.consumers << ','
       << r.total_messages << ',' << r.throughput_mps << ',' << r.p50_us << ',' << r.p99_us << '\n';
  }
}

}  // namespace

int main(int argc, char** argv) {
  std::string csv_out;
  const auto opt = ParseArgs(argc, argv, &csv_out);
  using Message = BenchMessage<64>;

  std::vector<CaseResult> results;
  const size_t mode_count = opt.compare_notify_off ? 2 : 1;
  results.reserve(opt.reserve_sizes.size() * opt.capacities.size() * opt.configs.size() * mode_count);

  for (const auto reserve_size : opt.reserve_sizes) {
    for (const auto capacity : opt.capacities) {
      for (const auto& config : opt.configs) {
        results.push_back(RunCase<Message>(opt, reserve_size, capacity, config, true));
        if (opt.compare_notify_off) {
          results.push_back(RunCase<Message>(opt, reserve_size, capacity, config, false));
        }
      }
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

  return 0;
}


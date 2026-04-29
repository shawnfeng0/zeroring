#include "zeroring/queue/mpmc_slot_ring.h"
#include "zeroring/queue/mpmc_varslot_ring.h"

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
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct BenchOptions {
  size_t messages_per_producer = 40000;
  size_t queue_capacity = 8192;
  size_t sample_stride = 32;
  std::string config_filter;
};

struct CaseConfig {
  size_t producers;
  size_t consumers;
};

struct CaseResult {
  std::string queue_name;
  size_t payload_bytes{};
  size_t producers{};
  size_t consumers{};
  size_t messages_per_producer{};
  size_t total_messages{};
  size_t total_bytes{};
  double throughput_rps{};
  double throughput_mib_s{};
  double p50_us{std::numeric_limits<double>::quiet_NaN()};
  double p99_us{std::numeric_limits<double>::quiet_NaN()};
  std::string status{"OK"};
};

template <size_t PayloadBytes>
struct LogRecord {
  static_assert(PayloadBytes >= 64, "LogRecord payload must be at least 64 bytes");
  static_assert(PayloadBytes >= 24, "LogRecord payload must fit the header");

  uint64_t sequence{};
  uint64_t send_ns{};
  uint32_t producer_id{};
  uint32_t logical_size{PayloadBytes};
  std::array<uint8_t, PayloadBytes - 24> payload{};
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

void MergeSamples(const std::vector<std::vector<uint64_t>> &local_samples, std::vector<uint64_t> *merged) {
  size_t total = 0;
  for (const auto &samples : local_samples) total += samples.size();
  merged->clear();
  merged->reserve(total);
  for (const auto &samples : local_samples) {
    merged->insert(merged->end(), samples.begin(), samples.end());
  }
}

template <typename Queue>
struct QueueFactory;

template <typename Message>
struct QueueFactory<zeroring::mpmc::SlotMq<Message>> {
  using Queue = zeroring::mpmc::SlotMq<Message>;

  static std::shared_ptr<Queue> Create(const BenchOptions &opt) {
    return Queue::Create(opt.queue_capacity, false);
  }
};

template <typename Message>
struct QueueFactory<zeroring::mpmc::VarSlotMq<Message>> {
  using Queue = zeroring::mpmc::VarSlotMq<Message>;

  static std::shared_ptr<Queue> Create(const BenchOptions &opt) {
    return Queue::CreateWithLayout(opt.queue_capacity, opt.queue_capacity, false, true);
  }
};

template <typename Queue, size_t PayloadBytes>
CaseResult RunCase(const BenchOptions &opt, const CaseConfig cfg, const std::string &queue_name) {
  using Message = LogRecord<PayloadBytes>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  CaseResult result;
  result.queue_name = queue_name;
  result.payload_bytes = PayloadBytes;
  result.producers = cfg.producers;
  result.consumers = cfg.consumers;
  result.messages_per_producer = opt.messages_per_producer;
  result.total_messages = cfg.producers * opt.messages_per_producer;
  result.total_bytes = result.total_messages * PayloadBytes;

  const auto queue = QueueFactory<Queue>::Create(opt);
  std::atomic<uint64_t> consumed{0};
  std::atomic<uint64_t> payload_checksum{0};
  std::atomic<size_t> active_producers{cfg.producers};
  std::vector<std::vector<uint64_t>> local_samples(cfg.consumers);

  const auto start_time = Clock::now();

  std::vector<std::thread> producers;
  producers.reserve(cfg.producers);
  for (size_t producer_id = 0; producer_id < cfg.producers; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      Producer producer(queue);
      for (size_t i = 0; i < opt.messages_per_producer; ++i) {
        auto reservation = producer.ReserveOrWait(1);
        auto &record = reservation.data[0];
        record.sequence = producer_id * opt.messages_per_producer + i;
        record.send_ns = NowNs();
        record.producer_id = static_cast<uint32_t>(producer_id);
        record.logical_size = static_cast<uint32_t>(PayloadBytes);
        record.payload.fill(static_cast<uint8_t>((producer_id * 17 + i) & 0xFF));
        producer.Commit(reservation, 1);
      }
      producer.Flush();
      active_producers.fetch_sub(1, std::memory_order_release);
    });
  }

  std::vector<std::thread> consumers;
  consumers.reserve(cfg.consumers);
  for (size_t consumer_id = 0; consumer_id < cfg.consumers; ++consumer_id) {
    consumers.emplace_back([&, consumer_id] {
      Consumer consumer(queue);
      auto &samples = local_samples[consumer_id];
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
            payload_checksum.fetch_add(packet.data[i].payload[0], std::memory_order_relaxed);
            if ((processed % opt.sample_stride) == 0) {
              samples.push_back(now_ns - packet.data[i].send_ns);
            }
          }
        }

        consumer.Release(batch);
      }
    });
  }

  for (auto &t : producers) t.join();
  queue->Notify();
  for (auto &t : consumers) t.join();

  const auto elapsed_s = std::chrono::duration<double>(Clock::now() - start_time).count();
  const auto consumed_total = consumed.load(std::memory_order_relaxed);
  if (consumed_total != result.total_messages) {
    result.status = "FAIL_COUNT_MISMATCH";
    return result;
  }

  if (payload_checksum.load(std::memory_order_relaxed) == 0) {
    payload_checksum.fetch_add(1, std::memory_order_relaxed);
  }

  result.throughput_rps = static_cast<double>(result.total_messages) / elapsed_s;
  result.throughput_mib_s = (static_cast<double>(result.total_bytes) / (1024.0 * 1024.0)) / elapsed_s;

  std::vector<uint64_t> merged_samples;
  MergeSamples(local_samples, &merged_samples);
  result.p50_us = PercentileUs(merged_samples, 50.0);
  result.p99_us = PercentileUs(merged_samples, 99.0);
  return result;
}

void PrintCsv(std::ostream &os, const std::vector<CaseResult> &results) {
  os << "queue,payload_bytes,producers,consumers,messages_per_producer,total_messages,total_bytes,throughput_rps,throughput_mib_s,p50_us,p99_us,status\n";
  os << std::fixed << std::setprecision(2);
  for (const auto &r : results) {
    os << r.queue_name << ',' << r.payload_bytes << ',' << r.producers << ',' << r.consumers << ','
       << r.messages_per_producer << ',' << r.total_messages << ',' << r.total_bytes << ',' << r.throughput_rps << ','
       << r.throughput_mib_s << ',' << r.p50_us << ',' << r.p99_us << ',' << r.status << '\n';
  }
}

std::vector<CaseConfig> BuildConfigs(const BenchOptions &opt) {
  if (opt.config_filter.empty()) {
    return {{4, 1}, {8, 1}, {8, 2}, {16, 1}};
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

BenchOptions ParseArgs(const int argc, char **argv, std::string *csv_out) {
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
    } else if (arg.rfind("--configs=", 0) == 0) {
      opt.config_filter = arg.substr(std::string("--configs=").size());
    } else if (arg.rfind("--csv=", 0) == 0) {
      *csv_out = arg.substr(std::string("--csv=").size());
    } else if (arg == "--help") {
      std::cout << "logging_compare options:\n"
                << "  --messages=<N>      messages per producer (default: 40000)\n"
                << "  --capacity=<N>      queue slot capacity / descriptor count (default: 8192)\n"
                << "  --sample-stride=<N> sample one latency every N messages (default: 32)\n"
                << "  --configs=<PxC,...> benchmark configs, e.g. 4x1,8x2\n"
                << "  --csv=<path>        optional csv output path\n";
      std::exit(0);
    }
  }
  return opt;
}

}  // namespace

int main(int argc, char **argv) {
  std::string csv_out;
  const auto opt = ParseArgs(argc, argv, &csv_out);
  const auto configs = BuildConfigs(opt);

  std::vector<CaseResult> results;
  results.reserve(configs.size() * 3 * 2);

  for (const auto cfg : configs) {
    results.push_back(RunCase<zeroring::mpmc::SlotMq<LogRecord<64>>, 64>(opt, cfg, "slotmq"));
    results.push_back(RunCase<zeroring::mpmc::VarSlotMq<LogRecord<64>>, 64>(opt, cfg, "varslotmq"));

    results.push_back(RunCase<zeroring::mpmc::SlotMq<LogRecord<128>>, 128>(opt, cfg, "slotmq"));
    results.push_back(RunCase<zeroring::mpmc::VarSlotMq<LogRecord<128>>, 128>(opt, cfg, "varslotmq"));

    results.push_back(RunCase<zeroring::mpmc::SlotMq<LogRecord<256>>, 256>(opt, cfg, "slotmq"));
    results.push_back(RunCase<zeroring::mpmc::VarSlotMq<LogRecord<256>>, 256>(opt, cfg, "varslotmq"));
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

  for (const auto &r : results) {
    if (r.status != "OK") {
      std::cerr << "Benchmark encountered failure case: queue=" << r.queue_name << " payload=" << r.payload_bytes
                << " cfg=" << r.producers << 'x' << r.consumers << " status=" << r.status << "\n";
      return 1;
    }
  }
  return 0;
}


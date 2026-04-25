#include "zeroring/queue/mpmc_ring.h"
#include "zeroring/queue/spsc_ring.h"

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
  size_t messages_per_producer = 100000;
  size_t queue_capacity = 65536;
  size_t sample_stride = 64;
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
  double throughput_mps{};
  double p50_us{std::numeric_limits<double>::quiet_NaN()};
  double p99_us{std::numeric_limits<double>::quiet_NaN()};
  bool skipped{};
  std::string status{"OK"};
};

template <size_t PayloadBytes>
struct BenchMessage {
  static_assert(PayloadBytes >= 16, "Payload must be at least 16 bytes for timestamps");

  uint64_t sequence{};
  uint64_t send_ns{};
  std::array<uint8_t, PayloadBytes - 16> payload{};
};

uint64_t NowNs() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count());
}

double PercentileUs(std::vector<uint64_t> samples_ns, const double p) {
  if (samples_ns.empty()) return std::numeric_limits<double>::quiet_NaN();

  const auto idx = static_cast<size_t>((p / 100.0) * static_cast<double>(samples_ns.size() - 1));
  std::nth_element(samples_ns.begin(), samples_ns.begin() + static_cast<std::ptrdiff_t>(idx), samples_ns.end());
  return static_cast<double>(samples_ns[idx]) / 1000.0;
}

void MergeSamples(const std::vector<std::vector<uint64_t>>& local_samples, std::vector<uint64_t>* merged) {
  size_t total = 0;
  for (const auto& s : local_samples) total += s.size();
  merged->clear();
  merged->reserve(total);
  for (const auto& s : local_samples) {
    merged->insert(merged->end(), s.begin(), s.end());
  }
}

template <typename QueueType, size_t PayloadBytes>
CaseResult RunOne(const std::string& queue_name, const CaseConfig& cfg, const BenchOptions& opt, const bool valid_config) {
  using Message = BenchMessage<PayloadBytes>;

  CaseResult result;
  result.queue_name = queue_name;
  result.payload_bytes = PayloadBytes;
  result.producers = cfg.producers;
  result.consumers = cfg.consumers;
  result.messages_per_producer = opt.messages_per_producer;
  result.total_messages = cfg.producers * opt.messages_per_producer;

  if (!valid_config) {
    result.skipped = true;
    result.status = "SKIP_UNSUPPORTED_CONFIG";
    return result;
  }

  auto queue = QueueType::Create(opt.queue_capacity);
  std::atomic<uint64_t> consumed{0};
  std::atomic<size_t> active_producers{cfg.producers};

  std::vector<std::vector<uint64_t>> local_samples(cfg.consumers);

  const auto start_time = Clock::now();

  std::vector<std::thread> producers;
  producers.reserve(cfg.producers);
  for (size_t producer_id = 0; producer_id < cfg.producers; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      typename QueueType::Producer producer(queue);
      for (size_t i = 0; i < opt.messages_per_producer; ++i) {
        auto reservation = producer.ReserveOrWait(1);
        auto& msg = reservation.data[0];
        msg.sequence = producer_id * opt.messages_per_producer + i;
        msg.send_ns = NowNs();
        if constexpr (PayloadBytes > 16) {
          msg.payload[0] = static_cast<uint8_t>(producer_id & 0xFF);
        }
        producer.Commit(reservation, 1);
      }
      producer.Flush();
      active_producers.fetch_sub(1, std::memory_order_release);
      queue->Notify();
    });
  }

  std::vector<std::thread> consumers;
  consumers.reserve(cfg.consumers);
  for (size_t consumer_id = 0; consumer_id < cfg.consumers; ++consumer_id) {
    consumers.emplace_back([&, consumer_id] {
      typename QueueType::Consumer consumer(queue);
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

  for (auto& t : producers) t.join();
  queue->Notify();
  for (auto& t : consumers) t.join();

  const auto end_time = Clock::now();
  const auto elapsed_s = std::chrono::duration<double>(end_time - start_time).count();

  const auto consumed_total = consumed.load(std::memory_order_relaxed);
  if (consumed_total != result.total_messages) {
    result.status = "FAIL_COUNT_MISMATCH";
    result.throughput_mps = 0.0;
    return result;
  }

  result.throughput_mps = static_cast<double>(result.total_messages) / elapsed_s;

  std::vector<uint64_t> merged_samples;
  MergeSamples(local_samples, &merged_samples);
  result.p50_us = PercentileUs(merged_samples, 50.0);
  result.p99_us = PercentileUs(merged_samples, 99.0);
  return result;
}

template <size_t PayloadBytes>
void RunMatrixForPayload(const BenchOptions& opt, std::vector<CaseResult>* out_results) {
  const std::array<CaseConfig, 3> configs{{
      {1, 1},
      {4, 1},
      {4, 4},
  }};

  for (const auto& cfg : configs) {
    out_results->push_back(RunOne<zeroring::spsc::Mq<BenchMessage<PayloadBytes>>, PayloadBytes>(
        "spsc", cfg, opt, cfg.producers == 1 && cfg.consumers == 1));


    out_results->push_back(RunOne<zeroring::mpmc::Mq<BenchMessage<PayloadBytes>>, PayloadBytes>(
        "mpmc", cfg, opt, true));
  }
}

void PrintCsv(std::ostream& os, const std::vector<CaseResult>& results) {
  os << "queue,payload_bytes,producers,consumers,messages_per_producer,total_messages,throughput_mps,p50_us,p99_us,status\n";
  os << std::fixed << std::setprecision(2);
  for (const auto& r : results) {
    os << r.queue_name << ',' << r.payload_bytes << ',' << r.producers << ',' << r.consumers << ',' << r.messages_per_producer
       << ',' << r.total_messages << ',' << r.throughput_mps << ',' << r.p50_us << ',' << r.p99_us << ',' << r.status << '\n';
  }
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
    } else if (arg.rfind("--csv=", 0) == 0) {
      *csv_out = arg.substr(std::string("--csv=").size());
    } else if (arg == "--help") {
      std::cout << "zeroring_bench options:\n"
                << "  --messages=<N>        messages produced per producer thread (default: 100000)\n"
                << "  --capacity=<N>        queue capacity in elements (default: 65536)\n"
                << "  --sample-stride=<N>   sample one latency every N messages (default: 64)\n"
                << "  --csv=<path>          optional csv output file\n";
      std::exit(0);
    }
  }
  return opt;
}

}  // namespace

int main(int argc, char** argv) {
  std::string csv_out;
  const auto opt = ParseArgs(argc, argv, &csv_out);

  std::vector<CaseResult> results;
  results.reserve(27);

  RunMatrixForPayload<16>(opt, &results);
  RunMatrixForPayload<64>(opt, &results);
  RunMatrixForPayload<256>(opt, &results);

  std::cout << "Benchmark matrix completed.\n";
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
    if (r.status != "OK" && r.status != "SKIP_UNSUPPORTED_CONFIG") {
      std::cerr << "Benchmark encountered failure case: " << r.queue_name << " payload=" << r.payload_bytes << " cfg="
                << r.producers << "x" << r.consumers << " status=" << r.status << "\n";
      return 1;
    }
  }

  return 0;
}


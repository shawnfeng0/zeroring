#include "zeroring/queue/mpmc_slot_ring.h"
#include "zeroring/queue/mpmc_varslot_ring.h"
#include "zeroring/queue/mpmc_varslot_ring_v2.h"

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
  size_t messages_per_producer = 120000;
  size_t queue_capacity = 65536;
  size_t sample_stride = 32;
  size_t reserve_min = 0;
  size_t reserve_max = 0;
  size_t reserve_step = 1;
  std::string config_filter;
};

struct CaseConfig {
  size_t producers;
  size_t consumers;
};

struct CaseResult {
  std::string queue_name;
  size_t reserve_size{};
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

void MergeSamples(const std::vector<std::vector<uint64_t>> &local_samples, std::vector<uint64_t> *merged) {
  size_t total = 0;
  for (const auto &samples : local_samples) total += samples.size();
  merged->clear();
  merged->reserve(total);
  for (const auto &samples : local_samples) {
    merged->insert(merged->end(), samples.begin(), samples.end());
  }
}

template <typename Queue, bool IsSlot>
struct QueueRunner;

template <typename Message>
struct QueueRunner<zeroring::mpmc::SlotMq<Message>, true> {
  using Queue = zeroring::mpmc::SlotMq<Message>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  static std::shared_ptr<Queue> Create(const BenchOptions &opt, const size_t reserve_size) {
    return Queue::CreateWithPayload(opt.queue_capacity, reserve_size, false, true);
  }

  static size_t RealSize(const typename Queue::Reservation &reservation, const size_t claim) {
    return std::min(claim, reservation.capacity);
  }
};

template <typename Message>
struct QueueRunner<zeroring::mpmc::VarSlotMq<Message>, false> {
  using Queue = zeroring::mpmc::VarSlotMq<Message>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  static std::shared_ptr<Queue> Create(const BenchOptions &opt, const size_t) {
    // Keep payload capacity equal to SlotMq capacity for apples-to-apples payload budget.
    return Queue::CreateWithLayout(opt.queue_capacity, opt.queue_capacity, false, true);
  }

  static size_t RealSize(const typename Queue::Reservation &reservation, const size_t claim) {
    return std::min(claim, reservation.capacity);
  }
};

template <typename Message>
struct QueueRunner<zeroring::mpmc::VarSlotMqV2<Message>, false> {
  using Queue = zeroring::mpmc::VarSlotMqV2<Message>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  static std::shared_ptr<Queue> Create(const BenchOptions &opt, const size_t) {
    // Convert V1-style payload capacity into a V2 total budget so effective
    // payload room is comparable across varslotmq and varslotmq_v2.
    const size_t meta_elements = (opt.queue_capacity * Queue::kMetaBytesPerDescriptor + sizeof(Message) - 1) / sizeof(Message);
    return Queue::Create(opt.queue_capacity + meta_elements, false, true);
  }

  static size_t RealSize(const typename Queue::Reservation &reservation, const size_t claim) {
    return std::min(claim, reservation.capacity);
  }
};

template <typename Queue, bool IsSlot, typename Message>
CaseResult RunCase(const BenchOptions &opt, const CaseConfig cfg, const size_t reserve_size, const std::string &queue_name) {
  using Runner = QueueRunner<Queue, IsSlot>;
  using Producer = typename Runner::Producer;
  using Consumer = typename Runner::Consumer;

  CaseResult result;
  result.queue_name = queue_name;
  result.reserve_size = reserve_size;
  result.producers = cfg.producers;
  result.consumers = cfg.consumers;
  result.total_messages = cfg.producers * opt.messages_per_producer;

  const auto queue = Runner::Create(opt, reserve_size);
  std::atomic<uint64_t> consumed{0};
  std::atomic<size_t> active_producers{cfg.producers};

  std::vector<std::vector<uint64_t>> local_samples(cfg.consumers);

  const auto start_time = Clock::now();

  std::vector<std::thread> producers;
  producers.reserve(cfg.producers);
  for (size_t producer_id = 0; producer_id < cfg.producers; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      Producer producer(queue);
      size_t produced = 0;
      while (produced < opt.messages_per_producer) {
        const auto remaining = opt.messages_per_producer - produced;
        const auto claim = std::min(reserve_size, remaining);
        auto reservation = producer.ReserveOrWait(claim);
        const auto real_size = Runner::RealSize(reservation, claim);
        for (size_t i = 0; i < real_size; ++i) {
          auto &msg = reservation.data[i];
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
  result.throughput_mps = static_cast<double>(result.total_messages) / elapsed_s;

  std::vector<uint64_t> merged_samples;
  MergeSamples(local_samples, &merged_samples);
  result.p50_us = PercentileUs(merged_samples, 50.0);
  result.p99_us = PercentileUs(merged_samples, 99.0);
  return result;
}

void PrintCsv(std::ostream &os, const std::vector<CaseResult> &results) {
  os << "queue,reserve_size,producers,consumers,total_messages,throughput_mps,p50_us,p99_us\n";
  os << std::fixed << std::setprecision(2);
  for (const auto &r : results) {
    os << r.queue_name << ',' << r.reserve_size << ',' << r.producers << ',' << r.consumers << ',' << r.total_messages << ','
       << r.throughput_mps << ',' << r.p50_us << ',' << r.p99_us << '\n';
  }
}

std::vector<size_t> BuildReserveSizes(const BenchOptions &opt) {
  if (opt.reserve_min != 0 && opt.reserve_max != 0) {
    std::vector<size_t> sizes;
    sizes.reserve(((opt.reserve_max - opt.reserve_min) / std::max<size_t>(1, opt.reserve_step)) + 1);
    for (size_t size = opt.reserve_min; size <= opt.reserve_max; size += std::max<size_t>(1, opt.reserve_step)) {
      sizes.push_back(size);
      if (size > opt.reserve_max - std::max<size_t>(1, opt.reserve_step)) {
        break;
      }
    }
    return sizes;
  }

  return {1, 2, 4, 8, 16, 32, 64, 128};
}

std::vector<CaseConfig> BuildConfigs(const BenchOptions &opt) {
  if (opt.config_filter.empty()) {
    return {{4, 1}, {4, 4}, {8, 1}, {8, 8}};
  }

  std::vector<CaseConfig> configs;
  std::stringstream ss(opt.config_filter);
  std::string token;
  while (std::getline(ss, token, ',')) {
    const auto pos = token.find('x');
    if (pos == std::string::npos) {
      std::cerr << "Invalid config token: " << token << " (expected PxC, e.g. 8x8)\n";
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
    } else if (arg.rfind("--reserve-min=", 0) == 0) {
      opt.reserve_min = static_cast<size_t>(std::stoull(arg.substr(std::string("--reserve-min=").size())));
    } else if (arg.rfind("--reserve-max=", 0) == 0) {
      opt.reserve_max = static_cast<size_t>(std::stoull(arg.substr(std::string("--reserve-max=").size())));
    } else if (arg.rfind("--reserve-step=", 0) == 0) {
      opt.reserve_step = static_cast<size_t>(std::stoull(arg.substr(std::string("--reserve-step=").size())));
      if (opt.reserve_step == 0) opt.reserve_step = 1;
    } else if (arg.rfind("--configs=", 0) == 0) {
      opt.config_filter = arg.substr(std::string("--configs=").size());
    } else if (arg.rfind("--csv=", 0) == 0) {
      *csv_out = arg.substr(std::string("--csv=").size());
    } else if (arg == "--help") {
      std::cout << "varslot_compare options:\n"
                << "  --messages=<N>      messages per producer (default: 120000)\n"
                << "  --capacity=<N>      queue capacity in payload elements (default: 65536)\n"
                << "  --sample-stride=<N> sample one latency every N messages (default: 32)\n"
                << "  --reserve-min=<N>   minimum reserve size for linear sweep\n"
                << "  --reserve-max=<N>   maximum reserve size for linear sweep\n"
                << "  --reserve-step=<N>  reserve size step for linear sweep (default: 1)\n"
                << "  --configs=<PxC,...> benchmark configs, e.g. 4x1,8x8\n"
                << "  --csv=<path>        optional csv output path\n";
      std::exit(0);
    }
  }

  if ((opt.reserve_min == 0) != (opt.reserve_max == 0)) {
    std::cerr << "--reserve-min and --reserve-max must be provided together\n";
    std::exit(2);
  }
  if (opt.reserve_min != 0 && opt.reserve_min > opt.reserve_max) {
    std::cerr << "--reserve-min must be <= --reserve-max\n";
    std::exit(2);
  }
  return opt;
}

}  // namespace

int main(int argc, char **argv) {
  std::string csv_out;
  const auto opt = ParseArgs(argc, argv, &csv_out);

  using Message = BenchMessage<64>;
  const auto reserve_sizes = BuildReserveSizes(opt);
  const auto configs = BuildConfigs(opt);

  std::vector<CaseResult> results;
  results.reserve(reserve_sizes.size() * configs.size() * 3);

  for (const auto reserve_size : reserve_sizes) {
    for (const auto cfg : configs) {
      results.push_back(RunCase<zeroring::mpmc::SlotMq<Message>, true, Message>(opt, cfg, reserve_size, "slotmq"));
      results.push_back(RunCase<zeroring::mpmc::VarSlotMq<Message>, false, Message>(opt, cfg, reserve_size, "varslotmq"));
      results.push_back(RunCase<zeroring::mpmc::VarSlotMqV2<Message>, false, Message>(opt, cfg, reserve_size, "varslotmq_v2"));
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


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
using Word = uint64_t;

constexpr size_t kWordBytes = sizeof(Word);
constexpr size_t kHeaderWords = 3;
constexpr size_t kMaxMessageBytes = 1024;
constexpr size_t kMaxMessageWords = kMaxMessageBytes / kWordBytes;
const std::array<size_t, 3> kMessageBytesPattern{{64, 128, 256}};

enum class DistributionMode {
  kRepeat,
  kRandomWeighted,
};

struct MessageDistribution {
  DistributionMode mode{DistributionMode::kRepeat};
  std::vector<size_t> sizes{kMessageBytesPattern.begin(), kMessageBytesPattern.end()};
  std::vector<size_t> weights{kMessageBytesPattern.size(), 1};
  std::string label{"64-128-256-repeat"};
  size_t max_bytes{kMessageBytesPattern.back()};
};

struct BenchOptions {
  size_t messages_per_producer = 25000;
  size_t queue_capacity = 8192;
  size_t sample_stride = 32;
  std::string config_filter;
  MessageDistribution distribution;
};

struct CaseConfig {
  size_t producers;
  size_t consumers;
};

struct CaseResult {
  std::string queue_name;
  std::string pattern_name{"64-128-256-repeat"};
  size_t producers{};
  size_t consumers{};
  size_t messages_per_producer{};
  size_t total_messages{};
  size_t total_logical_bytes{};
  size_t total_reserved_bytes{};
  double throughput_msgs_s{};
  double throughput_logical_mib_s{};
  double throughput_reserved_mib_s{};
  double p50_us{std::numeric_limits<double>::quiet_NaN()};
  double p99_us{std::numeric_limits<double>::quiet_NaN()};
  std::string status{"OK"};
};

template <size_t SlotBytes>
struct FixedSlotRecord {
  static_assert(SlotBytes % kWordBytes == 0, "Slot size must stay word-aligned");
  std::array<Word, SlotBytes / kWordBytes> words{};
};

std::vector<size_t> ParseSizeList(const std::string &text, const char *flag_name) {
  std::vector<size_t> values;
  std::stringstream ss(text);
  std::string token;
  while (std::getline(ss, token, ',')) {
    if (token.empty()) {
      continue;
    }
    const auto value = static_cast<size_t>(std::stoull(token));
    if (value == 0 || (value % kWordBytes) != 0 || value > kMaxMessageBytes) {
      std::cerr << flag_name << " expects comma-separated byte sizes in (0, " << kMaxMessageBytes
                << "] and aligned to " << kWordBytes << " bytes\n";
      std::exit(2);
    }
    values.push_back(value);
  }
  if (values.empty()) {
    std::cerr << flag_name << " must contain at least one size\n";
    std::exit(2);
  }
  return values;
}

std::vector<size_t> ParseWeightList(const std::string &text) {
  std::vector<size_t> values;
  std::stringstream ss(text);
  std::string token;
  while (std::getline(ss, token, ',')) {
    if (token.empty()) {
      continue;
    }
    const auto value = static_cast<size_t>(std::stoull(token));
    if (value == 0) {
      std::cerr << "--weights must contain positive integers\n";
      std::exit(2);
    }
    values.push_back(value);
  }
  if (values.empty()) {
    std::cerr << "--weights must contain at least one value\n";
    std::exit(2);
  }
  return values;
}

std::string JoinValues(const std::vector<size_t> &values, const char *separator) {
  std::ostringstream os;
  for (size_t i = 0; i < values.size(); ++i) {
    if (i != 0) {
      os << separator;
    }
    os << values[i];
  }
  return os.str();
}

uint64_t Mix64(uint64_t x) {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30U)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27U)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31U);
}

void ValidateDistribution(MessageDistribution *distribution) {
  if (distribution->sizes.empty()) {
    std::cerr << "distribution must contain at least one message size\n";
    std::exit(2);
  }

  if (distribution->mode == DistributionMode::kRepeat) {
    distribution->weights.assign(distribution->sizes.size(), 1);
    distribution->max_bytes = *std::max_element(distribution->sizes.begin(), distribution->sizes.end());
    distribution->label = JoinValues(distribution->sizes, "-") + "-repeat";
    return;
  }

  if (distribution->weights.size() != distribution->sizes.size()) {
    std::cerr << "--weights count must match --sizes count for random distribution\n";
    std::exit(2);
  }

  size_t weight_sum = 0;
  for (const auto weight : distribution->weights) {
    weight_sum += weight;
  }
  if (weight_sum == 0) {
    std::cerr << "--weights must sum to a positive value\n";
    std::exit(2);
  }

  distribution->max_bytes = *std::max_element(distribution->sizes.begin(), distribution->sizes.end());

  std::ostringstream label;
  label << JoinValues(distribution->sizes, "-") << "-random";
  for (size_t i = 0; i < distribution->sizes.size(); ++i) {
    label << (i == 0 ? "-" : "_") << distribution->sizes[i] << 'x' << distribution->weights[i];
  }
  distribution->label = label.str();
}

size_t PatternBytes(const MessageDistribution &distribution, const size_t producer_id, const size_t index) {
  if (distribution.mode == DistributionMode::kRepeat) {
    return distribution.sizes[(producer_id + index) % distribution.sizes.size()];
  }

  size_t weight_sum = 0;
  for (const auto weight : distribution.weights) {
    weight_sum += weight;
  }

  const auto mixed = Mix64((static_cast<uint64_t>(producer_id) << 32U) ^ static_cast<uint64_t>(index));
  size_t pick = static_cast<size_t>(mixed % weight_sum);
  for (size_t i = 0; i < distribution.sizes.size(); ++i) {
    if (pick < distribution.weights[i]) {
      return distribution.sizes[i];
    }
    pick -= distribution.weights[i];
  }

  return distribution.sizes.back();
}

size_t PatternWords(const MessageDistribution &distribution, const size_t producer_id, const size_t index) {
  return PatternBytes(distribution, producer_id, index) / kWordBytes;
}

Word PackMeta(const uint32_t producer_id, const uint32_t logical_words) {
  return (static_cast<Word>(producer_id) << 32U) | static_cast<Word>(logical_words);
}

uint32_t UnpackLogicalWords(const Word meta) {
  return static_cast<uint32_t>(meta & 0xffffffffULL);
}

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
      std::cerr << "Invalid config token: " << token << " (expected PxC, e.g. 8x2)\n";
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

template <size_t SlotBytes>
CaseResult RunSlotCaseImpl(const BenchOptions &opt, const CaseConfig cfg) {
  using Message = FixedSlotRecord<SlotBytes>;
  using Queue = zeroring::mpmc::SlotMq<Message>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  CaseResult result;
  result.queue_name = "slotmq";
  result.pattern_name = opt.distribution.label;
  result.producers = cfg.producers;
  result.consumers = cfg.consumers;
  result.messages_per_producer = opt.messages_per_producer;
  result.total_messages = cfg.producers * opt.messages_per_producer;

  const auto queue = Queue::Create(opt.queue_capacity, false);
  std::atomic<uint64_t> consumed{0};
  std::atomic<size_t> logical_bytes{0};
  std::atomic<size_t> reserved_bytes{0};
  std::atomic<uint64_t> checksum{0};
  std::atomic<int> failure_code{0};
  std::atomic<size_t> active_producers{cfg.producers};
  std::vector<std::vector<uint64_t>> local_samples(cfg.consumers);

  const auto start_time = Clock::now();

  std::vector<std::thread> producers;
  producers.reserve(cfg.producers);
  for (size_t producer_id = 0; producer_id < cfg.producers; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      Producer producer(queue);
      for (size_t i = 0; i < opt.messages_per_producer; ++i) {
        const auto logical_words = PatternWords(opt.distribution, producer_id, i);
        auto reservation = producer.ReserveOrWait(1);
        auto &record = reservation.data[0];
        record.words[0] = producer_id * opt.messages_per_producer + i;
        record.words[1] = NowNs();
        record.words[2] = PackMeta(static_cast<uint32_t>(producer_id), static_cast<uint32_t>(logical_words));
        for (size_t w = kHeaderWords; w < logical_words; ++w) {
          record.words[w] = static_cast<Word>((producer_id + 1) * 131 + i + w);
        }
        producer.Commit(reservation, 1);
        logical_bytes.fetch_add(logical_words * kWordBytes, std::memory_order_relaxed);
        reserved_bytes.fetch_add(sizeof(Message), std::memory_order_relaxed);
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
            const auto &record = packet.data[i];
            const auto logical_words = static_cast<size_t>(UnpackLogicalWords(record.words[2]));
            if (logical_words < kHeaderWords || logical_words > kMaxMessageWords) {
              failure_code.store(1, std::memory_order_relaxed);
              continue;
            }
            const auto processed = consumed.fetch_add(1, std::memory_order_relaxed) + 1;
            checksum.fetch_add(record.words[kHeaderWords], std::memory_order_relaxed);
            if ((processed % opt.sample_stride) == 0) {
              samples.push_back(NowNs() - record.words[1]);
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
  result.total_logical_bytes = logical_bytes.load(std::memory_order_relaxed);
  result.total_reserved_bytes = reserved_bytes.load(std::memory_order_relaxed);

  if (failure_code.load(std::memory_order_relaxed) != 0) {
    result.status = "FAIL_MALFORMED_PACKET";
    return result;
  }

  if (consumed.load(std::memory_order_relaxed) != result.total_messages) {
    result.status = "FAIL_COUNT_MISMATCH";
    return result;
  }

  if (checksum.load(std::memory_order_relaxed) == 0) {
    checksum.fetch_add(1, std::memory_order_relaxed);
  }

  result.throughput_msgs_s = static_cast<double>(result.total_messages) / elapsed_s;
  result.throughput_logical_mib_s = (static_cast<double>(result.total_logical_bytes) / (1024.0 * 1024.0)) / elapsed_s;
  result.throughput_reserved_mib_s = (static_cast<double>(result.total_reserved_bytes) / (1024.0 * 1024.0)) / elapsed_s;

  std::vector<uint64_t> merged_samples;
  MergeSamples(local_samples, &merged_samples);
  result.p50_us = PercentileUs(merged_samples, 50.0);
  result.p99_us = PercentileUs(merged_samples, 99.0);
  return result;
}

CaseResult RunSlotCase(const BenchOptions &opt, const CaseConfig cfg) {
  if (opt.distribution.max_bytes <= 256) {
    return RunSlotCaseImpl<256>(opt, cfg);
  }
  if (opt.distribution.max_bytes <= 512) {
    return RunSlotCaseImpl<512>(opt, cfg);
  }
  return RunSlotCaseImpl<1024>(opt, cfg);
}

CaseResult RunVarSlotCase(const BenchOptions &opt, const CaseConfig cfg) {
  using Queue = zeroring::mpmc::VarSlotMq<Word>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  CaseResult result;
  result.queue_name = "varslotmq";
  result.pattern_name = opt.distribution.label;
  result.producers = cfg.producers;
  result.consumers = cfg.consumers;
  result.messages_per_producer = opt.messages_per_producer;
  result.total_messages = cfg.producers * opt.messages_per_producer;

  const auto max_words = opt.distribution.max_bytes / kWordBytes;
  const auto queue = Queue::Create(opt.queue_capacity + + opt.queue_capacity * max_words / sizeof(unsigned long long), false, true);
  std::atomic<uint64_t> consumed{0};
  std::atomic<size_t> logical_bytes{0};
  std::atomic<size_t> reserved_bytes{0};
  std::atomic<uint64_t> checksum{0};
  std::atomic<int> failure_code{0};
  std::atomic<size_t> active_producers{cfg.producers};
  std::vector<std::vector<uint64_t>> local_samples(cfg.consumers);

  const auto start_time = Clock::now();

  std::vector<std::thread> producers;
  producers.reserve(cfg.producers);
  for (size_t producer_id = 0; producer_id < cfg.producers; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      Producer producer(queue);
      for (size_t i = 0; i < opt.messages_per_producer; ++i) {
        const auto logical_words = PatternWords(opt.distribution, producer_id, i);
        auto reservation = producer.ReserveOrWait(logical_words);
        if (!reservation || reservation.capacity < logical_words) {
          failure_code.store(2, std::memory_order_relaxed);
          break;
        }
        reservation.data[0] = producer_id * opt.messages_per_producer + i;
        reservation.data[1] = NowNs();
        reservation.data[2] = PackMeta(static_cast<uint32_t>(producer_id), static_cast<uint32_t>(logical_words));
        for (size_t w = kHeaderWords; w < logical_words; ++w) {
          reservation.data[w] = static_cast<Word>((producer_id + 1) * 131 + i + w);
        }
        producer.Commit(reservation, logical_words);
        logical_bytes.fetch_add(logical_words * kWordBytes, std::memory_order_relaxed);
        reserved_bytes.fetch_add(logical_words * kWordBytes, std::memory_order_relaxed);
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
          if (packet.size < kHeaderWords) {
            failure_code.store(1, std::memory_order_relaxed);
            continue;
          }
          const auto logical_words = static_cast<size_t>(UnpackLogicalWords(packet.data[2]));
          if (logical_words != packet.size || logical_words < kHeaderWords || logical_words > kMaxMessageWords) {
            failure_code.store(1, std::memory_order_relaxed);
            continue;
          }
          const auto processed = consumed.fetch_add(1, std::memory_order_relaxed) + 1;
          checksum.fetch_add(packet.data[kHeaderWords], std::memory_order_relaxed);
          if ((processed % opt.sample_stride) == 0) {
            samples.push_back(NowNs() - packet.data[1]);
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
  result.total_logical_bytes = logical_bytes.load(std::memory_order_relaxed);
  result.total_reserved_bytes = reserved_bytes.load(std::memory_order_relaxed);

  if (failure_code.load(std::memory_order_relaxed) == 1) {
    result.status = "FAIL_MALFORMED_PACKET";
    return result;
  }
  if (failure_code.load(std::memory_order_relaxed) == 2) {
    result.status = "FAIL_RESERVE_SHORT";
    return result;
  }
  if (consumed.load(std::memory_order_relaxed) != result.total_messages) {
    result.status = "FAIL_COUNT_MISMATCH";
    return result;
  }

  if (checksum.load(std::memory_order_relaxed) == 0) {
    checksum.fetch_add(1, std::memory_order_relaxed);
  }

  result.throughput_msgs_s = static_cast<double>(result.total_messages) / elapsed_s;
  result.throughput_logical_mib_s = (static_cast<double>(result.total_logical_bytes) / (1024.0 * 1024.0)) / elapsed_s;
  result.throughput_reserved_mib_s = (static_cast<double>(result.total_reserved_bytes) / (1024.0 * 1024.0)) / elapsed_s;

  std::vector<uint64_t> merged_samples;
  MergeSamples(local_samples, &merged_samples);
  result.p50_us = PercentileUs(merged_samples, 50.0);
  result.p99_us = PercentileUs(merged_samples, 99.0);
  return result;
}

void PrintCsv(std::ostream &os, const std::vector<CaseResult> &results) {
  os << "queue,pattern,producers,consumers,messages_per_producer,total_messages,total_logical_bytes,total_reserved_bytes,throughput_msgs_s,throughput_logical_mib_s,throughput_reserved_mib_s,p50_us,p99_us,status\n";
  os << std::fixed << std::setprecision(2);
  for (const auto &r : results) {
    os << r.queue_name << ',' << r.pattern_name << ',' << r.producers << ',' << r.consumers << ','
       << r.messages_per_producer << ',' << r.total_messages << ',' << r.total_logical_bytes << ','
       << r.total_reserved_bytes << ',' << r.throughput_msgs_s << ',' << r.throughput_logical_mib_s << ','
       << r.throughput_reserved_mib_s << ',' << r.p50_us << ',' << r.p99_us << ',' << r.status << '\n';
  }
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
    } else if (arg.rfind("--sizes=", 0) == 0) {
      opt.distribution.sizes = ParseSizeList(arg.substr(std::string("--sizes=").size()), "--sizes");
    } else if (arg.rfind("--weights=", 0) == 0) {
      opt.distribution.weights = ParseWeightList(arg.substr(std::string("--weights=").size()));
    } else if (arg == "--distribution=repeat") {
      opt.distribution.mode = DistributionMode::kRepeat;
    } else if (arg == "--distribution=random") {
      opt.distribution.mode = DistributionMode::kRandomWeighted;
    } else if (arg.rfind("--csv=", 0) == 0) {
      *csv_out = arg.substr(std::string("--csv=").size());
    } else if (arg == "--help") {
      std::cout << "logging_variable_compare options:\n"
                << "  --messages=<N>      messages per producer (default: 25000)\n"
                << "  --capacity=<N>      queue slot / descriptor capacity (default: 8192)\n"
                << "  --sample-stride=<N> sample one latency every N messages (default: 32)\n"
                << "  --configs=<PxC,...> benchmark configs, e.g. 4x1,8x2\n"
                << "  --distribution=repeat|random  message-size distribution mode (default: repeat)\n"
                << "  --sizes=<a,b,c>     comma-separated message sizes in bytes (default: 64,128,256)\n"
                << "  --weights=<a,b,c>   comma-separated weights for random mode (default: 1,1,1)\n"
                << "  --csv=<path>        optional csv output path\n";
      std::exit(0);
    }
  }
  ValidateDistribution(&opt.distribution);
  return opt;
}

}  // namespace

int main(int argc, char **argv) {
  std::string csv_out;
  const auto opt = ParseArgs(argc, argv, &csv_out);
  const auto configs = BuildConfigs(opt);

  std::vector<CaseResult> results;
  results.reserve(configs.size() * 2);
  for (const auto cfg : configs) {
    results.push_back(RunSlotCase(opt, cfg));
    results.push_back(RunVarSlotCase(opt, cfg));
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
      std::cerr << "Benchmark encountered failure case: queue=" << r.queue_name << " cfg=" << r.producers << 'x'
                << r.consumers << " status=" << r.status << "\n";
      return 1;
    }
  }
  return 0;
}


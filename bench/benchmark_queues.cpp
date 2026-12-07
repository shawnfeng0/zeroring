#include "bench_common.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/spsc_ring.h"

// Rigtorp's MPMCQueue
#include <rigtorp/MPMCQueue.h>

// moodycamel concurrentqueue
#include <concurrentqueue.h>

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
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

namespace {

using zeroring::bench::BenchMessage;
using zeroring::bench::CaseConfig;
using zeroring::bench::Clock;
using zeroring::bench::MergeSamples;
using zeroring::bench::NowNs;
using zeroring::bench::PercentileUs;

struct BenchOptions {
  size_t messages_per_producer = 100000;
  size_t queue_capacity = 65536;
  size_t sample_stride = 64;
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

template <typename QueueType, typename Message>
std::shared_ptr<QueueType> MakeBenchQueue(size_t capacity) {
  if constexpr (std::is_same_v<QueueType, zeroring::SpscRing<Message>>) {
    zeroring::SpscOptions opt;
    opt.capacity = capacity;
    opt.enable_notify = false;
    return QueueType::Create(opt);
  } else if constexpr (std::is_same_v<QueueType, zeroring::MpscRing<Message>>) {
    zeroring::MpscOptions opt;
    opt.capacity = capacity;
    opt.enable_notify = false;
    return QueueType::Create(opt);
  } else if constexpr (std::is_same_v<QueueType, zeroring::MpmcRing<Message>>) {
    zeroring::MpmcOptions opt;
    opt.capacity = capacity;
    opt.enable_notify = false;
    return QueueType::Create(opt);
  } else {
    return QueueType::Create(capacity);
  }
}

// Wrapper for rigtorp::MPMCQueue matching zeroring v0.1 benchmark interface
template <typename T>
struct RigtorpWrapper {
  rigtorp::MPMCQueue<T> queue_;
  std::atomic<bool> closed_{false};

  explicit RigtorpWrapper(size_t capacity) : queue_(capacity) {}

  static std::shared_ptr<RigtorpWrapper> Create(size_t cap) { return std::make_shared<RigtorpWrapper>(cap); }
  void close() noexcept { closed_.store(true, std::memory_order_release); }
  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }

  struct Producer {
    std::shared_ptr<RigtorpWrapper> q;
    explicit Producer(std::shared_ptr<RigtorpWrapper> q) : q(std::move(q)) {}
    void push(const T& val) { q->queue_.push(val); }
  };

  struct Batch {
    T item{};
    bool valid{false};
    bool yielded{false};

    explicit operator bool() const noexcept { return valid; }
    zeroring::Chunk<T> next() noexcept {
      if (!valid || yielded) return {};
      yielded = true;
      return {&item, 1};
    }
    void release() noexcept { valid = false; }
  };

  struct Consumer {
    std::shared_ptr<RigtorpWrapper> q;
    explicit Consumer(std::shared_ptr<RigtorpWrapper> q) : q(std::move(q)) {}

    Batch try_read() noexcept {
      Batch b;
      if (q->queue_.try_pop(b.item)) {
        b.valid = true;
      }
      return b;
    }

    Batch read_for(std::chrono::milliseconds timeout) noexcept {
      const auto deadline = Clock::now() + timeout;
      while (true) {
        if (auto b = try_read()) return b;
        if (q->is_closed() || Clock::now() >= deadline) return {};
        std::this_thread::yield();
      }
    }
  };
};

// Wrapper for moodycamel::ConcurrentQueue matching zeroring v0.1 benchmark interface
template <typename T>
struct MoodycamelWrapper {
  static constexpr size_t kBatchSize = 32;

  moodycamel::ConcurrentQueue<T> queue_;
  std::atomic<bool> closed_{false};

  explicit MoodycamelWrapper(size_t capacity) : queue_(capacity) {}

  static std::shared_ptr<MoodycamelWrapper> Create(size_t cap) { return std::make_shared<MoodycamelWrapper>(cap); }
  void close() noexcept { closed_.store(true, std::memory_order_release); }
  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }

  struct Producer {
    std::shared_ptr<MoodycamelWrapper> q;
    moodycamel::ProducerToken token;

    explicit Producer(std::shared_ptr<MoodycamelWrapper> q) : q(std::move(q)), token(this->q->queue_) {}
    void push(const T& val) { q->queue_.enqueue(token, val); }
  };

  struct Batch {
    std::array<T, kBatchSize> data{};
    size_t count{0};
    bool yielded{false};

    explicit operator bool() const noexcept { return count > 0; }
    zeroring::Chunk<T> next() noexcept {
      if (count == 0 || yielded) return {};
      yielded = true;
      return {data.data(), count};
    }
    void release() noexcept { count = 0; }
  };

  struct Consumer {
    std::shared_ptr<MoodycamelWrapper> q;
    moodycamel::ConsumerToken token;

    explicit Consumer(std::shared_ptr<MoodycamelWrapper> q) : q(std::move(q)), token(this->q->queue_) {}

    Batch try_read() noexcept {
      Batch b;
      b.count = q->queue_.try_dequeue_bulk(token, b.data.data(), kBatchSize);
      return b;
    }

    Batch read_for(std::chrono::milliseconds timeout) noexcept {
      const auto deadline = Clock::now() + timeout;
      while (true) {
        if (auto b = try_read()) return b;
        if (q->is_closed() || Clock::now() >= deadline) return {};
        std::this_thread::yield();
      }
    }
  };
};

template <typename QueueType, size_t PayloadBytes>
CaseResult RunOne(const std::string& queue_name, const CaseConfig& cfg, const BenchOptions& opt,
                  const bool valid_config) {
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

  auto queue = MakeBenchQueue<QueueType, Message>(opt.queue_capacity);
  std::atomic<uint64_t> consumed{0};
  std::atomic<size_t> finished_producers{0};

  std::vector<std::vector<uint64_t>> local_samples(cfg.consumers);

  const auto start_time = Clock::now();

  std::vector<std::thread> producers;
  producers.reserve(cfg.producers);
  for (size_t producer_id = 0; producer_id < cfg.producers; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      typename QueueType::Producer producer(queue);
      for (size_t i = 0; i < opt.messages_per_producer; ++i) {
        Message msg;
        msg.sequence = producer_id * opt.messages_per_producer + i;
        msg.send_ns = NowNs();
        if constexpr (PayloadBytes > 16) {
          msg.payload[0] = static_cast<uint8_t>(producer_id & 0xFF);
        }
        producer.push(msg);
      }
      if (finished_producers.fetch_add(1, std::memory_order_acq_rel) + 1 == cfg.producers) {
        queue->close();
      }
    });
  }

  std::vector<std::thread> consumers;
  consumers.reserve(cfg.consumers);
  for (size_t consumer_id = 0; consumer_id < cfg.consumers; ++consumer_id) {
    consumers.emplace_back([&, consumer_id] {
      typename QueueType::Consumer consumer(queue);
      auto& samples = local_samples[consumer_id];

      while (true) {
        auto batch = consumer.read_for(std::chrono::milliseconds(50));
        if (!batch) {
          if (queue->is_closed()) {
            auto tail = consumer.try_read();
            if (!tail) break;
            batch = std::move(tail);
          } else {
            continue;
          }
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
  const std::array<CaseConfig, 5> configs{{
      {1, 1},
      {4, 1},
      {4, 4},
      {8, 8},
      {16, 16},
  }};

  for (const auto& cfg : configs) {
    out_results->push_back(RunOne<zeroring::SpscRing<BenchMessage<PayloadBytes>>, PayloadBytes>(
        "spsc", cfg, opt, cfg.producers == 1 && cfg.consumers == 1));

    out_results->push_back(RunOne<zeroring::MpscRing<BenchMessage<PayloadBytes>>, PayloadBytes>("mpsc_frame", cfg, opt,
                                                                                                cfg.consumers == 1));

    out_results->push_back(
        RunOne<zeroring::MpmcRing<BenchMessage<PayloadBytes>>, PayloadBytes>("mpmc_frame", cfg, opt, true));

    out_results->push_back(RunOne<RigtorpWrapper<BenchMessage<PayloadBytes>>, PayloadBytes>("rigtorp", cfg, opt, true));

    out_results->push_back(
        RunOne<MoodycamelWrapper<BenchMessage<PayloadBytes>>, PayloadBytes>("concurrentqueue", cfg, opt, true));
  }
}

void PrintCsv(std::ostream& os, const std::vector<CaseResult>& results) {
  os << "queue,payload_bytes,producers,consumers,messages_per_producer,total_messages,throughput_mps,p50_us,p99_us,"
        "status\n";
  os << std::fixed << std::setprecision(2);
  for (const auto& r : results) {
    os << r.queue_name << ',' << r.payload_bytes << ',' << r.producers << ',' << r.consumers << ','
       << r.messages_per_producer << ',' << r.total_messages << ',' << r.throughput_mps << ',' << r.p50_us << ','
       << r.p99_us << ',' << r.status << '\n';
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
  results.reserve(90);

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
      std::cerr << "Benchmark encountered failure case: " << r.queue_name << " payload=" << r.payload_bytes
                << " cfg=" << r.producers << "x" << r.consumers << " status=" << r.status << "\n";
      return 1;
    }
  }

  return 0;
}

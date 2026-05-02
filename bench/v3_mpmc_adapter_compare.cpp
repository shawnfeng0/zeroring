#include "zeroring/queue/mpmc_slot_ring.h"
#include "zeroring/queue/mpmc_varslot_ring.h"
#include "zeroring/queue/v3_queue.h"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct BenchOptions {
  size_t messages_per_producer = 200000;
  size_t queue_capacity = 65536;
  std::string config_filter;
};

struct CaseConfig {
  size_t producers;
  size_t consumers;
};

struct CaseResult {
  std::string queue;
  std::string mode;
  size_t producers{};
  size_t consumers{};
  size_t total_messages{};
  double throughput_mps{};
  uint64_t checksum{};
};

struct DirectSlotAdapter {
  using Queue = zeroring::mpmc::SlotMq<uint64_t>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  static std::shared_ptr<Queue> Create(const BenchOptions& opt) {
    return Queue::Create(opt.queue_capacity);
  }

  static bool TryPush(Producer& producer, uint64_t value) {
    return producer.TryPush(value);
  }

  static bool TryPop(Consumer& consumer, uint64_t& out) {
    return consumer.TryPop(out);
  }

  static constexpr const char* kQueueName = "slotmq";
  static constexpr const char* kModeName = "direct";
};

struct V3FixedAdapter {
  using Queue = zeroring::v3::Queue<uint64_t, zeroring::v3::traits::mpmc_fixed>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  static std::shared_ptr<Queue> Create(const BenchOptions& opt) {
    zeroring::v3::QueueOptions qopt;
    qopt.meta_capacity = opt.queue_capacity;
    qopt.payload_capacity = 1;
    return Queue::Create(qopt);
  }

  static bool TryPush(Producer& producer, uint64_t value) {
    return producer.try_push(value);
  }

  static bool TryPop(Consumer& consumer, uint64_t& out) {
    return consumer.try_pop(out);
  }

  static constexpr const char* kQueueName = "slotmq";
  static constexpr const char* kModeName = "v3";
};

struct DirectVarAdapter {
  using Queue = zeroring::mpmc::VarSlotMq<uint64_t>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  static std::shared_ptr<Queue> Create(const BenchOptions& opt) {
    return Queue::CreateWithLayout(opt.queue_capacity, opt.queue_capacity);
  }

  static bool TryPush(Producer& producer, uint64_t value) {
    return producer.TryPush(value);
  }

  static bool TryPop(Consumer& consumer, uint64_t& out) {
    return consumer.TryPop(out);
  }

  static constexpr const char* kQueueName = "varslotmq";
  static constexpr const char* kModeName = "direct";
};

struct V3VariableAdapter {
  using Queue = zeroring::v3::Queue<uint64_t, zeroring::v3::traits::mpmc_variable>;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  static std::shared_ptr<Queue> Create(const BenchOptions& opt) {
    zeroring::v3::QueueOptions qopt;
    qopt.meta_capacity = opt.queue_capacity;
    qopt.payload_capacity = opt.queue_capacity;
    return Queue::Create(qopt);
  }

  static bool TryPush(Producer& producer, uint64_t value) {
    return producer.try_push(value);
  }

  static bool TryPop(Consumer& consumer, uint64_t& out) {
    return consumer.try_pop(out);
  }

  static constexpr const char* kQueueName = "varslotmq";
  static constexpr const char* kModeName = "v3";
};

template <typename Adapter>
CaseResult RunCase(const BenchOptions& opt, CaseConfig cfg) {
  CaseResult result;
  result.queue = Adapter::kQueueName;
  result.mode = Adapter::kModeName;
  result.producers = cfg.producers;
  result.consumers = cfg.consumers;
  result.total_messages = cfg.producers * opt.messages_per_producer;

  const auto queue = Adapter::Create(opt);
  std::atomic<size_t> active_producers{cfg.producers};
  std::atomic<uint64_t> consumed{0};
  std::atomic<uint64_t> checksum{0};

  const auto start = Clock::now();

  std::vector<std::thread> producers;
  producers.reserve(cfg.producers);
  for (size_t pid = 0; pid < cfg.producers; ++pid) {
    producers.emplace_back([&, pid] {
      typename Adapter::Producer producer(queue);
      for (size_t i = 0; i < opt.messages_per_producer; ++i) {
        const uint64_t value = static_cast<uint64_t>(pid * opt.messages_per_producer + i + 1);
        while (!Adapter::TryPush(producer, value)) {
          std::this_thread::yield();
        }
      }
      active_producers.fetch_sub(1, std::memory_order_release);
    });
  }

  std::vector<std::thread> consumers;
  consumers.reserve(cfg.consumers);
  for (size_t cid = 0; cid < cfg.consumers; ++cid) {
    consumers.emplace_back([&] {
      typename Adapter::Consumer consumer(queue);
      while (true) {
        if (active_producers.load(std::memory_order_acquire) == 0 &&
            consumed.load(std::memory_order_acquire) >= result.total_messages) {
          break;
        }
        uint64_t value = 0;
        if (!Adapter::TryPop(consumer, value)) {
          std::this_thread::yield();
          continue;
        }
        checksum.fetch_add(value, std::memory_order_relaxed);
        consumed.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  for (auto& t : producers) {
    t.join();
  }
  for (auto& t : consumers) {
    t.join();
  }

  const auto elapsed = std::chrono::duration<double>(Clock::now() - start).count();
  result.throughput_mps = static_cast<double>(result.total_messages) / elapsed;
  result.checksum = checksum.load(std::memory_order_relaxed);
  return result;
}

std::vector<CaseConfig> BuildConfigs(const BenchOptions& opt) {
  if (opt.config_filter.empty()) {
    return {{1, 1}, {4, 1}, {4, 4}};
  }

  std::vector<CaseConfig> cfgs;
  std::stringstream ss(opt.config_filter);
  std::string token;
  while (std::getline(ss, token, ',')) {
    const auto pos = token.find('x');
    if (pos == std::string::npos) {
      std::cerr << "Invalid config token: " << token << " (expected PxC)\n";
      std::exit(2);
    }
    const auto p = static_cast<size_t>(std::stoull(token.substr(0, pos)));
    const auto c = static_cast<size_t>(std::stoull(token.substr(pos + 1)));
    if (p == 0 || c == 0) {
      std::cerr << "Invalid config token: " << token << " (counts must be >0)\n";
      std::exit(2);
    }
    cfgs.push_back({p, c});
  }
  return cfgs;
}

BenchOptions ParseArgs(int argc, char** argv, std::string* csv_out) {
  BenchOptions opt;
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg.rfind("--messages=", 0) == 0) {
      opt.messages_per_producer = static_cast<size_t>(std::stoull(arg.substr(11)));
    } else if (arg.rfind("--capacity=", 0) == 0) {
      opt.queue_capacity = static_cast<size_t>(std::stoull(arg.substr(11)));
    } else if (arg.rfind("--configs=", 0) == 0) {
      opt.config_filter = arg.substr(10);
    } else if (arg.rfind("--csv=", 0) == 0) {
      *csv_out = arg.substr(6);
    } else if (arg == "--help") {
      std::cout << "v3_mpmc_adapter_compare options:\n"
                << "  --messages=<N>      messages per producer (default: 200000)\n"
                << "  --capacity=<N>      queue capacity (default: 65536)\n"
                << "  --configs=<PxC,...> configs like 1x1,4x4 (default: 1x1,4x1,4x4)\n"
                << "  --csv=<path>        optional csv output\n";
      std::exit(0);
    }
  }
  return opt;
}

void PrintCsv(std::ostream& os, const std::vector<CaseResult>& rows) {
  os << "queue,mode,producers,consumers,total_messages,throughput_mps,checksum\n";
  os << std::fixed << std::setprecision(2);
  for (const auto& r : rows) {
    os << r.queue << ',' << r.mode << ',' << r.producers << ',' << r.consumers << ','
       << r.total_messages << ',' << r.throughput_mps << ',' << r.checksum << '\n';
  }
}

}  // namespace

int main(int argc, char** argv) {
  std::string csv_out;
  const auto opt = ParseArgs(argc, argv, &csv_out);
  const auto configs = BuildConfigs(opt);

  std::vector<CaseResult> rows;
  rows.reserve(configs.size() * 4);
  for (const auto cfg : configs) {
    rows.push_back(RunCase<DirectSlotAdapter>(opt, cfg));
    rows.push_back(RunCase<V3FixedAdapter>(opt, cfg));
    rows.push_back(RunCase<DirectVarAdapter>(opt, cfg));
    rows.push_back(RunCase<V3VariableAdapter>(opt, cfg));
  }

  PrintCsv(std::cout, rows);
  if (!csv_out.empty()) {
    std::ofstream ofs(csv_out);
    if (!ofs) {
      std::cerr << "Failed to open csv output file: " << csv_out << "\n";
      return 2;
    }
    PrintCsv(ofs, rows);
    std::cout << "CSV written to: " << csv_out << "\n";
  }
  return 0;
}


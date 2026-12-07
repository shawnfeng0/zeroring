#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <limits>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "bench_common.h"
#include "zeroring/spsc_ring.h"

namespace {

using zeroring::bench::BenchMessage;
using zeroring::bench::Clock;
using zeroring::bench::NowNs;
using zeroring::bench::PercentileUs;

struct BenchOptions {
  size_t messages = 1000000;
  size_t sample_stride = 64;
  std::vector<size_t> capacities{1024, 65536};
};

struct CaseResult {
  std::string mode;
  size_t payload_bytes{};
  size_t capacity{};
  size_t total_messages{};
  double throughput_mps{};
  double p50_us{std::numeric_limits<double>::quiet_NaN()};
  double p99_us{std::numeric_limits<double>::quiet_NaN()};
};

std::vector<size_t> ParseSizeList(const std::string& text, const char* flag_name) {
  std::vector<size_t> values;
  std::stringstream ss(text);
  std::string token;
  while (std::getline(ss, token, ',')) {
    if (!token.empty()) {
      values.push_back(static_cast<size_t>(std::stoull(token)));
    }
  }
  if (values.empty()) {
    std::cerr << flag_name << " expects at least one positive integer\n";
    std::exit(2);
  }
  for (const auto value : values) {
    if (value == 0) {
      std::cerr << flag_name << " expects positive integers\n";
      std::exit(2);
    }
  }
  return values;
}

template <size_t PayloadBytes>
CaseResult RunCase(const size_t capacity, const size_t messages, const size_t sample_stride, const bool enable_notify) {
  using Message = BenchMessage<PayloadBytes>;
  using Queue = zeroring::SpscRing<Message>;

  CaseResult result;
  result.mode = enable_notify ? "notify_on" : "notify_off";
  result.payload_bytes = PayloadBytes;
  result.capacity = capacity;
  result.total_messages = messages;

  zeroring::SpscOptions qopt;
  qopt.capacity = capacity;
  qopt.enable_notify = enable_notify;
  const auto queue = Queue::Create(qopt);

  std::atomic<uint64_t> consumed{0};
  std::vector<uint64_t> samples;
  samples.reserve(messages / std::max<size_t>(sample_stride, 1));

  const auto start = Clock::now();

  std::thread producer_thread([&] {
    typename Queue::Producer producer(queue);
    for (size_t i = 0; i < messages; ++i) {
      Message msg;
      msg.sequence = i;
      msg.send_ns = NowNs();
      if constexpr (PayloadBytes > 16) {
        msg.payload[0] = static_cast<uint8_t>(i & 0xffU);
      }
      producer.push(msg);
    }
    queue->close();
  });

  std::thread consumer_thread([&] {
    typename Queue::Consumer consumer(queue);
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
          const auto processed = consumed.fetch_add(1, std::memory_order_relaxed) + 1;
          if ((processed % sample_stride) == 0) {
            samples.push_back(NowNs() - packet.data[i].send_ns);
          }
        }
      }
      batch.release();
    }
  });

  producer_thread.join();
  consumer_thread.join();

  const auto elapsed_s = std::chrono::duration<double>(Clock::now() - start).count();
  result.throughput_mps = static_cast<double>(messages) / elapsed_s;
  result.p50_us = PercentileUs(samples, 50.0);
  result.p99_us = PercentileUs(samples, 99.0);
  return result;
}

void PrintResult(const CaseResult& result) {
  std::cout << result.mode << ',' << result.payload_bytes << ',' << result.capacity << ',' << result.total_messages
            << ',' << std::fixed << std::setprecision(2) << result.throughput_mps << ',' << result.p50_us << ','
            << result.p99_us << '\n';
}

BenchOptions ParseArgs(const int argc, char** argv) {
  BenchOptions opt;
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg.rfind("--messages=", 0) == 0) {
      opt.messages = static_cast<size_t>(std::stoull(arg.substr(std::string("--messages=").size())));
    } else if (arg.rfind("--sample-stride=", 0) == 0) {
      opt.sample_stride = static_cast<size_t>(std::stoull(arg.substr(std::string("--sample-stride=").size())));
      if (opt.sample_stride == 0) {
        opt.sample_stride = 1;
      }
    } else if (arg.rfind("--capacities=", 0) == 0) {
      opt.capacities = ParseSizeList(arg.substr(std::string("--capacities=").size()), "--capacities");
    } else if (arg == "--help") {
      std::cout << "spsc_wait_strategy_compare options:\n"
                << "  --messages=<N>        messages to transfer per case (default: 1000000)\n"
                << "  --sample-stride=<N>   sample one latency every N messages (default: 64)\n"
                << "  --capacities=<a,b,c>  comma-separated queue capacities (default: 1024,65536)\n";
      std::exit(0);
    } else {
      std::cerr << "Unknown argument: " << arg << "\n";
      std::exit(2);
    }
  }
  return opt;
}

}  // namespace

int main(int argc, char** argv) {
  const auto opt = ParseArgs(argc, argv);

  std::cout << "mode,payload_bytes,capacity,total_messages,throughput_mps,p50_us,p99_us\n";
  for (const auto capacity : opt.capacities) {
    for (const bool enable_notify : {true, false}) {
      PrintResult(RunCase<16>(capacity, opt.messages, opt.sample_stride, enable_notify));
      PrintResult(RunCase<64>(capacity, opt.messages, opt.sample_stride, enable_notify));
      PrintResult(RunCase<256>(capacity, opt.messages, opt.sample_stride, enable_notify));
    }
  }

  return 0;
}

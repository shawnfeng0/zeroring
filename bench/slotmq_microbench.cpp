#include "zeroring/queue/mpmc_slot_ring.h"
#include <rigtorp/MPMCQueue.h>
#include <array>
#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;

template <size_t PayloadBytes>
struct BenchMessage {
  uint64_t sequence{};
  uint64_t send_ns{};
  std::array<uint8_t, PayloadBytes - 16> payload{};
};

uint64_t NowNs() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count());
}

std::vector<size_t> DefaultCapacities() {
  std::vector<size_t> capacities;
  for (size_t capacity = 256; capacity <= 65536; capacity <<= 1) {
    capacities.push_back(capacity);
  }
  return capacities;
}

std::vector<size_t> ParseCapacities(const std::string& value) {
  std::vector<size_t> capacities;
  size_t start = 0;
  while (start < value.size()) {
    const size_t comma = value.find(',', start);
    const std::string token = value.substr(start, comma == std::string::npos ? std::string::npos : comma - start);
    if (token.empty()) {
      throw std::invalid_argument("empty capacity token");
    }
    capacities.push_back(static_cast<size_t>(std::stoull(token)));
    if (comma == std::string::npos) {
      break;
    }
    start = comma + 1;
  }
  if (capacities.empty()) {
    throw std::invalid_argument("capacity list must not be empty");
  }
  return capacities;
}

template <typename QueueType, typename Factory, typename PCreate, typename CCreate, typename Reserve, typename Commit, typename Read, typename Releaser>
double RunQ(const std::string& name, size_t capacity, size_t messages, 
           Factory fact, PCreate pcre, CCreate ccre, Reserve res, Commit comm, Read read, Releaser rel) {
    auto q = fact(capacity);
    std::atomic<bool> start{false};
    std::thread p([&] {
        auto prod = pcre(q);
        while(!start.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        for(size_t i=0; i<messages; ++i) {
            auto r = res(prod, 1);
            comm(prod, r, 1);
        }
    });
    std::thread c([&] {
        auto cons = ccre(q);
        size_t consumed = 0;
        while(!start.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        while(consumed < messages) {
            auto batch = read(cons);
            consumed += batch;
            rel(cons, batch); // mock release for our generic loop
        }
    });
    auto start_time = Clock::now();
    start.store(true, std::memory_order_release);
    p.join();
    c.join();
    auto end_time = Clock::now();
    return static_cast<double>(messages) / std::chrono::duration<double>(end_time - start_time).count();
}

int main(int argc, char** argv) {
    using Msg = BenchMessage<256>;

    size_t messages = 2500000;
    std::vector<size_t> capacities = DefaultCapacities();

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--help") {
            std::cerr << "Usage: slotmq_microbench [--messages=N] [--capacities=a,b,c]\n";
            return 0;
        }
        if (arg.rfind("--messages=", 0) == 0) {
            messages = static_cast<size_t>(std::stoull(arg.substr(std::string("--messages=").size())));
            continue;
        }
        if (arg.rfind("--capacities=", 0) == 0) {
            capacities = ParseCapacities(arg.substr(std::string("--capacities=").size()));
            continue;
        }

        std::cerr << "Unknown argument: " << arg << "\n";
        std::cerr << "Usage: slotmq_microbench [--messages=N] [--capacities=a,b,c]\n";
        return 1;
    }

    std::cout << "queue,capacity,throughput\n";
    for (size_t cap : capacities) {
        // SlotMq
        double slot_tp = RunQ<zeroring::mpmc::SlotMq<Msg>>(
            "mpmc_slot", cap, messages,
            [](size_t c){ return zeroring::mpmc::SlotMq<Msg>::Create(c, false); },
            [](const auto& q){ return zeroring::mpmc::SlotMq<Msg>::Producer(q); },
            [](const auto& q){ return zeroring::mpmc::SlotMq<Msg>::Consumer(q); },
            [](auto& p, size_t s){ return p.ReserveOrWait(s); },
            [](auto& p, auto& r, size_t s){ p.Commit(r, s); },
            [](auto& c){
                auto b = c.ReadOrWait(std::chrono::milliseconds(10));
                size_t claimed = 0;
                while(auto pkt = b.next()) { claimed += pkt.size; }
                c.Release(b);
                return claimed;
            },
            [](auto&, size_t){}
        );
        std::cout << "mpmc_slot," << cap << "," << slot_tp << "\n";
        // rigtorp
        double rig_tp = RunQ<rigtorp::MPMCQueue<Msg>>(
            "rigtorp", cap, messages,
            [](size_t c){ return std::make_shared<rigtorp::MPMCQueue<Msg>>(c); },
            [](auto q){ return q; },
            [](auto q){ return q; },
            [](auto& p, size_t s){ return 1; },
            [](auto& p, auto r, size_t s){ p->push(Msg{}); },
            [](auto& c){
                Msg m;
                while(!c->try_pop(m)) { std::this_thread::yield(); }
                return 1;
            },
            [](auto&, size_t){}
        );
        std::cout << "rigtorp," << cap << "," << rig_tp << "\n";
    }
}

#include "zeroring/queue/mpmc_slot_ring.h"
#include <rigtorp/MPMCQueue.h>
#include <chrono>
#include <iostream>
#include <thread>
#include <vector>
#include <string>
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
template <typename QueueType, typename Factory, typename PCreate, typename CCreate, typename Reserve, typename Commit, typename Read, typename Releaser>
double RunQ(const std::string& name, size_t capacity, size_t messages, 
           Factory fact, PCreate pcre, CCreate ccre, Reserve res, Commit comm, Read read, Releaser rel) {
    auto q = fact(capacity);
    std::atomic<bool> start{false};
    std::thread p([&] {
        auto prod = pcre(q);
        while(!start.load(std::memory_order_acquire));
        for(size_t i=0; i<messages; ++i) {
            auto r = res(prod, 1);
            comm(prod, r, 1);
        }
    });
    std::thread c([&] {
        auto cons = ccre(q);
        size_t consumed = 0;
        while(!start.load(std::memory_order_acquire));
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
    return messages / std::chrono::duration<double>(end_time - start_time).count();
}
int main() {
    using Msg = BenchMessage<256>;
    const size_t messages = 2500000;
    std::cout << "queue,capacity,throughput\n";
    for (size_t cap : {1024, 4096, 16384, 65536}) {
        // SlotMq
        double slot_tp = RunQ<zeroring::mpmc::SlotMq<Msg>>(
            "mpmc_slot", cap, messages,
            [](size_t c){ return zeroring::mpmc::SlotMq<Msg>::Create(c, false); },
            [](auto q){ return zeroring::mpmc::SlotMq<Msg>::Producer(q); },
            [](auto q){ return zeroring::mpmc::SlotMq<Msg>::Consumer(q); },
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

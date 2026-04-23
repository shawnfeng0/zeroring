#include <atomic>
#include <chrono>
#include <cstring>
#include <iostream>
#include <memory>
#include <thread>
#include <vector>

#include "zeroring/queue/mpmc_ring.h"

namespace {

struct Task {
  int producer_id;
  int task_id;
};

constexpr int kProducers = 2;
constexpr int kConsumers = 2;
constexpr int kTasksPerProducer = 5;
constexpr int kTotal = kProducers * kTasksPerProducer;

void Produce(std::shared_ptr<zeroring::mpmc::Mq> mq, int producer_id) {
  zeroring::mpmc::Producer producer(mq);
  for (int j = 0; j < kTasksPerProducer; ++j) {
    auto* ptr = producer.ReserveOrWait(sizeof(Task));
    Task task{producer_id, j};
    std::memcpy(ptr, &task, sizeof(Task));
    producer.Commit(ptr, sizeof(Task));
  }
}

void Consume(std::shared_ptr<zeroring::mpmc::Mq> mq, int consumer_id, std::atomic<int>& consumed) {
  zeroring::mpmc::Consumer consumer(mq);
  while (true) {
    auto packet = consumer.ReadOrWait(std::chrono::milliseconds(100),
                                      [&] { return consumed.load(std::memory_order_acquire) >= kTotal; });
    if (!packet) break;
    while (auto chunk = packet.next()) {
      for (size_t offset = 0; offset + sizeof(Task) <= chunk.size; offset += sizeof(Task)) {
        Task task;
        std::memcpy(&task, chunk.data + offset, sizeof(Task));
        std::cout << "[consumer " << consumer_id << "] producer=" << task.producer_id << " task=" << task.task_id
                  << "\n";
        consumed.fetch_add(1, std::memory_order_release);
      }
    }
    consumer.Release(packet);
  }
}

}  // namespace

int main() {
  auto mq = zeroring::mpmc::Mq::Create(2048 * sizeof(Task));
  std::atomic<int> consumed{0};
  std::vector<std::thread> threads;

  for (int i = 0; i < kProducers; ++i) threads.emplace_back(Produce, mq, i);
  for (int i = 0; i < kConsumers; ++i) threads.emplace_back(Consume, mq, i, std::ref(consumed));

  for (auto& t : threads) t.join();
  return 0;
}

#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <thread>
#include <vector>

#include "zeroring/queue/mpmc_slot_ring.h"

namespace {

struct Task {
  int producer_id;
  int task_id;
};

constexpr int kProducers = 2;
constexpr int kConsumers = 2;
constexpr int kTasksPerProducer = 5;
constexpr int kTotalTasks = kProducers * kTasksPerProducer;

using Mq = zeroring::mpmc::SlotMq<Task>;

void Produce(const std::shared_ptr<Mq>& mq, const int producer_id, std::atomic<int>& finished_producers) {
  Mq::Producer producer(mq);
  for (int task_id = 0; task_id < kTasksPerProducer; ++task_id) {
    auto reservation = producer.ReserveOrWait(1);
    reservation.data[0] = Task{producer_id, task_id};
    producer.Commit(reservation, 1);
  }
  producer.Flush();
  finished_producers.fetch_add(1, std::memory_order_release);
  mq->Notify();
}

void Consume(const std::shared_ptr<Mq>& mq, const int consumer_id, std::atomic<int>& finished_producers,
             std::atomic<int>& consumed) {
  Mq::Consumer consumer(mq);
  while (true) {
    auto batch = consumer.ReadOrWait(std::chrono::milliseconds(100), [&] {
      return finished_producers.load(std::memory_order_acquire) == kProducers &&
             consumed.load(std::memory_order_acquire) >= kTotalTasks;
    });

    if (!batch) {
      if (finished_producers.load(std::memory_order_acquire) == kProducers &&
          consumed.load(std::memory_order_acquire) >= kTotalTasks) {
        break;
      }
      continue;
    }

    while (auto packet = batch.next()) {
      for (size_t i = 0; i < packet.size; ++i) {
        const Task& task = packet.data[i];
        std::cout << "[slot consumer " << consumer_id << "] producer=" << task.producer_id
                  << " task=" << task.task_id << "\n";
        consumed.fetch_add(1, std::memory_order_release);
      }
    }

    consumer.Release(batch);
  }
}

}  // namespace

int main() {
  auto mq = Mq::Create(64);
  std::atomic<int> finished_producers{0};
  std::atomic<int> consumed{0};
  std::vector<std::thread> threads;

  for (int i = 0; i < kConsumers; ++i) {
    threads.emplace_back(Consume, mq, i, std::ref(finished_producers), std::ref(consumed));
  }
  for (int i = 0; i < kProducers; ++i) {
    threads.emplace_back(Produce, mq, i, std::ref(finished_producers));
  }

  for (auto& thread : threads) {
    thread.join();
  }

  return consumed.load(std::memory_order_acquire) == kTotalTasks ? 0 : 1;
}


#include <chrono>
#include <iostream>
#include <memory>
#include <thread>

#include "zeroring/spsc_ring.h"

namespace {

struct Message {
  int id;
  double value;
};

constexpr int kCount = 10;

using Queue = zeroring::SpscRing<Message>;

void Produce(std::shared_ptr<Queue> mq) {
  Queue::Producer producer(mq);
  for (int i = 0; i < kCount; ++i) {
    auto reservation = producer.reserve_for(1, std::chrono::milliseconds(100));
    if (reservation) {
      reservation.emplace_back(Message{i, static_cast<double>(i * 10)});
      reservation.commit(1);
    }
  }
  mq->close();
}

void Consume(std::shared_ptr<Queue> mq) {
  Queue::Consumer consumer(mq);
  int received = 0;
  while (received < kCount) {
    auto batch = consumer.read_for(std::chrono::milliseconds(100));
    if (!batch) {
      if (mq->is_closed() && mq->empty()) break;
      continue;
    }
    while (auto chunk = batch.next()) {
      for (size_t i = 0; i < chunk.size; ++i) {
        const Message& msg = chunk.data[i];
        std::cout << "received id=" << msg.id << " value=" << msg.value << "\n";
        ++received;
      }
    }
    batch.release();
  }
}

}  // namespace

int main() {
  zeroring::SpscOptions opt;
  opt.capacity = 1024;
  opt.enable_notify = true;
  auto mq = Queue::Create(opt);
  std::thread prod(Produce, mq);
  std::thread cons(Consume, mq);
  prod.join();
  cons.join();
  return 0;
}

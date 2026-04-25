#include <chrono>
#include <iostream>
#include <memory>
#include <thread>

#include "zeroring/queue/spsc_ring.h"

namespace {

struct Message {
  int id;
  double value;
};

constexpr int kCount = 10;

using Queue = zeroring::spsc::Mq<Message>;

void Produce(std::shared_ptr<Queue> mq) {
  Queue::Producer producer(mq);
  for (int i = 0; i < kCount; ++i) {
    auto reservation = producer.ReserveOrWait(1);
    reservation.data[0] = Message{i, static_cast<double>(i * 10)};
    producer.Commit(reservation, 1);
  }
}

void Consume(std::shared_ptr<Queue> mq) {
  Queue::Consumer consumer(mq);
  int received = 0;
  while (received < kCount) {
    auto packet = consumer.ReadOrWait(std::chrono::milliseconds(100));
    while (auto chunk = packet.next()) {
      for (size_t i = 0; i < chunk.size; ++i) {
        const Message& msg = chunk.data[i];
        std::cout << "received id=" << msg.id << " value=" << msg.value << "\n";
        ++received;
      }
    }
    consumer.Release(packet);
  }
}

}  // namespace

int main() {
  auto mq = Queue::Create(1024);
  std::thread prod(Produce, mq);
  std::thread cons(Consume, mq);
  prod.join();
  cons.join();
  return 0;
}

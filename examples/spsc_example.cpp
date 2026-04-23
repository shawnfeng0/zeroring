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

void Produce(std::shared_ptr<zeroring::spsc::Mq<Message>> mq) {
  zeroring::spsc::Producer<Message> producer(mq);
  for (int i = 0; i < kCount; ++i) {
    Message* msg = producer.ReserveOrWait(1);
    msg->id = i;
    msg->value = i * 3.14;
    producer.Commit(msg, 1);
  }
}

void Consume(std::shared_ptr<zeroring::spsc::Mq<Message>> mq) {
  zeroring::spsc::Consumer<Message> consumer(mq);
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
  auto mq = zeroring::spsc::Mq<Message>::Create(1024);
  std::thread prod(Produce, mq);
  std::thread cons(Consume, mq);
  prod.join();
  cons.join();
  return 0;
}

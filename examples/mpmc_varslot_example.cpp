#include <chrono>
#include <cstdint>
#include <iostream>

#include "zeroring/queue/mpmc_varslot_ring.h"

struct Message {
  uint32_t id;
};

int main() {
  auto queue = zeroring::mpmc::VarSlotMq<Message>::CreateWithLayout(64, 256);
  zeroring::mpmc::VarSlotMq<Message>::Producer producer(queue);
  zeroring::mpmc::VarSlotMq<Message>::Consumer consumer(queue);

  auto reservation = producer.ReserveOrWait(3);
  reservation.data[0] = Message{1};
  reservation.data[1] = Message{2};
  reservation.data[2] = Message{3};
  producer.Commit(reservation, 3);

  auto batch = consumer.ReadOrWait(std::chrono::milliseconds(100));
  if (!batch) {
    std::cout << "no data" << std::endl;
    return 1;
  }

  auto packet = batch.next();
  std::cout << "received size=" << packet.size << " values:";
  for (size_t i = 0; i < packet.size; ++i) {
    std::cout << ' ' << packet.data[i].id;
  }
  std::cout << std::endl;
  consumer.Release(batch);
  return 0;
}


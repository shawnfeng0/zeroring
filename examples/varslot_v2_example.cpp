#include <array>
#include <cstdint>
#include <exception>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>

#include "zeroring/queue/mpmc_varslot_ring_v2.h"

namespace {

using Queue = zeroring::mpmc::VarSlotMqV2<uint32_t>;

void Require(bool condition, const std::string& message) {
  if (!condition) {
    throw std::runtime_error(message);
  }
}

std::string PacketToString(const zeroring::queue::Packet<uint32_t>& packet) {
  std::ostringstream os;
  os << '[';
  for (size_t i = 0; i < packet.size; ++i) {
    if (i != 0) {
      os << ", ";
    }
    os << packet.data[i];
  }
  os << ']';
  return os.str();
}

void RunReserveCommitReadReleaseDemo() {
  std::cout << "\n[1] reserve/commit/read/release" << std::endl;

  auto queue = Queue::Create(32, true, true);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto reservation = producer.Reserve(4);
  Require(static_cast<bool>(reservation), "Reserve(4) should succeed");
  Require(reservation.capacity == 4, "Reservation capacity should be 4");

  reservation.data[0] = 10;
  reservation.data[1] = 20;
  reservation.data[2] = 30;
  reservation.data[3] = 40;
  producer.Commit(reservation, 4);

  auto batch = consumer.Read();
  Require(static_cast<bool>(batch), "Read() should return a batch after commit");

  auto packet = batch.next();
  Require(packet.size == 4, "Committed packet size should be 4");
  Require(packet.data[0] == 10 && packet.data[1] == 20 && packet.data[2] == 30 && packet.data[3] == 40,
          "Packet payload mismatch after round trip");
  Require(!batch.next(), "Only one packet should be published in this demo");
  consumer.Release(batch);

  std::cout << "  packet=" << PacketToString(packet) << std::endl;
}

void RunPushPopDemo() {
  std::cout << "\n[2] convenience push/pop" << std::endl;

  auto queue = Queue::Create(16, true, true);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  Require(producer.TryPush(7), "TryPush(7) should succeed");
  Require(producer.TryPush(8), "TryPush(8) should succeed");

  uint32_t value = 0;
  Require(consumer.TryPop(value), "TryPop(first) should succeed");
  Require(value == 7u, "First popped value should be 7");
  Require(consumer.TryPop(value), "TryPop(second) should succeed");
  Require(value == 8u, "Second popped value should be 8");

  std::cout << "  popped sequence=[7, 8]" << std::endl;
}

void RunWrapDemo() {
  std::cout << "\n[3] wrap-friendly reserve pattern" << std::endl;

  auto queue = Queue::Create(64, true, true);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto first = producer.Reserve(6);
  Require(static_cast<bool>(first), "Initial Reserve(6) should succeed");
  for (uint32_t i = 0; i < 6; ++i) {
    first.data[i] = 100 + i;
  }
  producer.Commit(first, 6);

  auto first_batch = consumer.Read();
  Require(static_cast<bool>(first_batch), "Consumer should observe first batch");
  auto first_packet = first_batch.next();
  Require(first_packet.size == 6, "First packet should contain 6 values");
  consumer.Release(first_batch);

  auto wrapped = producer.Reserve(4);
  Require(static_cast<bool>(wrapped), "Reserve(4) after release should succeed");
  Require(wrapped.capacity == 4, "Wrapped reservation should remain contiguous");
  for (uint32_t i = 0; i < 4; ++i) {
    wrapped.data[i] = 200 + i;
  }
  producer.Commit(wrapped, 4);

  auto second_batch = consumer.Read();
  Require(static_cast<bool>(second_batch), "Consumer should observe wrapped batch");
  auto second_packet = second_batch.next();
  Require(second_packet.size == 4, "Second packet should contain 4 values");
  Require(second_packet.data[0] == 200 && second_packet.data[1] == 201 &&
              second_packet.data[2] == 202 && second_packet.data[3] == 203,
          "Wrapped packet payload mismatch");
  consumer.Release(second_batch);

  std::cout << "  wrapped packet=" << PacketToString(second_packet) << std::endl;
}

void PrintApiSummary() {
  std::cout << "VarSlotMqV2 example" << std::endl;
  std::cout << "  old: VarSlotMq<T>::CreateWithLayout(meta_slots, payload_slots)" << std::endl;
  std::cout << "  new: VarSlotMqV2<T>::Create(total_capacity, enable_notify, enable_wrap)" << std::endl;
  std::cout << "  idea: one total buffer budget + meta/payload boundary tracked like a BipBuffer-style marker" << std::endl;
}

}  // namespace

int main() {
  try {
    PrintApiSummary();
    RunReserveCommitReadReleaseDemo();
    RunPushPopDemo();
    RunWrapDemo();
    std::cout << "\nAll VarSlotMqV2 example checks passed." << std::endl;
    return 0;
  } catch (const std::exception& ex) {
    std::cerr << "VarSlotMqV2 example failed: " << ex.what() << std::endl;
    return 1;
  }
}


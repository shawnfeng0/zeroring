#include "zeroring/queue/mpmc_slot_ring.h"
#include "zeroring/queue/mpmc_varslot_ring.h"
#include "zeroring/queue/spsc_ring.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

namespace {

struct Message {
  uint32_t id;
  uint32_t value;
};

template <typename Queue>
class QueueApiCompatTest : public ::testing::Test {};

using QueueTypes =
    ::testing::Types<zeroring::spsc::Mq<Message>, zeroring::mpmc::SlotMq<Message>, zeroring::mpmc::VarSlotMq<Message>>;
TYPED_TEST_SUITE(QueueApiCompatTest, QueueTypes);

TYPED_TEST(QueueApiCompatTest, switch_queue_type_only) {
  using Queue = TypeParam;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  constexpr uint32_t kMessageCount = 128;
  auto queue = Queue::Create(256);
  std::atomic<uint32_t> received{0};

  std::thread producer_thread([&] {
    Producer producer(queue);
    for (uint32_t i = 0; i < kMessageCount; ++i) {
      auto reservation = producer.ReserveOrWait(1);
      ASSERT_TRUE(reservation);
      reservation.data[0] = Message{i, i * 7 + 3};
      producer.Commit(reservation, 1);
    }
    producer.Flush();
  });

  std::thread consumer_thread([&] {
    Consumer consumer(queue);
    uint32_t expected = 0;

    while (expected < kMessageCount) {
      auto batch = consumer.ReadOrWait(std::chrono::milliseconds(200));
      ASSERT_TRUE(batch);

      while (auto packet = batch.next()) {
        for (size_t i = 0; i < packet.size; ++i) {
          ASSERT_LT(expected, kMessageCount);
          ASSERT_EQ(packet.data[i].id, expected);
          ASSERT_EQ(packet.data[i].value, expected * 7 + 3);
          ++expected;
          received.fetch_add(1, std::memory_order_relaxed);
        }
      }

      consumer.Release(batch);
    }
  });

  producer_thread.join();
  consumer_thread.join();
  ASSERT_EQ(received.load(std::memory_order_relaxed), kMessageCount);
}

}  // namespace


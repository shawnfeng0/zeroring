#include "zeroring/queue/mpmc_slot_ring.h"
#include "zeroring/queue/mpmc_varslot_ring.h"
#include "zeroring/queue/mpmc_varslot_ring_v2.h"
#include "zeroring/queue/spsc_ring.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>
#include <type_traits>

namespace {

struct Message {
  uint32_t id;
  uint32_t value;
};

template <typename Queue>
std::shared_ptr<Queue> CreateCompatQueue(size_t capacity) {
  if constexpr (std::is_same_v<Queue, zeroring::mpmc::SlotMq<Message>>) {
    return Queue::CreateWithPayload(capacity, 4);
  } else {
    return Queue::Create(capacity);
  }
}

template <typename Queue>
class QueueApiCompatTest : public ::testing::Test {};

using QueueTypes =
    ::testing::Types<zeroring::spsc::Mq<Message>,
                     zeroring::mpmc::SlotMq<Message>,
                     zeroring::mpmc::VarSlotMq<Message>,
                     zeroring::mpmc::VarSlotMqV2<Message>>;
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

TYPED_TEST(QueueApiCompatTest, convenience_push_pop_api) {
  using Queue = TypeParam;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  constexpr uint32_t kMessageCount = 128;
  auto queue = Queue::Create(256);

  std::thread producer_thread([&] {
    Producer producer(queue);
    for (uint32_t i = 0; i < kMessageCount; ++i) {
      Message msg{i, i * 11 + 5};
      if ((i & 1U) == 0) {
        producer.Push(msg);
      } else {
        while (!producer.TryPush(Message{i, i * 11 + 5})) {
          std::this_thread::yield();
        }
      }
    }
    producer.Flush();
  });

  std::thread consumer_thread([&] {
    Consumer consumer(queue);
    for (uint32_t expected = 0; expected < kMessageCount; ++expected) {
      Message msg{};
      if ((expected & 1U) == 0) {
        consumer.Pop(msg);
      } else {
        while (!consumer.TryPop(msg)) {
          std::this_thread::yield();
        }
      }

      ASSERT_EQ(msg.id, expected);
      ASSERT_EQ(msg.value, expected * 11 + 5);
    }
  });

  producer_thread.join();
  consumer_thread.join();
}

TYPED_TEST(QueueApiCompatTest, pop_api_handles_bulk_reservations) {
  using Queue = TypeParam;
  using Producer = typename Queue::Producer;
  using Consumer = typename Queue::Consumer;

  constexpr uint32_t kBatchSize = 3;
  constexpr uint32_t kBatchCount = 32;
  constexpr uint32_t kMessageCount = kBatchSize * kBatchCount;
  auto queue = CreateCompatQueue<Queue>(256);

  std::thread producer_thread([&] {
    Producer producer(queue);
    for (uint32_t batch = 0; batch < kBatchCount; ++batch) {
      auto reservation = producer.ReserveOrWait(kBatchSize);
      ASSERT_TRUE(reservation);
      for (uint32_t i = 0; i < kBatchSize; ++i) {
        const auto index = batch * kBatchSize + i;
        reservation.data[i] = Message{index, index * 13 + 7};
      }
      producer.Commit(reservation, kBatchSize);
    }
    producer.Flush();
  });

  std::thread consumer_thread([&] {
    Consumer consumer(queue);
    for (uint32_t expected = 0; expected < kMessageCount; ++expected) {
      Message msg{};
      if ((expected & 1U) == 0) {
        consumer.Pop(msg);
      } else {
        while (!consumer.TryPop(msg)) {
          std::this_thread::yield();
        }
      }

      ASSERT_EQ(msg.id, expected);
      ASSERT_EQ(msg.value, expected * 13 + 7);
    }
  });

  producer_thread.join();
  consumer_thread.join();
}

}  // namespace


#include "zeroring/queue/mpmc_slot_ring.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

using SlotMq = zeroring::mpmc::SlotMq<uint32_t>;

TEST(MpmcSlotRingTest, basic_round_trip) {
  const auto queue = SlotMq::Create(64);
  SlotMq::Producer producer(queue);
  SlotMq::Consumer consumer(queue);

  auto reservation = producer.Reserve(1);
  ASSERT_TRUE(reservation);
  reservation.data[0] = 42;
  producer.Commit(reservation, 1);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  auto packet = batch.next();
  ASSERT_EQ(packet.size, 1u);
  ASSERT_EQ(packet.data[0], 42u);
  ASSERT_FALSE(batch.next());
  consumer.Release(batch);
}

TEST(MpmcSlotRingTest, reserve_more_than_one_is_unsupported) {
  const auto queue = SlotMq::Create(64);
  SlotMq::Producer producer(queue);
  ASSERT_FALSE(producer.Reserve(2));
}

TEST(MpmcSlotRingTest, discard_packet_releases_slot) {
  const auto queue = SlotMq::Create(4);
  SlotMq::Producer producer(queue);
  SlotMq::Consumer consumer(queue);

  auto reservation = producer.Reserve(1);
  ASSERT_TRUE(reservation);
  producer.Commit(reservation, 0);

  auto next = producer.Reserve(1);
  ASSERT_TRUE(next);
  next.data[0] = 7;
  producer.Commit(next, 1);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  bool saw_discard = false;
  bool saw_payload = false;
  while (auto packet = batch.next()) {
    if (packet.size == 0) {
      saw_discard = true;
      continue;
    }
    ASSERT_EQ(packet.size, 1u);
    ASSERT_EQ(packet.data[0], 7u);
    saw_payload = true;
  }
  consumer.Release(batch);
  ASSERT_TRUE(saw_discard);
  ASSERT_TRUE(saw_payload);
}

TEST(MpmcSlotRingTest, mpmc_4x4) {
  const auto queue = SlotMq::Create(1024);
  constexpr uint32_t kProducerCount = 4;
  constexpr uint32_t kConsumerCount = 4;
  constexpr uint32_t kMessagesPerProducer = 2000;

  std::atomic<uint32_t> produced{0};
  std::atomic<uint32_t> consumed{0};
  std::vector<std::thread> producers;
  std::vector<std::thread> consumers;
  producers.reserve(kProducerCount);
  consumers.reserve(kConsumerCount);

  for (uint32_t i = 0; i < kConsumerCount; ++i) {
    consumers.emplace_back([&] {
      SlotMq::Consumer consumer(queue);
      while (consumed.load(std::memory_order_acquire) < kProducerCount * kMessagesPerProducer) {
        auto batch = consumer.ReadOrWait(std::chrono::milliseconds(50), [&] {
          return produced.load(std::memory_order_acquire) == kProducerCount * kMessagesPerProducer;
        });
        if (!batch) {
          if (produced.load(std::memory_order_acquire) == kProducerCount * kMessagesPerProducer) {
            break;
          }
          continue;
        }
        while (auto packet = batch.next()) {
          ASSERT_EQ(packet.size, 1u);
          consumed.fetch_add(1, std::memory_order_relaxed);
        }
        consumer.Release(batch);
      }
    });
  }

  for (uint32_t producer_id = 0; producer_id < kProducerCount; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      SlotMq::Producer producer(queue);
      for (uint32_t i = 0; i < kMessagesPerProducer; ++i) {
        auto reservation = producer.ReserveOrWait(1);
        ASSERT_TRUE(reservation);
        reservation.data[0] = producer_id * kMessagesPerProducer + i;
        producer.Commit(reservation, 1);
        produced.fetch_add(1, std::memory_order_release);
      }
      producer.Flush();
    });
  }

  for (auto &producer : producers) producer.join();
  queue->Notify();
  for (auto &consumer : consumers) consumer.join();

  ASSERT_EQ(consumed.load(std::memory_order_relaxed), kProducerCount * kMessagesPerProducer);
}


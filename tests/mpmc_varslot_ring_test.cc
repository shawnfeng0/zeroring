#include "zeroring/queue/mpmc_varslot_ring.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>
#include <vector>

using VarSlotMq = zeroring::mpmc::VarSlotMq<uint32_t>;

TEST(MpmcVarSlotRingTest, basic_round_trip_variable_packet) {
  const auto queue = VarSlotMq::CreateWithLayout(16, 64);
  VarSlotMq::Producer producer(queue);
  VarSlotMq::Consumer consumer(queue);

  auto reservation = producer.Reserve(4);
  ASSERT_TRUE(reservation);
  reservation.data[0] = 10;
  reservation.data[1] = 11;
  reservation.data[2] = 12;
  reservation.data[3] = 13;
  producer.Commit(reservation, 4);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  auto packet = batch.next();
  ASSERT_EQ(packet.size, 4u);
  ASSERT_EQ(packet.data[0], 10u);
  ASSERT_EQ(packet.data[1], 11u);
  ASSERT_EQ(packet.data[2], 12u);
  ASSERT_EQ(packet.data[3], 13u);
  ASSERT_FALSE(batch.next());
  consumer.Release(batch);
}

TEST(MpmcVarSlotRingTest, wrap_on_keeps_payload_contiguous) {
  const auto queue = VarSlotMq::CreateWithLayout(16, 8, true, true);
  VarSlotMq::Producer producer(queue);
  VarSlotMq::Consumer consumer(queue);

  auto first = producer.Reserve(6);
  ASSERT_TRUE(first);
  for (uint32_t i = 0; i < 6; ++i) {
    first.data[i] = 100 + i;
  }
  producer.Commit(first, 6);

  auto batch0 = consumer.Read();
  ASSERT_TRUE(batch0);
  auto packet0 = batch0.next();
  ASSERT_EQ(packet0.size, 6u);
  consumer.Release(batch0);

  auto second = producer.Reserve(4);
  ASSERT_TRUE(second);
  second.data[0] = 1;
  second.data[1] = 2;
  second.data[2] = 3;
  second.data[3] = 4;
  producer.Commit(second, 4);

  auto batch1 = consumer.Read();
  ASSERT_TRUE(batch1);
  auto packet1 = batch1.next();
  ASSERT_EQ(packet1.size, 4u);
  ASSERT_EQ(packet1.data[0], 1u);
  ASSERT_EQ(packet1.data[1], 2u);
  ASSERT_EQ(packet1.data[2], 3u);
  ASSERT_EQ(packet1.data[3], 4u);
  ASSERT_FALSE(batch1.next());
  consumer.Release(batch1);
}

TEST(MpmcVarSlotRingTest, wrap_off_returns_tail_contiguous_only) {
  const auto queue = VarSlotMq::CreateWithLayout(16, 8, true, false);
  VarSlotMq::Producer producer(queue);
  VarSlotMq::Consumer consumer(queue);

  auto first = producer.Reserve(6);
  ASSERT_TRUE(first);
  for (uint32_t i = 0; i < 6; ++i) {
    first.data[i] = 50 + i;
  }
  producer.Commit(first, 6);

  auto batch0 = consumer.Read();
  ASSERT_TRUE(batch0);
  auto packet0 = batch0.next();
  ASSERT_EQ(packet0.size, 6u);
  consumer.Release(batch0);

  auto second = producer.Reserve(4);
  ASSERT_TRUE(second);
  ASSERT_EQ(second.capacity, 2u);
  second.data[0] = 7;
  second.data[1] = 8;
  producer.Commit(second, 2);

  auto batch1 = consumer.Read();
  ASSERT_TRUE(batch1);
  auto packet1 = batch1.next();
  ASSERT_EQ(packet1.size, 2u);
  ASSERT_EQ(packet1.data[0], 7u);
  ASSERT_EQ(packet1.data[1], 8u);
  ASSERT_FALSE(batch1.next());
  consumer.Release(batch1);
}

static void varslot_mpmc_stress_test(uint32_t producer_count,
                                     uint32_t consumer_count,
                                     uint32_t reservations_per_producer,
                                     uint32_t metadata_slots,
                                     uint32_t payload_slots) {
  const auto queue = VarSlotMq::CreateWithLayout(metadata_slots, payload_slots);

  std::atomic<uint32_t> produced_payload_count{0};
  std::atomic<uint32_t> consumed_payload_count{0};
  std::vector<std::thread> producers;
  std::vector<std::thread> consumers;

  producers.reserve(producer_count);
  consumers.reserve(consumer_count);

  for (uint32_t i = 0; i < consumer_count; ++i) {
    consumers.emplace_back([&] {
      VarSlotMq::Consumer consumer(queue);
      const auto target = producer_count * reservations_per_producer * 2;
      while (consumed_payload_count.load(std::memory_order_acquire) < target) {
        auto batch = consumer.ReadOrWait(std::chrono::milliseconds(20), [&] {
          return produced_payload_count.load(std::memory_order_acquire) == target;
        });
        if (!batch) {
          continue;
        }
        auto packet = batch.next();
        ASSERT_TRUE(packet);
        ASSERT_EQ(packet.size, 2u);
        consumed_payload_count.fetch_add(static_cast<uint32_t>(packet.size), std::memory_order_relaxed);
        ASSERT_FALSE(batch.next());
        consumer.Release(batch);
      }
    });
  }

  for (uint32_t producer_id = 0; producer_id < producer_count; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      VarSlotMq::Producer producer(queue);
      for (uint32_t i = 0; i < reservations_per_producer; ++i) {
        auto reservation = producer.ReserveOrWait(2);
        ASSERT_TRUE(reservation);
        reservation.data[0] = producer_id;
        reservation.data[1] = i;
        producer.Commit(reservation, 2);
        produced_payload_count.fetch_add(2, std::memory_order_release);
      }
      producer.Flush();
    });
  }

  for (auto &producer : producers) {
    producer.join();
  }
  queue->Notify();
  for (auto &consumer : consumers) {
    consumer.join();
  }

  ASSERT_EQ(consumed_payload_count.load(std::memory_order_relaxed), producer_count * reservations_per_producer * 2);
}

TEST(MpmcVarSlotRingTest, mpmc_2x2_variable_packets) {
  varslot_mpmc_stress_test(2, 2, 1000, 1024, 4096);
}

TEST(MpmcVarSlotRingTest, mpmc_8x8_variable_packets) {
  varslot_mpmc_stress_test(8, 8, 600, 4096, 16384);
}


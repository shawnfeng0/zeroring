#include "zeroring/queue/mpmc_slot_ring.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

using SlotMq = zeroring::mpmc::SlotMq<uint32_t>;

namespace {

struct TrackedObject {
  static std::atomic<int> live_count;

  int value{0};

  TrackedObject() { live_count.fetch_add(1, std::memory_order_relaxed); }
  explicit TrackedObject(int v) : value(v) { live_count.fetch_add(1, std::memory_order_relaxed); }
  TrackedObject(const TrackedObject& other) : value(other.value) { live_count.fetch_add(1, std::memory_order_relaxed); }
  TrackedObject(TrackedObject&& other) noexcept : value(other.value) {
    live_count.fetch_add(1, std::memory_order_relaxed);
    other.value = 0;
  }
  TrackedObject& operator=(const TrackedObject&) = default;
  TrackedObject& operator=(TrackedObject&&) noexcept = default;
  ~TrackedObject() { live_count.fetch_sub(1, std::memory_order_relaxed); }

  static void ResetCounters() { live_count.store(0, std::memory_order_relaxed); }
};

std::atomic<int> TrackedObject::live_count{0};

}  // namespace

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

TEST(MpmcSlotRingTest, class_object_round_trip) {
  using SlotStringMq = zeroring::mpmc::SlotMq<std::string>;
  const auto queue = SlotStringMq::CreateWithPayload(16, 2);
  SlotStringMq::Producer producer(queue);
  SlotStringMq::Consumer consumer(queue);

  auto reservation = producer.Reserve(2);
  ASSERT_TRUE(reservation);
  reservation.data[0] = "hello";
  reservation.data[1] = "slot-class";
  producer.Commit(reservation, 2);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  auto packet0 = batch.next();
  ASSERT_TRUE(packet0);
  ASSERT_EQ(packet0.size, 1u);
  ASSERT_EQ(packet0.data[0], "hello");
  auto packet1 = batch.next();
  ASSERT_TRUE(packet1);
  ASSERT_EQ(packet1.size, 1u);
  ASSERT_EQ(packet1.data[0], "slot-class");
  ASSERT_FALSE(batch.next());
  consumer.Release(batch);
}

TEST(MpmcSlotRingTest, class_object_lifecycle_balanced_after_queue_destruction) {
  using SlotTrackedMq = zeroring::mpmc::SlotMq<TrackedObject>;
  TrackedObject::ResetCounters();

  {
    const auto queue = SlotTrackedMq::CreateWithPayload(32, 2);
    SlotTrackedMq::Producer producer(queue);
    SlotTrackedMq::Consumer consumer(queue);

    auto reservation = producer.Reserve(2);
    ASSERT_TRUE(reservation);
    reservation.data[0] = TrackedObject(101);
    reservation.data[1] = TrackedObject(202);
    producer.Commit(reservation, 2);

    auto batch = consumer.Read();
    ASSERT_TRUE(batch);
    auto packet0 = batch.next();
    ASSERT_TRUE(packet0);
    ASSERT_EQ(packet0.size, 1u);
    ASSERT_EQ(packet0.data[0].value, 101);
    auto packet1 = batch.next();
    ASSERT_TRUE(packet1);
    ASSERT_EQ(packet1.size, 1u);
    ASSERT_EQ(packet1.data[0].value, 202);
    ASSERT_FALSE(batch.next());
    consumer.Release(batch);

    ASSERT_GT(TrackedObject::live_count.load(std::memory_order_relaxed), 0);
  }

  ASSERT_EQ(TrackedObject::live_count.load(std::memory_order_relaxed), 0);
}

TEST(MpmcSlotRingTest, reserve_more_than_one_is_unsupported) {
  const auto queue = SlotMq::Create(64);
  SlotMq::Producer producer(queue);
  ASSERT_FALSE(producer.Reserve(2));
}

TEST(MpmcSlotRingTest, reserve_multiple_payloads_with_custom_layout) {
  const auto queue = SlotMq::CreateWithPayload(64, 4);
  SlotMq::Producer producer(queue);
  SlotMq::Consumer consumer(queue);

  auto reservation = producer.Reserve(3);
  ASSERT_TRUE(reservation);
  reservation.data[0] = 10;
  reservation.data[1] = 11;
  reservation.data[2] = 12;
  producer.Commit(reservation, 3);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  auto packet0 = batch.next();
  ASSERT_EQ(packet0.size, 1u);
  ASSERT_EQ(packet0.data[0], 10u);
  auto packet1 = batch.next();
  ASSERT_EQ(packet1.size, 1u);
  ASSERT_EQ(packet1.data[0], 11u);
  auto packet2 = batch.next();
  ASSERT_EQ(packet2.size, 1u);
  ASSERT_EQ(packet2.data[0], 12u);
  ASSERT_FALSE(batch.next());
  consumer.Release(batch);
}

TEST(MpmcSlotRingTest, reserve_larger_than_capacity_is_rejected) {
  const auto queue = SlotMq::CreateWithPayload(2, 8);
  SlotMq::Producer producer(queue);
  ASSERT_FALSE(producer.Reserve(3));
}


TEST(MpmcSlotRingTest, wrap_reserve_keeps_payload_contiguous_with_padding) {
  const auto queue = SlotMq::CreateWithPayload(4, 2);
  SlotMq::Producer producer(queue);
  SlotMq::Consumer consumer(queue);

  for (uint32_t i = 0; i < 3; ++i) {
    auto reservation = producer.Reserve(1);
    ASSERT_TRUE(reservation);
    reservation.data[0] = 100 + i;
    producer.Commit(reservation, 1);

    auto batch = consumer.Read();
    ASSERT_TRUE(batch);
    auto packet = batch.next();
    ASSERT_EQ(packet.size, 1u);
    ASSERT_EQ(packet.data[0], 100u + i);
    ASSERT_FALSE(batch.next());
    consumer.Release(batch);
  }

  auto wrapped = producer.Reserve(2);
  ASSERT_TRUE(wrapped);
  wrapped.data[0] = 7;
  wrapped.data[1] = 8;
  producer.Commit(wrapped, 2);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);

  auto padding_packet = batch.next();
  ASSERT_EQ(padding_packet.size, 0u);

  auto payload0 = batch.next();
  ASSERT_EQ(payload0.size, 1u);
  ASSERT_EQ(payload0.data[0], 7u);

  auto payload1 = batch.next();
  ASSERT_EQ(payload1.size, 1u);
  ASSERT_EQ(payload1.data[0], 8u);

  ASSERT_FALSE(batch.next());
  consumer.Release(batch);
}

TEST(MpmcSlotRingTest, wrap_disabled_returns_tail_contiguous_only) {
  const auto queue = SlotMq::CreateWithPayload(4, 4, true, false);
  SlotMq::Producer producer(queue);
  SlotMq::Consumer consumer(queue);

  auto first = producer.Reserve(3);
  ASSERT_TRUE(first);
  first.data[0] = 1;
  first.data[1] = 2;
  first.data[2] = 3;
  producer.Commit(first, 3);

  auto second = producer.Reserve(2);
  ASSERT_TRUE(second);
  ASSERT_EQ(second.capacity, 1u);
  second.data[0] = 9;
  producer.Commit(second, 1);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  std::vector<uint32_t> values;
  while (auto packet = batch.next()) {
    if (packet.size == 1) {
      values.push_back(packet.data[0]);
    }
  }
  consumer.Release(batch);

  ASSERT_EQ(values.size(), 4u);
  ASSERT_EQ(values[0], 1u);
  ASSERT_EQ(values[1], 2u);
  ASSERT_EQ(values[2], 3u);
  ASSERT_EQ(values[3], 9u);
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

TEST(MpmcSlotRingTest, reserve_or_wait_for_multislot_wakes_after_relevant_release) {
  const auto queue = SlotMq::CreateWithPayload(4, 2);
  SlotMq::Producer producer(queue);
  SlotMq::Producer waiting_producer(queue);
  SlotMq::Consumer consumer(queue);

  auto first = producer.Reserve(2);
  ASSERT_TRUE(first);
  first.data[0] = 1;
  first.data[1] = 2;
  producer.Commit(first, 2);

  auto second = producer.Reserve(2);
  ASSERT_TRUE(second);
  second.data[0] = 3;
  second.data[1] = 4;
  producer.Commit(second, 2);

  std::atomic<bool> waiter_ready{false};
  std::atomic<bool> waiter_done{false};
  std::thread waiter([&] {
    waiter_ready.store(true, std::memory_order_release);
    auto reservation = waiting_producer.ReserveOrWaitFor(2, std::chrono::milliseconds(200));
    ASSERT_TRUE(reservation);
    ASSERT_EQ(reservation.capacity, 2u);
    waiter_done.store(true, std::memory_order_release);
  });

  while (!waiter_ready.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  consumer.Release(batch);

  waiter.join();
  ASSERT_TRUE(waiter_done.load(std::memory_order_acquire));
}

TEST(MpmcSlotRingTest, reserve_or_wait_wraps_and_wakes_when_future_overlap_is_released) {
  const auto queue = SlotMq::CreateWithPayload(4, 2);
  SlotMq::Producer producer(queue);
  SlotMq::Producer waiting_producer(queue);
  SlotMq::Consumer consumer(queue);

  for (uint32_t i = 0; i < 3; ++i) {
    auto reservation = producer.Reserve(1);
    ASSERT_TRUE(reservation);
    reservation.data[0] = 10 + i;
    producer.Commit(reservation, 1);
  }

  std::atomic<bool> waiter_ready{false};
  std::atomic<bool> waiter_done{false};
  std::thread waiter([&] {
    waiter_ready.store(true, std::memory_order_release);
    auto reservation = waiting_producer.ReserveOrWaitFor(2, std::chrono::milliseconds(200));
    ASSERT_TRUE(reservation);
    ASSERT_EQ(reservation.capacity, 2u);
    waiter_done.store(true, std::memory_order_release);
  });

  while (!waiter_ready.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  consumer.Release(batch);

  waiter.join();
  ASSERT_TRUE(waiter_done.load(std::memory_order_acquire));
}

static void slot_mpmc_stress_test(uint32_t producer_count,
                                  uint32_t consumer_count,
                                  uint32_t messages_per_producer,
                                  size_t queue_capacity) {
  const auto queue = SlotMq::Create(queue_capacity);

  std::atomic<uint32_t> produced{0};
  std::atomic<uint32_t> consumed{0};
  std::vector<std::thread> producers;
  std::vector<std::thread> consumers;
  producers.reserve(producer_count);
  consumers.reserve(consumer_count);

  for (uint32_t i = 0; i < consumer_count; ++i) {
    consumers.emplace_back([&] {
      SlotMq::Consumer consumer(queue);
      const auto total_target = producer_count * messages_per_producer;
      while (consumed.load(std::memory_order_acquire) < total_target) {
        auto batch = consumer.ReadOrWait(std::chrono::milliseconds(50), [&] {
          return produced.load(std::memory_order_acquire) == total_target;
        });
        if (!batch) {
          if (produced.load(std::memory_order_acquire) == total_target) {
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

  for (uint32_t producer_id = 0; producer_id < producer_count; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      SlotMq::Producer producer(queue);
      for (uint32_t i = 0; i < messages_per_producer; ++i) {
        auto reservation = producer.ReserveOrWait(1);
        ASSERT_TRUE(reservation);
        reservation.data[0] = producer_id * messages_per_producer + i;
        producer.Commit(reservation, 1);
        produced.fetch_add(1, std::memory_order_release);
      }
      producer.Flush();
    });
  }

  for (auto &producer : producers) producer.join();
  queue->Notify();
  for (auto &consumer : consumers) consumer.join();

  ASSERT_EQ(consumed.load(std::memory_order_relaxed), producer_count * messages_per_producer);
}

TEST(MpmcSlotRingTest, mpmc_4x4) { slot_mpmc_stress_test(4, 4, 2000, 1024); }

TEST(MpmcSlotRingTest, mpmc_8x8) { slot_mpmc_stress_test(8, 8, 1000, 4096); }


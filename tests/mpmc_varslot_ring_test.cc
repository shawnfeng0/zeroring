#include "zeroring/queue/mpmc_varslot_ring.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

using VarSlotMq = zeroring::mpmc::VarSlotMq<uint32_t>;

namespace {

struct TrackedObjectV2 {
  static std::atomic<int> live_count;

  int value{0};

  TrackedObjectV2() { live_count.fetch_add(1, std::memory_order_relaxed); }
  explicit TrackedObjectV2(int v) : value(v) { live_count.fetch_add(1, std::memory_order_relaxed); }
  TrackedObjectV2(const TrackedObjectV2& other) : value(other.value) {
    live_count.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedObjectV2(TrackedObjectV2&& other) noexcept : value(other.value) {
    live_count.fetch_add(1, std::memory_order_relaxed);
    other.value = 0;
  }
  TrackedObjectV2& operator=(const TrackedObjectV2&) = default;
  TrackedObjectV2& operator=(TrackedObjectV2&&) noexcept = default;
  ~TrackedObjectV2() { live_count.fetch_sub(1, std::memory_order_relaxed); }

  static void ResetCounters() { live_count.store(0, std::memory_order_relaxed); }
};

std::atomic<int> TrackedObjectV2::live_count{0};

}  // namespace

TEST(MpmcVarSlotRingV2Test, basic_round_trip_variable_packet) {
  const auto queue = VarSlotMq::Create(256);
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

TEST(MpmcVarSlotRingV2Test, reserve_larger_than_capacity_is_rejected) {
  const auto queue = VarSlotMq::Create(32);
  VarSlotMq::Producer producer(queue);

  ASSERT_FALSE(producer.Reserve(0));
  ASSERT_FALSE(producer.Reserve(1024));
}

TEST(MpmcVarSlotRingV2Test, wrap_on_keeps_payload_contiguous) {
  const auto queue = VarSlotMq::Create(256, true, true);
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

TEST(MpmcVarSlotRingV2Test, push_pop_api_round_trip) {
  const auto queue = VarSlotMq::Create(256);
  VarSlotMq::Producer producer(queue);
  VarSlotMq::Consumer consumer(queue);

  producer.Push(7u);
  ASSERT_TRUE(producer.TryPush(8u));

  uint32_t value = 0;
  consumer.Pop(value);
  ASSERT_EQ(value, 7u);
  ASSERT_TRUE(consumer.TryPop(value));
  ASSERT_EQ(value, 8u);
}

TEST(MpmcVarSlotRingV2Test, class_object_lifecycle_balanced_after_queue_destruction) {
  using VarSlotTrackedMqV2 = zeroring::mpmc::VarSlotMq<TrackedObjectV2>;
  TrackedObjectV2::ResetCounters();

  {
    const auto queue = VarSlotTrackedMqV2::Create(512);
    VarSlotTrackedMqV2::Producer producer(queue);
    VarSlotTrackedMqV2::Consumer consumer(queue);

    auto reservation = producer.Reserve(3);
    ASSERT_TRUE(reservation);
    reservation.data[0] = TrackedObjectV2(7);
    reservation.data[1] = TrackedObjectV2(8);
    reservation.data[2] = TrackedObjectV2(9);
    producer.Commit(reservation, 3);

    auto batch = consumer.Read();
    ASSERT_TRUE(batch);
    auto packet = batch.next();
    ASSERT_TRUE(packet);
    ASSERT_EQ(packet.size, 3u);
    ASSERT_EQ(packet.data[0].value, 7);
    ASSERT_EQ(packet.data[1].value, 8);
    ASSERT_EQ(packet.data[2].value, 9);
    ASSERT_FALSE(batch.next());
    consumer.Release(batch);

    ASSERT_GT(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 0);
  }

  ASSERT_EQ(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 0);
}

TEST(MpmcVarSlotRingV2Test, mpmc_2x2_reserve1_smoke) {
  const auto queue = VarSlotMq::Create(2048, false, true);

  std::atomic<uint32_t> produced{0};
  std::atomic<uint32_t> consumed{0};
  constexpr uint32_t kProducers = 2;
  constexpr uint32_t kConsumers = 2;
  constexpr uint32_t kMessagesPerProducer = 500;
  constexpr uint32_t kTotal = kProducers * kMessagesPerProducer;

  std::vector<std::thread> producers;
  std::vector<std::thread> consumers;

  for (uint32_t c = 0; c < kConsumers; ++c) {
    consumers.emplace_back([&] {
      VarSlotMq::Consumer consumer(queue);
      while (consumed.load(std::memory_order_acquire) < kTotal) {
        auto batch = consumer.ReadOrWait(std::chrono::milliseconds(20), [&] {
          return produced.load(std::memory_order_acquire) == kTotal;
        });
        if (!batch) {
          continue;
        }
        uint32_t local = 0;
        while (auto packet = batch.next()) {
          local += static_cast<uint32_t>(packet.size);
        }
        consumed.fetch_add(local, std::memory_order_relaxed);
        consumer.Release(batch);
      }
    });
  }

  for (uint32_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p] {
      VarSlotMq::Producer producer(queue);
      for (uint32_t i = 0; i < kMessagesPerProducer; ++i) {
        auto reservation = producer.ReserveOrWait(1);
        ASSERT_TRUE(reservation);
        reservation.data[0] = p * 100000u + i;
        producer.Commit(reservation, 1);
        produced.fetch_add(1, std::memory_order_release);
      }
      producer.Flush();
    });
  }

  for (auto& t : producers) {
    t.join();
  }
  queue->Notify();
  for (auto& t : consumers) {
    t.join();
  }

  ASSERT_EQ(produced.load(std::memory_order_relaxed), kTotal);
  ASSERT_EQ(consumed.load(std::memory_order_relaxed), kTotal);
}

TEST(MpmcVarSlotRingV2Test, metadata_window_grows_from_tail_under_pressure) {
  // This requires more than the initial active descriptor window so V2 must
  // grow metadata capacity at runtime instead of stalling on inactive slots.
  const auto queue = VarSlotMq::Create(2048, false, true);
  VarSlotMq::Producer producer(queue);
  VarSlotMq::Consumer consumer(queue);

  constexpr uint32_t kReservations = 32;
  for (uint32_t i = 0; i < kReservations; ++i) {
    auto reservation = producer.Reserve(1);
    ASSERT_TRUE(reservation) << "reserve failed at i=" << i;
    reservation.data[0] = i;
    producer.Commit(reservation, 1);
  }

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  uint32_t count = 0;
  while (auto packet = batch.next()) {
    ASSERT_EQ(packet.size, 1u);
    ASSERT_EQ(packet.data[0], count);
    ++count;
  }
  ASSERT_EQ(count, kReservations);
  consumer.Release(batch);
}

TEST(MpmcVarSlotRingV2Test, mpmc_2x2_reserve8_internal_retry_pressure) {
  const auto queue = VarSlotMq::Create(4096, false, true);

  constexpr uint32_t kProducers = 2;
  constexpr uint32_t kConsumers = 2;
  constexpr uint32_t kMessagesPerProducer = 256;
  constexpr uint32_t kTotal = kProducers * kMessagesPerProducer;
  constexpr size_t kReserveSize = 8;

  std::atomic<uint32_t> produced{0};
  std::atomic<uint32_t> consumed{0};
  std::atomic<uint32_t> bad{0};

  std::vector<std::thread> producers;
  std::vector<std::thread> consumers;

  for (uint32_t c = 0; c < kConsumers; ++c) {
    consumers.emplace_back([&] {
      VarSlotMq::Consumer consumer(queue);
      while (consumed.load(std::memory_order_acquire) < kTotal) {
        auto batch = consumer.ReadOrWait(std::chrono::milliseconds(200), [&] {
          return produced.load(std::memory_order_acquire) == kTotal;
        });
        if (!batch) {
          continue;
        }

        uint32_t local = 0;
        while (auto packet = batch.next()) {
          ASSERT_EQ(packet.size, kReserveSize);
          ++local;
        }
        consumed.fetch_add(local, std::memory_order_relaxed);
        consumer.Release(batch);
      }
    });
  }

  for (uint32_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p] {
      VarSlotMq::Producer producer(queue);
      for (uint32_t i = 0; i < kMessagesPerProducer; ++i) {
        const uint32_t id = p * kMessagesPerProducer + i;
        auto reservation = producer.ReserveOrWait(kReserveSize);
        if (!reservation) {
          bad.fetch_add(1, std::memory_order_relaxed);
          queue->Notify();
          return;
        }

        for (size_t j = 0; j < kReserveSize; ++j) {
          reservation.data[j] = id + static_cast<uint32_t>(j);
        }
        producer.Commit(reservation, kReserveSize);
        produced.fetch_add(1, std::memory_order_release);
      }
      producer.Flush();
    });
  }

  for (auto &t : producers) {
    t.join();
  }
  queue->Notify();
  for (auto &t : consumers) {
    t.join();
  }

  ASSERT_EQ(bad.load(std::memory_order_relaxed), 0u);
  ASSERT_EQ(produced.load(std::memory_order_relaxed), kTotal);
  ASSERT_EQ(consumed.load(std::memory_order_relaxed), kTotal);
}



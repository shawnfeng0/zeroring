#include "zeroring/queue/mpmc_dynamic_varslot_ring.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

using DynamicVarSlotMq = zeroring::mpmc::DynamicVarSlotMq<uint32_t>;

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

TEST(MpmcDynamicVarSlotRingTest, basic_round_trip_variable_packet) {
  const auto queue = DynamicVarSlotMq::Create(256);
  DynamicVarSlotMq::Producer producer(queue);
  DynamicVarSlotMq::Consumer consumer(queue);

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

TEST(MpmcDynamicVarSlotRingTest, reserve_larger_than_capacity_is_rejected) {
  const auto queue = DynamicVarSlotMq::Create(32);
  DynamicVarSlotMq::Producer producer(queue);

  ASSERT_FALSE(producer.Reserve(0));
  ASSERT_FALSE(producer.Reserve(1024));
}

TEST(MpmcDynamicVarSlotRingTest, wrap_on_keeps_payload_contiguous) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(48, true, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto first = producer.Reserve(8);
  ASSERT_TRUE(first);
  for (uint8_t i = 0; i < 8; ++i) {
    first.data[i] = static_cast<uint8_t>(100 + i);
  }
  producer.Commit(first, 8);

  auto first_batch = consumer.ReadOne();
  ASSERT_TRUE(first_batch);
  consumer.Release(first_batch);

  auto second = producer.Reserve(8);
  ASSERT_TRUE(second);
  for (uint8_t i = 0; i < 8; ++i) {
    second.data[i] = static_cast<uint8_t>(10 + i);
  }
  producer.Commit(second, 8);

  auto batch = consumer.ReadOne();
  ASSERT_TRUE(batch);
  auto packet = batch.next();
  ASSERT_TRUE(packet);
  ASSERT_EQ(packet.size, 8u);
  for (size_t i = 0; i < packet.size; ++i) {
    ASSERT_EQ(packet.data[i], static_cast<uint8_t>(10 + i));
  }
  ASSERT_FALSE(batch.next());
  consumer.Release(batch);
}

TEST(MpmcDynamicVarSlotRingTest, push_pop_api_round_trip) {
  const auto queue = DynamicVarSlotMq::Create(256);
  DynamicVarSlotMq::Producer producer(queue);
  DynamicVarSlotMq::Consumer consumer(queue);

  producer.Push(7u);
  ASSERT_TRUE(producer.TryPush(8u));

  uint32_t value = 0;
  consumer.Pop(value);
  ASSERT_EQ(value, 7u);
  ASSERT_TRUE(consumer.TryPop(value));
  ASSERT_EQ(value, 8u);
}

TEST(MpmcDynamicVarSlotRingTest, pop_api_drains_multi_element_record_in_order) {
  const auto queue = DynamicVarSlotMq::Create(256);
  DynamicVarSlotMq::Producer producer(queue);
  DynamicVarSlotMq::Consumer consumer(queue);

  auto reservation = producer.Reserve(3);
  ASSERT_TRUE(reservation);
  reservation.data[0] = 10;
  reservation.data[1] = 11;
  reservation.data[2] = 12;
  producer.Commit(reservation, 3);

  uint32_t value = 0;
  consumer.Pop(value);
  ASSERT_EQ(value, 10u);
  ASSERT_TRUE(consumer.TryPop(value));
  ASSERT_EQ(value, 11u);
  consumer.Pop(value);
  ASSERT_EQ(value, 12u);
  ASSERT_FALSE(consumer.TryPop(value));
}

TEST(MpmcDynamicVarSlotRingTest, partial_commit_publishes_prefix_and_destroys_unused_objects) {
  using TrackedQueue = zeroring::mpmc::DynamicVarSlotMq<TrackedObjectV2>;
  TrackedObjectV2::ResetCounters();

  const auto queue = TrackedQueue::Create(256);
  TrackedQueue::Producer producer(queue);
  TrackedQueue::Consumer consumer(queue);

  auto reservation = producer.Reserve(3);
  ASSERT_TRUE(reservation);
  reservation.data[0] = TrackedObjectV2(1);
  reservation.data[1] = TrackedObjectV2(2);
  reservation.data[2] = TrackedObjectV2(3);

  ASSERT_EQ(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 3);
  producer.Commit(reservation, 1);
  ASSERT_EQ(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 1)
      << "Commit(real_size < capacity) should destroy unpublished tail objects immediately";

  auto batch = consumer.ReadOne();
  ASSERT_TRUE(batch);
  auto packet = batch.next();
  ASSERT_TRUE(packet);
  ASSERT_EQ(packet.size, 1u);
  ASSERT_EQ(packet.data[0].value, 1);
  ASSERT_FALSE(batch.next());

  consumer.Release(batch);
  ASSERT_EQ(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 0);
}

TEST(MpmcDynamicVarSlotRingTest, mixed_size_records_preserve_order_across_wrap) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(96, true, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto first = producer.Reserve(12);
  ASSERT_TRUE(first);
  for (uint8_t i = 0; i < 12; ++i) {
    first.data[i] = static_cast<uint8_t>(20 + i);
  }
  producer.Commit(first, 12);

  auto first_batch = consumer.ReadOne();
  ASSERT_TRUE(first_batch);
  consumer.Release(first_batch);

  auto second = producer.Reserve(12);
  ASSERT_TRUE(second);
  for (uint8_t i = 0; i < 12; ++i) {
    second.data[i] = static_cast<uint8_t>(40 + i);
  }
  producer.Commit(second, 12);

  auto third = producer.Reserve(4);
  ASSERT_TRUE(third);
  third.data[0] = 90;
  third.data[1] = 91;
  third.data[2] = 92;
  third.data[3] = 93;
  producer.Commit(third, 4);

  auto batch0 = consumer.Read();
  ASSERT_TRUE(batch0);
  auto packet0 = batch0.next();
  ASSERT_TRUE(packet0);
  ASSERT_EQ(packet0.size, 12u);
  for (size_t i = 0; i < packet0.size; ++i) {
    ASSERT_EQ(packet0.data[i], static_cast<uint8_t>(40 + i));
  }
  auto packet1 = batch0.next();
  ASSERT_TRUE(packet1);
  ASSERT_EQ(packet1.size, 4u);
  ASSERT_EQ(packet1.data[0], 90u);
  ASSERT_EQ(packet1.data[1], 91u);
  ASSERT_EQ(packet1.data[2], 92u);
  ASSERT_EQ(packet1.data[3], 93u);
  ASSERT_FALSE(batch0.next());
  consumer.Release(batch0);
}

TEST(MpmcDynamicVarSlotRingTest, exact_capacity_can_be_reused_after_full_release) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(64, false, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto fill_and_drain = [&] {
    size_t pushed = 0;
    for (;;) {
      auto reservation = producer.Reserve(1);
      if (!reservation) {
        break;
      }
      reservation.data[0] = static_cast<uint8_t>(pushed + 1);
      producer.Commit(reservation, 1);
      ++pushed;
    }

    ASSERT_EQ(pushed, 64u / (ByteQueue::kMetaBytesPerDescriptor + 1))
        << "64-byte arena should fit floor(total/(metadata+payload)) 1-byte messages per empty epoch";
    ASSERT_FALSE(producer.Reserve(1));

    auto batch = consumer.Read();
    ASSERT_TRUE(batch);
    size_t observed = 0;
    while (auto packet = batch.next()) {
      ASSERT_EQ(packet.size, 1u);
      ASSERT_EQ(packet.data[0], static_cast<uint8_t>(observed + 1));
      ++observed;
    }
    ASSERT_EQ(observed, pushed);
    consumer.Release(batch);
  };

  fill_and_drain();
  fill_and_drain();
}

TEST(MpmcDynamicVarSlotRingTest, class_object_lifecycle_balanced_after_queue_destruction) {
  using VarSlotTrackedMqV2 = zeroring::mpmc::DynamicVarSlotMq<TrackedObjectV2>;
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

    ASSERT_EQ(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 0);
  }

  ASSERT_EQ(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 0);
}

TEST(MpmcDynamicVarSlotRingTest, mpmc_2x2_reserve1_smoke) {
  const auto queue = DynamicVarSlotMq::Create(2048, false, true);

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
      DynamicVarSlotMq::Consumer consumer(queue);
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
      DynamicVarSlotMq::Producer producer(queue);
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

TEST(MpmcDynamicVarSlotRingTest, mpmc_2x2_reserve1_exactly_once_stress) {
  const auto queue = DynamicVarSlotMq::Create(4096, false, true);

  constexpr uint32_t kProducers = 2;
  constexpr uint32_t kConsumers = 2;
  constexpr uint32_t kMessagesPerProducer = 1000;
  constexpr uint32_t kTotal = kProducers * kMessagesPerProducer;

  std::atomic<uint32_t> produced{0};
  std::atomic<uint32_t> consumed{0};
  std::atomic<uint32_t> bad{0};
  std::vector<std::atomic<uint32_t>> seen(kTotal);
  for (auto &slot : seen) {
    slot.store(0, std::memory_order_relaxed);
  }

  std::vector<std::thread> consumers;
  for (uint32_t c = 0; c < kConsumers; ++c) {
    consumers.emplace_back([&] {
      DynamicVarSlotMq::Consumer consumer(queue);
      while (consumed.load(std::memory_order_acquire) < kTotal && bad.load(std::memory_order_acquire) == 0) {
        auto batch = consumer.ReadOrWait(std::chrono::milliseconds(20), [&] {
          return bad.load(std::memory_order_acquire) != 0 ||
                 (produced.load(std::memory_order_acquire) == kTotal &&
                  consumed.load(std::memory_order_acquire) >= kTotal);
        });
        if (!batch) {
          continue;
        }

        uint32_t local = 0;
        while (auto packet = batch.next()) {
          if (packet.size != 1u) {
            bad.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          const uint32_t id = packet.data[0];
          if (id >= kTotal) {
            bad.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          if (seen[id].fetch_add(1, std::memory_order_relaxed) != 0) {
            bad.fetch_add(1, std::memory_order_relaxed);
          }
          ++local;
        }
        if (local != 0) {
          consumed.fetch_add(local, std::memory_order_release);
        }
        consumer.Release(batch);
      }
    });
  }

  std::vector<std::thread> producers;
  for (uint32_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p] {
      DynamicVarSlotMq::Producer producer(queue);
      for (uint32_t i = 0; i < kMessagesPerProducer; ++i) {
        const uint32_t id = p * kMessagesPerProducer + i;
        auto reservation = producer.ReserveOrWaitFor(1, std::chrono::milliseconds(2000));
        if (!reservation) {
          bad.fetch_add(1, std::memory_order_relaxed);
          queue->Notify();
          return;
        }
        reservation.data[0] = id;
        producer.Commit(reservation, 1);
        produced.fetch_add(1, std::memory_order_release);
      }
      producer.Flush();
    });
  }

  for (auto &thread : producers) {
    thread.join();
  }
  queue->Notify();
  for (auto &thread : consumers) {
    thread.join();
  }

  ASSERT_EQ(produced.load(std::memory_order_relaxed), kTotal);
  ASSERT_EQ(consumed.load(std::memory_order_relaxed), kTotal);
  ASSERT_EQ(bad.load(std::memory_order_relaxed), 0u);
  for (uint32_t id = 0; id < kTotal; ++id) {
    ASSERT_EQ(seen[id].load(std::memory_order_relaxed), 1u) << "id=" << id;
  }
}

TEST(MpmcDynamicVarSlotRingTest, mpmc_4x4_reserve1_exactly_once_pressure) {
  const auto queue = DynamicVarSlotMq::Create(8192, false, true);

  constexpr uint32_t kProducers = 4;
  constexpr uint32_t kConsumers = 4;
  constexpr uint32_t kMessagesPerProducer = 500;
  constexpr uint32_t kTotal = kProducers * kMessagesPerProducer;

  std::atomic<uint32_t> produced{0};
  std::atomic<uint32_t> consumed{0};
  std::atomic<uint32_t> bad{0};
  std::vector<std::atomic<uint32_t>> seen(kTotal);
  for (auto &slot : seen) {
    slot.store(0, std::memory_order_relaxed);
  }

  std::vector<std::thread> consumers;
  for (uint32_t c = 0; c < kConsumers; ++c) {
    consumers.emplace_back([&] {
      DynamicVarSlotMq::Consumer consumer(queue);
      while (consumed.load(std::memory_order_acquire) < kTotal && bad.load(std::memory_order_acquire) == 0) {
        auto batch = consumer.ReadOrWait(std::chrono::milliseconds(20), [&] {
          return bad.load(std::memory_order_acquire) != 0 ||
                 (produced.load(std::memory_order_acquire) == kTotal &&
                  consumed.load(std::memory_order_acquire) >= kTotal);
        });
        if (!batch) {
          continue;
        }
        uint32_t local = 0;
        while (auto packet = batch.next()) {
          if (packet.size != 1u || packet.data[0] >= kTotal) {
            bad.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          if (seen[packet.data[0]].fetch_add(1, std::memory_order_relaxed) != 0) {
            bad.fetch_add(1, std::memory_order_relaxed);
          }
          ++local;
        }
        consumed.fetch_add(local, std::memory_order_release);
        consumer.Release(batch);
      }
    });
  }

  std::vector<std::thread> producers;
  for (uint32_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p] {
      DynamicVarSlotMq::Producer producer(queue);
      for (uint32_t i = 0; i < kMessagesPerProducer; ++i) {
        const uint32_t id = p * kMessagesPerProducer + i;
        auto reservation = producer.ReserveOrWaitFor(1, std::chrono::milliseconds(2000));
        if (!reservation) {
          bad.fetch_add(1, std::memory_order_relaxed);
          queue->Notify();
          return;
        }
        reservation.data[0] = id;
        producer.Commit(reservation, 1);
        produced.fetch_add(1, std::memory_order_release);
      }
      producer.Flush();
    });
  }

  for (auto &thread : producers) {
    thread.join();
  }
  queue->Notify();
  for (auto &thread : consumers) {
    thread.join();
  }

  ASSERT_EQ(produced.load(std::memory_order_relaxed), kTotal);
  ASSERT_EQ(consumed.load(std::memory_order_relaxed), kTotal);
  ASSERT_EQ(bad.load(std::memory_order_relaxed), 0u);
  for (uint32_t id = 0; id < kTotal; ++id) {
    ASSERT_EQ(seen[id].load(std::memory_order_relaxed), 1u) << "id=" << id;
  }
}

TEST(MpmcDynamicVarSlotRingTest, mpmc_2x2_mixed_payload_exactly_once_pressure) {
  const auto queue = DynamicVarSlotMq::Create(16384, true, true);

  constexpr uint32_t kProducers = 2;
  constexpr uint32_t kConsumers = 2;
  constexpr uint32_t kMessagesPerProducer = 500;
  constexpr uint32_t kTotal = kProducers * kMessagesPerProducer;

  auto payload_size_for = [](uint32_t id) { return static_cast<size_t>((id % 7u) + 1u); };
  auto payload_value = [](uint32_t id, size_t index) {
    return 0xA5000000u ^ (id * 257u) ^ static_cast<uint32_t>(index * 31u);
  };

  std::atomic<uint32_t> produced{0};
  std::atomic<uint32_t> consumed{0};
  std::atomic<uint32_t> bad{0};
  std::vector<std::atomic<uint32_t>> seen(kTotal);
  for (auto &slot : seen) {
    slot.store(0, std::memory_order_relaxed);
  }

  std::vector<std::thread> consumers;
  for (uint32_t c = 0; c < kConsumers; ++c) {
    consumers.emplace_back([&] {
      DynamicVarSlotMq::Consumer consumer(queue);
      while (consumed.load(std::memory_order_acquire) < kTotal && bad.load(std::memory_order_acquire) == 0) {
        auto batch = consumer.ReadOrWait(std::chrono::milliseconds(20), [&] {
          return bad.load(std::memory_order_acquire) != 0 ||
                 (produced.load(std::memory_order_acquire) == kTotal &&
                  consumed.load(std::memory_order_acquire) >= kTotal);
        });
        if (!batch) {
          continue;
        }

        uint32_t local = 0;
        while (auto packet = batch.next()) {
          if (packet.size == 0) {
            bad.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          const uint32_t id = packet.data[0];
          if (id >= kTotal || packet.size != payload_size_for(id)) {
            bad.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          for (size_t i = 1; i < packet.size; ++i) {
            if (packet.data[i] != payload_value(id, i)) {
              bad.fetch_add(1, std::memory_order_relaxed);
            }
          }
          if (seen[id].fetch_add(1, std::memory_order_relaxed) != 0) {
            bad.fetch_add(1, std::memory_order_relaxed);
          }
          ++local;
        }
        consumed.fetch_add(local, std::memory_order_release);
        consumer.Release(batch);
      }
    });
  }

  std::vector<std::thread> producers;
  for (uint32_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p] {
      DynamicVarSlotMq::Producer producer(queue);
      for (uint32_t i = 0; i < kMessagesPerProducer; ++i) {
        const uint32_t id = p * kMessagesPerProducer + i;
        const size_t size = payload_size_for(id);
        auto reservation = producer.ReserveOrWaitFor(size, std::chrono::milliseconds(2000));
        if (!reservation) {
          bad.fetch_add(1, std::memory_order_relaxed);
          queue->Notify();
          return;
        }
        reservation.data[0] = id;
        for (size_t j = 1; j < size; ++j) {
          reservation.data[j] = payload_value(id, j);
        }
        producer.Commit(reservation, size);
        produced.fetch_add(1, std::memory_order_release);
      }
      producer.Flush();
    });
  }

  for (auto &thread : producers) {
    thread.join();
  }
  queue->Notify();
  for (auto &thread : consumers) {
    thread.join();
  }

  ASSERT_EQ(produced.load(std::memory_order_relaxed), kTotal);
  ASSERT_EQ(consumed.load(std::memory_order_relaxed), kTotal);
  ASSERT_EQ(bad.load(std::memory_order_relaxed), 0u);
  for (uint32_t id = 0; id < kTotal; ++id) {
    ASSERT_EQ(seen[id].load(std::memory_order_relaxed), 1u) << "id=" << id;
  }
}


TEST(MpmcDynamicVarSlotRingTest, metadata_window_grows_from_tail_under_pressure) {
  const auto queue = DynamicVarSlotMq::Create(2048, false, true);
  DynamicVarSlotMq::Producer producer(queue);
  DynamicVarSlotMq::Consumer consumer(queue);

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

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, small_messages_should_exhaust_total_budget_not_static_meta_pool) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  constexpr size_t kTotalBudgetBytes = 1024;
  constexpr size_t kPayloadBytes = 1;
  constexpr size_t kMetaBytes = ByteQueue::kMetaBytesPerDescriptor;
  constexpr size_t kMinimumExpectedRecords = kTotalBudgetBytes / (kMetaBytes + kPayloadBytes);

  const auto queue = ByteQueue::Create(kTotalBudgetBytes, false, true);
  ByteQueue::Producer producer(queue);

  size_t reserved = 0;
  for (;;) {
    auto reservation = producer.Reserve(kPayloadBytes);
    if (!reservation) {
      break;
    }
    reservation.data[0] = static_cast<uint8_t>(reserved);
    producer.Commit(reservation, kPayloadBytes);
    ++reserved;
  }

  ASSERT_GE(reserved, kMinimumExpectedRecords)
      << "Option-A phase 1 should tune the empty epoch toward 1-byte messages instead of stalling on a tiny fixed descriptor pool";
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, small_messages_fit_epoch_tuned_budget) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  constexpr size_t kTotalBudgetBytes = 1024;
  constexpr size_t kExpectedRecords = kTotalBudgetBytes / (ByteQueue::kMetaBytesPerDescriptor + 1);

  const auto queue = ByteQueue::Create(kTotalBudgetBytes, false, false);
  ByteQueue::Producer producer(queue);

  size_t reserved = 0;
  for (;;) {
    auto reservation = producer.Reserve(1);
    if (!reservation) {
      break;
    }
    reservation.data[0] = static_cast<uint8_t>(reserved);
    producer.Commit(reservation, 1);
    ++reserved;
  }

  ASSERT_EQ(reserved, kExpectedRecords)
      << "an empty epoch tuned for 1-byte messages should fit exactly floor(total/(meta+payload)) records";
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, empty_epoch_relayout_allows_large_messages_after_small_burst) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(4096, false, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  size_t small_count = 0;
  for (;;) {
    auto reservation = producer.Reserve(1);
    if (!reservation) {
      break;
    }
    reservation.data[0] = static_cast<uint8_t>(small_count);
    producer.Commit(reservation, 1);
    ++small_count;
  }
  ASSERT_GT(small_count, 0u);

  size_t drained = 0;
  for (;;) {
    auto batch = consumer.Read();
    if (!batch) {
      break;
    }
    while (auto packet = batch.next()) {
      drained += packet.size;
    }
    consumer.Release(batch);
  }
  ASSERT_EQ(drained, small_count);

  size_t large_count = 0;
  for (;;) {
    auto reservation = producer.Reserve(1024);
    if (!reservation) {
      break;
    }
    for (size_t i = 0; i < 1024; ++i) {
      reservation.data[i] = static_cast<uint8_t>(i);
    }
    producer.Commit(reservation, 1024);
    ++large_count;
  }

  ASSERT_EQ(large_count, 3u)
      << "once the queue becomes empty, Option-A phase 1 should retune the shared arena for the next workload epoch";
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, dirty_payload_bytes_do_not_publish_uncommitted_reservation) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(256, false, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto reservation = producer.Reserve(4);
  ASSERT_TRUE(reservation);
  reservation.data[0] = 1;
  reservation.data[1] = 0;
  reservation.data[2] = 0;
  reservation.data[3] = 0;

  ASSERT_FALSE(consumer.ReadOne())
      << "stable metadata must be the only publish source; payload bytes that look like a turn must stay invisible";

  producer.Commit(reservation, 4);
  auto batch = consumer.ReadOne();
  ASSERT_TRUE(batch);
  auto packet = batch.next();
  ASSERT_TRUE(packet);
  ASSERT_EQ(packet.size, 4u);
  ASSERT_EQ(packet.data[0], 1u);
  ASSERT_EQ(packet.data[1], 0u);
  ASSERT_EQ(packet.data[2], 0u);
  ASSERT_EQ(packet.data[3], 0u);
  consumer.Release(batch);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, non_empty_epoch_does_not_relayout_for_larger_request) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(1024, false, false);
  ByteQueue::Producer producer(queue);

  auto small = producer.Reserve(1);
  ASSERT_TRUE(small);
  small.data[0] = 7;
  producer.Commit(small, 1);

  ASSERT_FALSE(producer.Reserve(900))
      << "while an epoch is non-empty, Option-A phase 1 must not move the metadata frontier under live descriptors";
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, empty_epoch_can_retune_multiple_times) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(4096, false, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto drain_all = [&] {
    size_t drained = 0;
    for (;;) {
      auto batch = consumer.Read();
      if (!batch) {
        break;
      }
      while (auto packet = batch.next()) {
        drained += packet.size;
      }
      consumer.Release(batch);
    }
    return drained;
  };

  auto large = producer.Reserve(1024);
  ASSERT_TRUE(large);
  large.data[0] = 11;
  large.data[1023] = 22;
  producer.Commit(large, 1024);
  ASSERT_EQ(drain_all(), 1024u);

  size_t small_count = 0;
  for (;;) {
    auto small = producer.Reserve(1);
    if (!small) {
      break;
    }
    small.data[0] = static_cast<uint8_t>(small_count);
    producer.Commit(small, 1);
    ++small_count;
  }
  ASSERT_EQ(small_count, 4096u / (ByteQueue::kMetaBytesPerDescriptor + 1));
  ASSERT_EQ(drain_all(), small_count);

  size_t large_count = 0;
  for (;;) {
    auto again = producer.Reserve(1024);
    if (!again) {
      break;
    }
    again.data[0] = static_cast<uint8_t>(large_count);
    producer.Commit(again, 1024);
    ++large_count;
  }
  ASSERT_EQ(large_count, 3u);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, reserve_or_wait_for_oversized_request_returns_before_timeout) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(64, false, false);
  ByteQueue::Producer producer(queue);

  const auto start = std::chrono::steady_clock::now();
  auto reservation = producer.ReserveOrWaitFor(1024, std::chrono::milliseconds(200));
  const auto elapsed = std::chrono::steady_clock::now() - start;

  ASSERT_FALSE(reservation);
  ASSERT_LT(elapsed, std::chrono::milliseconds(50))
      << "oversized requests should fail quickly instead of spinning until external test timeout";

  const auto wait_start = std::chrono::steady_clock::now();
  auto wait_reservation = producer.ReserveOrWait(1024);
  const auto wait_elapsed = std::chrono::steady_clock::now() - wait_start;
  ASSERT_FALSE(wait_reservation);
  ASSERT_LT(wait_elapsed, std::chrono::milliseconds(50))
      << "non-time-bounded ReserveOrWait must also reject impossible requests instead of waiting forever";
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, uncommitted_reservation_blocks_visibility_until_commit) {
  const auto queue = DynamicVarSlotMq::Create(256, false, false);
  DynamicVarSlotMq::Producer producer(queue);
  DynamicVarSlotMq::Consumer consumer(queue);

  auto first = producer.Reserve(1);
  ASSERT_TRUE(first);
  first.data[0] = 10;

  auto second = producer.Reserve(1);
  ASSERT_TRUE(second);
  second.data[0] = 20;
  producer.Commit(second, 1);

  ASSERT_FALSE(consumer.Read())
      << "stable descriptors preserve FIFO visibility: later committed messages cannot pass an earlier reserved descriptor";

  producer.Commit(first, 1);
  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  auto packet0 = batch.next();
  ASSERT_TRUE(packet0);
  ASSERT_EQ(packet0.size, 1u);
  ASSERT_EQ(packet0.data[0], 10u);
  auto packet1 = batch.next();
  ASSERT_TRUE(packet1);
  ASSERT_EQ(packet1.size, 1u);
  ASSERT_EQ(packet1.data[0], 20u);
  ASSERT_FALSE(batch.next());
  consumer.Release(batch);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, partial_commit_reclaims_full_claimed_payload_span) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(96, false, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto reservation = producer.Reserve(32);
  ASSERT_TRUE(reservation);
  reservation.data[0] = 7;
  producer.Commit(reservation, 1);

  ASSERT_FALSE(producer.Reserve(48))
      << "before release, the whole claimed 32-byte span must still be considered live";

  auto batch = consumer.ReadOne();
  ASSERT_TRUE(batch);
  auto packet = batch.next();
  ASSERT_TRUE(packet);
  ASSERT_EQ(packet.size, 1u);
  ASSERT_EQ(packet.data[0], 7u);
  consumer.Release(batch);

  auto after_release = producer.Reserve(48);
  ASSERT_TRUE(after_release)
      << "release must reclaim the full claimed span, not only the real_size prefix";
  after_release.data[0] = 9;
  producer.Commit(after_release, 1);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, reserve_or_wait_for_wakes_after_release_unblocks_capacity) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(80, false, true);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  for (uint8_t i = 0; i < 3; ++i) {
    auto reservation = producer.Reserve(1);
    ASSERT_TRUE(reservation);
    reservation.data[0] = static_cast<uint8_t>(10 + i);
    producer.Commit(reservation, 1);
  }
  ASSERT_FALSE(producer.Reserve(1));

  std::atomic<bool> started{false};
  std::atomic<bool> reserved{false};
  std::thread waiter([&] {
    ByteQueue::Producer waiting_producer(queue);
    started.store(true, std::memory_order_release);
    auto reservation = waiting_producer.ReserveOrWaitFor(1, std::chrono::milliseconds(500));
    if (reservation) {
      reservation.data[0] = 99;
      waiting_producer.Commit(reservation, 1);
      reserved.store(true, std::memory_order_release);
    }
  });

  while (!started.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  ASSERT_FALSE(reserved.load(std::memory_order_acquire));

  auto first_batch = consumer.ReadOne();
  ASSERT_TRUE(first_batch);
  auto first_packet = first_batch.next();
  ASSERT_TRUE(first_packet);
  ASSERT_EQ(first_packet.data[0], 10u);
  consumer.Release(first_batch);

  waiter.join();
  ASSERT_TRUE(reserved.load(std::memory_order_acquire));

  size_t remaining = 0;
  bool saw_waiter_value = false;
  for (;;) {
    auto batch = consumer.Read();
    if (!batch) {
      break;
    }
    while (auto packet = batch.next()) {
      for (size_t i = 0; i < packet.size; ++i) {
        saw_waiter_value = saw_waiter_value || packet.data[i] == 99u;
        ++remaining;
      }
    }
    consumer.Release(batch);
  }
  ASSERT_EQ(remaining, 3u);
  ASSERT_TRUE(saw_waiter_value);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, fifo_order_remains_clean_across_repeated_empty_epoch_retunes) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(2048, true, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto drain_expect = [&](const std::vector<uint8_t> &expected) {
    std::vector<uint8_t> observed;
    for (;;) {
      auto batch = consumer.Read();
      if (!batch) {
        break;
      }
      while (auto packet = batch.next()) {
        for (size_t i = 0; i < packet.size; ++i) {
          observed.push_back(packet.data[i]);
        }
      }
      consumer.Release(batch);
    }
    ASSERT_EQ(observed, expected);
  };

  auto large = producer.Reserve(512);
  ASSERT_TRUE(large);
  large.data[0] = 1;
  producer.Commit(large, 1);
  drain_expect(std::vector<uint8_t>{1});

  std::vector<uint8_t> small_expected;
  for (uint8_t i = 0; i < 8; ++i) {
    auto small = producer.Reserve(1);
    ASSERT_TRUE(small);
    small.data[0] = static_cast<uint8_t>(20 + i);
    producer.Commit(small, 1);
    small_expected.push_back(static_cast<uint8_t>(20 + i));
  }
  drain_expect(small_expected);

  auto large_again = producer.Reserve(512);
  ASSERT_TRUE(large_again);
  large_again.data[0] = 42;
  producer.Commit(large_again, 1);
  drain_expect(std::vector<uint8_t>{42});
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, wrapped_tail_gap_is_reclaimed_with_claimed_span) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(140, true, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto first = producer.Reserve(32);
  ASSERT_TRUE(first);
  first.data[0] = 1;
  producer.Commit(first, 1);

  auto second = producer.Reserve(32);
  ASSERT_TRUE(second);
  second.data[0] = 2;
  producer.Commit(second, 1);
  ASSERT_FALSE(producer.Reserve(24));

  auto first_batch = consumer.ReadOne();
  ASSERT_TRUE(first_batch);
  auto first_packet = first_batch.next();
  ASSERT_TRUE(first_packet);
  ASSERT_EQ(first_packet.data[0], 1u);
  consumer.Release(first_batch);

  auto wrapped = producer.Reserve(32);
  ASSERT_TRUE(wrapped) << "release of the first span should make room for a wrapped claim that also owns the tail gap";
  wrapped.data[0] = 3;
  producer.Commit(wrapped, 1);
  ASSERT_FALSE(producer.Reserve(1));

  auto rest = consumer.Read();
  ASSERT_TRUE(rest);
  auto packet1 = rest.next();
  ASSERT_TRUE(packet1);
  ASSERT_EQ(packet1.data[0], 2u);
  auto packet2 = rest.next();
  ASSERT_TRUE(packet2);
  ASSERT_EQ(packet2.data[0], 3u);
  ASSERT_FALSE(rest.next());
  consumer.Release(rest);

  auto after_empty = producer.Reserve(32);
  ASSERT_TRUE(after_empty)
      << "the wrapped record release must reclaim both payload and skipped tail gap before the next epoch starts";
  after_empty.data[0] = 4;
  producer.Commit(after_empty, 1);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, no_wrap_tail_reject_does_not_leave_unpublished_descriptor) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(80, false, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto first = producer.Reserve(1);
  ASSERT_TRUE(first);
  first.data[0] = 1;
  producer.Commit(first, 1);

  auto fill_tail = producer.Reserve(5);
  ASSERT_TRUE(fill_tail);
  fill_tail.data[0] = 9;
  producer.Commit(fill_tail, 1);

  ASSERT_FALSE(producer.Reserve(4))
      << "no-wrap reserve that cannot fit in the tail must not leave its descriptor invisible";

  auto first_batch = consumer.Read();
  ASSERT_TRUE(first_batch);
  auto first_packet = first_batch.next();
  ASSERT_TRUE(first_packet);
  ASSERT_EQ(first_packet.data[0], 1u);
  auto fill_packet = first_batch.next();
  ASSERT_TRUE(fill_packet);
  ASSERT_EQ(fill_packet.data[0], 9u);
  ASSERT_FALSE(first_batch.next());
  consumer.Release(first_batch);

  auto second = producer.Reserve(1);
  ASSERT_TRUE(second) << "queue should remain usable after the rejected no-wrap tail claim";
  second.data[0] = 2;
  producer.Commit(second, 1);

  auto rest = consumer.Read();
  ASSERT_TRUE(rest) << "consumer must be able to advance through the rejected descriptor tombstone";
  auto second_packet = rest.next();
  ASSERT_TRUE(second_packet);
  ASSERT_EQ(second_packet.data[0], 2u);
  ASSERT_FALSE(rest.next());
  consumer.Release(rest);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, descriptor_pressure_can_online_expand_metadata_when_payload_frontier_is_safe) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(128, false, false);
  ByteQueue::Producer producer(queue);

  auto first = producer.Reserve(24);
  ASSERT_TRUE(first);
  first.data[0] = 10;
  producer.Commit(first, 1);

  auto second = producer.Reserve(24);
  ASSERT_TRUE(second);
  second.data[0] = 20;
  producer.Commit(second, 1);

  auto third = producer.Reserve(1);
  ASSERT_TRUE(third)
      << "2A may online-activate another metadata slot when the stolen frontier range does not overlap active payload";
  third.data[0] = 30;
  producer.Commit(third, 1);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, online_metadata_expand_rejects_when_frontier_would_overlap_active_payload) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(128, false, false);
  ByteQueue::Producer producer(queue);

  for (uint8_t i = 0; i < 3; ++i) {
    auto reservation = producer.Reserve(16);
    ASSERT_TRUE(reservation) << "reserve failed at i=" << static_cast<int>(i);
    reservation.data[0] = static_cast<uint8_t>(10 + i);
    producer.Commit(reservation, 1);
  }

  ASSERT_FALSE(producer.Reserve(1))
      << "2A online metadata grow must not steal a frontier range that overlaps an active payload span";
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, online_metadata_expand_rejects_when_frontier_would_overlap_wrapped_tail_gap) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(128, true, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto first = producer.Reserve(24);
  ASSERT_TRUE(first);
  first.data[0] = 1;
  producer.Commit(first, 1);

  auto second = producer.Reserve(24);
  ASSERT_TRUE(second);
  second.data[0] = 2;
  producer.Commit(second, 1);

  auto first_batch = consumer.ReadOne();
  ASSERT_TRUE(first_batch);
  consumer.Release(first_batch);

  auto wrapped = producer.Reserve(24);
  ASSERT_TRUE(wrapped);
  wrapped.data[0] = 3;
  producer.Commit(wrapped, 1);

  ASSERT_FALSE(producer.Reserve(1))
      << "the skipped high tail gap of a wrapped claim is live until release and must block metadata frontier growth";

  auto rest = consumer.Read();
  ASSERT_TRUE(rest);
  consumer.Release(rest);

  auto after_release = producer.Reserve(1);
  ASSERT_TRUE(after_release)
      << "after the wrapped claim is released, metadata growth may use the formerly skipped tail gap";
  after_release.data[0] = 4;
  producer.Commit(after_release, 1);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, failed_empty_epoch_retune_keeps_queue_usable_for_smaller_request) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(128, false, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  ASSERT_FALSE(producer.Reserve(4096));

  auto small = producer.Reserve(1);
  ASSERT_TRUE(small) << "a failed impossible retune must not corrupt the existing empty queue state";
  small.data[0] = 77;
  producer.Commit(small, 1);

  auto batch = consumer.ReadOne();
  ASSERT_TRUE(batch);
  auto packet = batch.next();
  ASSERT_TRUE(packet);
  ASSERT_EQ(packet.size, 1u);
  ASSERT_EQ(packet.data[0], 77u);
  consumer.Release(batch);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, claimed_but_unreleased_batch_prevents_empty_epoch_retune) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(256, false, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto small = producer.Reserve(1);
  ASSERT_TRUE(small);
  small.data[0] = 5;
  producer.Commit(small, 1);

  auto batch = consumer.ReadOne();
  ASSERT_TRUE(batch);
  auto packet = batch.next();
  ASSERT_TRUE(packet);
  ASSERT_EQ(packet.data[0], 5u);

  ASSERT_FALSE(producer.Reserve(200))
      << "a claimed-but-unreleased batch is not an empty epoch and must not permit frontier retune";

  consumer.Release(batch);
  auto large = producer.Reserve(200);
  ASSERT_TRUE(large) << "after release completes the epoch, the next request may retune the arena";
  large.data[0] = 9;
  producer.Commit(large, 1);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, non_trivial_lifecycle_balanced_across_empty_epoch_retunes) {
  using TrackedQueue = zeroring::mpmc::DynamicVarSlotMq<TrackedObjectV2>;
  TrackedObjectV2::ResetCounters();

  const auto queue = TrackedQueue::Create(1024, false, false);
  TrackedQueue::Producer producer(queue);
  TrackedQueue::Consumer consumer(queue);

  auto drain_all = [&] {
    for (;;) {
      auto batch = consumer.Read();
      if (!batch) {
        break;
      }
      while (auto packet = batch.next()) {
        (void)packet;
      }
      consumer.Release(batch);
    }
    ASSERT_EQ(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 0);
  };

  auto first = producer.Reserve(8);
  ASSERT_TRUE(first);
  first.data[0] = TrackedObjectV2(1);
  producer.Commit(first, 1);
  ASSERT_EQ(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 1);
  drain_all();

  for (int i = 0; i < 6; ++i) {
    auto small = producer.Reserve(1);
    ASSERT_TRUE(small);
    small.data[0] = TrackedObjectV2(10 + i);
    producer.Commit(small, 1);
  }
  ASSERT_EQ(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 6);
  drain_all();

  auto again = producer.Reserve(8);
  ASSERT_TRUE(again);
  again.data[0] = TrackedObjectV2(99);
  producer.Commit(again, 1);
  ASSERT_EQ(TrackedObjectV2::live_count.load(std::memory_order_relaxed), 1);
  drain_all();
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, read_or_wait_does_not_skip_earlier_uncommitted_descriptor) {
  const auto queue = DynamicVarSlotMq::Create(256, false, true);
  DynamicVarSlotMq::Producer producer(queue);
  DynamicVarSlotMq::Consumer consumer(queue);

  auto first = producer.Reserve(1);
  ASSERT_TRUE(first);
  first.data[0] = 1;

  auto second = producer.Reserve(1);
  ASSERT_TRUE(second);
  second.data[0] = 2;
  producer.Commit(second, 1);

  auto before_first_commit = consumer.ReadOrWait(std::chrono::milliseconds(10));
  ASSERT_FALSE(before_first_commit)
      << "ReadOrWait must not treat a later committed descriptor as visible before the FIFO predecessor commits";

  producer.Commit(first, 1);
  auto batch = consumer.ReadOrWait(std::chrono::milliseconds(100));
  ASSERT_TRUE(batch);
  auto packet0 = batch.next();
  ASSERT_TRUE(packet0);
  ASSERT_EQ(packet0.data[0], 1u);
  auto packet1 = batch.next();
  ASSERT_TRUE(packet1);
  ASSERT_EQ(packet1.data[0], 2u);
  ASSERT_FALSE(batch.next());
  consumer.Release(batch);
}

TEST(MpmcDynamicVarSlotRingSharedArenaTargetTest, online_metadata_expand_preserves_existing_descriptor_visibility) {
  using ByteQueue = zeroring::mpmc::DynamicVarSlotMq<uint8_t>;

  const auto queue = ByteQueue::Create(128, false, false);
  ByteQueue::Producer producer(queue);
  ByteQueue::Consumer consumer(queue);

  auto large_epoch_seed = producer.Reserve(24);
  ASSERT_TRUE(large_epoch_seed);
  large_epoch_seed.data[0] = 1;
  producer.Commit(large_epoch_seed, 1);

  auto second = producer.Reserve(24);
  ASSERT_TRUE(second);
  second.data[0] = 2;
  producer.Commit(second, 1);

  auto third = producer.Reserve(1);
  ASSERT_TRUE(third)
      << "2A should activate a new metadata backing slot without changing old descriptor turn/index mapping";
  third.data[0] = 3;
  producer.Commit(third, 1);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  auto packet0 = batch.next();
  ASSERT_TRUE(packet0);
  ASSERT_EQ(packet0.data[0], 1u);
  auto packet1 = batch.next();
  ASSERT_TRUE(packet1);
  ASSERT_EQ(packet1.data[0], 2u);
  auto packet2 = batch.next();
  ASSERT_TRUE(packet2);
  ASSERT_EQ(packet2.data[0], 3u);
  ASSERT_FALSE(batch.next());
  consumer.Release(batch);
}


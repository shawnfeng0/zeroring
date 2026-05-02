#include "zeroring/queue/mpmc_varslot_ring.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

using VarSlotMq = zeroring::mpmc::VarSlotMq<uint32_t>;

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

// ─── Stress helpers ──────────────────────────────────────────────────────────

// varslot_mpmc_stress_test: count-only (backward compat)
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
        uint32_t batch_payloads = 0;
        while (auto packet = batch.next()) {
          ASSERT_EQ(packet.size, 2u);
          batch_payloads += static_cast<uint32_t>(packet.size);
        }
        ASSERT_GT(batch_payloads, 0u);
        consumed_payload_count.fetch_add(batch_payloads, std::memory_order_relaxed);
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

// varslot_mpmc_integrity_test: data-integrity + large reserve_size
// Each producer embeds a unique monotonic token; consumers collect all tokens
// and verify the full set was received exactly once (no duplicates, no drops).
static void varslot_mpmc_integrity_test(uint32_t producer_count,
                                        uint32_t consumer_count,
                                        uint32_t reservations_per_producer,
                                        uint32_t reserve_size,
                                        uint32_t metadata_slots,
                                        uint32_t payload_slots) {
  // Token layout: high 16 bits = producer_id, low 16 bits = reservation index.
  // Each slot gets (token << 8 | element_offset) so every element is unique.
  const uint32_t total_elements = producer_count * reservations_per_producer * reserve_size;

  const auto queue = VarSlotMq::CreateWithLayout(metadata_slots, payload_slots,
                                                 /*enable_notify=*/false,
                                                 /*enable_wrap=*/true);

  std::atomic<uint32_t> produced_count{0};
  std::atomic<uint32_t> consumed_count{0};

  // Use a mutex-protected set to verify uniqueness.
  std::mutex set_mutex;
  std::unordered_set<uint32_t> received_tokens;
  received_tokens.reserve(total_elements);

  std::vector<std::thread> producers;
  std::vector<std::thread> consumers;
  producers.reserve(producer_count);
  consumers.reserve(consumer_count);

  for (uint32_t c = 0; c < consumer_count; ++c) {
    consumers.emplace_back([&] {
      VarSlotMq::Consumer consumer(queue);
      while (consumed_count.load(std::memory_order_acquire) < total_elements) {
        auto batch = consumer.ReadOrWait(std::chrono::milliseconds(50), [&] {
          return produced_count.load(std::memory_order_acquire) == total_elements;
        });
        if (!batch) continue;
        while (auto packet = batch.next()) {
          std::lock_guard<std::mutex> lk(set_mutex);
          for (size_t e = 0; e < packet.size; ++e) {
            ASSERT_TRUE(received_tokens.insert(packet.data[e]).second)
                << "Duplicate token: " << packet.data[e];
          }
          consumed_count.fetch_add(static_cast<uint32_t>(packet.size), std::memory_order_relaxed);
        }
        consumer.Release(batch);
      }
    });
  }

  for (uint32_t p = 0; p < producer_count; ++p) {
    producers.emplace_back([&, p] {
      VarSlotMq::Producer producer(queue);
      for (uint32_t r = 0; r < reservations_per_producer; ++r) {
        auto reservation = producer.ReserveOrWait(reserve_size);
        ASSERT_TRUE(reservation);
        const uint32_t base_token = (p << 16) | (r & 0xFFFF);
        for (uint32_t e = 0; e < reserve_size && e < static_cast<uint32_t>(reservation.capacity); ++e) {
          reservation.data[e] = (base_token << 8) | e;
        }
        const size_t real = std::min<size_t>(reserve_size, reservation.capacity);
        producer.Commit(reservation, real);
        produced_count.fetch_add(static_cast<uint32_t>(real), std::memory_order_release);
      }
      producer.Flush();
    });
  }

  for (auto &t : producers) t.join();
  queue->Notify();
  for (auto &t : consumers) t.join();

  ASSERT_EQ(consumed_count.load(std::memory_order_relaxed), total_elements);
}

// ─── Original tests ───────────────────────────────────────────────────────────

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

TEST(MpmcVarSlotRingTest, class_object_round_trip_variable_packet) {
  using VarSlotStringMq = zeroring::mpmc::VarSlotMq<std::string>;
  const auto queue = VarSlotStringMq::CreateWithLayout(16, 64);
  VarSlotStringMq::Producer producer(queue);
  VarSlotStringMq::Consumer consumer(queue);

  auto reservation = producer.Reserve(3);
  ASSERT_TRUE(reservation);
  reservation.data[0] = "hello";
  reservation.data[1] = "varslot";
  reservation.data[2] = "class";
  producer.Commit(reservation, 3);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  auto packet = batch.next();
  ASSERT_TRUE(packet);
  ASSERT_EQ(packet.size, 3u);
  ASSERT_EQ(packet.data[0], "hello");
  ASSERT_EQ(packet.data[1], "varslot");
  ASSERT_EQ(packet.data[2], "class");
  ASSERT_FALSE(batch.next());
  consumer.Release(batch);
}

TEST(MpmcVarSlotRingTest, class_object_lifecycle_balanced_after_queue_destruction) {
  using VarSlotTrackedMq = zeroring::mpmc::VarSlotMq<TrackedObject>;
  TrackedObject::ResetCounters();

  {
    const auto queue = VarSlotTrackedMq::CreateWithLayout(16, 64);
    VarSlotTrackedMq::Producer producer(queue);
    VarSlotTrackedMq::Consumer consumer(queue);

    auto reservation = producer.Reserve(3);
    ASSERT_TRUE(reservation);
    reservation.data[0] = TrackedObject(7);
    reservation.data[1] = TrackedObject(8);
    reservation.data[2] = TrackedObject(9);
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

    ASSERT_GT(TrackedObject::live_count.load(std::memory_order_relaxed), 0);
  }

  ASSERT_EQ(TrackedObject::live_count.load(std::memory_order_relaxed), 0);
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

TEST(MpmcVarSlotRingTest, read_batches_adjacent_published_descriptors) {
  const auto queue = VarSlotMq::CreateWithLayout(16, 32);
  VarSlotMq::Producer producer(queue);
  VarSlotMq::Consumer consumer(queue);

  auto first = producer.Reserve(2);
  ASSERT_TRUE(first);
  first.data[0] = 10;
  first.data[1] = 11;
  producer.Commit(first, 2);

  auto second = producer.Reserve(3);
  ASSERT_TRUE(second);
  second.data[0] = 20;
  second.data[1] = 21;
  second.data[2] = 22;
  producer.Commit(second, 3);

  auto third = producer.Reserve(1);
  ASSERT_TRUE(third);
  third.data[0] = 30;
  producer.Commit(third, 1);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);

  auto packet0 = batch.next();
  ASSERT_TRUE(packet0);
  ASSERT_EQ(packet0.size, 2u);
  ASSERT_EQ(packet0.data[0], 10u);
  ASSERT_EQ(packet0.data[1], 11u);

  auto packet1 = batch.next();
  ASSERT_TRUE(packet1);
  ASSERT_EQ(packet1.size, 3u);
  ASSERT_EQ(packet1.data[0], 20u);
  ASSERT_EQ(packet1.data[1], 21u);
  ASSERT_EQ(packet1.data[2], 22u);

  auto packet2 = batch.next();
  ASSERT_TRUE(packet2);
  ASSERT_EQ(packet2.size, 1u);
  ASSERT_EQ(packet2.data[0], 30u);
  ASSERT_FALSE(batch.next());

  consumer.Release(batch);
}

TEST(MpmcVarSlotRingTest, read_batches_across_metadata_wrap) {
  const auto queue = VarSlotMq::CreateWithLayout(4, 32);
  VarSlotMq::Producer producer(queue);
  VarSlotMq::Consumer consumer(queue);

  for (uint32_t value = 0; value < 3; ++value) {
    auto reservation = producer.Reserve(1);
    ASSERT_TRUE(reservation);
    reservation.data[0] = value;
    producer.Commit(reservation, 1);
  }

  auto first_batch = consumer.Read();
  ASSERT_TRUE(first_batch);
  for (uint32_t expected = 0; expected < 3; ++expected) {
    auto packet = first_batch.next();
    ASSERT_TRUE(packet);
    ASSERT_EQ(packet.size, 1u);
    ASSERT_EQ(packet.data[0], expected);
  }
  ASSERT_FALSE(first_batch.next());
  consumer.Release(first_batch);

  for (uint32_t value = 3; value < 6; ++value) {
    auto reservation = producer.Reserve(1);
    ASSERT_TRUE(reservation);
    reservation.data[0] = value;
    producer.Commit(reservation, 1);
  }

  auto wrapped_batch = consumer.Read();
  ASSERT_TRUE(wrapped_batch);
  for (uint32_t expected = 3; expected < 6; ++expected) {
    auto packet = wrapped_batch.next();
    ASSERT_TRUE(packet);
    ASSERT_EQ(packet.size, 1u);
    ASSERT_EQ(packet.data[0], expected);
  }
  ASSERT_FALSE(wrapped_batch.next());
  consumer.Release(wrapped_batch);
}

TEST(MpmcVarSlotRingTest, batched_release_recycles_payload_and_descriptors) {
  const auto queue = VarSlotMq::CreateWithLayout(4, 8, true, true);
  VarSlotMq::Producer producer(queue);
  VarSlotMq::Consumer consumer(queue);

  auto first = producer.Reserve(3);
  ASSERT_TRUE(first);
  first.data[0] = 1;
  first.data[1] = 2;
  first.data[2] = 3;
  producer.Commit(first, 3);

  auto second = producer.Reserve(3);
  ASSERT_TRUE(second);
  second.data[0] = 4;
  second.data[1] = 5;
  second.data[2] = 6;
  producer.Commit(second, 3);

  auto batch = consumer.Read();
  ASSERT_TRUE(batch);
  ASSERT_TRUE(batch.next());
  ASSERT_TRUE(batch.next());
  ASSERT_FALSE(batch.next());
  consumer.Release(batch);

  auto recycled = producer.Reserve(6);
  ASSERT_TRUE(recycled);
  ASSERT_EQ(recycled.capacity, 6u);
}

TEST(MpmcVarSlotRingTest, out_of_order_release_reclaims_when_frontier_catches_up) {
  const auto queue = VarSlotMq::CreateWithLayout(4, 8, true, true);
  VarSlotMq::Producer producer(queue);
  VarSlotMq::Consumer consumer0(queue);
  VarSlotMq::Consumer consumer1(queue);

  auto first = producer.Reserve(3);
  ASSERT_TRUE(first);
  first.data[0] = 1;
  first.data[1] = 2;
  first.data[2] = 3;
  producer.Commit(first, 3);

  auto packet0 = consumer0.Read();
  ASSERT_TRUE(packet0);
  auto first_payload = packet0.next();
  ASSERT_TRUE(first_payload);
  ASSERT_EQ(first_payload.size, 3u);

  auto second = producer.Reserve(3);
  ASSERT_TRUE(second);
  second.data[0] = 4;
  second.data[1] = 5;
  second.data[2] = 6;
  producer.Commit(second, 3);


  auto packet1 = consumer1.Read();
  ASSERT_TRUE(packet1);
  auto second_payload = packet1.next();
  ASSERT_TRUE(second_payload);
  ASSERT_EQ(second_payload.size, 3u);

  consumer1.Release(packet1);
  ASSERT_FALSE(producer.Reserve(6));

  consumer0.Release(packet0);
  auto recycled = producer.Reserve(6);
  ASSERT_TRUE(recycled);
  ASSERT_EQ(recycled.capacity, 6u);
}

TEST(MpmcVarSlotRingTest, release_frontier_progress_under_4x4_reserve1_contention) {
  constexpr uint32_t kProducerCount = 4;
  constexpr uint32_t kConsumerCount = 4;
  constexpr uint32_t kMessagesPerProducer = 20000;
  constexpr uint32_t kTotalMessages = kProducerCount * kMessagesPerProducer;

  const auto queue = VarSlotMq::CreateWithLayout(1024, 1024,
                                                 /*enable_notify=*/false,
                                                 /*enable_wrap=*/true);

  std::atomic<bool> stop{false};
  std::atomic<bool> failed{false};
  std::atomic<uint32_t> active_producers{kProducerCount};
  std::atomic<uint32_t> produced{0};
  std::atomic<uint32_t> consumed{0};
  std::atomic<uint32_t> released_batches{0};

  std::vector<std::thread> producers;
  std::vector<std::thread> consumers;
  producers.reserve(kProducerCount);
  consumers.reserve(kConsumerCount);

  for (uint32_t producer_id = 0; producer_id < kProducerCount; ++producer_id) {
    producers.emplace_back([&, producer_id] {
      VarSlotMq::Producer producer(queue);
      for (uint32_t i = 0; i < kMessagesPerProducer && !stop.load(std::memory_order_acquire); ++i) {
        VarSlotMq::Reservation reservation;
        while (!stop.load(std::memory_order_acquire)) {
          reservation = producer.Reserve(1);
          if (reservation) {
            break;
          }
          std::this_thread::yield();
        }
        if (!reservation) {
          break;
        }
        reservation.data[0] = producer_id * kMessagesPerProducer + i;
        producer.Commit(reservation, 1);
        produced.fetch_add(1, std::memory_order_release);
      }
      active_producers.fetch_sub(1, std::memory_order_release);
    });
  }

  for (uint32_t consumer_id = 0; consumer_id < kConsumerCount; ++consumer_id) {
    (void)consumer_id;
    consumers.emplace_back([&] {
      VarSlotMq::Consumer consumer(queue);
      while (!stop.load(std::memory_order_acquire)) {
        if (active_producers.load(std::memory_order_acquire) == 0 &&
            consumed.load(std::memory_order_acquire) >= kTotalMessages) {
          break;
        }

        auto batch = consumer.Read();
        if (!batch) {
          std::this_thread::yield();
          continue;
        }

        uint32_t local_consumed = 0;
        while (auto packet = batch.next()) {
          if (packet.size != 1u) {
            failed.store(true, std::memory_order_release);
            stop.store(true, std::memory_order_release);
            break;
          }
          ++local_consumed;
        }

        if (local_consumed == 0) {
          failed.store(true, std::memory_order_release);
          stop.store(true, std::memory_order_release);
        }

        consumed.fetch_add(local_consumed, std::memory_order_release);
        consumer.Release(batch);
        released_batches.fetch_add(1, std::memory_order_release);
      }
    });
  }

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  auto last_progress_time = std::chrono::steady_clock::now();
  uint32_t last_produced = 0;
  uint32_t last_consumed = 0;
  uint32_t last_released_batches = 0;

  while (consumed.load(std::memory_order_acquire) < kTotalMessages &&
         std::chrono::steady_clock::now() < deadline && !failed.load(std::memory_order_acquire)) {
    const auto current_produced = produced.load(std::memory_order_acquire);
    const auto current_consumed = consumed.load(std::memory_order_acquire);
    const auto current_released_batches = released_batches.load(std::memory_order_acquire);
    if (current_produced != last_produced || current_consumed != last_consumed ||
        current_released_batches != last_released_batches) {
      last_produced = current_produced;
      last_consumed = current_consumed;
      last_released_batches = current_released_batches;
      last_progress_time = std::chrono::steady_clock::now();
    } else if (current_produced > current_consumed &&
               std::chrono::steady_clock::now() - last_progress_time > std::chrono::milliseconds(500)) {
      failed.store(true, std::memory_order_release);
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }

  if (consumed.load(std::memory_order_acquire) < kTotalMessages) {
    failed.store(true, std::memory_order_release);
  }
  stop.store(true, std::memory_order_release);
  queue->Notify();

  for (auto &producer : producers) {
    producer.join();
  }
  for (auto &consumer : consumers) {
    consumer.join();
  }

  ASSERT_FALSE(failed.load(std::memory_order_acquire))
      << "produced=" << produced.load(std::memory_order_relaxed)
      << " consumed=" << consumed.load(std::memory_order_relaxed)
      << " released_batches=" << released_batches.load(std::memory_order_relaxed)
      << " active_producers=" << active_producers.load(std::memory_order_relaxed);
  ASSERT_EQ(produced.load(std::memory_order_relaxed), kTotalMessages);
  ASSERT_EQ(consumed.load(std::memory_order_relaxed), kTotalMessages);
}


// ─── Count-based stress tests ─────────────────────────────────────────────────

TEST(MpmcVarSlotRingTest, mpmc_2x2_variable_packets) {
  varslot_mpmc_stress_test(2, 2, 1000, 1024, 4096);
}

TEST(MpmcVarSlotRingTest, mpmc_8x8_variable_packets) {
  varslot_mpmc_stress_test(8, 8, 600, 4096, 16384);
}

// ─── Data-integrity stress tests (catch sequence ownership races) ─────────────

// reserve_size=1 — single-element reservation, baseline correctness
TEST(MpmcVarSlotRingTest, mpmc_integrity_8x8_reserve1) {
  varslot_mpmc_integrity_test(8, 8, 1000, /*reserve_size=*/1, 2048, 65536);
}

// reserve_size=1 with a single consumer — MPSC-like release path
TEST(MpmcVarSlotRingTest, mpmc_integrity_8x1_reserve1) {
  varslot_mpmc_integrity_test(8, 1, 1500, /*reserve_size=*/1, 2048, 65536);
}

// reserve_size=4 (> 2, previously entered the fetch_add high-contention path)
TEST(MpmcVarSlotRingTest, mpmc_integrity_4x4_reserve4) {
  varslot_mpmc_integrity_test(4, 4, 800, /*reserve_size=*/4, 1024, 16384);
}

// reserve_size=8, high producer count
TEST(MpmcVarSlotRingTest, mpmc_integrity_8x8_reserve8) {
  varslot_mpmc_integrity_test(8, 8, 500, /*reserve_size=*/8, 2048, 65536);
}

// reserve_size=16 — previously deadlocked due to fetch_add race
TEST(MpmcVarSlotRingTest, mpmc_integrity_8x8_reserve16) {
  varslot_mpmc_integrity_test(8, 8, 400, /*reserve_size=*/16, 2048, 131072);
}

// reserve_size=32, squeeze the queue hard (small metadata ring)
TEST(MpmcVarSlotRingTest, mpmc_integrity_8x4_reserve32_tight) {
  varslot_mpmc_integrity_test(8, 4, 300, /*reserve_size=*/32, 64, 65536);
}

// reserve_size=32 with a single consumer — large-batch MPSC-style contention
TEST(MpmcVarSlotRingTest, mpmc_integrity_8x1_reserve32) {
  varslot_mpmc_integrity_test(8, 1, 400, /*reserve_size=*/32, 256, 65536);
}

// 16 producers × 8 consumers — maximum contention on reserve_lock_
TEST(MpmcVarSlotRingTest, mpmc_integrity_16x8_reserve8_high_contention) {
  varslot_mpmc_integrity_test(16, 8, 300, /*reserve_size=*/8, 4096, 131072);
}

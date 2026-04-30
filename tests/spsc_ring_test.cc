#include "zeroring/queue/spsc_ring.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cinttypes>
#include <chrono>
#include <random>
#include <thread>

template <typename T>
static void spsc(const uint32_t buffer_size, const uint64_t limit) {
  auto buffer = T::Create(buffer_size);

  std::thread write_thread{[&] {
    typename T::Producer producer(buffer);
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<uint32_t> dis(1, std::max<uint32_t>(buffer_size / 100, 2));
    uint64_t write_count = 0;
    while (write_count < limit) {
      size_t size = dis(gen);

      auto reservation = producer.Reserve(size);
      while (!reservation) {
        std::this_thread::yield();
        reservation = producer.Reserve(size);
      }
      for (size_t i = 0; i < size; ++i) reservation.data[i] = write_count++;
      producer.Commit(reservation, size);
    }
  }};

  std::thread read_thread{[&] {
    typename T::Consumer consumer(buffer);
    uint64_t read_count = 0;
    while (read_count < limit) {
      auto data = consumer.Read();

      if (!data) {
        std::this_thread::yield();
        continue;
      }

      while (const auto packet = data.next()) {
        for (size_t i = 0; i < packet.size; ++i) {
          ASSERT_EQ(packet.data[i], read_count++);
        }
      }
      consumer.Release(data);
    }
  }};

  write_thread.join();
  read_thread.join();
  printf("Finished test: buffer_size: %u, limit: %" PRIu64 "\n", buffer_size, limit);
}

TEST(BipBufferTestSingle, singl_producer_single_consumer) {
  spsc<zeroring::spsc::Mq<uint32_t>>(1 << 4, 1024 * 1024);
  spsc<zeroring::spsc::Mq<uint32_t>>(1 << 6, 1024 * 1024);
  spsc<zeroring::spsc::Mq<uint32_t>>(1 << 8, 1024 * 1024);
  spsc<zeroring::spsc::Mq<uint32_t>>(1 << 10, 1024 * 1024);
  spsc<zeroring::spsc::Mq<uint32_t>>(1 << 12, 1024 * 1024);
  spsc<zeroring::spsc::Mq<uint32_t>>(1 << 14, 1024 * 1024);
  spsc<zeroring::spsc::Mq<uint32_t>>(1 << 16, 1024 * 1024);
}

TEST(BipBufferTestSingle, producer_refreshes_cached_tail_before_wrap_reserve) {
  using Queue = zeroring::spsc::Mq<uint32_t>;
  const auto queue = Queue::Create(8);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto first = producer.Reserve(6);
  ASSERT_TRUE(first);
  for (uint32_t i = 0; i < 6; ++i) {
    first.data[i] = i;
  }
  producer.Commit(first, 6);

  for (uint32_t expected = 0; expected < 3; ++expected) {
    uint32_t value = 0;
    consumer.Pop(value);
    ASSERT_EQ(value, expected);
  }

  ASSERT_FALSE(producer.Reserve(5));

  for (uint32_t expected = 3; expected < 5; ++expected) {
    uint32_t value = 0;
    consumer.Pop(value);
    ASSERT_EQ(value, expected);
  }

  auto wrapped = producer.Reserve(5);
  ASSERT_TRUE(wrapped);
  ASSERT_EQ(wrapped.capacity, 5u);
  ASSERT_TRUE(wrapped.wrapped);
}

TEST(BipBufferTestSingle, no_notify_read_or_wait_observes_later_commit) {
  using Queue = zeroring::spsc::Mq<uint32_t>;
  const auto queue = Queue::Create(8, false);
  std::atomic<bool> consumer_ready{false};

  std::thread consumer_thread([&] {
    Queue::Consumer consumer(queue);
    consumer_ready.store(true, std::memory_order_release);
    auto packet = consumer.ReadOrWait(std::chrono::milliseconds(200));
    ASSERT_TRUE(packet);
    auto chunk = packet.next();
    ASSERT_TRUE(chunk);
    ASSERT_EQ(chunk.size, 1u);
    ASSERT_EQ(chunk.data[0], 42u);
    consumer.Release(packet);
  });

  while (!consumer_ready.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }

  Queue::Producer producer(queue);
  auto reservation = producer.Reserve(1);
  ASSERT_TRUE(reservation);
  reservation.data[0] = 42;
  producer.Commit(reservation, 1);

  consumer_thread.join();
}

TEST(BipBufferTestSingle, no_notify_reserve_or_wait_observes_later_release) {
  using Queue = zeroring::spsc::Mq<uint32_t>;
  const auto queue = Queue::Create(4, false);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto full = producer.Reserve(4);
  ASSERT_TRUE(full);
  for (uint32_t i = 0; i < 4; ++i) {
    full.data[i] = i;
  }
  producer.Commit(full, 4);

  std::atomic<bool> producer_ready{false};
  std::thread producer_thread([&] {
    Queue::Producer waiting_producer(queue);
    producer_ready.store(true, std::memory_order_release);
    auto reservation = waiting_producer.ReserveOrWaitFor(2, std::chrono::milliseconds(200));
    ASSERT_TRUE(reservation);
    ASSERT_EQ(reservation.capacity, 2u);
  });

  while (!producer_ready.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }

  auto packet = consumer.Read();
  ASSERT_TRUE(packet);
  consumer.Release(packet);

  producer_thread.join();
}

TEST(BipBufferTestSingle, no_notify_wait_for_times_out) {
  using Queue = zeroring::spsc::Mq<uint32_t>;
  const auto queue = Queue::Create(8, false);
  Queue::Consumer consumer(queue);

  auto packet = consumer.ReadOrWait(std::chrono::milliseconds(5));
  ASSERT_FALSE(packet);
}


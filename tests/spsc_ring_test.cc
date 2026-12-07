#include "zeroring/spsc_ring.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <random>
#include <thread>

namespace {

void run_spsc_stream(const uint32_t buffer_size, const uint64_t limit) {
  using Queue = zeroring::SpscRing<uint32_t>;
  zeroring::SpscOptions opt;
  opt.capacity = buffer_size;
  opt.enable_notify = false;
  auto buffer = Queue::Create(opt);

  std::thread write_thread{[&] {
    Queue::Producer producer(buffer);
    std::mt19937 gen(12345u + buffer_size);
    std::uniform_int_distribution<uint32_t> dis(1, std::max<uint32_t>(buffer_size / 100, 2));
    uint64_t write_count = 0;
    while (write_count < limit) {
      const size_t size = std::min<size_t>(dis(gen), static_cast<size_t>(limit - write_count));

      auto reservation = producer.try_reserve(size);
      while (!reservation) {
        std::this_thread::yield();
        reservation = producer.try_reserve(size);
      }
      for (size_t i = 0; i < size; ++i) {
        reservation.emplace_back(static_cast<uint32_t>(write_count++));
      }
      reservation.commit(size);
    }
  }};

  std::thread read_thread{[&] {
    Queue::Consumer consumer(buffer);
    uint64_t read_count = 0;
    while (read_count < limit) {
      auto data = consumer.try_read();
      if (!data) {
        std::this_thread::yield();
        continue;
      }

      while (const auto packet = data.next()) {
        for (size_t i = 0; i < packet.size; ++i) {
          ASSERT_EQ(packet.data[i], static_cast<uint32_t>(read_count++));
        }
      }
      data.release();
    }
  }};

  write_thread.join();
  read_thread.join();
  std::printf("Finished test: buffer_size: %u, limit: %" PRIu64 "\n", buffer_size, limit);
}

}  // namespace

TEST(BipBufferTestSingle, singl_producer_single_consumer) {
  run_spsc_stream(1 << 4, 256 * 1024);
  run_spsc_stream(1 << 6, 256 * 1024);
  run_spsc_stream(1 << 8, 256 * 1024);
  run_spsc_stream(1 << 10, 256 * 1024);
  run_spsc_stream(1 << 12, 256 * 1024);
  run_spsc_stream(1 << 14, 256 * 1024);
  run_spsc_stream(1 << 16, 256 * 1024);
}

TEST(BipBufferTestSingle, producer_refreshes_cached_tail_before_wrap_reserve) {
  using Queue = zeroring::SpscRing<uint32_t>;
  zeroring::SpscOptions opt;
  opt.capacity = 8;
  const auto queue = Queue::Create(opt);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto first = producer.try_reserve(6);
  ASSERT_TRUE(first);
  for (uint32_t i = 0; i < 6; ++i) {
    first.emplace_back(i);
  }
  first.commit(6);

  for (uint32_t expected = 0; expected < 3; ++expected) {
    uint32_t value = 0;
    consumer.pop(value);
    ASSERT_EQ(value, expected);
  }

  ASSERT_FALSE(producer.try_reserve(5));

  for (uint32_t expected = 3; expected < 5; ++expected) {
    uint32_t value = 0;
    consumer.pop(value);
    ASSERT_EQ(value, expected);
  }

  auto wrapped = producer.try_reserve(5);
  ASSERT_TRUE(wrapped);
  ASSERT_EQ(wrapped.capacity(), 5u);
  ASSERT_TRUE(wrapped.wrapped());
  wrapped.cancel();
}

TEST(BipBufferTestSingle, no_notify_read_or_wait_observes_later_commit) {
  using Queue = zeroring::SpscRing<uint32_t>;
  zeroring::SpscOptions opt;
  opt.capacity = 8;
  opt.enable_notify = false;
  const auto queue = Queue::Create(opt);
  std::atomic<bool> consumer_ready{false};

  std::thread consumer_thread([&] {
    Queue::Consumer consumer(queue);
    consumer_ready.store(true, std::memory_order_release);
    auto packet = consumer.read_for(std::chrono::milliseconds(200));
    ASSERT_TRUE(packet);
    auto chunk = packet.next();
    ASSERT_TRUE(chunk);
    ASSERT_EQ(chunk.size, 1u);
    ASSERT_EQ(chunk.data[0], 42u);
    packet.release();
  });

  while (!consumer_ready.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }

  Queue::Producer producer(queue);
  auto reservation = producer.try_reserve(1);
  ASSERT_TRUE(reservation);
  reservation.emplace_back(42u);
  reservation.commit(1);

  consumer_thread.join();
}

TEST(BipBufferTestSingle, no_notify_reserve_or_wait_observes_later_release) {
  using Queue = zeroring::SpscRing<uint32_t>;
  zeroring::SpscOptions opt;
  opt.capacity = 4;
  opt.enable_notify = false;
  const auto queue = Queue::Create(opt);
  Queue::Consumer consumer(queue);

  {
    Queue::Producer producer(queue);
    auto full = producer.try_reserve(4);
    ASSERT_TRUE(full);
    for (uint32_t i = 0; i < 4; ++i) {
      full.emplace_back(i);
    }
    full.commit(4);
  }

  std::atomic<bool> producer_ready{false};
  std::thread producer_thread([&] {
    Queue::Producer waiting_producer(queue);
    producer_ready.store(true, std::memory_order_release);
    auto reservation = waiting_producer.reserve_for(2, std::chrono::milliseconds(200));
    ASSERT_TRUE(reservation);
    ASSERT_EQ(reservation.capacity(), 2u);
    reservation.cancel();
  });

  while (!producer_ready.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }

  auto packet = consumer.try_read();
  ASSERT_TRUE(packet);
  packet.release();

  producer_thread.join();
}

TEST(BipBufferTestSingle, no_notify_wait_for_times_out) {
  using Queue = zeroring::SpscRing<uint32_t>;
  zeroring::SpscOptions opt;
  opt.capacity = 8;
  opt.enable_notify = false;
  const auto queue = Queue::Create(opt);
  Queue::Consumer consumer(queue);

  auto packet = consumer.read_for(std::chrono::milliseconds(5));
  ASSERT_FALSE(packet);
}

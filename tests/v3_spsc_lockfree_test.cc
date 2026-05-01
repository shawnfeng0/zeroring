#include "zeroring/queue/v3_queue.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

namespace {

class V3SpscLockfreeTest : public ::testing::Test {};

// Test that spsc_fixed trait uses the generic mutex-based implementation for now
// In future, this will be optimized to use lock-free atomics
TEST_F(V3SpscLockfreeTest, basic_round_trip) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 16;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  // Produce 3 items
  auto res = producer.reserve(3);
  ASSERT_TRUE(res);
  res.emplace_back(10);
  res.emplace_back(20);
  res.emplace_back(30);
  res.commit(3);

  // Consume 3 items
  auto batch = consumer.read();
  ASSERT_TRUE(batch);
  ASSERT_EQ(batch.size(), 3);

  auto chunk = batch.next();
  ASSERT_TRUE(chunk);
  ASSERT_EQ(chunk.size, 3);
  EXPECT_EQ(chunk.data[0], 10);
  EXPECT_EQ(chunk.data[1], 20);
  EXPECT_EQ(chunk.data[2], 30);

  batch.release();
}

// Test with non-trivial types
TEST_F(V3SpscLockfreeTest, string_round_trip) {
  using Queue = zeroring::v3::Queue<std::string, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 8;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  // Produce strings
  ASSERT_TRUE(producer.try_emplace("hello"));
  ASSERT_TRUE(producer.try_emplace("world"));

  // Consume strings
  std::string out;
  ASSERT_TRUE(consumer.try_pop(out));
  EXPECT_EQ(out, "hello");

  ASSERT_TRUE(consumer.try_pop(out));
  EXPECT_EQ(out, "world");

  EXPECT_FALSE(consumer.try_pop(out));
}

// Test wrap-around behavior
TEST_F(V3SpscLockfreeTest, wrap_around_contiguous_access) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 8;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  // Fill and consume to create wrap scenario
  for (int round = 0; round < 3; ++round) {
    auto res = producer.reserve(3);
    ASSERT_TRUE(res);
    for (int i = 0; i < 3; ++i) {
      res.emplace_back(round * 100 + i);
    }
    res.commit(3);

    auto batch = consumer.read();
    ASSERT_TRUE(batch);
    auto chunk = batch.next();
    ASSERT_TRUE(chunk);
    batch.release();
  }
}

// Test multiple reserve/commit cycles
TEST_F(V3SpscLockfreeTest, multiple_reserve_commit_cycles) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 32;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  // Issue many small reservations
  std::vector<int> expected;
  for (int i = 0; i < 10; ++i) {
    auto res = producer.reserve(1);
    ASSERT_TRUE(res);
    res.emplace_back(i * 100);
    res.commit(1);
    expected.push_back(i * 100);
  }

  // Consume all
  int idx = 0;
  while (idx < 10) {
    int out;
    if (consumer.try_pop(out)) {
      EXPECT_EQ(out, expected[idx]);
      ++idx;
    }
  }
}

}  // namespace



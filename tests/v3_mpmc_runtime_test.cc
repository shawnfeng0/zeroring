#include "zeroring/queue/v3_queue.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

namespace {

using FixedStringQ = zeroring::v3::Queue<std::string, zeroring::v3::traits::mpmc_fixed>;
using VariableStringQ = zeroring::v3::Queue<std::string, zeroring::v3::traits::mpmc_variable>;

TEST(V3MpmcRuntimeTest, fixed_round_trip_with_class_object) {
  zeroring::v3::QueueOptions opt;
  opt.meta_capacity = 64;
  opt.payload_capacity = 4;
  const auto queue = FixedStringQ::Create(opt);

  FixedStringQ::Producer producer(queue);
  FixedStringQ::Consumer consumer(queue);

  auto reservation = producer.reserve(2);
  ASSERT_TRUE(reservation);
  reservation.emplace_back("fixed-a");
  reservation.emplace_back("fixed-b");
  reservation.commit(2);

  auto batch = consumer.read();
  ASSERT_TRUE(batch);
  auto c0 = batch.next();
  ASSERT_TRUE(c0);
  ASSERT_EQ(c0.size, 1u);
  ASSERT_EQ(c0.data[0], "fixed-a");
  auto c1 = batch.next();
  ASSERT_TRUE(c1);
  ASSERT_EQ(c1.size, 1u);
  ASSERT_EQ(c1.data[0], "fixed-b");
  ASSERT_FALSE(batch.next());
  batch.release();
}

TEST(V3MpmcRuntimeTest, variable_round_trip_with_class_object) {
  zeroring::v3::QueueOptions opt;
  opt.meta_capacity = 64;
  opt.payload_capacity = 64;
  const auto queue = VariableStringQ::Create(opt);

  VariableStringQ::Producer producer(queue);
  VariableStringQ::Consumer consumer(queue);

  auto reservation = producer.reserve(3);
  ASSERT_TRUE(reservation);
  reservation.emplace_back("var-a");
  reservation.emplace_back("var-b");
  reservation.emplace_back("var-c");
  reservation.commit(3);

  auto batch = consumer.read();
  ASSERT_TRUE(batch);
  auto c = batch.next();
  ASSERT_TRUE(c);
  ASSERT_EQ(c.size, 3u);
  ASSERT_EQ(c.data[0], "var-a");
  ASSERT_EQ(c.data[1], "var-b");
  ASSERT_EQ(c.data[2], "var-c");
  ASSERT_FALSE(batch.next());
  batch.release();
}

TEST(V3MpmcRuntimeTest, fixed_close_rejects_try_push) {
  zeroring::v3::QueueOptions opt;
  opt.meta_capacity = 16;
  opt.payload_capacity = 1;
  const auto queue = FixedStringQ::Create(opt);
  FixedStringQ::Producer producer(queue);

  queue->close();
  ASSERT_TRUE(queue->is_closed());
  EXPECT_FALSE(producer.try_push(std::string("after-close")));
}

TEST(V3MpmcRuntimeTest, variable_close_rejects_try_push) {
  zeroring::v3::QueueOptions opt;
  opt.meta_capacity = 16;
  opt.payload_capacity = 16;
  const auto queue = VariableStringQ::Create(opt);
  VariableStringQ::Producer producer(queue);

  queue->close();
  ASSERT_TRUE(queue->is_closed());
  EXPECT_FALSE(producer.try_push(std::string("after-close")));
}

TEST(V3MpmcRuntimeTest, fixed_close_wakes_reserve_for_early) {
  using namespace std::chrono;
  zeroring::v3::QueueOptions opt;
  opt.meta_capacity = 2;
  opt.payload_capacity = 1;
  const auto queue = FixedStringQ::Create(opt);
  FixedStringQ::Producer producer(queue);

  ASSERT_TRUE(producer.try_push(std::string("a")));
  ASSERT_TRUE(producer.try_push(std::string("b")));

  std::atomic<bool> done{false};
  std::atomic<bool> got_reservation{true};
  std::atomic<int64_t> elapsed_ms{-1};

  std::thread waiter([&] {
    const auto start = steady_clock::now();
    auto reservation = producer.reserve_for(1, seconds(3));
    elapsed_ms.store(duration_cast<milliseconds>(steady_clock::now() - start).count(), std::memory_order_release);
    got_reservation.store(static_cast<bool>(reservation), std::memory_order_release);
    done.store(true, std::memory_order_release);
  });

  std::this_thread::sleep_for(milliseconds(20));
  queue->close();
  waiter.join();

  ASSERT_TRUE(done.load(std::memory_order_acquire));
  EXPECT_FALSE(got_reservation.load(std::memory_order_acquire));
  EXPECT_LT(elapsed_ms.load(std::memory_order_acquire), 1000);
}

TEST(V3MpmcRuntimeTest, variable_close_wakes_read_for_early) {
  using namespace std::chrono;
  zeroring::v3::QueueOptions opt;
  opt.meta_capacity = 16;
  opt.payload_capacity = 16;
  const auto queue = VariableStringQ::Create(opt);
  VariableStringQ::Consumer consumer(queue);

  std::atomic<bool> done{false};
  std::atomic<bool> got_batch{true};
  std::atomic<int64_t> elapsed_ms{-1};

  std::thread waiter([&] {
    const auto start = steady_clock::now();
    auto batch = consumer.read_for(seconds(3));
    elapsed_ms.store(duration_cast<milliseconds>(steady_clock::now() - start).count(), std::memory_order_release);
    got_batch.store(static_cast<bool>(batch), std::memory_order_release);
    done.store(true, std::memory_order_release);
  });

  std::this_thread::sleep_for(milliseconds(20));
  queue->close();
  waiter.join();

  ASSERT_TRUE(done.load(std::memory_order_acquire));
  EXPECT_FALSE(got_batch.load(std::memory_order_acquire));
  EXPECT_LT(elapsed_ms.load(std::memory_order_acquire), 1000);
}

TEST(V3MpmcRuntimeTest, fixed_close_unblocks_multiple_reserve_waiters) {
  using namespace std::chrono;
  zeroring::v3::QueueOptions opt;
  opt.meta_capacity = 2;
  opt.payload_capacity = 1;
  const auto queue = FixedStringQ::Create(opt);

  // Keep queue full so reserve_for waiters block until close().
  FixedStringQ::Producer filler(queue);
  ASSERT_TRUE(filler.try_push(std::string("a")));
  ASSERT_TRUE(filler.try_push(std::string("b")));

  constexpr int kWaiters = 4;
  std::atomic<int> done{0};
  std::atomic<int> succeeded{0};
  std::vector<std::thread> threads;
  threads.reserve(kWaiters);

  for (int i = 0; i < kWaiters; ++i) {
    threads.emplace_back([&, i] {
      FixedStringQ::Producer producer(queue);
      auto r = producer.reserve_for(1, seconds(3));
      if (r) {
        ++succeeded;
        r.cancel();
      }
      ++done;
    });
  }

  std::this_thread::sleep_for(milliseconds(30));
  const auto close_begin = steady_clock::now();
  queue->close();
  for (auto& t : threads) {
    t.join();
  }
  const auto close_elapsed = duration_cast<milliseconds>(steady_clock::now() - close_begin).count();

  EXPECT_EQ(done.load(std::memory_order_acquire), kWaiters);
  EXPECT_EQ(succeeded.load(std::memory_order_acquire), 0);
  EXPECT_LT(close_elapsed, 1000);
}

TEST(V3MpmcRuntimeTest, variable_close_unblocks_multiple_read_waiters) {
  using namespace std::chrono;
  zeroring::v3::QueueOptions opt;
  opt.meta_capacity = 16;
  opt.payload_capacity = 16;
  const auto queue = VariableStringQ::Create(opt);

  constexpr int kWaiters = 4;
  std::atomic<int> done{0};
  std::atomic<int> succeeded{0};
  std::vector<std::thread> threads;
  threads.reserve(kWaiters);

  for (int i = 0; i < kWaiters; ++i) {
    threads.emplace_back([&] {
      VariableStringQ::Consumer consumer(queue);
      auto b = consumer.read_for(seconds(3));
      if (b) {
        ++succeeded;
        b.release();
      }
      ++done;
    });
  }

  std::this_thread::sleep_for(milliseconds(30));
  const auto close_begin = steady_clock::now();
  queue->close();
  for (auto& t : threads) {
    t.join();
  }
  const auto close_elapsed = duration_cast<milliseconds>(steady_clock::now() - close_begin).count();

  EXPECT_EQ(done.load(std::memory_order_acquire), kWaiters);
  EXPECT_EQ(succeeded.load(std::memory_order_acquire), 0);
  EXPECT_LT(close_elapsed, 1000);
}

}  // namespace


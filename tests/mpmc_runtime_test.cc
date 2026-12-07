#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include "zeroring/mpmc_ring.h"

namespace {

using FrameStringQ = zeroring::MpmcRing<std::string>;

TEST(V3MpmcRuntimeTest, variable_round_trip_with_class_object) {
  zeroring::MpmcOptions opt;
  opt.capacity = 64;
  const auto queue = FrameStringQ::Create(opt);

  FrameStringQ::Producer producer(queue);
  FrameStringQ::Consumer consumer(queue);

  auto reservation = producer.try_reserve(3);
  ASSERT_TRUE(reservation);
  reservation.emplace_back("var-a");
  reservation.emplace_back("var-b");
  reservation.emplace_back("var-c");
  reservation.commit(3);

  auto batch = consumer.try_read();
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

TEST(V3MpmcRuntimeTest, variable_close_rejects_try_push) {
  zeroring::MpmcOptions opt;
  opt.capacity = 16;
  const auto queue = FrameStringQ::Create(opt);
  FrameStringQ::Producer producer(queue);

  queue->close();
  ASSERT_TRUE(queue->is_closed());
  ASSERT_FALSE(producer.try_push(std::string("after-close")));
}

TEST(V3MpmcRuntimeTest, close_wakes_reserve_for_early) {
  using namespace std::chrono;
  zeroring::MpmcOptions opt;
  opt.capacity = 2;
  const auto queue = FrameStringQ::Create(opt);
  FrameStringQ::Producer producer(queue);

  while (producer.try_push(std::string("fill"))) {
  }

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
  ASSERT_FALSE(got_reservation.load(std::memory_order_acquire));
  ASSERT_LT(elapsed_ms.load(std::memory_order_acquire), 1000);
}

TEST(V3MpmcRuntimeTest, variable_close_wakes_read_for_early) {
  using namespace std::chrono;
  zeroring::MpmcOptions opt;
  opt.capacity = 16;
  const auto queue = FrameStringQ::Create(opt);
  FrameStringQ::Consumer consumer(queue);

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
  ASSERT_FALSE(got_batch.load(std::memory_order_acquire));
  ASSERT_LT(elapsed_ms.load(std::memory_order_acquire), 1000);
}

TEST(V3MpmcRuntimeTest, close_unblocks_multiple_reserve_waiters) {
  using namespace std::chrono;
  zeroring::MpmcOptions opt;
  opt.capacity = 2;
  const auto queue = FrameStringQ::Create(opt);

  FrameStringQ::Producer filler(queue);
  while (filler.try_push(std::string("fill"))) {
  }

  constexpr int kWaiters = 4;
  std::atomic<int> done{0};
  std::atomic<int> succeeded{0};
  std::vector<std::thread> threads;
  threads.reserve(kWaiters);

  for (int i = 0; i < kWaiters; ++i) {
    threads.emplace_back([&] {
      FrameStringQ::Producer producer(queue);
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

  ASSERT_EQ(done.load(std::memory_order_acquire), kWaiters);
  ASSERT_EQ(succeeded.load(std::memory_order_acquire), 0);
  ASSERT_LT(close_elapsed, 1000);
}

TEST(V3MpmcRuntimeTest, variable_close_unblocks_multiple_read_waiters) {
  using namespace std::chrono;
  zeroring::MpmcOptions opt;
  opt.capacity = 16;
  const auto queue = FrameStringQ::Create(opt);

  constexpr int kWaiters = 4;
  std::atomic<int> done{0};
  std::atomic<int> succeeded{0};
  std::vector<std::thread> threads;
  threads.reserve(kWaiters);

  for (int i = 0; i < kWaiters; ++i) {
    threads.emplace_back([&] {
      FrameStringQ::Consumer consumer(queue);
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

  ASSERT_EQ(done.load(std::memory_order_acquire), kWaiters);
  ASSERT_EQ(succeeded.load(std::memory_order_acquire), 0);
  ASSERT_LT(close_elapsed, 1000);
}

}  // namespace

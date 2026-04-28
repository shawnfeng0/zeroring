#include "zeroring/queue/detail/eventcount.h"
#include "zeroring/queue/lite_notifier.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>

namespace {

template <typename Notifier>
void run_side_effect_predicate_round_trip() {
  Notifier notifier;
  std::atomic<int> ticket{0};
  std::atomic<int> consumed{0};

  std::thread waiter([&] {
    const bool ok = notifier.wait_for(std::chrono::milliseconds(200), [&] {
      int expected = 1;
      if (ticket.compare_exchange_strong(expected, 0, std::memory_order_acq_rel, std::memory_order_acquire)) {
        consumed.fetch_add(1, std::memory_order_relaxed);
        return true;
      }
      return false;
    });
    ASSERT_TRUE(ok);
  });

  std::thread notifier_thread([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    ticket.store(1, std::memory_order_release);
    notifier.notify_all();
  });

  waiter.join();
  notifier_thread.join();
  ASSERT_EQ(consumed.load(std::memory_order_relaxed), 1);
  ASSERT_EQ(ticket.load(std::memory_order_relaxed), 0);
}

template <typename Notifier>
void run_wait_side_effect_predicate_round_trip() {
  Notifier notifier;
  std::atomic<int> ticket{0};
  std::atomic<int> consumed{0};
  std::atomic<bool> waiter_started{false};

  std::thread waiter([&] {
    waiter_started.store(true, std::memory_order_release);
    notifier.wait([&] {
      int expected = 1;
      if (ticket.compare_exchange_strong(expected, 0, std::memory_order_acq_rel, std::memory_order_acquire)) {
        consumed.fetch_add(1, std::memory_order_relaxed);
        return true;
      }
      return false;
    });
  });

  while (!waiter_started.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  ticket.store(1, std::memory_order_release);
  notifier.notify_all();

  waiter.join();
  ASSERT_EQ(consumed.load(std::memory_order_relaxed), 1);
  ASSERT_EQ(ticket.load(std::memory_order_relaxed), 0);
}

template <typename Notifier>
void run_wait_side_effect_predicate_after_spurious_notify() {
  Notifier notifier;
  std::atomic<int> ticket{0};
  std::atomic<int> consumed{0};
  std::atomic<int> predicate_calls{0};
  std::atomic<bool> waiter_started{false};

  std::thread waiter([&] {
    waiter_started.store(true, std::memory_order_release);
    notifier.wait([&] {
      predicate_calls.fetch_add(1, std::memory_order_relaxed);
      int expected = 1;
      if (ticket.compare_exchange_strong(expected, 0, std::memory_order_acq_rel, std::memory_order_acquire)) {
        consumed.fetch_add(1, std::memory_order_relaxed);
        return true;
      }
      return false;
    });
  });

  while (!waiter_started.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  notifier.notify_all();
  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  ticket.store(1, std::memory_order_release);
  notifier.notify_all();

  waiter.join();
  ASSERT_EQ(consumed.load(std::memory_order_relaxed), 1);
  ASSERT_EQ(ticket.load(std::memory_order_relaxed), 0);
  ASSERT_GE(predicate_calls.load(std::memory_order_relaxed), 2);
}

}  // namespace

TEST(EventcountTest, wait_handles_side_effectful_predicate_once) {
  run_wait_side_effect_predicate_round_trip<zeroring::detail::Eventcount>();
}

TEST(EventcountTest, wait_retries_side_effectful_predicate_after_spurious_notify) {
  run_wait_side_effect_predicate_after_spurious_notify<zeroring::detail::Eventcount>();
}

TEST(EventcountTest, wait_for_handles_side_effectful_predicate_once) {
  run_side_effect_predicate_round_trip<zeroring::detail::Eventcount>();
}

#ifndef ZERORING_RELACY_MODE
TEST(LiteNotifierTest, wait_handles_side_effectful_predicate_once) {
  run_wait_side_effect_predicate_round_trip<zeroring::LiteNotifier>();
}

TEST(LiteNotifierTest, wait_retries_side_effectful_predicate_after_spurious_notify) {
  run_wait_side_effect_predicate_after_spurious_notify<zeroring::LiteNotifier>();
}

TEST(LiteNotifierTest, wait_for_handles_side_effectful_predicate_once) {
  run_side_effect_predicate_round_trip<zeroring::LiteNotifier>();
}
#endif


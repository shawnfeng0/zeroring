#include "zeroring/core/notifier.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <vector>

#include "zeroring/core/waiter.h"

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

TEST(EventcountTest, multi_waiter_broadcast_wakes_all_threads_across_rounds) {
  constexpr int kWaiters = 4;
  constexpr int kRounds = 60;

  zeroring::detail::Eventcount ec;
  std::atomic<int> round{0};
  std::atomic<int> acked{0};

  std::vector<std::thread> waiters;
  waiters.reserve(kWaiters);
  for (int w = 0; w < kWaiters; ++w) {
    waiters.emplace_back([&, w] {
      for (int r = 1; r <= kRounds; ++r) {
        if ((w + r) % 2 == 0) {
          ec.wait([&] { return round.load(std::memory_order_acquire) >= r; });
        } else {
          const bool ok =
              ec.wait_for(std::chrono::seconds(2), [&] { return round.load(std::memory_order_acquire) >= r; });
          ASSERT_TRUE(ok);
        }
        acked.fetch_add(1, std::memory_order_release);
      }
    });
  }

  for (int r = 1; r <= kRounds; ++r) {
    round.store(r, std::memory_order_release);
    ec.notify_all();
    while (acked.load(std::memory_order_acquire) < r * kWaiters) {
      std::this_thread::yield();
    }
  }

  for (auto& t : waiters) {
    t.join();
  }
  ASSERT_EQ(acked.load(std::memory_order_acquire), kRounds * kWaiters);
}

TEST(EventcountTest, zero_negative_and_extreme_timeouts_behave_correctly) {
  zeroring::detail::Eventcount ec;

  // Non-positive timeouts must never block and must reflect predicate immediately.
  ASSERT_FALSE(ec.wait_for(std::chrono::nanoseconds(0), [] { return false; }));
  ASSERT_FALSE(ec.wait_for(std::chrono::milliseconds(-5), [] { return false; }));
  ASSERT_TRUE(ec.wait_for(std::chrono::nanoseconds(0), [] { return true; }));

  // Extreme timeout (>24h slice clamp) must not overflow and must wake promptly on notify_all().
  std::atomic<bool> ready{false};
  std::thread waker([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    ready.store(true, std::memory_order_release);
    ec.notify_all();
  });
  const bool ok = ec.wait_for(std::chrono::hours(100000), [&] { return ready.load(std::memory_order_acquire); });
  waker.join();
  ASSERT_TRUE(ok);
}

TEST(WaiterTest, all_wait_strategies_respect_timeout_and_stop_fn) {
  const zeroring::WaitStrategy strategies[] = {
      zeroring::WaitStrategy::kPark,
      zeroring::WaitStrategy::kSpinThenPark,
  };

  for (bool enable_notify : {true, false}) {
    for (auto strat : strategies) {
      zeroring::CommonOptions opt;
      opt.wait_strategy = strat;
      opt.spin_limit = 8;
      opt.park_duration = std::chrono::milliseconds(2);
      opt.enable_notify = enable_notify;

      zeroring::detail::Waiter waiter(opt);
      if (strat == zeroring::WaitStrategy::kPark) {
        ASSERT_EQ(waiter.spin_limit(), 0u);
      } else {
        ASSERT_EQ(waiter.spin_limit(), 8u);
      }
      zeroring::LiteNotifier notifier;

      // 1) Empty timeout expires cleanly.
      const int empty_res = waiter.wait_for<int>(
          notifier, std::chrono::milliseconds(15), []() noexcept { return 0; }, []() noexcept { return false; });
      ASSERT_EQ(empty_res, 0);

      // 2) Concurrent stop_fn unblocks immediately without waiting full timeout.
      std::atomic<bool> stopped{false};
      std::thread stopper([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        stopped.store(true, std::memory_order_release);
        if (enable_notify) {
          notifier.notify_all();
        }
      });
      const auto t0 = std::chrono::steady_clock::now();
      const int stop_res = waiter.wait_for<int>(
          notifier, std::chrono::seconds(2), []() noexcept { return 0; },
          [&]() noexcept { return stopped.load(std::memory_order_acquire); });
      const auto elapsed = std::chrono::steady_clock::now() - t0;
      stopper.join();
      ASSERT_EQ(stop_res, 0);
      ASSERT_LT(elapsed, std::chrono::milliseconds(500));

      // 3) Value arrival wakes waiter and returns exact result.
      std::atomic<int> value{0};
      std::thread producer([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        value.store(77, std::memory_order_release);
        if (enable_notify) {
          notifier.notify_all();
        }
      });
      const int got = waiter.wait_for<int>(
          notifier, std::chrono::seconds(2), [&]() noexcept { return value.load(std::memory_order_acquire); },
          []() noexcept { return false; });
      producer.join();
      ASSERT_EQ(got, 77);
    }
  }
}

TEST(WaiterTest, default_park_performs_zero_spin_retries_before_sleep) {
  zeroring::CommonOptions opt;
  ASSERT_EQ(opt.wait_strategy, zeroring::WaitStrategy::kPark);
  zeroring::detail::Waiter waiter(opt);
  ASSERT_EQ(waiter.spin_limit(), 0u);

  zeroring::LiteNotifier notifier;
  std::atomic<int> try_calls{0};
  const int res = waiter.wait_for<int>(
      notifier, std::chrono::milliseconds(10),
      [&]() noexcept {
        try_calls.fetch_add(1, std::memory_order_relaxed);
        return 0;
      },
      []() noexcept { return false; });
  ASSERT_EQ(res, 0);
  // Zero-spin park calls try_fn at most a handful of times (pre-check + Dekker check + timeout re-check),
  // never 64+ spin-loop iterations.
  ASSERT_LE(try_calls.load(std::memory_order_relaxed), 6);

  // SpinBackoffStep escalates cleanly through relax -> yield -> sleep without hanging.
  uint32_t spins = 0u;
  for (int i = 0; i < 20; ++i) {
    zeroring::detail::SpinBackoffStep(spins, /*relax_limit=*/4u, /*yield_limit=*/4u);
  }
  ASSERT_GE(spins, 4u);
}

namespace {

// Host-side mirror of the v0.1.0 RTOS mutex-free packed `(surplus << 16) | waiters`
// counting-semaphore Eventcount protocol (Zephyr / NuttX / FreeRTOS / Keil RTX5) so TSan + ASan
// stress-test exact token conservation and 16-bit surplus saturation under multi-core contention.
class HostSemEventcountModel {
 public:
  static constexpr uint32_t kWaitersMask = 0xFFFFu;
  static constexpr uint32_t kSurplusShift = 16u;
  static constexpr uint32_t kSurplusOne = uint32_t{1} << kSurplusShift;
  static constexpr uint32_t kMaxSurplus = 0x7FFFu;

  void notify_all() noexcept {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    uint32_t cur = state_.load(std::memory_order_relaxed);
    if ((cur & kWaitersMask) == 0u) {
      return;
    }
    uint32_t to_wake = 0u;
    while ((cur & kWaitersMask) != 0u) {
      const uint32_t w = cur & kWaitersMask;
      const uint32_t s = cur >> kSurplusShift;
      to_wake = (w > s) ? (w - s) : 0u;
      const uint32_t new_s = (s > w) ? (s - w) : 0u;
      if (state_.compare_exchange_weak(cur, new_s << kSurplusShift, std::memory_order_acq_rel,
                                       std::memory_order_relaxed)) {
        break;
      }
      to_wake = 0u;
    }
    if (to_wake == 0u) {
      return;
    }
    std::lock_guard<std::mutex> lk(mu_);
    tokens_ += to_wake;
    if (to_wake == 1u) {
      cv_.notify_one();
    } else {
      cv_.notify_all();
    }
  }

  template <typename Pred>
  bool wait_for(std::chrono::microseconds timeout, Pred pred) {
    if (pred()) return true;
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (true) {
      state_.fetch_add(1u, std::memory_order_acq_rel);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (pred()) {
        revoke_commitment();
        return true;
      }
      bool got = false;
      {
        std::unique_lock<std::mutex> lk(mu_);
        got = cv_.wait_until(lk, deadline, [&] { return tokens_ > 0u; });
        if (got) {
          --tokens_;
        }
      }
      if (!got) {
        revoke_commitment();
        return pred();
      }
      if (pred()) return true;
      if (std::chrono::steady_clock::now() >= deadline) return false;
    }
  }

  void seed_surplus_for_test(uint32_t surplus, uint32_t tokens) noexcept {
    state_.store((surplus & kMaxSurplus) << kSurplusShift, std::memory_order_release);
    std::lock_guard<std::mutex> lk(mu_);
    tokens_ = tokens;
  }

  void force_revoke_without_waiter_for_test() noexcept { revoke_commitment(); }

  uint32_t raw_state() const noexcept { return state_.load(std::memory_order_acquire); }

  uint32_t sem_tokens() noexcept {
    std::lock_guard<std::mutex> lk(mu_);
    return tokens_;
  }

 private:
  bool sem_try_acquire() noexcept {
    std::lock_guard<std::mutex> lk(mu_);
    if (tokens_ > 0u) {
      --tokens_;
      return true;
    }
    return false;
  }

  void revoke_commitment() noexcept {
    uint32_t cur = state_.load(std::memory_order_relaxed);
    while ((cur & kWaitersMask) > 0u) {
      if (state_.compare_exchange_weak(cur, cur - 1u, std::memory_order_acq_rel, std::memory_order_relaxed)) {
        return;
      }
    }
    if (sem_try_acquire()) {
      return;
    }
    cur = state_.load(std::memory_order_relaxed);
    while ((cur >> kSurplusShift) < kMaxSurplus) {
      if (state_.compare_exchange_weak(cur, cur + kSurplusOne, std::memory_order_acq_rel, std::memory_order_relaxed)) {
        return;
      }
    }
  }

  std::atomic<uint32_t> state_{0u};
  std::mutex mu_;
  std::condition_variable cv_;
  uint32_t tokens_{0u};
};

}  // namespace

TEST(RtosSemEventcountModelTest, concurrent_multi_waiter_timeout_and_notify_stress) {
  constexpr int kProducers = 4;
  constexpr int kConsumers = 4;
  constexpr int kItemsPerProd = 300;
  constexpr int kTotal = kProducers * kItemsPerProd;

  HostSemEventcountModel ec;
  std::atomic<int> available{0};
  std::atomic<int> consumed{0};
  std::atomic<bool> done{false};

  std::vector<std::thread> consumers;
  consumers.reserve(kConsumers);
  for (int c = 0; c < kConsumers; ++c) {
    consumers.emplace_back([&, c] {
      uint32_t iter = 0u;
      while (true) {
        auto try_take = [&]() -> bool {
          int cur = available.load(std::memory_order_acquire);
          while (cur > 0) {
            if (available.compare_exchange_weak(cur, cur - 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
              consumed.fetch_add(1, std::memory_order_relaxed);
              return true;
            }
          }
          return done.load(std::memory_order_acquire);
        };
        const auto to = std::chrono::microseconds(20 + ((c + iter++) & 31u) * 10);
        if (!ec.wait_for(to, try_take)) {
          continue;
        }
        if (done.load(std::memory_order_acquire) && available.load(std::memory_order_acquire) == 0) {
          break;
        }
      }
    });
  }

  std::vector<std::thread> producers;
  producers.reserve(kProducers);
  for (int p = 0; p < kProducers; ++p) {
    producers.emplace_back([&] {
      for (int i = 0; i < kItemsPerProd; ++i) {
        available.fetch_add(1, std::memory_order_release);
        ec.notify_all();
        if ((i & 7) == 0) {
          std::this_thread::yield();
        }
      }
    });
  }

  for (auto& t : producers) t.join();
  done.store(true, std::memory_order_release);
  ec.notify_all();
  for (auto& t : consumers) t.join();

  ASSERT_EQ(available.load(std::memory_order_acquire), 0);
  ASSERT_EQ(consumed.load(std::memory_order_acquire), kTotal);
  const uint32_t st = ec.raw_state();
  const uint32_t w = st & HostSemEventcountModel::kWaitersMask;
  const uint32_t s = st >> HostSemEventcountModel::kSurplusShift;
  ASSERT_EQ(w, 0u);
  // Exact packed token conservation: unconsumed kernel sem tokens == recorded surplus!
  ASSERT_EQ(ec.sem_tokens(), s);
}

TEST(RtosSemEventcountModelTest, surplus_saturation_boundary_never_corrupts_waiters) {
  HostSemEventcountModel ec;
  ec.seed_surplus_for_test(HostSemEventcountModel::kMaxSurplus - 1u, 0u);
  ec.force_revoke_without_waiter_for_test();
  ASSERT_EQ(ec.raw_state() >> HostSemEventcountModel::kSurplusShift, HostSemEventcountModel::kMaxSurplus);
  ASSERT_EQ(ec.raw_state() & HostSemEventcountModel::kWaitersMask, 0u);

  // Additional revocations at kMaxSurplus saturate cleanly without wrapping bit 31 or corrupting waiters.
  ec.force_revoke_without_waiter_for_test();
  ec.force_revoke_without_waiter_for_test();
  ASSERT_EQ(ec.raw_state() >> HostSemEventcountModel::kSurplusShift, HostSemEventcountModel::kMaxSurplus);
  ASSERT_EQ(ec.raw_state() & HostSemEventcountModel::kWaitersMask, 0u);

  // Subsequent normal wakeup still succeeds once surplus drains or tokens arrive.
  ec.seed_surplus_for_test(2u, 2u);
  std::atomic<bool> ready{false};
  std::thread waker([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ready.store(true, std::memory_order_release);
    ec.notify_all();
  });
  ASSERT_TRUE(ec.wait_for(std::chrono::milliseconds(500), [&] { return ready.load(std::memory_order_acquire); }));
  waker.join();
}
#endif

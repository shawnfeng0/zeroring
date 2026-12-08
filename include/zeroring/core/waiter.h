#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "config.h"
#include "sync.h"
#include "types.h"

namespace zeroring {
namespace detail {

// Unified zero-spin Park / bounded Spin -> Park waiter shared across all ring engines.
class Waiter {
 public:
  explicit Waiter(const CommonOptions& opt) noexcept
      : strategy_(opt.wait_strategy),
        spin_limit_(opt.wait_strategy == WaitStrategy::kSpinThenPark ? ClampSpinLimit(opt.spin_limit) : 0u),
        park_duration_(opt.park_duration),
        enable_notify_(opt.enable_notify) {}

  WaitStrategy strategy() const noexcept { return strategy_; }
  uint32_t spin_limit() const noexcept { return spin_limit_; }
  std::chrono::nanoseconds park_duration() const noexcept { return park_duration_; }
  bool enable_notify() const noexcept { return enable_notify_; }

  // Waits until `try_fn()` succeeds (returns truthy), `stop_fn()` returns true, or `deadline` expires.
  // `try_fn()` is guaranteed never to be invoked again once it returns a truthy result.
  template <typename ResultT, typename NotifierT, typename TryFn, typename StopFn>
  ResultT wait_until(NotifierT& notifier, std::chrono::steady_clock::time_point deadline, TryFn&& try_fn,
                     StopFn&& stop_fn, AtomicStats* stats = nullptr) const
      noexcept(ZERORING_HAS_EXCEPTIONS == 0 || (noexcept(try_fn()) && noexcept(stop_fn()))) {
    return wait_impl<true, false, false, ResultT>(notifier, deadline, static_cast<TryFn&&>(try_fn),
                                                  static_cast<StopFn&&>(stop_fn), stats);
  }

  template <typename ResultT, typename NotifierT, typename TryFn, typename StopFn>
  ResultT wait_for(NotifierT& notifier, std::chrono::nanoseconds timeout, TryFn&& try_fn, StopFn&& stop_fn,
                   AtomicStats* stats = nullptr) const
      noexcept(ZERORING_HAS_EXCEPTIONS == 0 || (noexcept(try_fn()) && noexcept(stop_fn()))) {
    if (timeout <= std::chrono::nanoseconds::zero()) {
      return try_fn();
    }
    if (enable_notify_ && (strategy_ == WaitStrategy::kPark || spin_limit_ == 0u)) {
      if (auto res = try_fn()) {
        return res;
      }
      if (stop_fn()) {
        return ResultT{};
      }
      if (stats != nullptr) {
        stats->on_wait_park();
      }
      ResultT result{};
      auto pred = [&]() -> bool {
        if (result) return true;
        result = try_fn();
        if (result) return true;
        return stop_fn();
      };
      notifier.wait_for(timeout, pred);
      return result;
    }
    if (auto res = try_fn()) {
      return res;
    }
    if (stop_fn()) {
      return ResultT{};
    }
    const auto now = MonotonicNow();
    const auto deadline = SafeAddDeadline(now, timeout);
    return wait_impl<true, true, true, ResultT>(notifier, deadline, static_cast<TryFn&&>(try_fn),
                                                static_cast<StopFn&&>(stop_fn), stats);
  }

  template <typename ResultT, typename NotifierT, typename TryFn, typename StopFn>
  ResultT wait_forever(NotifierT& notifier, TryFn&& try_fn, StopFn&& stop_fn, AtomicStats* stats = nullptr) const
      noexcept(ZERORING_HAS_EXCEPTIONS == 0 || (noexcept(try_fn()) && noexcept(stop_fn()))) {
    return wait_impl<false, false, false, ResultT>(notifier, std::chrono::steady_clock::time_point{},
                                                   static_cast<TryFn&&>(try_fn), static_cast<StopFn&&>(stop_fn), stats);
  }

 private:
  static constexpr uint32_t ClampSpinLimit(size_t limit) noexcept {
    constexpr size_t kMaxU32 = static_cast<size_t>(std::numeric_limits<uint32_t>::max());
    return limit > kMaxU32 ? std::numeric_limits<uint32_t>::max() : static_cast<uint32_t>(limit);
  }

  template <bool UseMonotonic>
  static std::chrono::steady_clock::time_point CurrentTime() noexcept {
    if constexpr (UseMonotonic) {
      return MonotonicNow();
    } else {
      return std::chrono::steady_clock::now();
    }
  }

  template <bool HasDeadline, bool UseMonotonic, bool SkipInitialCheck, typename ResultT, typename NotifierT,
            typename TryFn, typename StopFn>
  ResultT wait_impl(NotifierT& notifier, std::chrono::steady_clock::time_point deadline, TryFn&& try_fn,
                    StopFn&& stop_fn, AtomicStats* stats) const
      noexcept(ZERORING_HAS_EXCEPTIONS == 0 || (noexcept(try_fn()) && noexcept(stop_fn()))) {
    if constexpr (!SkipInitialCheck) {
      if (auto res = try_fn()) {
        return res;
      }
      if (stop_fn()) {
        return ResultT{};
      }
    }

    // Optional bounded spin phase (only when WaitStrategy::kSpinThenPark with spin_limit > 0).
    if (strategy_ == WaitStrategy::kSpinThenPark && spin_limit_ > 0u) {
      for (uint32_t spins = 0u; spins < spin_limit_; ++spins) {
        if constexpr (HasDeadline) {
          if (should_check_deadline(spins) && CurrentTime<UseMonotonic>() >= deadline) {
            return ResultT{};
          }
        }
        CpuRelax();
        if (auto res = try_fn()) return res;
        if (stop_fn()) return ResultT{};
      }
    }

    // Park phase: event-driven OS Eventcount sleep when notifications are enabled.
    if (enable_notify_) {
      if (stats != nullptr) {
        stats->on_wait_park();
      }
      ResultT result{};
      auto pred = [&]() -> bool {
        if (result) return true;
        result = try_fn();
        if (result) return true;
        return stop_fn();
      };
      if constexpr (HasDeadline) {
        if constexpr (UseMonotonic) {
          const auto now = MonotonicNow();
          if (now >= deadline) {
            return result;
          }
          const auto remain = std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now);
          notifier.wait_for(remain, pred);
        } else {
          notifier.wait_until(deadline, pred);
        }
      } else {
        notifier.wait(pred);
      }
      return result;
    }

    // Polling park fallback when notifications are explicitly disabled (`enable_notify = false`).
    while (true) {
      if (stats != nullptr) {
        stats->on_wait_park();
      }
      if constexpr (HasDeadline) {
        const auto now = CurrentTime<UseMonotonic>();
        if (now >= deadline) {
          return ResultT{};
        }
        if (park_duration_ <= std::chrono::nanoseconds::zero()) {
          YieldThread();
        } else {
          const auto remain = std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now);
          SleepFor(std::min(park_duration_, remain));
        }
      } else {
        (void)deadline;
        if (park_duration_ <= std::chrono::nanoseconds::zero()) {
          YieldThread();
        } else {
          SleepFor(park_duration_);
        }
      }
      if (auto res = try_fn()) return res;
      if (stop_fn()) return ResultT{};
    }
  }
  static constexpr uint32_t kDeadlineCheckMask = 31u;  // Check clock every 32 spins.

  static bool should_check_deadline(uint32_t spins) noexcept { return (spins & kDeadlineCheckMask) == 0u; }

  WaitStrategy strategy_{WaitStrategy::kPark};
  uint32_t spin_limit_{0};
  std::chrono::nanoseconds park_duration_{std::chrono::microseconds(50)};
  bool enable_notify_{true};
};

}  // namespace detail
}  // namespace zeroring

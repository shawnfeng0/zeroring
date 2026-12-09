#pragma once

#include <chrono>
#include <cstdint>
#include <utility>

#include "config.h"
#include "sync.h"
#include "types.h"

namespace zeroring {
namespace detail {

/**
 * @brief Unified pointer-sized (8B / 4B) notification hook helper shared by ALL zeroring queues.
 *
 * Queues do NOT own any OS notifier, semaphore, futex, condvar, or `Waiter`.
 * Upper layers (e.g. `umx::EventLoop`, RTOS semaphore, or `zeroring::RingNotifyBinding`)
 * attach callbacks externally via `options.notify_hooks` or `ring.set_notify_hooks(...)`.
 * When `hooks_ == nullptr`, notifications are a 1-instruction branch-not-taken no-op and
 * blocking wait methods fall back to lightweight lock-free spin/yield polling.
 */
class NotifyHookHelper {
 public:
  explicit NotifyHookHelper(const NotifyHooks* hooks = nullptr) noexcept : hooks_(hooks) {}

  void set(const NotifyHooks* hooks) noexcept { hooks_ = hooks; }
  const NotifyHooks* get() const noexcept { return hooks_; }
  bool has_hooks() const noexcept { return hooks_ != nullptr; }

  void notify_data() const noexcept {
    if (ZERORING_UNLIKELY(hooks_ != nullptr && hooks_->on_publish != nullptr)) {
      hooks_->on_publish(hooks_->ctx);
    }
  }

  void notify_space() const noexcept {
    if (ZERORING_UNLIKELY(hooks_ != nullptr && hooks_->on_space != nullptr)) {
      hooks_->on_space(hooks_->ctx);
    }
  }

  void notify_all() const noexcept {
    notify_data();
    notify_space();
  }

  template <typename Result, bool ForData, typename TryOp, typename IsDone>
  Result wait_impl(int64_t timeout_ns, TryOp&& try_op, IsDone&& is_done,
                   AtomicStats* stats = nullptr) const noexcept(noexcept(try_op())) {
    if (auto r = try_op(); static_cast<bool>(r)) {
      return r;
    }
    if (is_done() || timeout_ns == 0) {
      return Result{};
    }

    const NotifyHooks* h = hooks_;
    auto wait_fn = h ? (ForData ? h->wait_data : h->wait_space) : nullptr;
    if (wait_fn != nullptr) {
      if (stats != nullptr) {
        stats->on_wait_park();
      }
      struct WaitCtx {
        TryOp* try_op;
        IsDone* is_done;
        Result res{};
      } wctx{&try_op, &is_done, Result{}};
      auto pred = [](void* p) noexcept -> bool {
        auto* c = static_cast<WaitCtx*>(p);
        c->res = (*c->try_op)();
        return static_cast<bool>(c->res) || (*c->is_done)();
      };
      (void)wait_fn(h->ctx, pred, &wctx, timeout_ns);
      if (static_cast<bool>(wctx.res)) {
        return std::move(wctx.res);
      }
      return try_op();
    }

    // Pure lock-free spin/yield fallback when no external NotifyHooks are attached.
    const bool bounded = (timeout_ns > 0);
    const auto deadline =
        bounded ? (std::chrono::steady_clock::now() + std::chrono::nanoseconds(timeout_ns))
                : std::chrono::steady_clock::time_point{};
    uint32_t spins = 0u;
    for (;;) {
      if (auto r = try_op(); static_cast<bool>(r)) {
        return r;
      }
      if (is_done()) {
        return Result{};
      }
      if (bounded && std::chrono::steady_clock::now() >= deadline) {
        return try_op();
      }
      SpinBackoffStep(spins);
    }
  }

  template <typename Result, typename TryOp, typename IsDone>
  Result wait_data_forever(TryOp&& try_op, IsDone&& is_done,
                           AtomicStats* stats = nullptr) const noexcept(noexcept(try_op())) {
    return wait_impl<Result, true>(-1, std::forward<TryOp>(try_op), std::forward<IsDone>(is_done), stats);
  }

  template <typename Result, typename TryOp, typename IsDone>
  Result wait_data_for(std::chrono::nanoseconds timeout, TryOp&& try_op, IsDone&& is_done,
                       AtomicStats* stats = nullptr) const noexcept(noexcept(try_op())) {
    const int64_t ns = timeout.count() <= 0 ? 0 : static_cast<int64_t>(timeout.count());
    return wait_impl<Result, true>(ns, std::forward<TryOp>(try_op), std::forward<IsDone>(is_done), stats);
  }

  template <typename Result, typename TryOp, typename IsDone>
  Result wait_data_until(std::chrono::steady_clock::time_point deadline, TryOp&& try_op, IsDone&& is_done,
                         AtomicStats* stats = nullptr) const noexcept(noexcept(try_op())) {
    const auto now = std::chrono::steady_clock::now();
    const int64_t ns = (deadline <= now)
                           ? 0
                           : std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now).count();
    return wait_impl<Result, true>(ns, std::forward<TryOp>(try_op), std::forward<IsDone>(is_done), stats);
  }

  template <typename Result, typename TryOp, typename IsDone>
  Result wait_space_forever(TryOp&& try_op, IsDone&& is_done,
                            AtomicStats* stats = nullptr) const noexcept(noexcept(try_op())) {
    return wait_impl<Result, false>(-1, std::forward<TryOp>(try_op), std::forward<IsDone>(is_done), stats);
  }

  template <typename Result, typename TryOp, typename IsDone>
  Result wait_space_for(std::chrono::nanoseconds timeout, TryOp&& try_op, IsDone&& is_done,
                        AtomicStats* stats = nullptr) const noexcept(noexcept(try_op())) {
    const int64_t ns = timeout.count() <= 0 ? 0 : static_cast<int64_t>(timeout.count());
    return wait_impl<Result, false>(ns, std::forward<TryOp>(try_op), std::forward<IsDone>(is_done), stats);
  }

  template <typename Result, typename TryOp, typename IsDone>
  Result wait_space_until(std::chrono::steady_clock::time_point deadline, TryOp&& try_op, IsDone&& is_done,
                          AtomicStats* stats = nullptr) const noexcept(noexcept(try_op())) {
    const auto now = std::chrono::steady_clock::now();
    const int64_t ns = (deadline <= now)
                           ? 0
                           : std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now).count();
    return wait_impl<Result, false>(ns, std::forward<TryOp>(try_op), std::forward<IsDone>(is_done), stats);
  }

 private:
  const NotifyHooks* hooks_{nullptr};
};

static_assert(sizeof(NotifyHookHelper) == sizeof(void*), "NotifyHookHelper must be pointer-sized");

}  // namespace detail
}  // namespace zeroring

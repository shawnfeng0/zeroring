#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

#include "config.h"
#include "sync.h"
#include "types.h"

namespace zeroring {

#ifndef ZERORING_RELACY_MODE
namespace detail {

#if ZERORING_USE_ZEPHYR || ZERORING_USE_FREERTOS || ZERORING_USE_CMSIS_RTOS2 || ZERORING_USE_NUTTX_SEM
/**
 * @brief Unified mutex-free counting-semaphore Eventcount for Zephyr, FreeRTOS,
 *        CMSIS-RTOS2 / Keil RTX5, and Apache NuttX.
 *
 * Uses a single atomic committed-waiter counter `state_` paired with a native counting
 * semaphore (`k_sem` on Zephyr, `StaticSemaphore_t` on FreeRTOS static builds, static
 * `osRtxSemaphoreCbSize` on Keil RTX5, and `sem_t` with `SEM_PRIO_NONE` on NuttX — zero
 * dynamic heap/pool usage).
 *
 * Dekker memory-ordering invariant:
 *   - Waiter:   `state_.fetch_add(1, relaxed)` -> `atomic_thread_fence(seq_cst)` -> `pred()`
 *   - Notifier: `<queue store(release)>`       -> `atomic_thread_fence(seq_cst)` -> `state_.load(relaxed)`
 * Paired with `state_ + P >= A` (P = queued + in-flight semaphore tokens, A = waiters in
 * [commit, acquire/revoke]), formally verified in Relacy (`RtosSemEventcountProtocolTest`)
 * for zero lost wakeups and zero deadlocks on both single-core and SMP configurations.
 *
 * ISR safety:
 *   - Automatically detects interrupt context via `detail::IsInIsr()`:
 *     * FreeRTOS: routes to `xSemaphoreGiveFromISR` + `portYIELD_FROM_ISR` (even for multi-waiter)
 *     * Zephyr / Keil RTX5 / NuttX: invokes ISR-safe semaphore post and skips scheduler locking.
 *
 * Fast path (0 waiters): 1 seq_cst fence + 1 relaxed load, 0 OS calls.
 * 1-waiter wakeup: 1 atomic exchange + 1 direct semaphore release.
 */
class Eventcount {
 public:
  Eventcount() noexcept {
#if ZERORING_USE_FREERTOS
    // Defer semaphore creation until first wait() so file-scope/global StaticRing objects
    // never invoke FreeRTOS APIs or raise BASEPRI before vTaskStartScheduler().
#elif ZERORING_USE_CMSIS_RTOS2
    if (osKernelGetState() != osKernelInactive) {
      sem_.store(create_sem(), std::memory_order_release);
    }
#else
    init_sem();
#endif
  }

  ~Eventcount() noexcept {
#if ZERORING_USE_FREERTOS
    SemaphoreHandle_t h = sem_.load(std::memory_order_acquire);
    if (h != nullptr) {
      vSemaphoreDelete(h);
    }
#elif ZERORING_USE_CMSIS_RTOS2
    osSemaphoreId_t h = sem_.load(std::memory_order_acquire);
    if (h != nullptr) {
      (void)osSemaphoreDelete(h);
    }
#elif ZERORING_USE_NUTTX_SEM
    (void)sem_destroy(&sem_);
#endif
  }

  Eventcount(const Eventcount&) = delete;
  Eventcount& operator=(const Eventcount&) = delete;
  Eventcount(Eventcount&&) = delete;
  Eventcount& operator=(Eventcount&&) = delete;

  template <typename Predicate>
  void wait(Predicate pred) {
    if (pred()) return;
    ensure_init();
    while (true) {
      commit_waiter();
      if (pred()) {
        revoke_commitment();
        return;
      }
      if (!sem_acquire_forever()) {
        revoke_commitment();
        YieldThread();
      }
      if (pred()) return;
    }
  }

  template <typename Rep, typename Period, typename Predicate>
  bool wait_for(const std::chrono::duration<Rep, Period>& timeout, Predicate pred) {
    if (pred()) return true;
    int64_t remaining_ns = SafeDurationToNs(timeout);
    if (remaining_ns <= 0) return false;
    ensure_init();

    while (remaining_ns > 0) {
#if ZERORING_USE_ZEPHYR
      bool clamped = false;
      const int64_t slice_ticks = ZephyrCondVar::NsToClampedTicks(remaining_ns, clamped);
      const int64_t start_ticks = k_uptime_ticks();
      const int64_t end_ticks = start_ticks + slice_ticks;
      int64_t rem = slice_ticks;

      while (true) {
        commit_waiter();
        if (pred()) {
          revoke_commitment();
          return true;
        }
        if (k_sem_take(&sem_, K_TICKS(static_cast<k_ticks_t>(rem))) != 0) {
          revoke_commitment();
          if (pred()) return true;
          break;
        }
        if (pred()) return true;
        const int64_t now_ticks = k_uptime_ticks();
        if (now_ticks >= end_ticks) {
          break;
        }
        rem = end_ticks - now_ticks;
      }
      if (!clamped) return pred();
      const uint64_t elapsed_ticks = static_cast<uint64_t>(k_uptime_ticks() - start_ticks);
      const uint64_t elapsed_ns = k_ticks_to_ns_floor64(elapsed_ticks);
      if (elapsed_ns >= static_cast<uint64_t>(remaining_ns)) return pred();
      remaining_ns -= static_cast<int64_t>(elapsed_ns > 0u ? elapsed_ns : 1u);
#elif ZERORING_USE_FREERTOS
      bool clamped = false;
      const TickType_t slice_ticks = FreeRtosNsToClampedTicks(remaining_ns, clamped);
      const TickType_t start_ticks = xTaskGetTickCount();
      TickType_t rem = slice_ticks;
      TimeOut_t to{};
      vTaskSetTimeOutState(&to);
      SemaphoreHandle_t h = sem_.load(std::memory_order_acquire);

      while (true) {
        commit_waiter();
        if (pred()) {
          revoke_commitment();
          return true;
        }
        if (h == nullptr || xSemaphoreTake(h, rem) != pdTRUE) {
          revoke_commitment();
          if (pred()) return true;
          break;
        }
        if (pred()) return true;
        if (xTaskCheckForTimeOut(&to, &rem) != pdFALSE) {
          break;
        }
      }
      if (!clamped) return pred();
      const uint64_t elapsed_ticks = static_cast<uint64_t>(static_cast<TickType_t>(xTaskGetTickCount() - start_ticks));
      const uint64_t hz = static_cast<uint64_t>(configTICK_RATE_HZ);
      const uint64_t elapsed_ns = (elapsed_ticks / hz) * 1000000000ULL + ((elapsed_ticks % hz) * 1000000000ULL) / hz;
      if (elapsed_ns >= static_cast<uint64_t>(remaining_ns)) return pred();
      remaining_ns -= static_cast<int64_t>(elapsed_ns > 0u ? elapsed_ns : 1u);
#elif ZERORING_USE_CMSIS_RTOS2
      bool clamped = false;
      const uint32_t slice_ticks = CmsisRtos2NsToClampedTicks(remaining_ns, clamped);
      const uint32_t start = osKernelGetTickCount();
      uint32_t rem = slice_ticks;
      osSemaphoreId_t h = sem_.load(std::memory_order_acquire);

      while (true) {
        commit_waiter();
        if (pred()) {
          revoke_commitment();
          return true;
        }
        if (h == nullptr || osSemaphoreAcquire(h, rem) != osOK) {
          revoke_commitment();
          if (pred()) return true;
          break;
        }
        if (pred()) return true;
        const uint32_t elapsed = osKernelGetTickCount() - start;
        if (elapsed >= slice_ticks) {
          break;
        }
        rem = slice_ticks - elapsed;
      }
      if (!clamped) return pred();
      const uint64_t elapsed_ticks = static_cast<uint64_t>(osKernelGetTickCount() - start);
      const uint64_t hz = static_cast<uint64_t>(CmsisRtos2TickFreq());
      const uint64_t elapsed_ns = (elapsed_ticks / hz) * 1000000000ULL + ((elapsed_ticks % hz) * 1000000000ULL) / hz;
      if (elapsed_ns >= static_cast<uint64_t>(remaining_ns)) return pred();
      remaining_ns -= static_cast<int64_t>(elapsed_ns > 0u ? elapsed_ns : 1u);
#else  // ZERORING_USE_NUTTX_SEM
      bool clamped = false;
      int64_t slice_ns = 0;
      const struct timespec dl = PosixCondVar::MakeDeadlineTimespec(kClockId, remaining_ns, clamped, &slice_ns);

      while (true) {
        commit_waiter();
        if (pred()) {
          revoke_commitment();
          return true;
        }
        int err = 0;
        if (sem_clockwait(&sem_, kClockId, &dl) < 0) {
          err = errno;
        }
        if (err != 0) {
          revoke_commitment();
          if (pred()) return true;
          if (err == EINTR) continue;
          if (err != ETIMEDOUT) return pred();
          break;
        }
        if (pred()) return true;
        if (PosixCondVar::IsTimespecExpired(kClockId, dl)) {
          break;
        }
      }
      if (!clamped) return pred();
      remaining_ns -= (slice_ns > 0 ? slice_ns : 1);
#endif
    }
    return pred();
  }

  template <typename Predicate>
  bool wait_until(std::chrono::steady_clock::time_point deadline, Predicate pred) {
    if (pred()) return true;
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return false;
    return wait_for(deadline - now, pred);
  }

  void notify_all() noexcept {
    const uint32_t to_wake = take_wake_count();
    if (ZERORING_LIKELY(to_wake == 0u)) {
      return;
    }
#if ZERORING_USE_FREERTOS
    SemaphoreHandle_t h = sem_.load(std::memory_order_acquire);
    if (h == nullptr) {
      return;
    }
    if (ZERORING_UNLIKELY(IsInIsr())) {
      notify_from_isr_tokens(h, to_wake);
      return;
    }
    if (to_wake == 1u) {
      (void)xSemaphoreGive(h);
      return;
    }
    notify_multi_task(h, to_wake);
#elif ZERORING_USE_CMSIS_RTOS2
    osSemaphoreId_t h = sem_.load(std::memory_order_acquire);
    if (h == nullptr) {
      return;
    }
    if (to_wake == 1u) {
      (void)osSemaphoreRelease(h);
      return;
    }
    notify_multi_task(h, to_wake);
#else
    if (to_wake == 1u) {
      sem_release_one();
      return;
    }
    notify_multi_task(to_wake);
#endif
  }

  // Explicit ISR-safe notification entry point (on Cortex-M FreeRTOS/RTX5/Zephyr/NuttX,
  // `notify_all()` already detects ISR context automatically; this helper also supports
  // FreeRTOS targets without automatic ISR detection).
  void notify_all_from_isr() noexcept {
    const uint32_t to_wake = take_wake_count();
    if (ZERORING_LIKELY(to_wake == 0u)) {
      return;
    }
#if ZERORING_USE_FREERTOS
    SemaphoreHandle_t h = sem_.load(std::memory_order_acquire);
    if (h != nullptr) {
      notify_from_isr_tokens(h, to_wake);
    }
#elif ZERORING_USE_CMSIS_RTOS2
    osSemaphoreId_t h = sem_.load(std::memory_order_acquire);
    if (h != nullptr) {
      for (uint32_t i = 0u; i < to_wake; ++i) {
        (void)osSemaphoreRelease(h);
      }
    }
#else
    for (uint32_t i = 0u; i < to_wake; ++i) {
      sem_release_one();
    }
#endif
  }

  void notify_one() noexcept { notify_all(); }
  void notify_one_from_isr() noexcept { notify_all_from_isr(); }

 private:
  static constexpr uint32_t kMaxSemCount = 0xFFFFu;
  static constexpr uint32_t kWaitersMask = 0xFFFFu;
  static constexpr uint32_t kSurplusShift = 16u;
  static constexpr uint32_t kSurplusOne = uint32_t{1} << kSurplusShift;
  static constexpr uint32_t kMaxSurplus = 0x7FFFu;
#if ZERORING_USE_NUTTX_SEM
#if defined(CLOCK_MONOTONIC)
  static constexpr clockid_t kClockId = CLOCK_MONOTONIC;
#else
  static constexpr clockid_t kClockId = CLOCK_REALTIME;
#endif
#endif

#if ZERORING_USE_FREERTOS
  SemaphoreHandle_t create_sem() noexcept {
#if defined(configSUPPORT_STATIC_ALLOCATION) && (configSUPPORT_STATIC_ALLOCATION == 1)
#if defined(configUSE_COUNTING_SEMAPHORES) && (configUSE_COUNTING_SEMAPHORES == 1)
    return xSemaphoreCreateCountingStatic(kMaxSemCount, 0u, &sem_storage_);
#else
    return xQueueGenericCreateStatic(kMaxSemCount, 0u, nullptr, &sem_storage_, queueQUEUE_TYPE_COUNTING_SEMAPHORE);
#endif
#elif !ZERORING_NO_HEAP
#if defined(configUSE_COUNTING_SEMAPHORES) && (configUSE_COUNTING_SEMAPHORES == 1)
    return xSemaphoreCreateCounting(kMaxSemCount, 0u);
#else
    return xQueueGenericCreate(kMaxSemCount, 0u, queueQUEUE_TYPE_COUNTING_SEMAPHORE);
#endif
#else
    return nullptr;
#endif
  }
#elif ZERORING_USE_CMSIS_RTOS2
  osSemaphoreId_t create_sem() noexcept {
#if !ZERORING_HAS_RTX5_STATIC_CB && ZERORING_NO_HEAP
    return nullptr;
#else
    osSemaphoreAttr_t attr{};
#if ZERORING_HAS_RTX5_STATIC_CB
    attr.cb_mem = sem_cb_;
    attr.cb_size = sizeof(sem_cb_);
#endif
    return osSemaphoreNew(kMaxSemCount, 0u, &attr);
#endif
  }
#else
  void init_sem() noexcept {
#if ZERORING_USE_ZEPHYR
    (void)k_sem_init(&sem_, 0u, kMaxSemCount);
#else  // ZERORING_USE_NUTTX_SEM
    (void)sem_init(&sem_, 0, 0);
    (void)sem_setprotocol(&sem_, SEM_PRIO_NONE);
#endif
  }
#endif

  void ensure_init() noexcept {
#if ZERORING_USE_FREERTOS
    if (ZERORING_UNLIKELY(sem_.load(std::memory_order_acquire) == nullptr)) {
      taskENTER_CRITICAL();
      if (sem_.load(std::memory_order_relaxed) == nullptr) {
        sem_.store(create_sem(), std::memory_order_release);
      }
      taskEXIT_CRITICAL();
    }
#elif ZERORING_USE_CMSIS_RTOS2
    if (ZERORING_UNLIKELY(sem_.load(std::memory_order_acquire) == nullptr)) {
      const int32_t prev = osKernelLock();
      if (sem_.load(std::memory_order_relaxed) == nullptr) {
        sem_.store(create_sem(), std::memory_order_release);
      }
      if (prev >= 0) {
        (void)osKernelRestoreLock(prev);
      }
    }
#endif
  }

  void commit_waiter() noexcept {
    state_.fetch_add(1u, std::memory_order_acq_rel);
    std::atomic_thread_fence(std::memory_order_seq_cst);
  }

  uint32_t take_wake_count() noexcept {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    uint32_t cur = state_.load(std::memory_order_relaxed);
    if (ZERORING_LIKELY((cur & kWaitersMask) == 0u)) {
      return 0u;
    }
    while ((cur & kWaitersMask) != 0u) {
      const uint32_t w = cur & kWaitersMask;
      const uint32_t s = cur >> kSurplusShift;
      const uint32_t to_wake = (w > s) ? (w - s) : 0u;
      const uint32_t new_s = (s > w) ? (s - w) : 0u;
      const uint32_t desired = new_s << kSurplusShift;
      if (state_.compare_exchange_weak(cur, desired, std::memory_order_acq_rel, std::memory_order_relaxed)) {
        return to_wake;
      }
    }
    return 0u;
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
    // Token is still in-flight from a concurrent notifier; record 1 surplus credit so the
    // next notify_all() cancels it 1-for-1 instead of ratcheting semaphore tokens unboundedly.
    cur = state_.load(std::memory_order_relaxed);
    while ((cur >> kSurplusShift) < kMaxSurplus) {
      if (state_.compare_exchange_weak(cur, cur + kSurplusOne, std::memory_order_acq_rel, std::memory_order_relaxed)) {
        return;
      }
    }
  }

  bool sem_acquire_forever() noexcept {
#if ZERORING_USE_ZEPHYR
    return k_sem_take(&sem_, K_FOREVER) == 0;
#elif ZERORING_USE_FREERTOS
    SemaphoreHandle_t h = sem_.load(std::memory_order_acquire);
    return (h != nullptr) && (xSemaphoreTake(h, portMAX_DELAY) == pdTRUE);
#elif ZERORING_USE_CMSIS_RTOS2
    osSemaphoreId_t h = sem_.load(std::memory_order_acquire);
    return (h != nullptr) && (osSemaphoreAcquire(h, osWaitForever) == osOK);
#else  // ZERORING_USE_NUTTX_SEM
    while (sem_wait(&sem_) < 0) {
      if (errno != EINTR) return false;
    }
    return true;
#endif
  }

  bool sem_try_acquire() noexcept {
#if ZERORING_USE_ZEPHYR
    return k_sem_take(&sem_, K_NO_WAIT) == 0;
#elif ZERORING_USE_FREERTOS
    SemaphoreHandle_t h = sem_.load(std::memory_order_acquire);
    return (h != nullptr) && (xSemaphoreTake(h, 0) == pdTRUE);
#elif ZERORING_USE_CMSIS_RTOS2
    osSemaphoreId_t h = sem_.load(std::memory_order_acquire);
    return (h != nullptr) && (osSemaphoreAcquire(h, 0u) == osOK);
#else  // ZERORING_USE_NUTTX_SEM
    return sem_trywait(&sem_) == 0;
#endif
  }

#if !ZERORING_USE_FREERTOS && !ZERORING_USE_CMSIS_RTOS2
  void sem_release_one() noexcept {
#if ZERORING_USE_ZEPHYR
    k_sem_give(&sem_);
#else  // ZERORING_USE_NUTTX_SEM
    (void)sem_post(&sem_);
#endif
  }
#endif

#if ZERORING_USE_FREERTOS
  void notify_from_isr_tokens(SemaphoreHandle_t h, uint32_t to_wake) noexcept {
    BaseType_t higher_prio_woken = pdFALSE;
    for (uint32_t i = 0u; i < to_wake; ++i) {
      (void)xSemaphoreGiveFromISR(h, &higher_prio_woken);
    }
#if defined(portYIELD_FROM_ISR)
    portYIELD_FROM_ISR(higher_prio_woken);
#elif defined(portEND_SWITCHING_ISR)
    portEND_SWITCHING_ISR(higher_prio_woken);
#else
    (void)higher_prio_woken;
#endif
  }

  void notify_multi_task(SemaphoreHandle_t h, uint32_t to_wake) noexcept {
#if ZERORING_SINGLE_CORE && (!defined(configNUMBER_OF_CORES) || (configNUMBER_OF_CORES <= 1))
    vTaskSuspendAll();
    for (uint32_t i = 0u; i < to_wake; ++i) {
      (void)xSemaphoreGive(h);
    }
    (void)xTaskResumeAll();
#else
    for (uint32_t i = 0u; i < to_wake; ++i) {
      (void)xSemaphoreGive(h);
    }
#endif
  }
#elif ZERORING_USE_CMSIS_RTOS2
  void notify_multi_task(osSemaphoreId_t h, uint32_t to_wake) noexcept {
#if ZERORING_SINGLE_CORE
    if (ZERORING_UNLIKELY(IsInIsr())) {
      for (uint32_t i = 0u; i < to_wake; ++i) {
        (void)osSemaphoreRelease(h);
      }
      return;
    }
    // Defer preemption for the first (K-1) releases, then unlock and release the final
    // token so RTX5 triggers a single immediate osRtxThreadDispatch() to the highest-prio waiter.
    const int32_t prev = osKernelLock();
    for (uint32_t i = 0u; i + 1u < to_wake; ++i) {
      (void)osSemaphoreRelease(h);
    }
    if (prev >= 0) {
      (void)osKernelRestoreLock(prev);
    }
    (void)osSemaphoreRelease(h);
#else
    for (uint32_t i = 0u; i < to_wake; ++i) {
      (void)osSemaphoreRelease(h);
    }
#endif
  }
#else
  void notify_multi_task(uint32_t to_wake) noexcept {
#if ZERORING_USE_ZEPHYR
#if ZERORING_SINGLE_CORE
    const bool lock_sched = !IsInIsr();
    if (lock_sched) {
      k_sched_lock();
    }
    for (uint32_t i = 0u; i < to_wake; ++i) {
      k_sem_give(&sem_);
    }
    if (lock_sched) {
      k_sched_unlock();
    }
#else
    for (uint32_t i = 0u; i < to_wake; ++i) {
      k_sem_give(&sem_);
    }
#endif
#else  // ZERORING_USE_NUTTX_SEM
#if ZERORING_SINGLE_CORE
    const bool lock_sched = !IsInIsr();
    if (lock_sched) {
      sched_lock();
    }
    for (uint32_t i = 0u; i < to_wake; ++i) {
      (void)sem_post(&sem_);
    }
    if (lock_sched) {
      sched_unlock();
    }
#else
    for (uint32_t i = 0u; i < to_wake; ++i) {
      (void)sem_post(&sem_);
    }
#endif
#endif
  }
#endif

  // Packed 32-bit state: low 16 bits = committed waiters, high 16 bits = surplus credit tokens.
  std::atomic<uint32_t> state_{0u};
#if ZERORING_USE_ZEPHYR
  struct k_sem sem_ {};
#elif ZERORING_USE_FREERTOS
#if defined(configSUPPORT_STATIC_ALLOCATION) && (configSUPPORT_STATIC_ALLOCATION == 1)
  StaticSemaphore_t sem_storage_{};
#endif
  std::atomic<SemaphoreHandle_t> sem_{nullptr};
#elif ZERORING_USE_CMSIS_RTOS2
#if ZERORING_HAS_RTX5_STATIC_CB
  alignas(uint32_t) uint8_t sem_cb_[osRtxSemaphoreCbSize]{};
#endif
  std::atomic<osSemaphoreId_t> sem_{nullptr};
#else  // ZERORING_USE_NUTTX_SEM
  sem_t sem_{};
#endif
};

#else  // Host C++20 atomic::wait / std::condition_variable / POSIX pthread / Bare-metal

/**
 * @brief Epoch-based lightweight notifier (Dmitry Vyukov eventcount).
 *
 * Uses C++20 std::atomic<uint32_t>::wait/notify_all for untimed waits when available
 * (zero mutex overhead on wait & notify_all), while using DefaultMutex + detail::CondVar
 * (std::mutex/std::condition_variable or POSIX pthread_mutex/pthread_cond) for timed
 * wait_for / C++17 / RTOS fallback.
 *
 * Single atomic `waiters_` packs:
 *   - low  16 bits: untimed waiters (C++20 atomic::wait)
 *   - high 16 bits: timed / cv waiters
 */
class Eventcount {
 public:
  template <typename Predicate>
  void wait(Predicate pred) {
#if ZERORING_HAS_ATOMIC_WAIT
    while (true) {
      const uint32_t e = epoch_.load(std::memory_order_acquire);
      if (pred()) return;

      ZERORING_TEST_SYNC_POINT(SyncPointId::kEventcountBeforeWaiterInc);
      struct WaiterScope {
        std::atomic<uint32_t>& w;
        ~WaiterScope() noexcept { w.fetch_sub(kUntimedOne, std::memory_order_relaxed); }
      };
      waiters_.fetch_add(kUntimedOne, std::memory_order_relaxed);
      WaiterScope scope{waiters_};
      std::atomic_thread_fence(std::memory_order_seq_cst);
      const bool satisfied = pred();
      if (!satisfied && epoch_.load(std::memory_order_seq_cst) == e) {
        ZERORING_TEST_SYNC_POINT(SyncPointId::kEventcountBeforeKernelPark);
        epoch_.wait(e, std::memory_order_acquire);
      }
      if (satisfied) return;
    }
#else
    while (true) {
      const uint32_t e = epoch_.load(std::memory_order_acquire);
      if (pred()) return;

      ZERORING_TEST_SYNC_POINT(SyncPointId::kEventcountBeforeWaiterInc);
      struct WaiterScope {
        std::atomic<uint32_t>& w;
        ~WaiterScope() noexcept { w.fetch_sub(kTimedOne, std::memory_order_relaxed); }
      };
      waiters_.fetch_add(kTimedOne, std::memory_order_relaxed);
      WaiterScope scope{waiters_};
      std::atomic_thread_fence(std::memory_order_seq_cst);
      const bool satisfied = pred();
      if (!satisfied && epoch_.load(std::memory_order_seq_cst) == e) {
        ZERORING_TEST_SYNC_POINT(SyncPointId::kEventcountBeforeKernelPark);
        UniqueLock<DefaultMutex> lock(mutex_);
        cv_.wait(lock, [&] { return epoch_.load(std::memory_order_acquire) != e; });
      }
      if (satisfied) return;
    }
#endif
  }

  template <typename Rep, typename Period, typename Predicate>
  bool wait_for(const std::chrono::duration<Rep, Period>& timeout, Predicate pred) {
#if ZERORING_NO_STD_THREADS
    (void)timeout;
    return pred();
#elif ZERORING_USE_PTHREAD
    uint32_t e = epoch_.load(std::memory_order_acquire);
    if (pred()) return true;
    int64_t remaining_ns = SafeDurationToNs(timeout);
    if (remaining_ns <= 0) return false;

    while (remaining_ns > 0) {
      bool clamped = false;
      int64_t slice_ns = 0;
      const struct timespec dl = PosixCondVar::MakeDeadlineTimespec(cv_.clock_id(), remaining_ns, clamped, &slice_ns);
      while (true) {
        ZERORING_TEST_SYNC_POINT(SyncPointId::kEventcountBeforeWaiterInc);
        struct WaiterScope {
          std::atomic<uint32_t>& w;
          ~WaiterScope() noexcept { w.fetch_sub(kTimedOne, std::memory_order_relaxed); }
        };
        bool satisfied = false;
        bool not_timed_out = true;
        {
          waiters_.fetch_add(kTimedOne, std::memory_order_relaxed);
          WaiterScope scope{waiters_};
          std::atomic_thread_fence(std::memory_order_seq_cst);
          satisfied = pred();
          if (!satisfied && epoch_.load(std::memory_order_seq_cst) == e) {
            ZERORING_TEST_SYNC_POINT(SyncPointId::kEventcountBeforeKernelPark);
            UniqueLock<DefaultMutex> lock(mutex_);
            not_timed_out =
                cv_.wait_until_timespec(lock, dl, [&] { return epoch_.load(std::memory_order_acquire) != e; });
          }
        }

        if (satisfied) return true;
        if (!not_timed_out) {
          if (pred()) return true;
          break;
        }
        e = epoch_.load(std::memory_order_acquire);
        if (pred()) return true;
        if (PosixCondVar::IsTimespecExpired(cv_.clock_id(), dl)) {
          break;
        }
      }
      if (!clamped) return pred();
      remaining_ns -= (slice_ns > 0 ? slice_ns : 1);
      e = epoch_.load(std::memory_order_acquire);
    }
    return pred();
#else
    return wait_until(SafeAddDeadline(std::chrono::steady_clock::now(), timeout), pred);
#endif
  }

  template <typename Predicate>
  bool wait_until(std::chrono::steady_clock::time_point deadline, Predicate pred) {
#if ZERORING_NO_STD_THREADS
    (void)deadline;
    return pred();
#else
    while (true) {
      const uint32_t e = epoch_.load(std::memory_order_acquire);
      if (pred()) return true;
      if (std::chrono::steady_clock::now() >= deadline) return false;

      ZERORING_TEST_SYNC_POINT(SyncPointId::kEventcountBeforeWaiterInc);
      struct WaiterScope {
        std::atomic<uint32_t>& w;
        ~WaiterScope() noexcept { w.fetch_sub(kTimedOne, std::memory_order_relaxed); }
      };
      bool satisfied = false;
      bool not_timed_out = true;
      {
        waiters_.fetch_add(kTimedOne, std::memory_order_relaxed);
        WaiterScope scope{waiters_};
        std::atomic_thread_fence(std::memory_order_seq_cst);
        satisfied = pred();
        if (!satisfied && epoch_.load(std::memory_order_seq_cst) == e) {
          ZERORING_TEST_SYNC_POINT(SyncPointId::kEventcountBeforeKernelPark);
          UniqueLock<DefaultMutex> lock(mutex_);
          not_timed_out = cv_.wait_until(lock, deadline, [&] { return epoch_.load(std::memory_order_acquire) != e; });
        }
      }

      if (satisfied) return true;
      if (!not_timed_out) return pred();
    }
#endif
  }

  void notify_all() noexcept {
    // Full barrier orders the preceding queue state publication/release before checking waiters_.
    // On the common fast path (no parked waiters), this avoids any atomic RMW or cache-line dirtying.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (ZERORING_LIKELY(waiters_.load(std::memory_order_relaxed) == 0u)) {
      return;
    }
    epoch_.fetch_add(1, std::memory_order_seq_cst);
    ZERORING_TEST_SYNC_POINT(SyncPointId::kEventcountAfterEpochBeforeLoadWaiters);
    const uint32_t w = waiters_.load(std::memory_order_seq_cst);
#if ZERORING_HAS_ATOMIC_WAIT
    if ((w & kUntimedMask) != 0u) {
      epoch_.notify_all();
    }
#endif
    if ((w & kTimedMask) != 0u) {
#if ZERORING_USE_PTHREAD && defined(__NuttX__)
      sched_lock();
      {
        UniqueLock<DefaultMutex> lock(mutex_);
        cv_.notify_all();
      }
      sched_unlock();
#else
      UniqueLock<DefaultMutex> lock(mutex_);
      cv_.notify_all();
#endif
    }
  }

  void notify_one() noexcept {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (ZERORING_LIKELY(waiters_.load(std::memory_order_relaxed) == 0u)) {
      return;
    }
    epoch_.fetch_add(1, std::memory_order_seq_cst);
    ZERORING_TEST_SYNC_POINT(SyncPointId::kEventcountAfterEpochBeforeLoadWaiters);
    const uint32_t w = waiters_.load(std::memory_order_seq_cst);
    const bool has_untimed = (w & kUntimedMask) != 0u;
    const bool has_timed = (w & kTimedMask) != 0u;
#if ZERORING_HAS_ATOMIC_WAIT
    if (has_untimed) {
      epoch_.notify_one();
    }
#else
    (void)has_untimed;
#endif
    if (has_timed) {
#if ZERORING_USE_PTHREAD && defined(__NuttX__)
      sched_lock();
      {
        UniqueLock<DefaultMutex> lock(mutex_);
        cv_.notify_one();
      }
      sched_unlock();
#else
      UniqueLock<DefaultMutex> lock(mutex_);
      cv_.notify_one();
#endif
    }
  }

  void notify_all_from_isr() noexcept { notify_all(); }
  void notify_one_from_isr() noexcept { notify_one(); }

 private:
  ZERORING_TEST_HOOK_FRIEND
  static constexpr uint32_t kUntimedOne = 1u;
  static constexpr uint32_t kUntimedMask = 0xFFFFu;
  static constexpr uint32_t kTimedOne = 1u << 16;
  static constexpr uint32_t kTimedMask = 0xFFFF0000u;

  std::atomic<uint32_t> epoch_{0};
  std::atomic<uint32_t> waiters_{0};
  DefaultMutex mutex_;
  CondVar cv_;
};
#endif  // RTOS counting-semaphore Eventcount

}  // namespace detail
#endif  // ZERORING_RELACY_MODE

class LiteNotifier {
 public:
#ifdef ZERORING_RELACY_MODE
  template <typename Predicate>
  void wait(Predicate pred) {
    (void)pred;
  }

  template <typename Timeout, typename Predicate>
  bool wait_for(const Timeout&, Predicate pred) {
    return pred();
  }

  template <typename Predicate>
  bool wait_until(std::chrono::steady_clock::time_point, Predicate pred) {
    return pred();
  }

  void notify_all() noexcept {}
  void notify_all_from_isr() noexcept {}
  void notify_one() noexcept {}
  void notify_one_from_isr() noexcept {}

#else
  template <typename Predicate>
  void wait(Predicate pred) {
    eventcount_.wait(pred);
  }

  template <typename Rep, typename Period, typename Predicate>
  bool wait_for(const std::chrono::duration<Rep, Period>& timeout, Predicate pred) {
    return eventcount_.wait_for(timeout, pred);
  }

  template <typename Predicate>
  bool wait_until(std::chrono::steady_clock::time_point deadline, Predicate pred) {
    return eventcount_.wait_until(deadline, pred);
  }

  void notify_all() noexcept { eventcount_.notify_all(); }
  void notify_all_from_isr() noexcept { eventcount_.notify_all_from_isr(); }
  void notify_one() noexcept { eventcount_.notify_one(); }
  void notify_one_from_isr() noexcept { eventcount_.notify_one_from_isr(); }

 private:
  ZERORING_TEST_HOOK_FRIEND
  detail::Eventcount eventcount_;
#endif
};

/**
 * @brief External notification & blocking-wait binding for queues that only reserve `NotifyHooks`.
 *
 * Keeps `LiteNotifier`s (OS futex / condvar / RTOS semaphores) completely OUTSIDE the queue
 * so pure non-blocking / polling / custom-EventLoop topics pay zero notifier RAM or OS handles.
 */
class RingNotifyBinding {
 public:
  RingNotifyBinding() noexcept {
    hooks_.on_publish = &OnPublishThunk;
    hooks_.on_space = &OnSpaceThunk;
    hooks_.wait_data = &WaitDataThunk;
    hooks_.wait_space = &WaitSpaceThunk;
    hooks_.ctx = this;
  }

  RingNotifyBinding(const RingNotifyBinding&) = delete;
  RingNotifyBinding& operator=(const RingNotifyBinding&) = delete;

  const NotifyHooks* hooks() const noexcept { return &hooks_; }
  LiteNotifier& data_notifier() noexcept { return data_notifier_; }
  LiteNotifier& space_notifier() noexcept { return space_notifier_; }

  template <typename Predicate>
  void wait_data(Predicate&& pred) {
    data_notifier_.wait(std::forward<Predicate>(pred));
  }

  template <typename Rep, typename Period, typename Predicate>
  bool wait_data_for(const std::chrono::duration<Rep, Period>& timeout, Predicate&& pred) {
    return data_notifier_.wait_for(timeout, std::forward<Predicate>(pred));
  }

  template <typename Predicate>
  bool wait_data_until(std::chrono::steady_clock::time_point deadline, Predicate&& pred) {
    return data_notifier_.wait_until(deadline, std::forward<Predicate>(pred));
  }

  template <typename Predicate>
  void wait_space(Predicate&& pred) {
    space_notifier_.wait(std::forward<Predicate>(pred));
  }

  template <typename Rep, typename Period, typename Predicate>
  bool wait_space_for(const std::chrono::duration<Rep, Period>& timeout, Predicate&& pred) {
    return space_notifier_.wait_for(timeout, std::forward<Predicate>(pred));
  }

  template <typename Predicate>
  bool wait_space_until(std::chrono::steady_clock::time_point deadline, Predicate&& pred) {
    return space_notifier_.wait_until(deadline, std::forward<Predicate>(pred));
  }

  void notify_data() noexcept { data_notifier_.notify_all(); }
  void notify_space() noexcept { space_notifier_.notify_all(); }

 private:
  static void OnPublishThunk(void* ctx) noexcept {
    static_cast<RingNotifyBinding*>(ctx)->data_notifier_.notify_all();
  }
  static void OnSpaceThunk(void* ctx) noexcept {
    static_cast<RingNotifyBinding*>(ctx)->space_notifier_.notify_all();
  }
  static bool WaitDataThunk(void* ctx, NotifyHooks::WaitPredFn pred, void* pred_ctx, int64_t timeout_ns) {
    auto* self = static_cast<RingNotifyBinding*>(ctx);
    auto wrap = [&]() noexcept { return pred(pred_ctx); };
    if (timeout_ns < 0) {
      self->data_notifier_.wait(wrap);
      return true;
    }
    return self->data_notifier_.wait_for(std::chrono::nanoseconds(timeout_ns), wrap);
  }
  static bool WaitSpaceThunk(void* ctx, NotifyHooks::WaitPredFn pred, void* pred_ctx, int64_t timeout_ns) {
    auto* self = static_cast<RingNotifyBinding*>(ctx);
    auto wrap = [&]() noexcept { return pred(pred_ctx); };
    if (timeout_ns < 0) {
      self->space_notifier_.wait(wrap);
      return true;
    }
    return self->space_notifier_.wait_for(std::chrono::nanoseconds(timeout_ns), wrap);
  }

  NotifyHooks hooks_{};
  LiteNotifier data_notifier_{};
  LiteNotifier space_notifier_{};
};

}  // namespace zeroring

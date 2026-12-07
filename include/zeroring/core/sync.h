#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <ratio>

#include "config.h"

#if ZERORING_USE_ZEPHYR
#include <zephyr/kernel.h>

#include <cerrno>
#elif ZERORING_USE_FREERTOS
#include <FreeRTOS.h>
#include <semphr.h>
#include <task.h>
#elif ZERORING_USE_CMSIS_RTOS2
#include <cmsis_os2.h>
#ifndef ZERORING_HAS_RTX5_STATIC_CB
#if defined(__has_include) && __has_include(<rtx_os.h>)
#include <rtx_os.h>
#define ZERORING_HAS_RTX5_STATIC_CB 1
#else
#define ZERORING_HAS_RTX5_STATIC_CB 0
#endif
#elif ZERORING_HAS_RTX5_STATIC_CB
#include <rtx_os.h>
#endif
#elif ZERORING_USE_PTHREAD
#include <pthread.h>
#include <sched.h>

#include <cerrno>
#if ZERORING_USE_NUTTX_SEM
#include <semaphore.h>
#if defined(__NuttX__) && defined(__has_include)
#if __has_include(<nuttx/arch.h>)
#include <nuttx/arch.h>
#define ZERORING_HAS_NUTTX_ARCH_H 1
#endif
#endif
#endif
#include <time.h>
#elif !ZERORING_NO_STD_THREADS
#include <condition_variable>
#include <mutex>
#include <thread>
#endif

namespace zeroring {

namespace detail {

// Overflow-safe conversion of any std::chrono::duration to non-negative int64_t nanoseconds.
template <typename Rep, typename Period>
inline int64_t SafeDurationToNs(const std::chrono::duration<Rep, Period>& d) noexcept {
  if (d <= std::chrono::duration<Rep, Period>::zero()) {
    return 0;
  }
  constexpr auto kMaxNs = std::chrono::nanoseconds::max();
  if constexpr (std::ratio_greater_v<Period, std::nano>) {
    const auto max_in_src = std::chrono::duration_cast<std::chrono::duration<Rep, Period>>(kMaxNs);
    if (max_in_src > std::chrono::duration<Rep, Period>::zero() && d >= max_in_src) {
      return kMaxNs.count();
    }
  }
  const int64_t ns = std::chrono::duration_cast<std::chrono::nanoseconds>(d).count();
  return ns > 0 ? ns : kMaxNs.count();
}

// Overflow-safe addition of a relative timeout to steady_clock::time_point.
template <typename Rep, typename Period>
inline std::chrono::steady_clock::time_point SafeAddDeadline(
    std::chrono::steady_clock::time_point now, const std::chrono::duration<Rep, Period>& timeout) noexcept {
  const int64_t ns = SafeDurationToNs(timeout);
  if (ns <= 0) {
    return now;
  }
  constexpr auto kMaxTp = std::chrono::steady_clock::time_point::max();
  const int64_t max_delta = std::chrono::duration_cast<std::chrono::nanoseconds>(kMaxTp - now).count();
  if (ns >= max_delta) {
    return kMaxTp;
  }
  return now + std::chrono::nanoseconds(ns);
}

}  // namespace detail

#if ZERORING_USE_ZEPHYR || ZERORING_USE_FREERTOS || ZERORING_USE_CMSIS_RTOS2 || ZERORING_USE_PTHREAD || \
    ZERORING_NO_STD_THREADS
namespace detail {

// Lightweight RAII unique lock shared by Zephyr, POSIX pthread, and bare-metal backends.
template <typename Mutex>
class BasicUniqueLock {
 public:
  using mutex_type = Mutex;

  explicit BasicUniqueLock(Mutex& m) noexcept : mu_(&m), owns_(true) { mu_->lock(); }
  ~BasicUniqueLock() noexcept {
    if (owns_ && mu_ != nullptr) {
      mu_->unlock();
    }
  }

  BasicUniqueLock(const BasicUniqueLock&) = delete;
  BasicUniqueLock& operator=(const BasicUniqueLock&) = delete;

  void lock() noexcept {
    if (mu_ != nullptr && !owns_) {
      mu_->lock();
      owns_ = true;
    }
  }

  void unlock() noexcept {
    if (mu_ != nullptr && owns_) {
      mu_->unlock();
      owns_ = false;
    }
  }

  Mutex* mutex() const noexcept { return mu_; }
  bool owns_lock() const noexcept { return owns_; }

 private:
  Mutex* mu_{nullptr};
  bool owns_{false};
};

}  // namespace detail
#endif  // ZERORING_USE_ZEPHYR || ZERORING_USE_PTHREAD || ZERORING_NO_STD_THREADS

#if ZERORING_USE_ZEPHYR

// Native Zephyr RTOS mutex wrapper (zero POSIX layer overhead, no CONFIG_POSIX_API needed).
class ZephyrMutex {
 public:
  ZephyrMutex() noexcept { k_mutex_init(&mu_); }
  ~ZephyrMutex() noexcept = default;

  ZephyrMutex(const ZephyrMutex&) = delete;
  ZephyrMutex& operator=(const ZephyrMutex&) = delete;

  void lock() noexcept { k_mutex_lock(&mu_, K_FOREVER); }
  void unlock() noexcept { k_mutex_unlock(&mu_); }
  bool try_lock() noexcept { return k_mutex_lock(&mu_, K_NO_WAIT) == 0; }
  struct k_mutex* native_handle() noexcept { return &mu_; }

 private:
  struct k_mutex mu_ {};
};

template <typename Mutex>
using ZephyrUniqueLock = detail::BasicUniqueLock<Mutex>;

// Native Zephyr RTOS condvar wrapper using kernel ticks directly (avoids clock_gettime/timespec).
class ZephyrCondVar {
 public:
  ZephyrCondVar() noexcept { k_condvar_init(&cv_); }
  ~ZephyrCondVar() noexcept = default;

  ZephyrCondVar(const ZephyrCondVar&) = delete;
  ZephyrCondVar& operator=(const ZephyrCondVar&) = delete;

  static int64_t NsToClampedTicks(int64_t ns, bool& clamped) noexcept {
    if (ns <= 0) {
      clamped = false;
      return 0;
    }
    constexpr int64_t kMaxWaitNs = int64_t{86400} * 1000000000LL;
    clamped = (ns > kMaxWaitNs);
    const uint64_t slice_ns = static_cast<uint64_t>(clamped ? kMaxWaitNs : ns);
    uint64_t ticks = k_ns_to_ticks_ceil64(slice_ns);
    if (ticks == 0u) ticks = 1u;
    if constexpr (sizeof(k_ticks_t) <= 4u) {
      constexpr uint64_t kMax32 = 0x3FFFFFFFu;
      if (ticks > kMax32) {
        ticks = kMax32;
        clamped = true;
      }
    }
    return static_cast<int64_t>(ticks);
  }

  template <typename Lock, typename Predicate>
  void wait(Lock& lock, Predicate pred) noexcept {
    while (!pred()) {
      k_condvar_wait(&cv_, lock.mutex()->native_handle(), K_FOREVER);
    }
  }

  template <typename Lock, typename Predicate>
  bool wait_until_ticks(Lock& lock, int64_t end_ticks, bool clamped, Predicate pred) noexcept {
    while (!pred()) {
      const int64_t now_ticks = k_uptime_ticks();
      if (now_ticks >= end_ticks) {
        return pred();
      }
      const int64_t rem = end_ticks - now_ticks;
      const int rc = k_condvar_wait(&cv_, lock.mutex()->native_handle(), K_TICKS(static_cast<k_ticks_t>(rem)));
      if (rc == -EAGAIN && !clamped) {
        return pred();
      }
    }
    return true;
  }

  template <typename Lock, typename Rep, typename Period, typename Predicate>
  bool wait_for(Lock& lock, const std::chrono::duration<Rep, Period>& rel_time, Predicate pred) noexcept {
    if (pred()) return true;
    int64_t remaining_ns = detail::SafeDurationToNs(rel_time);
    if (remaining_ns <= 0) return false;
    while (!pred()) {
      if (remaining_ns <= 0) return pred();
      bool clamped = false;
      const int64_t slice_ticks = NsToClampedTicks(remaining_ns, clamped);
      const int64_t start_ticks = k_uptime_ticks();
      const int64_t end_ticks = start_ticks + slice_ticks;
      while (!pred()) {
        const int64_t now_ticks = k_uptime_ticks();
        if (now_ticks >= end_ticks) {
          break;
        }
        const int64_t rem = end_ticks - now_ticks;
        const int rc = k_condvar_wait(&cv_, lock.mutex()->native_handle(), K_TICKS(static_cast<k_ticks_t>(rem)));
        if (rc == -EAGAIN) {
          break;
        }
      }
      if (pred()) return true;
      if (!clamped) return false;
      const uint64_t elapsed_ticks = static_cast<uint64_t>(k_uptime_ticks() - start_ticks);
      const uint64_t elapsed_ns = k_ticks_to_ns_floor64(elapsed_ticks);
      if (elapsed_ns >= static_cast<uint64_t>(remaining_ns)) {
        return pred();
      }
      remaining_ns -= static_cast<int64_t>(elapsed_ns > 0u ? elapsed_ns : 1u);
    }
    return true;
  }

  template <typename Lock, typename Predicate>
  bool wait_until(Lock& lock, std::chrono::steady_clock::time_point deadline, Predicate pred) noexcept {
    while (!pred()) {
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        return pred();
      }
      const int64_t ns = std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now).count();
      bool clamped = false;
      const int64_t ticks = NsToClampedTicks(ns, clamped);
      const int rc =
          k_condvar_wait(&cv_, lock.mutex()->native_handle(), K_TICKS(static_cast<k_ticks_t>(ticks > 0 ? ticks : 1)));
      if (rc == -EAGAIN && !clamped) {
        return pred();
      }
    }
    return true;
  }

  void notify_one() noexcept { k_condvar_signal(&cv_); }
  void notify_all() noexcept { k_condvar_broadcast(&cv_); }

 private:
  struct k_condvar cv_ {};
};

using DefaultMutex = ZephyrMutex;

namespace detail {

template <typename Mutex>
using UniqueLock = ZephyrUniqueLock<Mutex>;
using CondVar = ZephyrCondVar;

inline void YieldThread() noexcept { k_yield(); }

inline void SleepFor(std::chrono::nanoseconds duration) noexcept {
  const int64_t ns = duration.count();
  if (ns <= 0) {
    k_yield();
    return;
  }
  bool clamped = false;
  const int64_t ticks = ZephyrCondVar::NsToClampedTicks(ns, clamped);
  (void)clamped;
  k_sleep(K_TICKS(static_cast<k_ticks_t>(ticks > 0 ? ticks : 1)));
}

}  // namespace detail

#elif ZERORING_USE_FREERTOS

// Native FreeRTOS mutex wrapper (prefers zero-heap StaticSemaphore_t when static allocation is enabled,
// and lazily initializes on first use so file-scope/global StaticRing objects never invoke FreeRTOS
// APIs or mask BASEPRI before vTaskStartScheduler()).
class FreeRtosMutex {
 public:
  FreeRtosMutex() noexcept = default;

  ~FreeRtosMutex() noexcept {
    SemaphoreHandle_t h = handle_.load(std::memory_order_acquire);
    if (h != nullptr) {
      vSemaphoreDelete(h);
    }
  }

  FreeRtosMutex(const FreeRtosMutex&) = delete;
  FreeRtosMutex& operator=(const FreeRtosMutex&) = delete;

  void lock() noexcept {
    SemaphoreHandle_t h = ensure_init();
    if (h != nullptr) {
      (void)xSemaphoreTake(h, portMAX_DELAY);
    }
  }

  void unlock() noexcept {
    SemaphoreHandle_t h = handle_.load(std::memory_order_acquire);
    if (h != nullptr) {
      (void)xSemaphoreGive(h);
    }
  }

  bool try_lock() noexcept {
    SemaphoreHandle_t h = ensure_init();
    return (h != nullptr) && (xSemaphoreTake(h, 0) == pdTRUE);
  }

  SemaphoreHandle_t native_handle() noexcept { return ensure_init(); }

 private:
  SemaphoreHandle_t create_handle() noexcept {
    SemaphoreHandle_t h = nullptr;
#if defined(configSUPPORT_STATIC_ALLOCATION) && (configSUPPORT_STATIC_ALLOCATION == 1)
#if defined(configUSE_MUTEXES) && (configUSE_MUTEXES == 1)
    h = xSemaphoreCreateMutexStatic(&storage_);
#else
    h = xSemaphoreCreateBinaryStatic(&storage_);
    if (h != nullptr) {
      (void)xSemaphoreGive(h);
    }
#endif
#elif !ZERORING_NO_HEAP
#if defined(configUSE_MUTEXES) && (configUSE_MUTEXES == 1)
    h = xSemaphoreCreateMutex();
#else
    h = xSemaphoreCreateBinary();
    if (h != nullptr) {
      (void)xSemaphoreGive(h);
    }
#endif
#endif
    return h;
  }

  SemaphoreHandle_t ensure_init() noexcept {
    SemaphoreHandle_t h = handle_.load(std::memory_order_acquire);
    if (ZERORING_UNLIKELY(h == nullptr)) {
      taskENTER_CRITICAL();
      h = handle_.load(std::memory_order_relaxed);
      if (h == nullptr) {
        h = create_handle();
        handle_.store(h, std::memory_order_release);
      }
      taskEXIT_CRITICAL();
    }
    return h;
  }

#if defined(configSUPPORT_STATIC_ALLOCATION) && (configSUPPORT_STATIC_ALLOCATION == 1)
  StaticSemaphore_t storage_{};
#endif
  std::atomic<SemaphoreHandle_t> handle_{nullptr};
};

template <typename Mutex>
using FreeRtosUniqueLock = detail::BasicUniqueLock<Mutex>;

using DefaultMutex = FreeRtosMutex;

namespace detail {

template <typename Mutex>
using UniqueLock = FreeRtosUniqueLock<Mutex>;

inline TickType_t FreeRtosNsToClampedTicks(int64_t ns, bool& clamped) noexcept {
  if (ns <= 0) {
    clamped = false;
    return 0;
  }
  constexpr int64_t kMaxWaitNs = int64_t{86400} * 1000000000LL;
  clamped = (ns > kMaxWaitNs);
  const uint64_t slice_ns = static_cast<uint64_t>(clamped ? kMaxWaitNs : ns);
  const uint64_t hz = static_cast<uint64_t>(configTICK_RATE_HZ);
  const uint64_t secs = slice_ns / 1000000000ULL;
  const uint64_t rem_ns = slice_ns % 1000000000ULL;
  uint64_t ticks = secs * hz + (rem_ns * hz + 999999999ULL) / 1000000000ULL;
  if (ticks == 0u) ticks = 1u;
  // Never pass portMAX_DELAY for a finite timeout (portMAX_DELAY means infinite when INCLUDE_vTaskSuspend==1).
  constexpr uint64_t kMaxFinite = static_cast<uint64_t>(portMAX_DELAY) / 2u;
  if (ticks > kMaxFinite) {
    ticks = (kMaxFinite > 0u) ? kMaxFinite : 1u;
    clamped = true;
  }
  return static_cast<TickType_t>(ticks);
}

inline void YieldThread() noexcept { taskYIELD(); }

inline void SleepFor(std::chrono::nanoseconds duration) noexcept {
  const int64_t ns = duration.count();
  if (ns <= 0) {
    taskYIELD();
    return;
  }
#if !defined(INCLUDE_vTaskDelay) || (INCLUDE_vTaskDelay == 1)
  bool clamped = false;
  const TickType_t ticks = FreeRtosNsToClampedTicks(ns, clamped);
  (void)clamped;
  vTaskDelay(ticks > 0 ? ticks : static_cast<TickType_t>(1));
#else
  taskYIELD();
#endif
}

}  // namespace detail

#elif ZERORING_USE_CMSIS_RTOS2

// Native CMSIS-RTOS2 / Keil RTX5 mutex wrapper (uses zero-heap static RTX5 CB when <rtx_os.h> is available,
// and supports safe lazy creation if constructed as a static/global before osKernelInitialize()).
class CmsisRtos2Mutex {
 public:
  CmsisRtos2Mutex() noexcept {
    if (osKernelGetState() != osKernelInactive) {
      id_.store(create_handle(), std::memory_order_release);
    }
  }

  ~CmsisRtos2Mutex() noexcept {
    osMutexId_t h = id_.load(std::memory_order_acquire);
    if (h != nullptr) {
      (void)osMutexDelete(h);
    }
  }

  CmsisRtos2Mutex(const CmsisRtos2Mutex&) = delete;
  CmsisRtos2Mutex& operator=(const CmsisRtos2Mutex&) = delete;

  void lock() noexcept {
    osMutexId_t h = ensure_init();
    if (h != nullptr) {
      (void)osMutexAcquire(h, osWaitForever);
    }
  }

  void unlock() noexcept {
    osMutexId_t h = id_.load(std::memory_order_acquire);
    if (h != nullptr) {
      (void)osMutexRelease(h);
    }
  }

  bool try_lock() noexcept {
    osMutexId_t h = ensure_init();
    return (h != nullptr) && (osMutexAcquire(h, 0u) == osOK);
  }

  osMutexId_t native_handle() noexcept { return ensure_init(); }

 private:
  osMutexId_t create_handle() noexcept {
#if !ZERORING_HAS_RTX5_STATIC_CB && ZERORING_NO_HEAP
    return nullptr;
#else
    osMutexAttr_t attr{};
    attr.attr_bits = osMutexPrioInherit;
#if ZERORING_HAS_RTX5_STATIC_CB
    attr.cb_mem = cb_;
    attr.cb_size = sizeof(cb_);
#endif
    return osMutexNew(&attr);
#endif
  }

  osMutexId_t ensure_init() noexcept {
    osMutexId_t h = id_.load(std::memory_order_acquire);
    if (ZERORING_UNLIKELY(h == nullptr)) {
      const int32_t prev = osKernelLock();
      h = id_.load(std::memory_order_relaxed);
      if (h == nullptr) {
        h = create_handle();
        id_.store(h, std::memory_order_release);
      }
      if (prev >= 0) {
        (void)osKernelRestoreLock(prev);
      }
    }
    return h;
  }

#if ZERORING_HAS_RTX5_STATIC_CB
  alignas(uint32_t) uint8_t cb_[osRtxMutexCbSize]{};
#endif
  std::atomic<osMutexId_t> id_{nullptr};
};

template <typename Mutex>
using CmsisRtos2UniqueLock = detail::BasicUniqueLock<Mutex>;

using DefaultMutex = CmsisRtos2Mutex;

namespace detail {

template <typename Mutex>
using UniqueLock = CmsisRtos2UniqueLock<Mutex>;

inline uint32_t CmsisRtos2TickFreq() noexcept {
  const uint32_t hz = osKernelGetTickFreq();
  return (hz > 0u) ? hz : 1000u;
}

inline uint32_t CmsisRtos2NsToClampedTicks(int64_t ns, bool& clamped) noexcept {
  if (ns <= 0) {
    clamped = false;
    return 0u;
  }
  constexpr int64_t kMaxWaitNs = int64_t{86400} * 1000000000LL;
  clamped = (ns > kMaxWaitNs);
  const uint64_t slice_ns = static_cast<uint64_t>(clamped ? kMaxWaitNs : ns);
  const uint64_t hz = static_cast<uint64_t>(CmsisRtos2TickFreq());
  const uint64_t secs = slice_ns / 1000000000ULL;
  const uint64_t rem_ns = slice_ns % 1000000000ULL;
  uint64_t ticks = secs * hz + (rem_ns * hz + 999999999ULL) / 1000000000ULL;
  if (ticks == 0u) ticks = 1u;
  // Never pass osWaitForever (0xFFFFFFFFu) for a finite timeout.
  constexpr uint64_t kMaxFinite = 0x7FFFFFFFu;
  if (ticks > kMaxFinite) {
    ticks = kMaxFinite;
    clamped = true;
  }
  return static_cast<uint32_t>(ticks);
}

inline void YieldThread() noexcept { (void)osThreadYield(); }

inline void SleepFor(std::chrono::nanoseconds duration) noexcept {
  const int64_t ns = duration.count();
  if (ns <= 0) {
    (void)osThreadYield();
    return;
  }
  bool clamped = false;
  const uint32_t ticks = CmsisRtos2NsToClampedTicks(ns, clamped);
  (void)clamped;
  (void)osDelay(ticks > 0u ? ticks : 1u);
}

}  // namespace detail

#elif ZERORING_USE_PTHREAD

// Lightweight POSIX pthread mutex wrapper satisfying C++ BasicLockable / Lockable.
class PosixMutex {
 public:
  PosixMutex() noexcept { pthread_mutex_init(&mu_, nullptr); }
  ~PosixMutex() noexcept { pthread_mutex_destroy(&mu_); }

  PosixMutex(const PosixMutex&) = delete;
  PosixMutex& operator=(const PosixMutex&) = delete;

  void lock() noexcept { pthread_mutex_lock(&mu_); }
  void unlock() noexcept { pthread_mutex_unlock(&mu_); }
  bool try_lock() noexcept { return pthread_mutex_trylock(&mu_) == 0; }
  pthread_mutex_t* native_handle() noexcept { return &mu_; }

 private:
  pthread_mutex_t mu_{};
};

template <typename Mutex>
using PosixUniqueLock = detail::BasicUniqueLock<Mutex>;

// POSIX pthread condition variable wrapper using CLOCK_MONOTONIC when supported.
class PosixCondVar {
 public:
  PosixCondVar() noexcept {
    pthread_condattr_t attr;
    if (pthread_condattr_init(&attr) == 0) {
#if defined(CLOCK_MONOTONIC) && !defined(__APPLE__)
      if (pthread_condattr_setclock(&attr, CLOCK_MONOTONIC) == 0) {
        clock_id_ = CLOCK_MONOTONIC;
      }
#endif
      pthread_cond_init(&cv_, &attr);
      pthread_condattr_destroy(&attr);
    } else {
      pthread_cond_init(&cv_, nullptr);
    }
  }

  ~PosixCondVar() noexcept { pthread_cond_destroy(&cv_); }

  PosixCondVar(const PosixCondVar&) = delete;
  PosixCondVar& operator=(const PosixCondVar&) = delete;

  clockid_t clock_id() const noexcept { return clock_id_; }

  static constexpr int64_t kMaxWaitSliceNs = int64_t{86400} * 1000000000LL;

  static struct timespec MakeDeadlineTimespec(clockid_t clk, int64_t rel_ns, bool& clamped,
                                              int64_t* out_slice_ns = nullptr) noexcept {
    clamped = (rel_ns > kMaxWaitSliceNs);
    const int64_t add_ns = clamped ? kMaxWaitSliceNs : (rel_ns > 0 ? rel_ns : 0);
    if (out_slice_ns != nullptr) {
      *out_slice_ns = add_ns;
    }
    struct timespec ts {};
    clock_gettime(clk, &ts);
    const int64_t total_ns = static_cast<int64_t>(ts.tv_nsec) + (add_ns % 1000000000LL);
    ts.tv_sec += static_cast<time_t>(add_ns / 1000000000LL + total_ns / 1000000000LL);
    ts.tv_nsec = static_cast<long>(total_ns % 1000000000LL);
    return ts;
  }

  static bool IsTimespecExpired(clockid_t clk, const struct timespec& dl) noexcept {
    struct timespec now {};
    clock_gettime(clk, &now);
    return (now.tv_sec > dl.tv_sec) || (now.tv_sec == dl.tv_sec && now.tv_nsec >= dl.tv_nsec);
  }

  template <typename Lock, typename Predicate>
  void wait(Lock& lock, Predicate pred) {
    while (!pred()) {
      pthread_cond_wait(&cv_, lock.mutex()->native_handle());
    }
  }

  template <typename Lock, typename Predicate>
  bool wait_until_timespec(Lock& lock, const struct timespec& dl, Predicate pred) noexcept {
    while (!pred()) {
      const int rc = pthread_cond_timedwait(&cv_, lock.mutex()->native_handle(), &dl);
      if (rc == ETIMEDOUT) {
        return pred();
      }
      if (rc != 0 && rc != EINTR) {
        return pred();
      }
    }
    return true;
  }

  template <typename Lock, typename Rep, typename Period, typename Predicate>
  bool wait_for(Lock& lock, const std::chrono::duration<Rep, Period>& rel_time, Predicate pred) {
    if (pred()) return true;
    int64_t remaining_ns = detail::SafeDurationToNs(rel_time);
    if (remaining_ns <= 0) return false;
    while (!pred()) {
      if (remaining_ns <= 0) return pred();
      bool clamped = false;
      int64_t slice_ns = 0;
      const struct timespec dl = MakeDeadlineTimespec(clock_id_, remaining_ns, clamped, &slice_ns);
      if (wait_until_timespec(lock, dl, pred)) {
        return true;
      }
      if (!clamped) {
        return pred();
      }
      remaining_ns -= (slice_ns > 0 ? slice_ns : 1);
    }
    return true;
  }

  template <typename Lock, typename Predicate>
  bool wait_until(Lock& lock, std::chrono::steady_clock::time_point deadline, Predicate pred) {
    // Clamp per-sleep interval to 24h to prevent int64 nanoseconds / 32-bit time_t overflow
    // when callers pass extreme timeouts such as steady_clock::time_point::max().
    constexpr auto kMaxWaitSlice = std::chrono::hours(24);
    while (!pred()) {
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        return pred();
      }
      const bool clamped = (deadline - now) > kMaxWaitSlice;
      const auto remain = clamped ? std::chrono::duration_cast<std::chrono::nanoseconds>(kMaxWaitSlice)
                                  : std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now);
      struct timespec ts {};
      clock_gettime(clock_id_, &ts);
      const int64_t add_ns = remain.count();
      const int64_t total_ns = static_cast<int64_t>(ts.tv_nsec) + (add_ns % 1000000000LL);
      ts.tv_sec += static_cast<time_t>(add_ns / 1000000000LL + total_ns / 1000000000LL);
      ts.tv_nsec = static_cast<long>(total_ns % 1000000000LL);

      const int rc = pthread_cond_timedwait(&cv_, lock.mutex()->native_handle(), &ts);
      if (rc == ETIMEDOUT && !clamped) {
        return pred();
      }
    }
    return true;
  }

  void notify_one() noexcept { pthread_cond_signal(&cv_); }
  void notify_all() noexcept { pthread_cond_broadcast(&cv_); }

 private:
  pthread_cond_t cv_{};
  clockid_t clock_id_{CLOCK_REALTIME};
};

using DefaultMutex = PosixMutex;

namespace detail {

template <typename Mutex>
using UniqueLock = PosixUniqueLock<Mutex>;
using CondVar = PosixCondVar;

inline void YieldThread() noexcept { sched_yield(); }

inline void SleepFor(std::chrono::nanoseconds duration) noexcept {
  if (duration <= std::chrono::nanoseconds::zero()) {
    sched_yield();
    return;
  }
  const int64_t ns = duration.count();
  struct timespec req {};
  req.tv_sec = static_cast<time_t>(ns / 1000000000LL);
  req.tv_nsec = static_cast<long>(ns % 1000000000LL);
  nanosleep(&req, nullptr);
}

}  // namespace detail

#elif ZERORING_NO_STD_THREADS

struct BareMetalNullMutex {
  void lock() noexcept {}
  void unlock() noexcept {}
  bool try_lock() noexcept { return true; }
};

template <typename Mutex>
using BareMetalUniqueLock = detail::BasicUniqueLock<Mutex>;

class BareMetalNullCondVar {
 public:
  template <typename Lock, typename Predicate>
  void wait(Lock&, Predicate pred) {
    while (!pred()) CpuRelax();
  }
  template <typename Lock, typename Rep, typename Period, typename Predicate>
  bool wait_for(Lock&, const std::chrono::duration<Rep, Period>&, Predicate pred) {
    return pred();
  }
  template <typename Lock, typename Predicate>
  bool wait_until(Lock&, std::chrono::steady_clock::time_point, Predicate pred) {
    return pred();
  }
  void notify_one() noexcept {}
  void notify_all() noexcept {}
};

using DefaultMutex = BareMetalNullMutex;

namespace detail {

template <typename Mutex>
using UniqueLock = BareMetalUniqueLock<Mutex>;
using CondVar = BareMetalNullCondVar;

inline void YieldThread() noexcept { CpuRelax(); }
inline void SleepFor(std::chrono::nanoseconds) noexcept { CpuRelax(); }

}  // namespace detail

#else

using DefaultMutex = std::mutex;

namespace detail {

template <typename Mutex>
using UniqueLock = std::unique_lock<Mutex>;
using CondVar = std::condition_variable;

inline void YieldThread() noexcept { std::this_thread::yield(); }

inline void SleepFor(std::chrono::nanoseconds duration) noexcept {
#ifdef ZERORING_RELACY_MODE
  (void)duration;
  std::this_thread::yield();
#else
  std::this_thread::sleep_for(duration);
#endif
}

}  // namespace detail

#endif  // ZERORING_USE_PTHREAD

namespace detail {

// Monotonic timestamp helper for internal relative-timeout waits (wait_for / read_for / reserve_for).
// Avoids libstdc++'s std::chrono::steady_clock::now() on Zephyr (direct k_uptime_ticks) and on
// NuttX (where precompiled arm-none-eabi libstdc++.a assumes 64-bit time_t in struct timeval
// while default NuttX CONFIG_SYSTEM_TIME64=n uses 32-bit time_t).
inline std::chrono::steady_clock::time_point MonotonicNow() noexcept {
#if ZERORING_USE_ZEPHYR
  return std::chrono::steady_clock::time_point(
      std::chrono::nanoseconds(k_ticks_to_ns_floor64(static_cast<uint64_t>(k_uptime_ticks()))));
#elif ZERORING_USE_FREERTOS
  const uint64_t ticks = static_cast<uint64_t>(xTaskGetTickCount());
  const uint64_t hz = static_cast<uint64_t>(configTICK_RATE_HZ);
  const uint64_t ns = (ticks / hz) * 1000000000ULL + ((ticks % hz) * 1000000000ULL) / hz;
  return std::chrono::steady_clock::time_point(std::chrono::nanoseconds(static_cast<int64_t>(ns)));
#elif ZERORING_USE_CMSIS_RTOS2
  const uint64_t ticks = static_cast<uint64_t>(osKernelGetTickCount());
  const uint64_t hz = static_cast<uint64_t>(CmsisRtos2TickFreq());
  const uint64_t ns = (ticks / hz) * 1000000000ULL + ((ticks % hz) * 1000000000ULL) / hz;
  return std::chrono::steady_clock::time_point(std::chrono::nanoseconds(static_cast<int64_t>(ns)));
#elif ZERORING_USE_PTHREAD && defined(__NuttX__)
  struct timespec ts {};
#if defined(CLOCK_MONOTONIC)
  clock_gettime(CLOCK_MONOTONIC, &ts);
#else
  clock_gettime(CLOCK_REALTIME, &ts);
#endif
  return std::chrono::steady_clock::time_point(
      std::chrono::nanoseconds(static_cast<int64_t>(ts.tv_sec) * 1000000000LL + static_cast<int64_t>(ts.tv_nsec)));
#else
  return std::chrono::steady_clock::now();
#endif
}

// Returns true when executing inside an interrupt/exception handler.
// Enables automatic ISR-safe notification dispatch on RTOS backends (e.g. FreeRTOS
// xSemaphoreGiveFromISR + portYIELD_FROM_ISR, RTX5/Zephyr/NuttX skipping scheduler locks).
// Non-Cortex-M ports may override via `#define ZERORING_IS_IN_ISR() ...`.
inline bool IsInIsr() noexcept {
#if defined(ZERORING_IS_IN_ISR)
  return static_cast<bool>(ZERORING_IS_IN_ISR());
#elif ZERORING_USE_ZEPHYR
  return k_is_in_isr();
#elif defined(ZERORING_HAS_NUTTX_ARCH_H)
  return up_interrupt_context();
#elif ZERORING_USE_FREERTOS || ZERORING_USE_CMSIS_RTOS2 || ZERORING_USE_NUTTX_SEM
#if ZERORING_ARCH_CORTEX_M
  uint32_t ipsr = 0u;
  __asm__ __volatile__("mrs %0, ipsr" : "=r"(ipsr));
  return ipsr != 0u;
#else
  return false;
#endif
#else
  return false;
#endif
}

// Progressive embedded-friendly contention backoff with RTOS/SCHED_FIFO priority-inversion escape:
//   - Relacy: yields immediately (deterministic interleaving exploration).
//   - ISR context: never calls YieldThread()/SleepFor(); only executes CpuRelax().
//   - Single-core MCU/RTOS: yields briefly (up to `min(yield_limit, 4)`), then sleeps 1us (>= 1 tick)
//     so higher-priority waiters never starve a preempted lower-priority holder.
//   - SMP: short CpuRelax() (default 8), then YieldThread() (default 16), then SleepFor(1us).
inline void SpinBackoffStep(uint32_t& spins, uint32_t relax_limit = 8u, uint32_t yield_limit = 16u) noexcept {
#if defined(ZERORING_RELACY_MODE)
  (void)spins;
  (void)relax_limit;
  (void)yield_limit;
  YieldThread();
#else
  if (ZERORING_UNLIKELY(IsInIsr())) {
    CpuRelax();
    return;
  }
#if ZERORING_SINGLE_CORE
  (void)relax_limit;
  const uint32_t max_yields = yield_limit < 4u ? yield_limit : 4u;
  if (spins < max_yields) {
    ++spins;
    YieldThread();
  } else {
    SleepFor(std::chrono::microseconds(1));
  }
#else
  if (spins < relax_limit) {
    ++spins;
    CpuRelax();
  } else if (spins < relax_limit + yield_limit) {
    ++spins;
    YieldThread();
  } else {
    SleepFor(std::chrono::microseconds(1));
  }
#endif
#endif
}

// Lock-free 32-bit `atomic_inc_not_zero` with optional bitmask rejection (e.g. cleanup-in-progress bit).
inline bool AtomicIncIfPositive(std::atomic<uint32_t>& counter, uint32_t reject_mask = 0u) noexcept {
  uint32_t rc = counter.load(std::memory_order_acquire);
  while (rc != 0u && (rc & reject_mask) == 0u) {
    if (counter.compare_exchange_weak(rc, rc + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
      return true;
    }
  }
  return false;
}

// Lock-free cooperative flat-combining serializer (ticket drain pattern).
// Guarantees mutually exclusive execution of `pass_fn()` with zero mutexes:
// if another thread is already running, our ticket guarantees it performs an extra pass
// after seeing our preceding memory writes.
class TicketSerializer {
 public:
  template <typename PassFn>
  bool run(PassFn&& pass_fn) noexcept {
    if (tickets_.fetch_add(1u, std::memory_order_seq_cst) != 0u) {
      return false;
    }

    bool any_progress = false;
    uint32_t tickets_in_pass = 1u;
    do {
      any_progress |= static_cast<bool>(pass_fn());
      tickets_in_pass = tickets_.fetch_sub(tickets_in_pass, std::memory_order_seq_cst) - tickets_in_pass;
    } while (tickets_in_pass != 0u);
    return any_progress;
  }

  bool is_busy() const noexcept { return tickets_.load(std::memory_order_acquire) != 0u; }

 private:
  std::atomic<uint32_t> tickets_{0u};
};

}  // namespace detail

}  // namespace zeroring

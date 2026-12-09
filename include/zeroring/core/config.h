#pragma once

#include <stddef.h>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <new>

#ifndef ZERORING_HAS_SPAN
#if defined(__cplusplus) && (__cplusplus >= 202002L) && defined(__has_include)
#if __has_include(<span>)
#define ZERORING_HAS_SPAN 1
#else
#define ZERORING_HAS_SPAN 0
#endif
#else
#define ZERORING_HAS_SPAN 0
#endif
#endif

#if ZERORING_HAS_SPAN
#include <span>
#endif

#define ZERORING_VERSION_MAJOR 0
#define ZERORING_VERSION_MINOR 1
#define ZERORING_VERSION_PATCH 2

#ifndef ZERORING_NODISCARD
#if defined(__has_cpp_attribute)
#if __has_cpp_attribute(nodiscard) >= 201603L
#define ZERORING_NODISCARD [[nodiscard]]
#else
#define ZERORING_NODISCARD
#endif
#elif defined(__cplusplus) && (__cplusplus >= 201703L)
#define ZERORING_NODISCARD [[nodiscard]]
#else
#define ZERORING_NODISCARD
#endif
#endif

namespace zeroring {

// Exception support detection (supports -fno-exceptions builds automatically).
#ifndef ZERORING_HAS_EXCEPTIONS
#if defined(__cpp_exceptions) || defined(_CPPUNWIND)
#define ZERORING_HAS_EXCEPTIONS 1
#else
#define ZERORING_HAS_EXCEPTIONS 0
#endif
#endif

#if ZERORING_HAS_EXCEPTIONS
#define ZERORING_THROW(ExType, Msg) throw ExType(Msg)
#elif defined(ZERORING_TRAP)
#define ZERORING_THROW(ExType, Msg) \
  do {                              \
    ZERORING_TRAP(Msg);             \
  } while (0)
#else
#define ZERORING_THROW(ExType, Msg) \
  do {                              \
    assert(false && (Msg));         \
    std::abort();                   \
  } while (0)
#endif

#if defined(__cpp_concepts) && (__cpp_concepts >= 201907L)
#define ZERORING_HAS_CONCEPTS 1
#else
#define ZERORING_HAS_CONCEPTS 0
#endif

// Cortex-M / single-core MCU detection (includes M0/M0+/M3/M4/M7/M23/M33/M55/M85).
#if defined(__ARM_ARCH_6M__) || defined(__ARM_ARCH_7M__) || defined(__ARM_ARCH_7EM__) ||                 \
    defined(__ARM_ARCH_8M_BASE__) || defined(__ARM_ARCH_8M_MAIN__) || defined(__ARM_ARCH_8_1M_MAIN__) || \
    (defined(__ARM_ARCH_PROFILE) && (__ARM_ARCH_PROFILE == 'M'))
#define ZERORING_ARCH_CORTEX_M 1
#else
#define ZERORING_ARCH_CORTEX_M 0
#endif

// Compile-time telemetry support (0/1). Disabled by default on all platforms to save
// 192B of AtomicStats SRAM per queue and eliminate hot-path telemetry branches.
// Opt in via -DZERORING_ENABLE_TELEMETRY=1 (or legacy -DZERORING_DISABLE_TELEMETRY=0).
#ifndef ZERORING_ENABLE_TELEMETRY
#if defined(ZERORING_DISABLE_TELEMETRY)
#if ZERORING_DISABLE_TELEMETRY
#define ZERORING_ENABLE_TELEMETRY 0
#else
#define ZERORING_ENABLE_TELEMETRY 1
#endif
#else
#define ZERORING_ENABLE_TELEMETRY 0
#endif
#endif

// Synchronization backend selection:
//   - ZERORING_USE_ZEPHYR == 1: native Zephyr k_mutex + mutex-free k_sem Eventcount / k_yield / k_sleep
//     (auto-enabled on __ZEPHYR__ unless overridden; avoids CONFIG_POSIX_API dependency).
//   - ZERORING_USE_FREERTOS == 1: native FreeRTOS mutex + mutex-free counting-semaphore Eventcount
//     (auto-enabled when <FreeRTOS.h>/<semphr.h>/<task.h> are in include path unless overridden;
//      supports both static and dynamic allocation, single-core and FreeRTOS SMP).
//   - ZERORING_USE_CMSIS_RTOS2 == 1 (alias: ZERORING_USE_RTX5 == 1): native CMSIS-RTOS2 / Keil RTX5
//     osMutex + mutex-free osSemaphore Eventcount (auto-enabled when <cmsis_os2.h> is available;
//     uses zero-heap static RTX5 control blocks automatically when <rtx_os.h> is present).
//   - ZERORING_USE_PTHREAD == 1: POSIX pthread_mutex_t / pthread_cond_t / sched_yield / nanosleep
//     (auto-enabled on NuttX or single-threaded libstdc++ when <pthread.h> exists).
//   - ZERORING_NO_STD_THREADS == 1: bare-metal fallback without OS threads (NullMutex / CpuRelax).
//   - Otherwise: standard C++ <mutex> / <condition_variable> / <thread>.
#ifndef ZERORING_NO_STD_THREADS
#define ZERORING_NO_STD_THREADS 0
#endif

// Convenient alias for Keil RTX5 (CMSIS-RTOS2).
#if defined(ZERORING_USE_RTX5) && (ZERORING_USE_RTX5 != 0) && !defined(ZERORING_USE_CMSIS_RTOS2)
#define ZERORING_USE_CMSIS_RTOS2 1
#endif

#ifndef ZERORING_USE_ZEPHYR
#if defined(__ZEPHYR__) && !defined(ZERORING_RELACY_MODE) && !ZERORING_NO_STD_THREADS && \
    (!defined(ZERORING_USE_PTHREAD) || (ZERORING_USE_PTHREAD == 0)) &&                   \
    (!defined(ZERORING_USE_FREERTOS) || (ZERORING_USE_FREERTOS == 0)) &&                 \
    (!defined(ZERORING_USE_CMSIS_RTOS2) || (ZERORING_USE_CMSIS_RTOS2 == 0))
#define ZERORING_USE_ZEPHYR 1
#else
#define ZERORING_USE_ZEPHYR 0
#endif
#endif

#ifndef ZERORING_USE_FREERTOS
#if defined(ZERORING_RELACY_MODE) || ZERORING_NO_STD_THREADS || ZERORING_USE_ZEPHYR || defined(__ZEPHYR__) || \
    defined(__NuttX__) || (defined(ZERORING_USE_PTHREAD) && (ZERORING_USE_PTHREAD != 0)) ||                   \
    (defined(ZERORING_USE_CMSIS_RTOS2) && (ZERORING_USE_CMSIS_RTOS2 != 0))
#define ZERORING_USE_FREERTOS 0
#elif defined(INC_FREERTOS_H)
#define ZERORING_USE_FREERTOS 1
#elif defined(__has_include)
#if __has_include(<FreeRTOS.h>) && __has_include(<semphr.h>) && __has_include(<task.h>) && \
    !__has_include(<rtx_os.h>)
#define ZERORING_USE_FREERTOS 1
#else
#define ZERORING_USE_FREERTOS 0
#endif
#else
#define ZERORING_USE_FREERTOS 0
#endif
#endif

#ifndef ZERORING_USE_CMSIS_RTOS2
#if defined(ZERORING_RELACY_MODE) || ZERORING_NO_STD_THREADS || ZERORING_USE_ZEPHYR || ZERORING_USE_FREERTOS || \
    defined(__ZEPHYR__) || defined(__NuttX__) || (defined(ZERORING_USE_PTHREAD) && (ZERORING_USE_PTHREAD != 0))
#define ZERORING_USE_CMSIS_RTOS2 0
#elif defined(CMSIS_OS2_H_)
#define ZERORING_USE_CMSIS_RTOS2 1
#elif defined(__has_include)
#if __has_include(<cmsis_os2.h>)
#define ZERORING_USE_CMSIS_RTOS2 1
#else
#define ZERORING_USE_CMSIS_RTOS2 0
#endif
#else
#define ZERORING_USE_CMSIS_RTOS2 0
#endif
#endif

#ifndef ZERORING_USE_RTX5
#define ZERORING_USE_RTX5 ZERORING_USE_CMSIS_RTOS2
#endif

#ifndef ZERORING_USE_PTHREAD
#if defined(ZERORING_RELACY_MODE) || ZERORING_NO_STD_THREADS || ZERORING_USE_ZEPHYR || ZERORING_USE_FREERTOS || \
    ZERORING_USE_CMSIS_RTOS2
#define ZERORING_USE_PTHREAD 0
#elif defined(__ZEPHYR__) || defined(__NuttX__)
#define ZERORING_USE_PTHREAD 1
#elif defined(__GLIBCXX__) && !defined(_GLIBCXX_HAS_GTHREADS)
#if defined(__has_include) && __has_include(<pthread.h>)
#define ZERORING_USE_PTHREAD 1
#else
#undef ZERORING_NO_STD_THREADS
#define ZERORING_NO_STD_THREADS 1
#define ZERORING_USE_PTHREAD 0
#endif
#else
#define ZERORING_USE_PTHREAD 0
#endif
#endif

// NuttX mutex-free Eventcount using native POSIX sem_t (SEM_PRIO_NONE) with lock-free
// committed-waiter counting protocol (identical to Zephyr/FreeRTOS/RTX5). Eliminates
// pthread_mutex_lock/unlock + breaklock/restorelock on blocking wakeups, is ISR-safe and
// SMP-safe, and saves SRAM per ring.
#ifndef ZERORING_USE_NUTTX_SEM
#if defined(__NuttX__) && ZERORING_USE_PTHREAD && !defined(ZERORING_RELACY_MODE) && !ZERORING_NO_STD_THREADS
#define ZERORING_USE_NUTTX_SEM 1
#else
#define ZERORING_USE_NUTTX_SEM 0
#endif
#endif

// C++20 std::atomic::wait detection (disabled under Relacy or bare-metal ZERORING_NO_STD_THREADS).
#ifndef ZERORING_HAS_ATOMIC_WAIT
#if defined(__cpp_lib_atomic_wait) && (__cpp_lib_atomic_wait >= 201907L) && !defined(ZERORING_RELACY_MODE) && \
    !ZERORING_NO_STD_THREADS
#define ZERORING_HAS_ATOMIC_WAIT 1
#else
#define ZERORING_HAS_ATOMIC_WAIT 0
#endif
#endif

// Single-core embedded/RTOS detection (Cortex-M, single-core Zephyr/FreeRTOS/RTX5/NuttX,
// and bare-metal builds without SMP). Override explicitly with -DZERORING_SINGLE_CORE=0/1.
#ifndef ZERORING_SINGLE_CORE
#if defined(CONFIG_SMP) || (defined(configNUMBER_OF_CORES) && (configNUMBER_OF_CORES > 1))
#define ZERORING_SINGLE_CORE 0
#elif ZERORING_ARCH_CORTEX_M || ZERORING_USE_ZEPHYR || ZERORING_USE_FREERTOS || ZERORING_USE_CMSIS_RTOS2 || \
    defined(__NuttX__) || ZERORING_NO_STD_THREADS
#define ZERORING_SINGLE_CORE 1
#else
#define ZERORING_SINGLE_CORE 0
#endif
#endif

// Hard zero-heap mode (optional): when set to 1, disables all heap allocation fallbacks
// (malloc/free/operator new/PMR) inside ArenaBuffer so strict static-SRAM MCU builds link
// with zero heap symbols.
#ifndef ZERORING_NO_HEAP
#define ZERORING_NO_HEAP 0
#endif

// PMR (<memory_resource>) availability detection (0/1). Also honors legacy ZERORING_NO_PMR=0/1.
#ifndef ZERORING_HAS_PMR
#if ZERORING_NO_HEAP || defined(ZERORING_RELACY_MODE) || (defined(ZERORING_NO_PMR) && (ZERORING_NO_PMR != 0)) || \
    defined(__ZEPHYR__) || defined(__NuttX__) || ZERORING_ARCH_CORTEX_M || ZERORING_USE_ZEPHYR ||                \
    ZERORING_USE_FREERTOS || ZERORING_USE_CMSIS_RTOS2
#define ZERORING_HAS_PMR 0
#elif defined(__has_include)
#if __has_include(<memory_resource>)
#define ZERORING_HAS_PMR 1
#else
#define ZERORING_HAS_PMR 0
#endif
#else
#define ZERORING_HAS_PMR 1
#endif
#endif

#if defined(__GNUC__) || defined(__clang__)
#define ZERORING_LIKELY(x) __builtin_expect(!!(x), 1)
#define ZERORING_UNLIKELY(x) __builtin_expect(!!(x), 0)
#define ZERORING_NOINLINE __attribute__((noinline))
#elif defined(_MSC_VER)
#define ZERORING_LIKELY(x) (x)
#define ZERORING_UNLIKELY(x) (x)
#define ZERORING_NOINLINE __declspec(noinline)
#else
#define ZERORING_LIKELY(x) (x)
#define ZERORING_UNLIKELY(x) (x)
#define ZERORING_NOINLINE
#endif

// Zero-overhead white-box test hook (0/1; expands to nothing unless ZERORING_ENABLE_TEST_HOOKS=1).
#ifndef ZERORING_ENABLE_TEST_HOOKS
#define ZERORING_ENABLE_TEST_HOOKS 0
#endif
#if ZERORING_ENABLE_TEST_HOOKS
namespace detail {
struct WrapTestHook;
}  // namespace detail
#define ZERORING_TEST_HOOK_FRIEND friend struct detail::WrapTestHook;
#else
#define ZERORING_TEST_HOOK_FRIEND
#endif

// Zero-overhead deterministic preemption / sync-point injection for extreme race tests.
// Compiles to `((void)0)` in production, benchmarks, examples, Cortex-M, and Relacy builds.
#if ZERORING_ENABLE_TEST_HOOKS && !defined(ZERORING_RELACY_MODE) && !ZERORING_NO_STD_THREADS
namespace detail {
struct SyncPointId {
  static constexpr uint32_t kShmVarBeforeClearRingBit = 101u;
  static constexpr uint32_t kShmVarAfterTagBeforeLease = 102u;
  static constexpr uint32_t kMpmcGroupAttachingWindow = 103u;
  static constexpr uint32_t kMpmcGroup0MoveInflight = 104u;
  static constexpr uint32_t kPubSubHalfEpochSplitRead = 105u;
  static constexpr uint32_t kShmSlotAfterClaimBeforeWriting = 106u;
  static constexpr uint32_t kEventcountBeforeWaiterInc = 201u;
  static constexpr uint32_t kEventcountBeforeKernelPark = 202u;
  static constexpr uint32_t kEventcountAfterEpochBeforeLoadWaiters = 203u;
  static constexpr uint32_t kShmDekkerBeforeWaiterInc = 204u;
  static constexpr uint32_t kShmDekkerBeforeWaitFn = 205u;
  static constexpr uint32_t kShmSpscBeforeWaitFlag = 206u;
  static constexpr uint32_t kShmSpscBeforeWaitFn = 207u;
};

struct TestSyncPointHook {
  using Callback = void (*)(uint32_t id) noexcept;

  static inline std::atomic<Callback>& Slot() noexcept {
    static std::atomic<Callback> cb{nullptr};
    return cb;
  }

  static inline void Invoke(uint32_t id) noexcept {
    const Callback fn = Slot().load(std::memory_order_relaxed);
    if (ZERORING_UNLIKELY(fn != nullptr)) {
      fn(id);
    }
  }
};
}  // namespace detail
#define ZERORING_TEST_SYNC_POINT(Id) ::zeroring::detail::TestSyncPointHook::Invoke(Id)
#else
#define ZERORING_TEST_SYNC_POINT(Id) ((void)0)
#endif

// Cache-line alignment (configurable for SRAM-constrained single-core MCUs).
#if defined(ZERORING_CACHELINE_SIZE)
inline constexpr size_t kCacheLineSize = ZERORING_CACHELINE_SIZE;
#elif ZERORING_SINGLE_CORE
inline constexpr size_t kCacheLineSize = alignof(uint32_t);
#elif defined(__aarch64__)
inline constexpr size_t kCacheLineSize = 128;
#else
inline constexpr size_t kCacheLineSize = 64;
#endif

// Default minimum frame alignment for inline-framed rings (`MpscRing`, `MpmcRing`, `PubSubRing`).
// 64-bit hosts default to 8 B (aligned 64-bit memcpy/zeroing & UBSan-safe 64-bit POD views);
// 32-bit targets and single-core/Cortex-M MCUs keep compact 4 B alignment to save SRAM.
#if defined(ZERORING_MIN_FRAME_ALIGN)
inline constexpr size_t kDefaultFrameAlign = ZERORING_MIN_FRAME_ALIGN;
#elif ZERORING_SINGLE_CORE || ZERORING_ARCH_CORTEX_M || (UINTPTR_MAX <= 0xFFFFFFFFu)
inline constexpr size_t kDefaultFrameAlign = sizeof(uint32_t);
#else
inline constexpr size_t kDefaultFrameAlign = sizeof(uint64_t);
#endif

// Independent DMA D-Cache line size (keeps single-core kCacheLineSize = 4 unchanged).
// Cortex-M7 / M55 / M85 default to 32 B; override via -DZERORING_DMA_CACHELINE_SIZE=N.
#if defined(ZERORING_DMA_CACHELINE_SIZE)
inline constexpr size_t kDmaCacheLineSize = ZERORING_DMA_CACHELINE_SIZE;
#elif ZERORING_ARCH_CORTEX_M
inline constexpr size_t kDmaCacheLineSize = 32;
#else
inline constexpr size_t kDmaCacheLineSize = (kCacheLineSize >= 32 ? kCacheLineSize : 32);
#endif

// Safe cache-line alignment attributes that never under-align types whose natural
// alignment exceeds kCacheLineSize (e.g. pointers/64-bit types when ZERORING_SINGLE_CORE == 1,
// or over-aligned T in LatestBuffer<T>).
#if ZERORING_SINGLE_CORE && !defined(ZERORING_CACHELINE_SIZE)
#define ZERORING_CACHELINE_ALIGN
#define ZERORING_CACHELINE_ALIGN_FOR(Type)
#else
#define ZERORING_CACHELINE_ALIGN \
  alignas((::zeroring::kCacheLineSize > alignof(::max_align_t)) ? ::zeroring::kCacheLineSize : alignof(::max_align_t))
#define ZERORING_CACHELINE_ALIGN_FOR(Type)                                                                             \
  alignas(                                                                                                             \
      (::zeroring::kCacheLineSize > (alignof(Type) > alignof(::max_align_t) ? alignof(Type) : alignof(::max_align_t))) \
          ? ::zeroring::kCacheLineSize                                                                                 \
          : (alignof(Type) > alignof(::max_align_t) ? alignof(Type) : alignof(::max_align_t)))
#endif

// Optional user-overridable relax hook (e.g. `#define ZERORING_CPU_RELAX() __asm__ __volatile__("wfe" ::: "memory")`
// for low-power bare-metal MCU sleep between ISR wakeups).
inline void CpuRelax() noexcept {
#if defined(ZERORING_RELACY_MODE)
  // No-op in Relacy deterministic simulator to avoid inflating execution depth.
#elif defined(ZERORING_CPU_RELAX)
  ZERORING_CPU_RELAX();
#elif defined(__aarch64__) || defined(__arm__)
  __asm__ __volatile__("yield" ::: "memory");
#elif defined(__x86_64__) || defined(__i386__)
  __asm__ __volatile__("pause" ::: "memory");
#else
  std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

}  // namespace zeroring

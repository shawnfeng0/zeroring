#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <type_traits>

#include "../core/config.h"
#include "../core/math.h"
#include "../core/sync.h"

namespace zeroring {

// Default empty per-frame metadata tag for SHM engines (zero extra bytes in SHM).
struct EmptyShmMeta {};

// Default shared-memory cache-line isolation stride (bytes).
// 32 B on Cortex-M multi-core SRAM (M7/M55/STAR-MC1/BES2800), 64 B on Linux/SMP hosts.
// For asymmetric AMP (e.g., 64-bit Cortex-A <-> 32-bit Cortex-M), pass identical explicit
// `LineBytes` (e.g., 64) on both cores; `AttachExisting()` verifies exact match.
#if ZERORING_ARCH_CORTEX_M
inline constexpr size_t kDefaultShmLineSize = 32u;
#else
inline constexpr size_t kDefaultShmLineSize = 64u;
#endif

// Engine type tags stored in `detail::ShmHeader::kind`.
enum class ShmEngineKind : uint32_t {
  kSpsc = 1u,
  kPubSubDropOldest = 2u,
  kLatestSlot = 3u,
  kFramePool = 4u,
  kMpmcSlot = 5u,
  kMpmcVar = 6u,
};

// Unified status code returned optionally by SHM Reader `try_take()` APIs
// (`ShmFramePool`, `ShmMpmcSlotRing`, and `ShmMpmcVarRing`).
enum class ShmTakeStatus : uint8_t {
  kOk = 0u,
  kEmpty = 1u,
  kBusy = 2u,
  kCorrupted = 3u,
  kInvalid = 4u,
};

// Doorbell notification mode for `ShmSpscRing`:
//  - kOnWaiter (default): 0-CAS Fence-Fence Dekker check; only rings the doorbell when
//    the peer has published its `waiting` flag (0 Mailbox IRQs / 0 syscalls during active bursts).
//  - kAlways: rings on every commit/release (useful for simple edge-triggered IRQ designs).
enum class ShmDoorbellMode : uint8_t {
  kOnWaiter = 0u,
  kAlways = 1u,
};

// Zero-heap, ISR-safe external wakeup callback (e.g. MCU Mailbox IRQ or Linux eventfd write).
struct ShmDoorbell {
  using Fn = void (*)(void*) noexcept;

  Fn fn{nullptr};
  void* ctx{nullptr};

  constexpr ShmDoorbell() noexcept = default;
  constexpr ShmDoorbell(Fn f, void* c = nullptr) noexcept : fn(f), ctx(c) {}

  explicit constexpr operator bool() const noexcept { return fn != nullptr; }

  void ring() const noexcept {
    if (fn != nullptr) {
      fn(ctx);
    }
  }
};

namespace detail {

inline constexpr uint32_t kShmMagic = 0x4853525Au;  // "ZRSH" little-endian
inline constexpr uint32_t kShmVersion = 1u;
inline constexpr uint32_t kShmStateInit = 0x494E4954u;   // "INIT"
inline constexpr uint32_t kShmStateReady = 0x52454144u;  // "READ"

// Shared 30-bit modular sequence constants for cross-process MPMC SHM rings.
inline constexpr uint32_t kShmSeqMask = 0x3FFFFFFFu;
inline constexpr uint32_t kShmSeqHalf = 0x20000000u;
inline constexpr uint32_t kShmInvalidSeq = 0xFFFFFFFFu;

// Per-slot 2-bit tag states packed in `(seq30 << 2) | state2`.
inline constexpr uint32_t kShmSlotEmpty = 0u;
inline constexpr uint32_t kShmSlotWriting = 1u;
inline constexpr uint32_t kShmSlotCommitted = 2u;
inline constexpr uint32_t kShmSlotDiscarded = 3u;

constexpr size_t ShmAlignUp(size_t value, size_t alignment) noexcept {
  return (value + (alignment - 1u)) & ~(alignment - 1u);
}

constexpr size_t ShmMax(size_t a, size_t b) noexcept { return a > b ? a : b; }

constexpr uint32_t ShmHashStep(uint32_t h, uint32_t v) noexcept {
  h ^= (v & 0xFFu);
  h *= 16777619u;
  h ^= ((v >> 8u) & 0xFFu);
  h *= 16777619u;
  h ^= ((v >> 16u) & 0xFFu);
  h *= 16777619u;
  h ^= ((v >> 24u) & 0xFFu);
  h *= 16777619u;
  return h;
}

constexpr uint32_t ShmSeqDiff(uint32_t a, uint32_t b) noexcept { return (a - b) & kShmSeqMask; }

constexpr bool ShmSeqAfter(uint32_t a, uint32_t b) noexcept {
  const uint32_t d = ShmSeqDiff(a, b);
  return d != 0u && d < kShmSeqHalf;
}

constexpr uint32_t ShmMakeSlotTag(uint32_t seq30, uint32_t state2) noexcept {
  return ((seq30 & kShmSeqMask) << 2u) | (state2 & 0x3u);
}

constexpr uint32_t ShmSlotTagState(uint32_t tag) noexcept { return tag & 0x3u; }

constexpr uint32_t ShmSlotTagSeq(uint32_t tag) noexcept { return (tag >> 2u) & kShmSeqMask; }

constexpr uint32_t ShmMakeConsumedMark(uint32_t seq30) noexcept { return ((seq30 & kShmSeqMask) << 1u) | 1u; }

constexpr uint32_t ShmNextEpoch(uint32_t prev_epoch) noexcept {
  return (prev_epoch == 0u || prev_epoch == 0xFFFFFFFFu) ? 1u : (prev_epoch + 1u);
}

inline void ShmAdvanceSeqMonotonic(std::atomic<uint32_t>& target, uint32_t desired_seq) noexcept {
  desired_seq &= kShmSeqMask;
  uint32_t cur = target.load(std::memory_order_acquire);
  while (ShmSeqAfter(desired_seq, cur & kShmSeqMask)) {
    if (target.compare_exchange_weak(cur, desired_seq, std::memory_order_seq_cst, std::memory_order_acquire)) {
      break;
    }
  }
}

inline void ShmPublishLatestSeq(std::atomic<uint32_t>& latest_seq, std::atomic<uint32_t>& published_count,
                                uint32_t seq30) noexcept {
  seq30 &= kShmSeqMask;
  uint32_t cur = latest_seq.load(std::memory_order_acquire);
  while (cur == kShmInvalidSeq || ShmSeqAfter(seq30, cur)) {
    if (latest_seq.compare_exchange_weak(cur, seq30, std::memory_order_acq_rel, std::memory_order_acquire)) {
      break;
    }
  }
  published_count.fetch_add(1u, std::memory_order_release);
}

inline void ShmSubClampedAtomic(std::atomic<uint32_t>& target, uint32_t delta) noexcept {
  uint32_t cur = target.load(std::memory_order_acquire);
  while (cur > 0u) {
    const uint32_t next = (cur > delta) ? (cur - delta) : 0u;
    if (target.compare_exchange_weak(cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
      break;
    }
  }
}

// Signals `doorbell` after a publication/close (`wake_bell` already incremented with release).
// In `kOnWaiter` mode, executes a Dekker seq_cst fence before reading `wake_waiters` so active
// bursts incur zero syscalls / Mailbox IRQs when no reader is sleeping.
inline void ShmSignalDoorbell(ShmDoorbell doorbell, ShmDoorbellMode mode,
                              const std::atomic<uint32_t>& wake_waiters) noexcept {
  if (!doorbell) return;
  if (mode == ShmDoorbellMode::kAlways) {
    doorbell.ring();
    return;
  }
  std::atomic_thread_fence(std::memory_order_seq_cst);
  if (ZERORING_UNLIKELY(wake_waiters.load(std::memory_order_relaxed) != 0u)) {
    doorbell.ring();
  }
}

// Unified Dekker waiter shared across SHM rings (`ShmMpmcSlotRing`, `ShmMpmcVarRing`,
// `ShmFramePool`, `ShmPubSubRing`, `ShmLatestSlot`).
//
// `wait_fn` supports either signature:
//   - `bool wait_fn()`                                           (RTOS sem / eventfd / Mailbox)
//   - `bool wait_fn(std::atomic<uint32_t>* bell, uint32_t exp)`  (Linux cross-process futex)
//
// Never spins, never loses a wakeup, and safely skips `wake_waiters` writes on `read_only` maps.
template <typename HasDataFn, typename IsClosedFn, typename WaitFn>
inline bool ShmDekkerWait(std::atomic<uint32_t>& wake_bell, std::atomic<uint32_t>& wake_waiters,
                          HasDataFn&& has_data_fn, IsClosedFn&& is_closed_fn, WaitFn&& wait_fn,
                          bool read_only = false) noexcept {
  uint32_t bell = wake_bell.load(std::memory_order_acquire);
  if (has_data_fn() || is_closed_fn()) {
    return has_data_fn();
  }

  if (!read_only) {
    ZERORING_TEST_SYNC_POINT(SyncPointId::kShmDekkerBeforeWaiterInc);
    wake_waiters.fetch_add(1u, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_seq_cst);

    for (uint32_t retries = 0u; retries < 4u; ++retries) {
      if (has_data_fn() || is_closed_fn()) {
        ShmSubClampedAtomic(wake_waiters, 1u);
        return has_data_fn();
      }
      const uint32_t cur_bell = wake_bell.load(std::memory_order_acquire);
      if (cur_bell == bell) {
        break;
      }
      bell = cur_bell;
      std::atomic_thread_fence(std::memory_order_seq_cst);
    }
    if (has_data_fn() || is_closed_fn()) {
      ShmSubClampedAtomic(wake_waiters, 1u);
      return has_data_fn();
    }
  }

  ZERORING_TEST_SYNC_POINT(SyncPointId::kShmDekkerBeforeWaitFn);
  bool woke = false;
  if constexpr (std::is_invocable_v<WaitFn&, std::atomic<uint32_t>*, uint32_t>) {
    woke = static_cast<bool>(wait_fn(&wake_bell, bell));
  } else {
    woke = static_cast<bool>(wait_fn());
  }

  if (!read_only) {
    ShmSubClampedAtomic(wake_waiters, 1u);
  }
  if (!has_data_fn() && is_closed_fn()) {
    return false;
  }
  return woke || has_data_fn();
}

inline constexpr size_t ShmPayloadStorageBytes(size_t byte_len) noexcept {
  const size_t words = ShmAlignUp(byte_len, sizeof(uint32_t)) / sizeof(uint32_t);
#ifdef ZERORING_RELACY_MODE
  return words * sizeof(std::atomic<uint32_t>);
#else
  return words * sizeof(uint32_t);
#endif
}

// TSan-clean, Cortex-M3-safe, Relacy-compatible 32-bit atomic word payload copy.
inline void ShmInitPayloadAtomicWords(std::byte* dst_bytes, uint32_t byte_len) noexcept {
  const size_t words = ShmAlignUp(byte_len, sizeof(uint32_t)) / sizeof(uint32_t);
#ifdef ZERORING_RELACY_MODE
  auto* dst_words = reinterpret_cast<std::atomic<uint32_t>*>(dst_bytes);
  for (size_t i = 0u; i < words; ++i) {
    ::new (dst_words + i) std::atomic<uint32_t>(0u);
  }
#else
  auto* dst_words = reinterpret_cast<uint32_t*>(dst_bytes);
  for (size_t i = 0u; i < words; ++i) {
#if defined(__GNUC__) || defined(__clang__)
    __atomic_store_n(dst_words + i, 0u, __ATOMIC_RELAXED);
#else
    reinterpret_cast<std::atomic<uint32_t>*>(dst_words + i)->store(0u, std::memory_order_relaxed);
#endif
  }
#endif
}

inline void ShmDestroyPayloadAtomicWords(std::byte* dst_bytes, uint32_t byte_len) noexcept {
#ifdef ZERORING_RELACY_MODE
  const size_t words = ShmAlignUp(byte_len, sizeof(uint32_t)) / sizeof(uint32_t);
  auto* dst_words = reinterpret_cast<std::atomic<uint32_t>*>(dst_bytes);
  for (size_t i = 0u; i < words; ++i) {
    dst_words[i].~atomic();
  }
#else
  (void)dst_bytes;
  (void)byte_len;
#endif
}

inline void ShmWritePayloadAtomic(std::byte* dst_bytes, const void* src, uint32_t len) noexcept {
  const auto* bytes = static_cast<const uint8_t*>(src);
  const uint32_t full_words = len >> 2u;
#ifdef ZERORING_RELACY_MODE
  auto* dst_words = reinterpret_cast<std::atomic<uint32_t>*>(dst_bytes);
  for (uint32_t i = 0u; i < full_words; ++i) {
    uint32_t w = 0u;
    std::memcpy(&w, bytes + (static_cast<size_t>(i) << 2u), sizeof(uint32_t));
    dst_words[i].store(w, std::memory_order_relaxed);
  }
  const uint32_t rem = len & 3u;
  if (rem != 0u) {
    uint32_t tail = 0u;
    std::memcpy(&tail, bytes + (static_cast<size_t>(full_words) << 2u), rem);
    dst_words[full_words].store(tail, std::memory_order_relaxed);
  }
#else
  auto* dst_words = reinterpret_cast<uint32_t*>(dst_bytes);
  for (uint32_t i = 0u; i < full_words; ++i) {
    uint32_t w = 0u;
    std::memcpy(&w, bytes + (static_cast<size_t>(i) << 2u), sizeof(uint32_t));
#if defined(__GNUC__) || defined(__clang__)
    __atomic_store_n(dst_words + i, w, __ATOMIC_RELAXED);
#else
    reinterpret_cast<std::atomic<uint32_t>*>(dst_words + i)->store(w, std::memory_order_relaxed);
#endif
  }
  const uint32_t rem = len & 3u;
  if (rem != 0u) {
    uint32_t tail = 0u;
    std::memcpy(&tail, bytes + (static_cast<size_t>(full_words) << 2u), rem);
#if defined(__GNUC__) || defined(__clang__)
    __atomic_store_n(dst_words + full_words, tail, __ATOMIC_RELAXED);
#else
    reinterpret_cast<std::atomic<uint32_t>*>(dst_words + full_words)->store(tail, std::memory_order_relaxed);
#endif
  }
#endif
}

inline void ShmReadPayloadAtomic(void* dst, const std::byte* src_bytes, uint32_t len) noexcept {
  auto* bytes = static_cast<uint8_t*>(dst);
  const uint32_t full_words = len >> 2u;
#ifdef ZERORING_RELACY_MODE
  const auto* src_words = reinterpret_cast<const std::atomic<uint32_t>*>(src_bytes);
  for (uint32_t i = 0u; i < full_words; ++i) {
    const uint32_t w = src_words[i].load(std::memory_order_relaxed);
    std::memcpy(bytes + (static_cast<size_t>(i) << 2u), &w, sizeof(uint32_t));
  }
  const uint32_t rem = len & 3u;
  if (rem != 0u) {
    const uint32_t tail = src_words[full_words].load(std::memory_order_relaxed);
    std::memcpy(bytes + (static_cast<size_t>(full_words) << 2u), &tail, rem);
  }
#else
  const auto* src_words = reinterpret_cast<const uint32_t*>(src_bytes);
  for (uint32_t i = 0u; i < full_words; ++i) {
#if defined(__GNUC__) || defined(__clang__)
    const uint32_t w = __atomic_load_n(src_words + i, __ATOMIC_RELAXED);
#else
    const uint32_t w = reinterpret_cast<const std::atomic<uint32_t>*>(src_words + i)->load(std::memory_order_relaxed);
#endif
    std::memcpy(bytes + (static_cast<size_t>(i) << 2u), &w, sizeof(uint32_t));
  }
  const uint32_t rem = len & 3u;
  if (rem != 0u) {
#if defined(__GNUC__) || defined(__clang__)
    const uint32_t tail = __atomic_load_n(src_words + full_words, __ATOMIC_RELAXED);
#else
    const uint32_t tail =
        reinterpret_cast<const std::atomic<uint32_t>*>(src_words + full_words)->load(std::memory_order_relaxed);
#endif
    std::memcpy(bytes + (static_cast<size_t>(full_words) << 2u), &tail, rem);
  }
#endif
}

inline bool ShmVerifyTagAfterRead(const std::atomic<uint32_t>& tag_atom, uint32_t expected_tag) noexcept {
#if defined(ZERORING_RELACY_MODE)
  std::atomic_thread_fence(std::memory_order_acquire);
  return tag_atom.load(std::memory_order_acquire) == expected_tag;
#elif defined(__SANITIZE_THREAD__)
  std::atomic_thread_fence(std::memory_order_acquire);
  return tag_atom.load(std::memory_order_acquire) == expected_tag;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
  std::atomic_thread_fence(std::memory_order_acquire);
  return tag_atom.load(std::memory_order_acquire) == expected_tag;
#else
  std::atomic_signal_fence(std::memory_order_acq_rel);
  std::atomic_thread_fence(std::memory_order_acquire);
  return tag_atom.load(std::memory_order_relaxed) == expected_tag;
#endif
#else
  std::atomic_signal_fence(std::memory_order_acq_rel);
  std::atomic_thread_fence(std::memory_order_acquire);
  return tag_atom.load(std::memory_order_relaxed) == expected_tag;
#endif
}

// Strictly fixed-width 32-bit ABI header placed at offset 0 of every shared-memory region.
// Contains zero pointers, zero `size_t`, and zero `bool` so 32-bit MCUs and 64-bit CPUs
// share an identical binary layout across heterogeneous AMP / multi-process IPC.
struct ShmHeader {
  uint32_t magic;
  uint32_t version;
  uint32_t kind;
  uint32_t line_bytes;
  uint32_t elem_size;
  uint32_t elem_align;
  uint32_t capacity;
  uint32_t data_offset;
  uint32_t aux_offset;
  uint32_t aux_count;
  uint32_t total_bytes;
  uint32_t checksum;
  std::atomic<uint32_t> ready;

  static constexpr uint32_t ComputeChecksum(uint32_t magic_v, uint32_t ver_v, uint32_t kind_v, uint32_t line_v,
                                            uint32_t esize_v, uint32_t ealign_v, uint32_t cap_v, uint32_t doff_v,
                                            uint32_t aoff_v, uint32_t acnt_v, uint32_t total_v) noexcept {
    uint32_t h = 2166136261u;
    h = ShmHashStep(h, magic_v);
    h = ShmHashStep(h, ver_v);
    h = ShmHashStep(h, kind_v);
    h = ShmHashStep(h, line_v);
    h = ShmHashStep(h, esize_v);
    h = ShmHashStep(h, ealign_v);
    h = ShmHashStep(h, cap_v);
    h = ShmHashStep(h, doff_v);
    h = ShmHashStep(h, aoff_v);
    h = ShmHashStep(h, acnt_v);
    h = ShmHashStep(h, total_v);
    return h;
  }

  uint32_t expected_checksum() const noexcept {
    return ComputeChecksum(magic, version, kind, line_bytes, elem_size, elem_align, capacity, data_offset, aux_offset,
                           aux_count, total_bytes);
  }
};

// Stack-local immutable copy of `ShmHeader` metadata fields to eliminate TOCTOU double-reads
// when attaching to shared memory.
struct ShmHeaderSnapshot {
  uint32_t magic{0u};
  uint32_t version{0u};
  uint32_t kind{0u};
  uint32_t line_bytes{0u};
  uint32_t elem_size{0u};
  uint32_t elem_align{0u};
  uint32_t capacity{0u};
  uint32_t data_offset{0u};
  uint32_t aux_offset{0u};
  uint32_t aux_count{0u};
  uint32_t total_bytes{0u};
  uint32_t checksum{0u};

  uint32_t expected_checksum() const noexcept {
    return ShmHeader::ComputeChecksum(magic, version, kind, line_bytes, elem_size, elem_align, capacity, data_offset,
                                      aux_offset, aux_count, total_bytes);
  }
};

inline bool ShmReadReadyHeaderSnapshot(const std::byte* base, ShmHeaderSnapshot& out) noexcept {
  const auto* hdr = reinterpret_cast<const ShmHeader*>(base);
  if (hdr->ready.load(std::memory_order_acquire) != kShmStateReady) {
    return false;
  }
  out.magic = hdr->magic;
  out.version = hdr->version;
  out.kind = hdr->kind;
  out.line_bytes = hdr->line_bytes;
  out.elem_size = hdr->elem_size;
  out.elem_align = hdr->elem_align;
  out.capacity = hdr->capacity;
  out.data_offset = hdr->data_offset;
  out.aux_offset = hdr->aux_offset;
  out.aux_count = hdr->aux_count;
  out.total_bytes = hdr->total_bytes;
  out.checksum = hdr->checksum;
  if (hdr->ready.load(std::memory_order_seq_cst) != kShmStateReady) {
    return false;
  }
  return out.checksum == out.expected_checksum();
}

#ifndef ZERORING_RELACY_MODE
static_assert(std::atomic<uint32_t>::is_always_lock_free,
              "zeroring SHM requires lock-free std::atomic<uint32_t> (no process-local libatomic locks)");
static_assert(sizeof(std::atomic<uint32_t>) == 4u && alignof(std::atomic<uint32_t>) == 4u,
              "zeroring SHM requires lock-free 4-byte std::atomic<uint32_t>");
static_assert(sizeof(ShmHeader) == 52u, "ShmHeader must be a fixed 52-byte 32/64-bit ABI layout");
#endif

}  // namespace detail
}  // namespace zeroring

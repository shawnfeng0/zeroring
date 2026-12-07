#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "config.h"

namespace zeroring {
namespace detail {

#if !defined(ZERORING_RELACY_MODE) && (defined(__GNUC__) || defined(__clang__))
constexpr int ToBuiltinMemoryOrder(std::memory_order order) noexcept {
  switch (order) {
    case std::memory_order_relaxed:
      return __ATOMIC_RELAXED;
    case std::memory_order_consume:
      return __ATOMIC_CONSUME;
    case std::memory_order_acquire:
      return __ATOMIC_ACQUIRE;
    case std::memory_order_release:
      return __ATOMIC_RELEASE;
    case std::memory_order_acq_rel:
      return __ATOMIC_ACQ_REL;
    case std::memory_order_seq_cst:
      return __ATOMIC_SEQ_CST;
  }
  return __ATOMIC_SEQ_CST;
}
#endif

/**
 * @brief Zero-overhead inline 32-bit atomic header & word accessor over a raw byte arena.
 *
 * - Production builds (`!defined(ZERORING_RELACY_MODE)`):
 *   Stores ZERO auxiliary state. Reads/writes 4-byte aligned `uint32_t` words directly
 *   inside `base + byte_offset` using compiler atomic builtins (GCC/Clang C++17/20,
 *   ARM Cortex-M3/M4 native LDREX/STREX) or `std::atomic_ref<uint32_t>` / `std::atomic<uint32_t>`.
 *   Also provides `copy_to_arena_relaxed` / `copy_from_arena_relaxed` for UB-free,
 *   TSan-clean Seqlock payload transfers.
 *
 * - Relacy model-checker builds (`defined(ZERORING_RELACY_MODE)`):
 *   Maintains shadow `rl::atomic<uint32_t>` words indexed by `byte_offset / 4`
 *   so Relacy exhaustively verifies every inline header operation, release-zeroing,
 *   and Seqlock word transfer.
 */
template <size_t kSlotAlign>
class InlineHeaderTable {
  static_assert(kSlotAlign >= sizeof(uint32_t) && (kSlotAlign & (kSlotAlign - 1)) == 0,
                "InlineHeaderTable requires power-of-two alignment >= 4 bytes");

 public:
#ifdef ZERORING_RELACY_MODE
  InlineHeaderTable() noexcept = default;

  explicit InlineHeaderTable(std::byte* base, size_t capacity_bytes)
      : word_count_(capacity_bytes / sizeof(uint32_t)),
        words_(word_count_ > 0 ? new std::atomic<uint32_t>[word_count_] : nullptr) {
    if (base != nullptr && capacity_bytes > 0) {
      std::memset(base, 0, capacity_bytes);
    }
    for (size_t i = 0; i < word_count_; ++i) {
      words_[i].store(0u, std::memory_order_relaxed);
    }
  }

  ~InlineHeaderTable() noexcept { delete[] words_; }

  InlineHeaderTable(const InlineHeaderTable&) = delete;
  InlineHeaderTable& operator=(const InlineHeaderTable&) = delete;

  uint32_t load(const std::byte* /*base*/, uint32_t byte_offset, std::memory_order order) const noexcept {
    assert((byte_offset & 3u) == 0u);
    return words_[byte_offset / sizeof(uint32_t)].load(order);
  }

  void store(std::byte* /*base*/, uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    assert((byte_offset & 3u) == 0u);
    words_[byte_offset / sizeof(uint32_t)].store(value, order);
  }

  bool compare_exchange_weak(std::byte* /*base*/, uint32_t byte_offset, uint32_t& expected, uint32_t desired,
                             std::memory_order success, std::memory_order failure) noexcept {
    assert((byte_offset & 3u) == 0u);
    return words_[byte_offset / sizeof(uint32_t)].compare_exchange_weak(expected, desired, success, failure);
  }

  bool compare_exchange_strong(std::byte* /*base*/, uint32_t byte_offset, uint32_t& expected, uint32_t desired,
                               std::memory_order success, std::memory_order failure) noexcept {
    assert((byte_offset & 3u) == 0u);
    return words_[byte_offset / sizeof(uint32_t)].compare_exchange_strong(expected, desired, success, failure);
  }

  void zero_bytes(std::byte* base, uint32_t byte_offset, uint32_t byte_len) noexcept {
    assert((byte_offset & 3u) == 0u);
    assert((byte_len & 3u) == 0u);
    if (byte_len == 0u) return;
    std::memset(base + byte_offset, 0, byte_len);
    const size_t start = byte_offset / sizeof(uint32_t);
    const size_t n = byte_len / sizeof(uint32_t);
    for (size_t i = 0; i < n; ++i) {
      words_[start + i].store(0u, std::memory_order_relaxed);
    }
  }

  void zero_words_relaxed(std::byte* base, uint32_t byte_offset, uint32_t byte_len) noexcept {
    zero_bytes(base, byte_offset, byte_len);
  }

  void copy_to_arena_relaxed(std::byte* /*base*/, uint32_t byte_offset, const void* src, size_t bytes) noexcept {
    assert((byte_offset & 3u) == 0u);
    const auto* s = static_cast<const std::byte*>(src);
    size_t pos = 0;
    while (pos < bytes) {
      uint32_t w = 0;
      const size_t chunk = std::min<size_t>(sizeof(uint32_t), bytes - pos);
      std::memcpy(&w, s + pos, chunk);
      words_[(byte_offset + pos) / sizeof(uint32_t)].store(w, std::memory_order_relaxed);
      pos += sizeof(uint32_t);
    }
  }

  void copy_from_arena_relaxed(void* dst, const std::byte* /*base*/, uint32_t byte_offset,
                               size_t bytes) const noexcept {
    assert((byte_offset & 3u) == 0u);
    auto* d = static_cast<std::byte*>(dst);
    size_t pos = 0;
    while (pos < bytes) {
      const uint32_t w = words_[(byte_offset + pos) / sizeof(uint32_t)].load(std::memory_order_relaxed);
      const size_t chunk = std::min<size_t>(sizeof(uint32_t), bytes - pos);
      std::memcpy(d + pos, &w, chunk);
      pos += sizeof(uint32_t);
    }
  }

 private:
  size_t word_count_{0};
  std::atomic<uint32_t>* words_{nullptr};

#else  // !ZERORING_RELACY_MODE

  InlineHeaderTable() noexcept = default;

  explicit InlineHeaderTable(std::byte* base, size_t capacity_bytes) noexcept {
    if (base != nullptr && capacity_bytes > 0) {
      std::memset(base, 0, capacity_bytes);
    }
  }

  static uint32_t load(const std::byte* base, uint32_t byte_offset, std::memory_order order) noexcept {
    assert((byte_offset & (alignof(uint32_t) - 1)) == 0);
#if defined(__GNUC__) || defined(__clang__)
    return __atomic_load_n(reinterpret_cast<const uint32_t*>(base + byte_offset), ToBuiltinMemoryOrder(order));
#elif defined(__cpp_lib_atomic_ref) && (__cpp_lib_atomic_ref >= 201806L)
    return std::atomic_ref<uint32_t>(*const_cast<uint32_t*>(reinterpret_cast<const uint32_t*>(base + byte_offset)))
        .load(order);
#else
    static_assert(sizeof(std::atomic<uint32_t>) == sizeof(uint32_t),
                  "InlineHeaderTable requires lock-free 4-byte std::atomic<uint32_t>");
    return reinterpret_cast<const std::atomic<uint32_t>*>(base + byte_offset)->load(order);
#endif
  }

  static void store(std::byte* base, uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    assert((byte_offset & (alignof(uint32_t) - 1)) == 0);
#if defined(__GNUC__) || defined(__clang__)
    __atomic_store_n(reinterpret_cast<uint32_t*>(base + byte_offset), value, ToBuiltinMemoryOrder(order));
#elif defined(__cpp_lib_atomic_ref) && (__cpp_lib_atomic_ref >= 201806L)
    std::atomic_ref<uint32_t>(*reinterpret_cast<uint32_t*>(base + byte_offset)).store(value, order);
#else
    static_assert(sizeof(std::atomic<uint32_t>) == sizeof(uint32_t),
                  "InlineHeaderTable requires lock-free 4-byte std::atomic<uint32_t>");
    reinterpret_cast<std::atomic<uint32_t>*>(base + byte_offset)->store(value, order);
#endif
  }

  static bool compare_exchange_weak(std::byte* base, uint32_t byte_offset, uint32_t& expected, uint32_t desired,
                                    std::memory_order success, std::memory_order failure) noexcept {
    assert((byte_offset & (alignof(uint32_t) - 1)) == 0);
#if defined(__GNUC__) || defined(__clang__)
    return __atomic_compare_exchange_n(reinterpret_cast<uint32_t*>(base + byte_offset), &expected, desired, true,
                                       ToBuiltinMemoryOrder(success), ToBuiltinMemoryOrder(failure));
#elif defined(__cpp_lib_atomic_ref) && (__cpp_lib_atomic_ref >= 201806L)
    return std::atomic_ref<uint32_t>(*reinterpret_cast<uint32_t*>(base + byte_offset))
        .compare_exchange_weak(expected, desired, success, failure);
#else
    static_assert(sizeof(std::atomic<uint32_t>) == sizeof(uint32_t),
                  "InlineHeaderTable requires lock-free 4-byte std::atomic<uint32_t>");
    return reinterpret_cast<std::atomic<uint32_t>*>(base + byte_offset)
        ->compare_exchange_weak(expected, desired, success, failure);
#endif
  }

  static bool compare_exchange_strong(std::byte* base, uint32_t byte_offset, uint32_t& expected, uint32_t desired,
                                      std::memory_order success, std::memory_order failure) noexcept {
    assert((byte_offset & (alignof(uint32_t) - 1)) == 0);
#if defined(__GNUC__) || defined(__clang__)
    return __atomic_compare_exchange_n(reinterpret_cast<uint32_t*>(base + byte_offset), &expected, desired, false,
                                       ToBuiltinMemoryOrder(success), ToBuiltinMemoryOrder(failure));
#elif defined(__cpp_lib_atomic_ref) && (__cpp_lib_atomic_ref >= 201806L)
    return std::atomic_ref<uint32_t>(*reinterpret_cast<uint32_t*>(base + byte_offset))
        .compare_exchange_strong(expected, desired, success, failure);
#else
    static_assert(sizeof(std::atomic<uint32_t>) == sizeof(uint32_t),
                  "InlineHeaderTable requires lock-free 4-byte std::atomic<uint32_t>");
    return reinterpret_cast<std::atomic<uint32_t>*>(base + byte_offset)
        ->compare_exchange_strong(expected, desired, success, failure);
#endif
  }

  static void zero_bytes(std::byte* base, uint32_t byte_offset, uint32_t byte_len) noexcept {
    if (byte_len == 0u) return;
#if ZERORING_ARCH_CORTEX_M && (defined(__GNUC__) || defined(__clang__))
    // Embedded libcs (e.g. picolibc/newlib-nano -Os) often implement memset() as a byte-by-byte
    // ldrb/strb loop (4 insns/byte). Frame arena spans are always 4-byte aligned; zeroing 16 bytes
    // per iteration via relaxed 32-bit atomic stores emits plain Thumb-2 `str` words (~0.4 insns/byte)
    // and prevents GCC -ftree-loop-distribute-patterns from folding the loop back to memset().
    assert((byte_offset & 3u) == 0u);
    assert((byte_len & 3u) == 0u);
    uint32_t* p = reinterpret_cast<uint32_t*>(base + byte_offset);
    uint32_t words = byte_len >> 2u;
    while (words >= 4u) {
      __atomic_store_n(p + 0, 0u, __ATOMIC_RELAXED);
      __atomic_store_n(p + 1, 0u, __ATOMIC_RELAXED);
      __atomic_store_n(p + 2, 0u, __ATOMIC_RELAXED);
      __atomic_store_n(p + 3, 0u, __ATOMIC_RELAXED);
      p += 4;
      words -= 4u;
    }
    while (words > 0u) {
      __atomic_store_n(p, 0u, __ATOMIC_RELAXED);
      ++p;
      --words;
    }
#else
    std::memset(base + byte_offset, 0, byte_len);
#endif
  }

  static void zero_words_relaxed(std::byte* base, uint32_t byte_offset, uint32_t byte_len) noexcept {
    assert((byte_offset & (alignof(uint32_t) - 1)) == 0);
    assert((byte_len & (alignof(uint32_t) - 1)) == 0);
    for (uint32_t off = 0; off < byte_len; off += sizeof(uint32_t)) {
      store(base, byte_offset + off, 0u, std::memory_order_relaxed);
    }
  }

  static void copy_to_arena_relaxed(std::byte* base, uint32_t byte_offset, const void* src, size_t bytes) noexcept {
    assert((byte_offset & (alignof(uint32_t) - 1)) == 0);
    const auto* s = static_cast<const std::byte*>(src);
    size_t pos = 0;
    while (pos + sizeof(uint32_t) <= bytes) {
      uint32_t w = 0;
      std::memcpy(&w, s + pos, sizeof(uint32_t));
      store(base, byte_offset + static_cast<uint32_t>(pos), w, std::memory_order_relaxed);
      pos += sizeof(uint32_t);
    }
    if (pos < bytes) {
      uint32_t w = 0;
      std::memcpy(&w, s + pos, bytes - pos);
      store(base, byte_offset + static_cast<uint32_t>(pos), w, std::memory_order_relaxed);
    }
  }

  static void copy_from_arena_relaxed(void* dst, const std::byte* base, uint32_t byte_offset, size_t bytes) noexcept {
    assert((byte_offset & (alignof(uint32_t) - 1)) == 0);
    auto* d = static_cast<std::byte*>(dst);
    size_t pos = 0;
    while (pos + sizeof(uint32_t) <= bytes) {
      const uint32_t w = load(base, byte_offset + static_cast<uint32_t>(pos), std::memory_order_relaxed);
      std::memcpy(d + pos, &w, sizeof(uint32_t));
      pos += sizeof(uint32_t);
    }
    if (pos < bytes) {
      const uint32_t w = load(base, byte_offset + static_cast<uint32_t>(pos), std::memory_order_relaxed);
      std::memcpy(d + pos, &w, bytes - pos);
    }
  }
#endif
};

}  // namespace detail
}  // namespace zeroring

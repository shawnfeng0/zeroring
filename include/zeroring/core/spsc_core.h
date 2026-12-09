#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "config.h"
#include "storage.h"
#include "types.h"
#if ZERORING_HAS_EXCEPTIONS
#include <stdexcept>
#endif
#include <type_traits>
#include <utility>

namespace zeroring {
namespace detail {

template <typename T>
inline void DestroyRangeVoid(void* ptr, size_t n) noexcept {
  DestroyRange(static_cast<T*>(ptr), n);
}

/**
 * @brief Non-template type-erased BipBuffer index & byte-transfer core.
 *
 * Shared by all `SpscRing<T>` and `ShardedMpscRing<T, MaxProducers>` instantiations
 * so every `T` shares one compiled Flash implementation.
 */
class SpscCoreBase {
 public:
  static constexpr uint32_t kMaxCapacity = uint32_t{1} << 31;

  struct ReservePlan {
    uint32_t start_index{0};
    uint32_t data_offset{0};
    bool wrapped{false};
  };

  struct RawReadPlan {
    uint32_t end_index{0};
    uint32_t c0_off{0};
    uint32_t c0_size{0};
    uint32_t c1_off{0};
    uint32_t c1_size{0};
  };

  explicit SpscCoreBase(uint32_t capacity) noexcept : capacity_(capacity), mask_(capacity - 1u) {}
  SpscCoreBase(const SpscCoreBase&) = delete;
  SpscCoreBase& operator=(const SpscCoreBase&) = delete;

  uint32_t capacity() const noexcept { return capacity_; }
  uint32_t mask() const noexcept { return mask_; }
  uint32_t next_buffer(uint32_t idx) const noexcept { return (idx & ~mask_) + capacity_; }

  bool empty() const noexcept { return in_.load(std::memory_order_acquire) == out_.load(std::memory_order_acquire); }
  uint32_t load_in_acquire() const noexcept { return in_.load(std::memory_order_acquire); }
  uint32_t load_out_acquire() const noexcept { return out_.load(std::memory_order_acquire); }
  uint32_t load_last_relaxed() const noexcept { return last_.load(std::memory_order_relaxed); }

  ZERORING_NOINLINE uint32_t readable() const noexcept {
    for (int attempt = 0; attempt < 4; ++attempt) {
      const uint32_t out = out_.load(std::memory_order_acquire);
      const uint32_t in = in_.load(std::memory_order_acquire);
      if (out == in) {
        return 0u;
      }
      const uint32_t last = last_.load(std::memory_order_relaxed);
      if (out_.load(std::memory_order_acquire) != out) {
        continue;
      }
      if (ZERORING_LIKELY(((out ^ in) & ~mask_) == 0u || in == next_buffer(out))) {
        const uint32_t diff = in - out;
        return diff <= capacity_ ? diff : capacity_;
      }
      const uint32_t nb = next_buffer(out);
      const uint32_t head_len = in - nb;
      const uint32_t tail_len = (out != last) ? (last - out) : 0u;
      if (head_len <= capacity_ && tail_len <= capacity_ && (head_len + tail_len) <= capacity_) {
        return tail_len + head_len;
      }
    }
    return 0u;
  }

  ZERORING_NOINLINE bool plan_reserve(uint32_t need, uint32_t& cached_out, ReservePlan& plan) const noexcept {
    const uint32_t in = in_.load(std::memory_order_relaxed);
    if (try_plan_reserve_with_out(in, cached_out, need, plan)) {
      return true;
    }
    cached_out = out_.load(std::memory_order_acquire);
    return try_plan_reserve_with_out(in, cached_out, need, plan);
  }

  ZERORING_NOINLINE void publish_commit(uint32_t start_index, uint32_t committable, bool wrapped) noexcept {
    if (ZERORING_UNLIKELY(wrapped)) {
      last_.store(start_index, std::memory_order_relaxed);
      in_.store(next_buffer(start_index) + committable, std::memory_order_release);
    } else {
      if (ZERORING_UNLIKELY((start_index & mask_) == 0u)) {
        last_.store(start_index, std::memory_order_relaxed);
      }
      in_.store(start_index + committable, std::memory_order_release);
    }
  }

  ZERORING_NOINLINE bool try_push_bytes_one(void* storage, size_t elem_size, const void* src,
                                            uint32_t& cached_out) noexcept {
    const uint32_t in = in_.load(std::memory_order_relaxed);
    const uint32_t pos = in & mask_;
    auto* base = static_cast<uint8_t*>(storage);
    if (ZERORING_LIKELY(((in ^ cached_out) & ~mask_) == 0u)) {
      std::memcpy(base + static_cast<size_t>(pos) * elem_size, src, elem_size);
      if (ZERORING_UNLIKELY(pos == 0u)) {
        last_.store(in, std::memory_order_relaxed);
      }
      in_.store(in + 1u, std::memory_order_release);
      return true;
    }

    ReservePlan plan;
    if (ZERORING_UNLIKELY(!plan_reserve(1u, cached_out, plan))) {
      return false;
    }
    std::memcpy(base + static_cast<size_t>(plan.data_offset) * elem_size, src, elem_size);
    publish_commit(plan.start_index, 1u, plan.wrapped);
    return true;
  }

  ZERORING_NOINLINE size_t try_push_bytes_stream(void* storage, size_t elem_size, const void* src, size_t count,
                                                 uint32_t& cached_out) noexcept {
    auto* base = static_cast<uint8_t*>(storage);
    const auto* s = static_cast<const uint8_t*>(src);
    size_t written = 0u;
    for (int pass = 0; pass < 2 && written < count; ++pass) {
      const uint32_t in = in_.load(std::memory_order_relaxed);
      const size_t rem = count - written;
      uint32_t avail = contiguous_writable_with_out(in, cached_out);
      if (avail < rem) {
        cached_out = out_.load(std::memory_order_acquire);
        avail = contiguous_writable_with_out(in, cached_out);
      }
      if (avail == 0u) {
        break;
      }
      const uint32_t chunk = static_cast<uint32_t>(std::min<size_t>(rem, static_cast<size_t>(avail)));
      const uint32_t data_offset = in & mask_;
      std::memcpy(base + static_cast<size_t>(data_offset) * elem_size, s + written * elem_size,
                  static_cast<size_t>(chunk) * elem_size);
      publish_commit(in, chunk, /*wrapped=*/false);
      written += chunk;
    }
    return written;
  }

  ZERORING_NOINLINE bool plan_read_raw(uint32_t& cached_in, uint32_t& cached_last, RawReadPlan& plan) const noexcept {
    const uint32_t cur = out_.load(std::memory_order_relaxed);
    uint32_t in = cached_in;
    uint32_t last = cached_last;
    if (cur == in) {
      in = in_.load(std::memory_order_acquire);
      cached_in = in;
      if (cur == in) {
        return false;
      }
      last = last_.load(std::memory_order_relaxed);
      cached_last = last;
    }

    const uint32_t cp = cur & mask_;
    if (ZERORING_LIKELY(((cur ^ in) & ~mask_) == 0u || in == next_buffer(cur))) {
      plan = RawReadPlan{in, cp, in - cur, 0u, 0u};
      return true;
    }

    const uint32_t head_len = in - next_buffer(cur);
    if (cur != last) {
      const uint32_t sz0 = last - cur;
      plan = RawReadPlan{in, cp, sz0, 0u, head_len};
      return true;
    }

    if (ZERORING_UNLIKELY(head_len == 0u)) {
      return false;
    }
    plan = RawReadPlan{in, 0u, head_len, 0u, 0u};
    return true;
  }

  void publish_release(uint32_t end_index) noexcept { out_.store(end_index, std::memory_order_release); }

  ZERORING_NOINLINE bool try_pop_bytes_one(void* storage, size_t elem_size, void* dst, uint32_t& cached_in,
                                           uint32_t& cached_last) noexcept {
    uint32_t elem_off = 0u;
    uint32_t new_out = 0u;
    if (!plan_pop_one(cached_in, cached_last, elem_off, new_out)) {
      return false;
    }
    const auto* base = static_cast<const uint8_t*>(storage);
    std::memcpy(dst, base + static_cast<size_t>(elem_off) * elem_size, elem_size);
    out_.store(new_out, std::memory_order_release);
    return true;
  }

  ZERORING_NOINLINE size_t try_pop_bytes_bulk(void* storage, size_t elem_size, void* dst, size_t max_count,
                                              uint32_t& cached_in, uint32_t& cached_last) noexcept {
    uint32_t src_off = 0u;
    uint32_t avail = 0u;
    uint32_t base_out = 0u;
    if (!plan_pop_bulk(max_count, cached_in, cached_last, src_off, avail, base_out)) {
      return 0u;
    }
    const size_t n = std::min<size_t>(max_count, static_cast<size_t>(avail));
    const auto* base = static_cast<const uint8_t*>(storage);
    std::memcpy(dst, base + static_cast<size_t>(src_off) * elem_size, n * elem_size);
    out_.store(base_out + static_cast<uint32_t>(n), std::memory_order_release);
    return n;
  }

  ZERORING_NOINLINE size_t try_pop_bytes_stream(void* storage, size_t elem_size, void* dst, size_t max_count,
                                                uint32_t& cached_in, uint32_t& cached_last) noexcept {
    auto* d = static_cast<uint8_t*>(dst);
    size_t total = 0u;
    for (int pass = 0; pass < 2 && total < max_count; ++pass) {
      const size_t n = try_pop_bytes_bulk(storage, elem_size, d + total * elem_size, max_count - total, cached_in,
                                          cached_last);
      if (n == 0u) {
        break;
      }
      total += n;
    }
    return total;
  }

  ZERORING_NOINLINE void destroy_remaining_raw(void* storage, size_t elem_size,
                                               void (*destroy_range_fn)(void*, size_t) noexcept) noexcept {
    if (destroy_range_fn == nullptr) return;
    const uint32_t co = out_.load(std::memory_order_relaxed);
    const uint32_t ci = in_.load(std::memory_order_relaxed);
    const uint32_t cl = last_.load(std::memory_order_relaxed);
    if (co == ci) return;
    auto* base = static_cast<uint8_t*>(storage);
    const uint32_t op = co & mask_;
    if (((co ^ ci) & ~mask_) == 0u || ci == next_buffer(co)) {
      destroy_range_fn(base + static_cast<size_t>(op) * elem_size, ci - co);
    } else if (co != cl) {
      destroy_range_fn(base + static_cast<size_t>(op) * elem_size, cl - co);
      const uint32_t head_len = ci - next_buffer(co);
      if (head_len > 0u) {
        destroy_range_fn(base, head_len);
      }
    } else {
      const uint32_t head_len = ci - next_buffer(co);
      if (head_len > 0u) {
        destroy_range_fn(base, head_len);
      }
    }
  }

  ZERORING_NOINLINE bool plan_pop_one(uint32_t& cached_in, uint32_t& cached_last, uint32_t& out_elem_off,
                                      uint32_t& out_new_out) const noexcept {
    const uint32_t cur = out_.load(std::memory_order_relaxed);
    uint32_t in = cached_in;
    uint32_t last = cached_last;
    if (cur == in) {
      in = in_.load(std::memory_order_acquire);
      cached_in = in;
      if (cur == in) {
        return false;
      }
      last = last_.load(std::memory_order_relaxed);
      cached_last = last;
    }

    const uint32_t cp = cur & mask_;
    if (ZERORING_LIKELY(((cur ^ in) & ~mask_) == 0u || in == next_buffer(cur) || cur != last)) {
      out_elem_off = cp;
      out_new_out = cur + 1u;
      return true;
    }
    const uint32_t head_len = in - next_buffer(cur);
    if (ZERORING_UNLIKELY(head_len == 0u)) {
      return false;
    }
    out_elem_off = 0u;
    out_new_out = next_buffer(cur) + 1u;
    return true;
  }

  ZERORING_NOINLINE bool plan_pop_bulk(size_t max_count, uint32_t& cached_in, uint32_t& cached_last,
                                       uint32_t& out_src_off, uint32_t& out_avail, uint32_t& out_base) const noexcept {
    const uint32_t cur = out_.load(std::memory_order_relaxed);
    auto compute_slice = [&](uint32_t in_v, uint32_t last_v, uint32_t& src_off, uint32_t& avail,
                             uint32_t& base_out) noexcept {
      if (cur == in_v) {
        src_off = 0u;
        avail = 0u;
        base_out = cur;
        return;
      }
      const uint32_t cp = cur & mask_;
      if (ZERORING_LIKELY(((cur ^ in_v) & ~mask_) == 0u || in_v == next_buffer(cur))) {
        src_off = cp;
        avail = in_v - cur;
        base_out = cur;
      } else if (cur != last_v) {
        src_off = cp;
        avail = last_v - cur;
        base_out = cur;
      } else {
        const uint32_t next_lap = next_buffer(cur);
        src_off = 0u;
        avail = in_v - next_lap;
        base_out = next_lap;
      }
    };

    out_src_off = 0u;
    out_avail = 0u;
    out_base = cur;
    compute_slice(cached_in, cached_last, out_src_off, out_avail, out_base);
    if (static_cast<size_t>(out_avail) < max_count) {
      const uint32_t prev_in = cached_in;
      cached_in = in_.load(std::memory_order_acquire);
      if (cached_in != prev_in) {
        cached_last = last_.load(std::memory_order_relaxed);
        compute_slice(cached_in, cached_last, out_src_off, out_avail, out_base);
      }
    }
    return out_avail > 0u;
  }

 protected:
  ZERORING_TEST_HOOK_FRIEND

  uint32_t contiguous_writable_with_out(uint32_t in, uint32_t out) const noexcept {
    const uint32_t pos = in & mask_;
    if (in == out || ZERORING_LIKELY(((in ^ out) & ~mask_) == 0u)) {
      return capacity_ - pos;
    }
    const uint32_t next_lap = next_buffer(out);
    const uint32_t out_pos = out & mask_;
    if (in == next_lap) {
      return out_pos;
    }
    const uint32_t head_used = in - next_lap;
    if (ZERORING_UNLIKELY(head_used >= capacity_)) {
      return 0u;
    }
    return (out == last_.load(std::memory_order_relaxed)) ? (capacity_ - head_used)
                                                          : (out_pos > head_used ? (out_pos - head_used) : 0u);
  }

  bool try_plan_reserve_with_out(uint32_t in, uint32_t out, uint32_t need, ReservePlan& plan) const noexcept {
    const uint32_t pos = in & mask_;
    if (in == out) {
      if (ZERORING_LIKELY(capacity_ - pos >= need)) {
        plan = ReservePlan{in, pos, false};
        return true;
      }
      plan = ReservePlan{in, 0u, true};
      return true;
    }
    if (ZERORING_LIKELY(((in ^ out) & ~mask_) == 0u)) {
      if (ZERORING_LIKELY(capacity_ - pos >= need)) {
        plan = ReservePlan{in, pos, false};
        return true;
      }
      const uint32_t out_pos = out & mask_;
      if (out_pos >= need) {
        plan = ReservePlan{in, 0u, true};
        return true;
      }
      return false;
    }
    const uint32_t next_lap = next_buffer(out);
    const uint32_t out_pos = out & mask_;
    if (in == next_lap) {
      if (out_pos >= need) {
        plan = ReservePlan{in, 0u, false};
        return true;
      }
      return false;
    }
    const uint32_t head_used = in - next_lap;
    if (ZERORING_UNLIKELY(head_used >= capacity_)) {
      return false;
    }
    const uint32_t avail = (out == last_.load(std::memory_order_relaxed))
                               ? (capacity_ - head_used)
                               : (out_pos > head_used ? (out_pos - head_used) : 0u);
    if (avail >= need) {
      plan = ReservePlan{in, head_used, false};
      return true;
    }
    return false;
  }

  const uint32_t capacity_;
  const uint32_t mask_;

  // Producer-written hot line (in_ + last_ together: consumer reads both on refresh).
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> in_{0};
  std::atomic<uint32_t> last_{0};

  // Consumer-written hot line (isolated from producer line).
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> out_{0};
};

/**
 * @brief Thin typed shell over `detail::SpscCoreBase` shared by `SpscRing<T>`
 *        and `ShardedMpscRing<T, MaxProducers>`.
 */
template <typename T>
class SpscCore : public SpscCoreBase {
 public:
  static_assert(std::is_destructible_v<T>, "zeroring::detail::SpscCore<T> requires destructible T");

  using ReservePlan = SpscCoreBase::ReservePlan;

  struct ReadPlan {
    uint32_t end_index{0};
    T* c0_ptr{nullptr};
    uint32_t c0_size{0};
    T* c1_ptr{nullptr};
    uint32_t c1_size{0};
  };

  SpscCore(uint32_t capacity, T* storage) noexcept : SpscCoreBase(capacity), storage_(storage) {}

  ~SpscCore() noexcept {
    if constexpr (!std::is_trivially_destructible_v<T>) {
      destroy_remaining_raw(storage_, sizeof(T), &DestroyRangeVoid<T>);
    }
  }

  SpscCore(const SpscCore&) = delete;
  SpscCore& operator=(const SpscCore&) = delete;

  T* slot(uint32_t idx) const noexcept { return storage_ + idx; }

  template <typename U>
  bool try_push_trivial_one(U&& value, uint32_t& cached_out) noexcept {
    const T tmp = std::forward<U>(value);
    return try_push_bytes_one(storage_, sizeof(T), &tmp, cached_out);
  }

  template <typename OnPartialThrowFn>
  size_t try_push_stream(const T* values, size_t count, uint32_t& cached_out,
                         OnPartialThrowFn&& on_partial_throw) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                       std::is_nothrow_copy_constructible_v<T>) {
    if constexpr (std::is_trivially_copyable_v<T>) {
      (void)on_partial_throw;
      return try_push_bytes_stream(storage_, sizeof(T), values, count, cached_out);
    } else if constexpr (!std::is_copy_constructible_v<T>) {
      (void)values;
      (void)count;
      (void)cached_out;
      (void)on_partial_throw;
      return 0u;
    } else {
      size_t written = 0u;
      for (int pass = 0; pass < 2 && written < count; ++pass) {
        const uint32_t in = in_.load(std::memory_order_relaxed);
        const size_t rem = count - written;
        uint32_t avail = contiguous_writable_with_out(in, cached_out);
        if (avail < rem) {
          cached_out = out_.load(std::memory_order_acquire);
          avail = contiguous_writable_with_out(in, cached_out);
        }
        if (avail == 0u) {
          break;
        }
        const uint32_t chunk = static_cast<uint32_t>(std::min<size_t>(rem, static_cast<size_t>(avail)));
        const uint32_t data_offset = in & mask_;
        CopyConstructRange(slot(data_offset), values + written, chunk, [&]() noexcept {
          if (written > 0u) {
            on_partial_throw(written);
          }
        });
        publish_commit(in, chunk, /*wrapped=*/false);
        written += chunk;
      }
      return written;
    }
  }

  bool plan_read(uint32_t& cached_in, uint32_t& cached_last, ReadPlan& plan) const noexcept {
    RawReadPlan raw;
    if (!plan_read_raw(cached_in, cached_last, raw)) {
      return false;
    }
    plan = ReadPlan{raw.end_index, slot(raw.c0_off), raw.c0_size, raw.c1_size != 0u ? slot(raw.c1_off) : nullptr,
                    raw.c1_size};
    return true;
  }

  bool try_pop_one(T& out, uint32_t& cached_in, uint32_t& cached_last) noexcept(
      ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
    if constexpr (std::is_trivially_copyable_v<T>) {
      return try_pop_bytes_one(storage_, sizeof(T), &out, cached_in, cached_last);
    } else {
      uint32_t elem_off = 0u;
      uint32_t new_out = 0u;
      if (!plan_pop_one(cached_in, cached_last, elem_off, new_out)) {
        return false;
      }
      T* elem = slot(elem_off);
      out = std::move(*elem);
      DestroyOne(elem);
      out_.store(new_out, std::memory_order_release);
      return true;
    }
  }

  size_t try_pop_bulk(T* dst, size_t max_count, uint32_t& cached_in, uint32_t& cached_last) noexcept(
      ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
    if constexpr (std::is_trivially_copyable_v<T>) {
      return try_pop_bytes_bulk(storage_, sizeof(T), dst, max_count, cached_in, cached_last);
    } else if constexpr (!std::is_move_assignable_v<T>) {
      (void)dst;
      (void)max_count;
      (void)cached_in;
      (void)cached_last;
      return 0u;
    } else {
      uint32_t src_off = 0u;
      uint32_t avail = 0u;
      uint32_t base_out = 0u;
      if (!plan_pop_bulk(max_count, cached_in, cached_last, src_off, avail, base_out)) {
        return 0u;
      }
      T* src_ptr = slot(src_off);
      const size_t n = std::min<size_t>(max_count, static_cast<size_t>(avail));
      size_t popped = 0u;
#if ZERORING_HAS_EXCEPTIONS
      if constexpr (std::is_nothrow_move_assignable_v<T>) {
        for (; popped < n; ++popped) {
          dst[popped] = std::move(src_ptr[popped]);
          DestroyOne(src_ptr + popped);
        }
      } else {
        try {
          for (; popped < n; ++popped) {
            dst[popped] = std::move(src_ptr[popped]);
            DestroyOne(src_ptr + popped);
          }
        } catch (...) {
          if (popped > 0u) {
            out_.store(base_out + static_cast<uint32_t>(popped), std::memory_order_release);
          }
          throw;
        }
      }
#else
      for (; popped < n; ++popped) {
        dst[popped] = std::move(src_ptr[popped]);
        DestroyOne(src_ptr + popped);
      }
#endif
      out_.store(base_out + static_cast<uint32_t>(n), std::memory_order_release);
      return n;
    }
  }

  size_t try_pop_stream(T* dst, size_t max_count, uint32_t& cached_in, uint32_t& cached_last) noexcept(
      ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
    if constexpr (std::is_trivially_copyable_v<T>) {
      return try_pop_bytes_stream(storage_, sizeof(T), dst, max_count, cached_in, cached_last);
    } else {
      size_t total = 0u;
      for (int pass = 0; pass < 2 && total < max_count; ++pass) {
        const size_t n = try_pop_bulk(dst + total, max_count - total, cached_in, cached_last);
        if (n == 0u) {
          break;
        }
        total += n;
      }
      return total;
    }
  }

 private:
  ZERORING_TEST_HOOK_FRIEND
  T* const storage_;
};

// -----------------------------------------------------------------------------
// Shared value-type RAII Reservation for SpscRing & ShardedMpscRing
// -----------------------------------------------------------------------------
template <typename RingT, typename T, typename ContextPtr>
class ZERORING_NODISCARD BasicSpscReservation {
 public:
  BasicSpscReservation() noexcept = default;
  BasicSpscReservation(const BasicSpscReservation&) = delete;
  BasicSpscReservation& operator=(const BasicSpscReservation&) = delete;

  BasicSpscReservation(BasicSpscReservation&& other) noexcept
      : ring_(other.ring_),
        ctx_(other.ctx_),
        start_index_(other.start_index_),
        data_offset_(other.data_offset_),
        count_(other.count_),
        constructed_(other.constructed_),
        committed_(other.committed_),
        wrapped_(other.wrapped_) {
    other.ring_ = nullptr;
    other.ctx_ = nullptr;
    other.count_ = 0;
    other.constructed_ = 0;
    other.committed_ = 0;
    other.wrapped_ = false;
  }

  BasicSpscReservation& operator=(BasicSpscReservation&& other) noexcept {
    if (this != &other) {
      cancel();
      ring_ = other.ring_;
      ctx_ = other.ctx_;
      start_index_ = other.start_index_;
      data_offset_ = other.data_offset_;
      count_ = other.count_;
      constructed_ = other.constructed_;
      committed_ = other.committed_;
      wrapped_ = other.wrapped_;
      other.ring_ = nullptr;
      other.ctx_ = nullptr;
      other.count_ = 0;
      other.constructed_ = 0;
      other.committed_ = 0;
      other.wrapped_ = false;
    }
    return *this;
  }

  ~BasicSpscReservation() noexcept { cancel(); }

  explicit operator bool() const noexcept { return ring_ != nullptr; }
  size_t capacity() const noexcept { return count_; }
  size_t committed() const noexcept { return committed_; }
  bool contiguous() const noexcept { return ring_ != nullptr; }
  bool wrapped() const noexcept { return wrapped_; }

  RawBytes raw_bytes() noexcept {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) return {};
    return RawBytes{reinterpret_cast<std::byte*>(ring_->spsc_slot(ctx_, data_offset_)),
                    static_cast<size_t>(count_) * sizeof(T)};
  }

  T* raw_objects() noexcept {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) return nullptr;
    return ring_->spsc_slot(ctx_, data_offset_);
  }

  template <typename... Args>
  T& emplace_back(Args&&... args) {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) {
      ZERORING_THROW(std::runtime_error, "zeroring::Reservation is not active");
    }
    return construct_at(constructed_, std::forward<Args>(args)...);
  }

  template <typename... Args>
  T& construct_at(size_t index, Args&&... args) {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) {
      ZERORING_THROW(std::runtime_error, "zeroring::Reservation is not active");
    }
    if (ZERORING_UNLIKELY(index != constructed_)) {
      ZERORING_THROW(std::logic_error, "zeroring::Reservation only supports sequential construction");
    }
    if (ZERORING_UNLIKELY(index >= count_)) {
      ZERORING_THROW(std::out_of_range, "zeroring::Reservation index out of range");
    }
    T* ptr = ring_->spsc_slot(ctx_, data_offset_ + static_cast<uint32_t>(index));
    T& ref = ConstructAt(ptr, std::forward<Args>(args)...);
    ++constructed_;
    return ref;
  }

  void commit(size_t count) noexcept {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) return;
    RingT* const r = ring_;
    ContextPtr const c = ctx_;

    uint32_t committable = static_cast<uint32_t>(std::min<size_t>(count, count_));
    if constexpr (!std::is_trivially_copyable_v<T>) {
      committable = std::min(committable, constructed_);
    }
    if constexpr (!std::is_trivially_destructible_v<T>) {
      if (committable < constructed_) {
        DestroyRange(r->spsc_slot(c, data_offset_ + committable), constructed_ - committable);
      }
    }

    committed_ = committable;
    ring_ = nullptr;
    ctx_ = nullptr;
    r->on_spsc_commit(c, start_index_, committable, wrapped_);
  }

  void cancel() noexcept {
    if (ring_ == nullptr) return;
    RingT* const r = ring_;
    ContextPtr const c = ctx_;

    if constexpr (!std::is_trivially_destructible_v<T>) {
      if (constructed_ > 0u) {
        DestroyRange(r->spsc_slot(c, data_offset_), constructed_);
      }
    }

    ring_ = nullptr;
    ctx_ = nullptr;
    r->on_spsc_cancel(c);
  }

 private:
  friend RingT;

  BasicSpscReservation(RingT* ring, ContextPtr ctx, uint32_t start_index, uint32_t data_offset, uint32_t count,
                       bool wrapped) noexcept
      : ring_(ring),
        ctx_(ctx),
        start_index_(start_index),
        data_offset_(data_offset),
        count_(count),
        wrapped_(wrapped) {}

  RingT* ring_{nullptr};
  ContextPtr ctx_{nullptr};
  uint32_t start_index_{0};
  uint32_t data_offset_{0};
  uint32_t count_{0};
  uint32_t constructed_{0};
  uint32_t committed_{0};
  bool wrapped_{false};
};

// EBO context holder so `SpscRing::Batch` pays zero extra bytes while `ShardedMpscRing::Batch` stores `Shard*`.
template <typename ContextPtr>
struct SpscBatchContextHolder {
  ContextPtr ctx_{nullptr};
};

template <>
struct SpscBatchContextHolder<void> {};

// -----------------------------------------------------------------------------
// Shared value-type RAII 2-Chunk Batch for SpscRing & ShardedMpscRing
// -----------------------------------------------------------------------------
template <typename RingT, typename T, typename ContextPtr = void>
class ZERORING_NODISCARD BasicSpscBatch : private SpscBatchContextHolder<ContextPtr> {
  using CtxBase = SpscBatchContextHolder<ContextPtr>;

 public:
  BasicSpscBatch() noexcept = default;
  BasicSpscBatch(const BasicSpscBatch&) = delete;
  BasicSpscBatch& operator=(const BasicSpscBatch&) = delete;

  BasicSpscBatch(BasicSpscBatch&& other) noexcept
      : CtxBase(static_cast<const CtxBase&>(other)),
        ring_(other.ring_),
        consumer_active_(other.consumer_active_),
        end_index_(other.end_index_),
        chunk0_ptr_(other.chunk0_ptr_),
        chunk0_size_(other.chunk0_size_),
        chunk1_ptr_(other.chunk1_ptr_),
        chunk1_size_(other.chunk1_size_),
        next_chunk_(other.next_chunk_) {
    other.clear_moved_from();
  }

  BasicSpscBatch& operator=(BasicSpscBatch&& other) noexcept {
    if (this != &other) {
      release();
      static_cast<CtxBase&>(*this) = static_cast<const CtxBase&>(other);
      ring_ = other.ring_;
      consumer_active_ = other.consumer_active_;
      end_index_ = other.end_index_;
      chunk0_ptr_ = other.chunk0_ptr_;
      chunk0_size_ = other.chunk0_size_;
      chunk1_ptr_ = other.chunk1_ptr_;
      chunk1_size_ = other.chunk1_size_;
      next_chunk_ = other.next_chunk_;
      other.clear_moved_from();
    }
    return *this;
  }

  ~BasicSpscBatch() noexcept { release(); }

  explicit operator bool() const noexcept { return ring_ != nullptr; }
  size_t size() const noexcept { return static_cast<size_t>(chunk0_size_) + chunk1_size_; }

  Chunk<T> next() noexcept {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) return {};
    if (ZERORING_LIKELY(next_chunk_ == 0u)) {
      next_chunk_ = 1u;
      return Chunk<T>{chunk0_ptr_, chunk0_size_};
    }
    if (ZERORING_UNLIKELY(next_chunk_ == 1u && chunk1_ptr_ != nullptr)) {
      next_chunk_ = 2u;
      return Chunk<T>{chunk1_ptr_, chunk1_size_};
    }
    return {};
  }

  void release() noexcept {
    if (ring_ == nullptr) return;
    RingT* const r = ring_;
    bool* const active = consumer_active_;
    const uint32_t end = end_index_;

    if constexpr (!std::is_trivially_destructible_v<T>) {
      DestroyRange(chunk0_ptr_, chunk0_size_);
      if (chunk1_ptr_ != nullptr) {
        DestroyRange(chunk1_ptr_, chunk1_size_);
      }
    }

    if constexpr (std::is_void_v<ContextPtr>) {
      clear_moved_from();
      r->on_spsc_batch_release(end);
    } else {
      ContextPtr const c = this->ctx_;
      clear_moved_from();
      r->on_spsc_batch_release(c, end);
    }

    if (active != nullptr) {
      *active = false;
    }
  }

  template <typename Fn>
  void for_each(Fn&& fn) {
    while (auto ch = next()) {
      for (T& elem : ch) {
        fn(elem);
      }
    }
  }

  template <typename Fn>
  void consume_all(Fn&& fn) {
    for_each(static_cast<Fn&&>(fn));
    release();
  }

 private:
  friend RingT;

  void clear_moved_from() noexcept {
    if constexpr (!std::is_void_v<ContextPtr>) {
      this->ctx_ = nullptr;
    }
    ring_ = nullptr;
    consumer_active_ = nullptr;
    chunk0_ptr_ = nullptr;
    chunk0_size_ = 0u;
    chunk1_ptr_ = nullptr;
    chunk1_size_ = 0u;
    next_chunk_ = 2u;
  }

  template <typename U = ContextPtr, std::enable_if_t<std::is_void_v<U>, int> = 0>
  BasicSpscBatch(RingT* ring, bool* consumer_active, uint32_t end_index, T* c0_ptr, uint32_t c0_size, T* c1_ptr,
                 uint32_t c1_size) noexcept
      : ring_(ring),
        consumer_active_(consumer_active),
        end_index_(end_index),
        chunk0_ptr_(c0_ptr),
        chunk0_size_(c0_size),
        chunk1_ptr_(c1_ptr),
        chunk1_size_(c1_size),
        next_chunk_(0u) {}

  template <typename U = ContextPtr, std::enable_if_t<!std::is_void_v<U>, int> = 0>
  BasicSpscBatch(RingT* ring, U context, bool* consumer_active, uint32_t end_index, T* c0_ptr, uint32_t c0_size,
                 T* c1_ptr, uint32_t c1_size) noexcept
      : CtxBase{context},
        ring_(ring),
        consumer_active_(consumer_active),
        end_index_(end_index),
        chunk0_ptr_(c0_ptr),
        chunk0_size_(c0_size),
        chunk1_ptr_(c1_ptr),
        chunk1_size_(c1_size),
        next_chunk_(0u) {}

  RingT* ring_{nullptr};
  bool* consumer_active_{nullptr};
  uint32_t end_index_{0};
  T* chunk0_ptr_{nullptr};
  uint32_t chunk0_size_{0};
  T* chunk1_ptr_{nullptr};
  uint32_t chunk1_size_{0};
  uint8_t next_chunk_{2};
};

}  // namespace detail
}  // namespace zeroring

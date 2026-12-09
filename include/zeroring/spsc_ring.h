#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>

#include "core/config.h"
#if ZERORING_HAS_EXCEPTIONS
#include <stdexcept>
#endif
#include <type_traits>
#include <utility>

#include "core/concepts.h"
#include "core/math.h"
#include "core/notify_hooks.h"
#include "core/shared_handle.h"
#include "core/spsc_core.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"

namespace zeroring {

namespace detail {

/**
 * @brief Non-template type-erased SpscRing engine.
 *
 * Holds ArenaBuffer, SpscCoreBase, NotifyHookHelper, and AtomicStats so every
 * `SpscRing<T>` instantiation shares one compiled implementation in Flash.
 */
class SpscRingCore : private AtomicStats {
 public:
  static constexpr uint32_t kMaxCapacity = SpscCoreBase::kMaxCapacity;

  static uint32_t NormalizeCapacity(size_t requested) {
    const size_t min_cap = requested == 0 ? size_t{1} : requested;
    return core::CheckedRoundUpPowOfTwo(min_cap, kMaxCapacity,
                                        "zeroring::SpscRing capacity exceeds 32-bit index space");
  }

  static uint32_t NormalizeWatermarkMask(size_t watermark_bytes, uint32_t cap_elems, size_t elem_size) noexcept {
    if (watermark_bytes == 0u) return 0u;
    const size_t elems = watermark_bytes / elem_size;
    const size_t half = static_cast<size_t>(cap_elems) / 2u;
    const size_t clamped = (elems == 0u) ? 1u : (elems > half ? half : elems);
    uint32_t pow2 = 1u;
    while ((static_cast<size_t>(pow2) << 1u) <= clamped) {
      pow2 <<= 1u;
    }
    return ~(pow2 - 1u);
  }

  ZERORING_NOINLINE SpscRingCore(const SpscOptions& options, size_t elem_size, size_t elem_align)
      : SpscRingCore(options, ValidateElemSize(elem_size), elem_align, NormalizeCapacity(options.capacity)) {}

  SpscRingCore(const SpscRingCore&) = delete;
  SpscRingCore& operator=(const SpscRingCore&) = delete;

  void* data() const noexcept { return const_cast<std::byte*>(arena_.data()); }
  uint32_t capacity() const noexcept { return core_.capacity(); }
  size_t elem_size() const noexcept { return static_cast<size_t>(elem_size_); }
  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }
  bool is_closed_relaxed() const noexcept { return closed_.load(std::memory_order_relaxed); }
  bool empty() const noexcept { return core_.empty(); }
  size_t readable() const noexcept { return core_.readable(); }
  QueueStats stats() const noexcept { return AtomicStats::snapshot(); }
  bool stats_enabled() const noexcept { return stats_enabled_; }
  uint32_t notify_watermark_mask() const noexcept { return notify_watermark_mask_; }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { notify_.set(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return notify_.get(); }
  void notify_consumers() noexcept { notify_.notify_data(); }
  void notify_producers() noexcept { notify_.notify_space(); }
  void notify() noexcept { notify_.notify_all(); }

  SpscCoreBase& core() noexcept { return core_; }
  const SpscCoreBase& core() const noexcept { return core_; }
  NotifyHookHelper& notify_helper() noexcept { return notify_; }
  AtomicStats& stats_ref() noexcept { return *this; }

  ZERORING_NOINLINE void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed) {
      notify_.notify_all();
    }
  }

  ZERORING_NOINLINE bool flush(std::chrono::nanoseconds timeout) noexcept {
    std::atomic_thread_fence(std::memory_order_release);
    notify_.notify_data();
    const uint32_t target = core_.load_in_acquire();
    return notify_.template wait_space_for<bool>(
        timeout, [&]() noexcept { return !core::IsPosBehind(core_.load_out_acquire(), target); },
        []() noexcept { return false; }, nullptr);
  }

  void maybe_notify_publish(uint32_t prev_pos, uint32_t next_pos) noexcept {
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      if (ZERORING_LIKELY(notify_watermark_mask_ == 0u) ||
          ((next_pos & notify_watermark_mask_) != (prev_pos & notify_watermark_mask_))) {
        notify_.notify_data();
      }
    }
  }

  ZERORING_NOINLINE bool try_reserve_raw(size_t count, uint32_t& cached_out, bool& reserve_active,
                                         SpscCoreBase::ReservePlan& plan) noexcept {
    if (ZERORING_UNLIKELY(count == 0u || reserve_active)) return false;
    if (ZERORING_UNLIKELY(closed_.load(std::memory_order_relaxed) || count > static_cast<size_t>(core_.capacity()))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_reserve_fail();
      return false;
    }
    if (ZERORING_UNLIKELY(!core_.plan_reserve(static_cast<uint32_t>(count), cached_out, plan))) {
      if (ZERORING_UNLIKELY(notify_watermark_mask_ != 0u)) {
        notify_.notify_data();
      }
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_reserve_fail();
      return false;
    }
    reserve_active = true;
    if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_reserve_ok();
    return true;
  }

  ZERORING_NOINLINE bool try_push_bytes_one_ring(const void* src, uint32_t& cached_out, bool reserve_active) noexcept {
    if (ZERORING_UNLIKELY(reserve_active)) return false;
    if (ZERORING_UNLIKELY(closed_.load(std::memory_order_relaxed))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_reserve_fail();
      return false;
    }
    const uint32_t prev_in = core_.load_in_acquire();
    if (ZERORING_UNLIKELY(!core_.try_push_bytes_one(arena_.data(), elem_size_, src, cached_out))) {
      if (ZERORING_UNLIKELY(notify_watermark_mask_ != 0u)) {
        notify_.notify_data();
      }
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_reserve_fail();
      return false;
    }
    maybe_notify_publish(prev_in, core_.load_in_acquire());
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_reserve_ok();
      stats_ref().spsc_on_commit(1u);
    }
    return true;
  }

  ZERORING_NOINLINE bool try_push_bytes_batch_ring(const void* src, size_t count, uint32_t& cached_out,
                                                   bool reserve_active) noexcept {
    if (ZERORING_UNLIKELY(reserve_active || src == nullptr || count == 0u)) return false;
    if (ZERORING_UNLIKELY(count > static_cast<size_t>(core_.capacity()) || closed_.load(std::memory_order_relaxed))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_reserve_fail();
      return false;
    }
    const uint32_t need = static_cast<uint32_t>(count);
    SpscCoreBase::ReservePlan plan;
    if (ZERORING_UNLIKELY(!core_.plan_reserve(need, cached_out, plan))) {
      if (ZERORING_UNLIKELY(notify_watermark_mask_ != 0u)) {
        notify_.notify_data();
      }
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_reserve_fail();
      return false;
    }
    auto* base = static_cast<uint8_t*>(static_cast<void*>(arena_.data()));
    std::memcpy(base + static_cast<size_t>(plan.data_offset) * elem_size_, src, count * elem_size_);
    core_.publish_commit(plan.start_index, need, plan.wrapped);
    maybe_notify_publish(plan.start_index, plan.start_index + need);
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_reserve_ok();
      stats_ref().spsc_on_commit(need);
    }
    return true;
  }

  ZERORING_NOINLINE size_t try_push_bytes_stream_ring(const void* src, size_t count, uint32_t& cached_out,
                                                      bool reserve_active) noexcept {
    if (ZERORING_UNLIKELY(reserve_active || src == nullptr || count == 0u)) return 0u;
    if (ZERORING_UNLIKELY(closed_.load(std::memory_order_relaxed))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_reserve_fail();
      return 0u;
    }
    const uint32_t start_in = core_.load_in_acquire();
    const size_t written = core_.try_push_bytes_stream(arena_.data(), elem_size_, src, count, cached_out);
    if (written == 0u) {
      if (ZERORING_UNLIKELY(notify_watermark_mask_ != 0u)) {
        notify_.notify_data();
      }
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_reserve_fail();
      return 0u;
    }
    maybe_notify_publish(start_in, core_.load_in_acquire());
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_reserve_ok();
      stats_ref().spsc_on_commit(written);
    }
    return written;
  }

  ZERORING_NOINLINE bool try_read_raw(uint32_t& cached_in, uint32_t& cached_last, bool& read_active,
                                      SpscCoreBase::RawReadPlan& plan) noexcept {
    if (ZERORING_UNLIKELY(read_active)) return false;
    if (ZERORING_UNLIKELY(!core_.plan_read_raw(cached_in, cached_last, plan))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_empty();
      return false;
    }
    read_active = true;
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_read_ok(static_cast<uint64_t>(plan.c0_size) + plan.c1_size);
    }
    return true;
  }

  ZERORING_NOINLINE bool try_pop_bytes_one_ring(void* dst, uint32_t& cached_in, uint32_t& cached_last,
                                                bool read_active) noexcept {
    if (ZERORING_UNLIKELY(read_active)) return false;
    if (ZERORING_UNLIKELY(!core_.try_pop_bytes_one(arena_.data(), elem_size_, dst, cached_in, cached_last))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_empty();
      return false;
    }
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_space();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_read_ok(1u);
      stats_ref().spsc_on_release();
    }
    return true;
  }

  ZERORING_NOINLINE size_t try_pop_bytes_bulk_ring(void* dst, size_t max_count, uint32_t& cached_in,
                                                   uint32_t& cached_last, bool read_active) noexcept {
    if (ZERORING_UNLIKELY(read_active || dst == nullptr || max_count == 0u)) return 0u;
    const size_t n = core_.try_pop_bytes_bulk(arena_.data(), elem_size_, dst, max_count, cached_in, cached_last);
    if (ZERORING_UNLIKELY(n == 0u)) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_empty();
      return 0u;
    }
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_space();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_read_ok(n);
      stats_ref().spsc_on_release();
    }
    return n;
  }

  ZERORING_NOINLINE size_t try_pop_bytes_stream_ring(void* dst, size_t max_count, uint32_t& cached_in,
                                                     uint32_t& cached_last, bool read_active) noexcept {
    if (ZERORING_UNLIKELY(read_active || dst == nullptr || max_count == 0u)) return 0u;
    const size_t n = core_.try_pop_bytes_stream(arena_.data(), elem_size_, dst, max_count, cached_in, cached_last);
    if (ZERORING_UNLIKELY(n == 0u)) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_empty();
      return 0u;
    }
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_space();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_read_ok(n);
      stats_ref().spsc_on_release();
    }
    return n;
  }

  ZERORING_NOINLINE void on_spsc_commit(bool* producer_active, uint32_t start_index, uint32_t committable,
                                        bool wrapped) noexcept {
    if (producer_active != nullptr) {
      *producer_active = false;
    }
    if (ZERORING_LIKELY(committable > 0u)) {
      core_.publish_commit(start_index, committable, wrapped);
      if (ZERORING_UNLIKELY(notify_.has_hooks())) {
        notify_.notify_data();
      }
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_commit(committable);
    }
  }

  ZERORING_NOINLINE void on_spsc_cancel(bool* producer_active) noexcept {
    if (producer_active != nullptr) {
      *producer_active = false;
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_cancel();
    }
  }

  ZERORING_NOINLINE void on_spsc_batch_release(uint32_t end_index) noexcept {
    core_.publish_release(end_index);
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_space();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_release();
    }
  }

 private:
  ZERORING_TEST_HOOK_FRIEND

  static uint32_t ValidateElemSize(size_t elem_size) {
    if (elem_size > static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
      ZERORING_THROW(std::invalid_argument, "zeroring::SpscRing elem_size exceeds uint32_t max");
    }
    return static_cast<uint32_t>(elem_size);
  }

  SpscRingCore(const SpscOptions& options, uint32_t elem_size, size_t elem_align, uint32_t cap)
      : AtomicStats(options.telemetry),
        elem_size_(elem_size),
        notify_watermark_mask_(NormalizeWatermarkMask(options.notify_watermark_bytes, cap, elem_size)),
        stats_enabled_(options.telemetry != TelemetryLevel::kOff),
        notify_(options.notify_hooks),
        arena_(options.memory,
               core::CheckedSizeMul(static_cast<size_t>(elem_size), cap,
                                    "zeroring::SpscRing backing allocation exceeds size_t"),
               elem_align, options.external_buffer, options.external_bytes),
        core_(cap) {}

  const uint32_t elem_size_;
  const uint32_t notify_watermark_mask_;
  const bool stats_enabled_;
  std::atomic<bool> closed_{false};
  NotifyHookHelper notify_{};
  ArenaBuffer arena_;
  SpscCoreBase core_;
};

}  // namespace detail

/**
 * @brief Lock-free Single-Producer Single-Consumer BipBuffer ring.
 *
 * Thin typed shell over `detail::SpscRingCore` (zero per-type Flash bloat).
 */
template <typename T>
class SpscRing {
 public:
  static_assert(std::is_destructible_v<T>, "zeroring::SpscRing<T> requires destructible T");

  using value_type = T;
  using Options = SpscOptions;
  using RawBytes = zeroring::RawBytes;
  using Chunk = zeroring::Chunk<T>;

  static constexpr uint32_t kMaxCapacity = detail::SpscCoreBase::kMaxCapacity;

  using Reservation = detail::BasicSpscReservation<SpscRing, T, bool*>;
  using Batch = detail::BasicSpscBatch<SpscRing, T, void>;

  // ---------------------------------------------------------------------------
  // Producer
  // ---------------------------------------------------------------------------
  class Producer {
   public:
    explicit Producer(const std::shared_ptr<SpscRing>& ring) noexcept
        : raw_(ring.get()), cached_out_(ring ? ring->ring_.core().load_out_acquire() : 0u) {}

    explicit Producer(SpscRing& ring) noexcept : raw_(&ring), cached_out_(ring.ring_.core().load_out_acquire()) {}

    ~Producer() = default;
    Producer(const Producer&) = delete;
    Producer& operator=(const Producer&) = delete;
    Producer(Producer&&) = delete;
    Producer& operator=(Producer&&) = delete;

    bool valid() const noexcept { return raw_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    Reservation try_reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr)) return {};
      detail::SpscCoreBase::ReservePlan plan;
      if (ZERORING_UNLIKELY(!raw_->ring_.try_reserve_raw(count, cached_out_, reserve_active_, plan))) {
        return {};
      }
      return Reservation(raw_, &reserve_active_, plan.start_index, plan.data_offset, static_cast<uint32_t>(count),
                         plan.wrapped);
    }

    Reservation reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || reserve_active_ ||
                            count > static_cast<size_t>(raw_->ring_.capacity()))) {
        return {};
      }
      return raw_->ring_.notify_helper().template wait_space_forever<Reservation>(
          [&]() noexcept { return try_reserve(count); }, [&]() noexcept { return raw_->ring_.is_closed(); },
          &raw_->ring_.stats_ref());
    }

    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || reserve_active_ ||
                            count > static_cast<size_t>(raw_->ring_.capacity()))) {
        return {};
      }
      return raw_->ring_.notify_helper().template wait_space_for<Reservation>(
          timeout, [&]() noexcept { return try_reserve(count); }, [&]() noexcept { return raw_->ring_.is_closed(); },
          &raw_->ring_.stats_ref());
    }

    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || reserve_active_ ||
                            count > static_cast<size_t>(raw_->ring_.capacity()))) {
        return {};
      }
      return raw_->ring_.notify_helper().template wait_space_until<Reservation>(
          deadline, [&]() noexcept { return try_reserve(count); }, [&]() noexcept { return raw_->ring_.is_closed(); },
          &raw_->ring_.stats_ref());
    }

    template <typename... Args>
    ZERORING_NODISCARD bool try_emplace(Args&&... args) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                 std::is_nothrow_constructible_v<T, Args...>) {
      auto r = try_reserve(1);
      if (!r) return false;
      detail::EmplaceAndCommitReservation<T>(r, std::forward<Args>(args)...);
      return true;
    }

    template <typename... Args>
    void emplace(Args&&... args) {
      auto r = reserve(1);
      if (!r) return;
      detail::EmplaceAndCommitReservation<T>(r, std::forward<Args>(args)...);
    }

    ZERORING_NODISCARD bool try_push(const T& value) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                              std::is_nothrow_copy_constructible_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr && raw_->ring_.try_push_bytes_one_ring(&value, cached_out_, reserve_active_);
      } else {
        return try_emplace(value);
      }
    }

    ZERORING_NODISCARD bool try_push(T&& value) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                         std::is_nothrow_move_constructible_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr && raw_->ring_.try_push_bytes_one_ring(&value, cached_out_, reserve_active_);
      } else {
        return try_emplace(std::move(value));
      }
    }

    ZERORING_NODISCARD bool try_push_batch(const T* values,
                                           size_t count) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                  std::is_nothrow_copy_constructible_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr && raw_->ring_.try_push_bytes_batch_ring(values, count, cached_out_, reserve_active_);
      } else if constexpr (!std::is_copy_constructible_v<T>) {
        (void)values;
        (void)count;
        return false;
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || reserve_active_ || values == nullptr || count == 0)) {
          return false;
        }
        auto& rc = raw_->ring_;
        if (ZERORING_UNLIKELY(count > static_cast<size_t>(rc.capacity()) || rc.is_closed_relaxed())) {
          if (ZERORING_UNLIKELY(rc.stats_enabled())) rc.stats_ref().spsc_on_reserve_fail();
          return false;
        }
        const uint32_t need = static_cast<uint32_t>(count);
        detail::SpscCoreBase::ReservePlan plan;
        if (ZERORING_UNLIKELY(!rc.core().plan_reserve(need, cached_out_, plan))) {
          if (ZERORING_UNLIKELY(rc.notify_watermark_mask() != 0u)) rc.notify_consumers();
          if (ZERORING_UNLIKELY(rc.stats_enabled())) rc.stats_ref().spsc_on_reserve_fail();
          return false;
        }
        detail::CopyConstructRange(raw_->slot_ptr(plan.data_offset), values, count, []() noexcept {});
        rc.core().publish_commit(plan.start_index, need, plan.wrapped);
        rc.maybe_notify_publish(plan.start_index, plan.start_index + need);
        if (ZERORING_UNLIKELY(rc.stats_enabled())) {
          rc.stats_ref().spsc_on_reserve_ok();
          rc.stats_ref().spsc_on_commit(need);
        }
        return true;
      }
    }

    ZERORING_NODISCARD size_t try_push_stream(const T* values,
                                              size_t count) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                     std::is_nothrow_copy_constructible_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr ? raw_->ring_.try_push_bytes_stream_ring(values, count, cached_out_, reserve_active_) : 0u;
      } else if constexpr (!std::is_copy_constructible_v<T>) {
        (void)values;
        (void)count;
        return 0u;
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || reserve_active_ || values == nullptr || count == 0u)) {
          return 0u;
        }
        auto& rc = raw_->ring_;
        if (ZERORING_UNLIKELY(rc.is_closed_relaxed())) {
          if (ZERORING_UNLIKELY(rc.stats_enabled())) rc.stats_ref().spsc_on_reserve_fail();
          return 0u;
        }
        const uint32_t start_in = rc.core().load_in_acquire();
        size_t written = 0u;
        for (int pass = 0; pass < 2 && written < count; ++pass) {
          detail::SpscCoreBase::ReservePlan plan;
          // Reuse reserve-1 or full contiguous slice via SpscCoreBase:
          const uint32_t in = rc.core().load_in_acquire();
          const uint32_t cap = rc.capacity();
          const uint32_t rem_to_end = cap - (in & (cap - 1u));
          const size_t try_n = std::min<size_t>(count - written, rem_to_end);
          if (try_n == 0u) break;
          // Step down if partial space available.
          const uint32_t avail_used = in - cached_out_;
          uint32_t free_total = cap - avail_used;
          if (free_total < try_n) {
            cached_out_ = rc.core().load_out_acquire();
            free_total = cap - (in - cached_out_);
          }
          const uint32_t chunk = static_cast<uint32_t>(std::min<size_t>(try_n, free_total));
          if (chunk == 0u) break;
          if (!rc.core().plan_reserve(chunk, cached_out_, plan) || plan.wrapped) break;
          detail::CopyConstructRange(raw_->slot_ptr(plan.data_offset), values + written, chunk, [&]() noexcept {
            if (written > 0u) {
              const uint32_t cur_in = rc.core().load_in_acquire();
              rc.maybe_notify_publish(cur_in - static_cast<uint32_t>(written), cur_in);
              if (ZERORING_UNLIKELY(rc.stats_enabled())) {
                rc.stats_ref().spsc_on_reserve_ok();
                rc.stats_ref().spsc_on_commit(written);
              }
            }
          });
          rc.core().publish_commit(plan.start_index, chunk, false);
          written += chunk;
        }
        if (written == 0u) {
          if (ZERORING_UNLIKELY(rc.notify_watermark_mask() != 0u)) rc.notify_consumers();
          if (ZERORING_UNLIKELY(rc.stats_enabled())) rc.stats_ref().spsc_on_reserve_fail();
          return 0u;
        }
        rc.maybe_notify_publish(start_in, rc.core().load_in_acquire());
        if (ZERORING_UNLIKELY(rc.stats_enabled())) {
          rc.stats_ref().spsc_on_reserve_ok();
          rc.stats_ref().spsc_on_commit(written);
        }
        return written;
      }
    }

    ZERORING_NODISCARD size_t try_write_stream(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1u && std::is_trivially_copyable_v<T>,
                    "try_write_stream requires byte-like element type (std::byte, uint8_t, char)");
      return try_push_stream(static_cast<const T*>(src), bytes);
    }

    ZERORING_NODISCARD bool try_write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1u && std::is_trivially_copyable_v<T>,
                    "try_write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(src == nullptr || bytes == 0u)) return false;
      return try_push_batch(static_cast<const T*>(src), bytes);
    }

    bool write_bytes_for(const void* src, size_t bytes, std::chrono::nanoseconds timeout) noexcept {
      static_assert(sizeof(T) == 1u && std::is_trivially_copyable_v<T>,
                    "write_bytes_for requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(raw_ == nullptr || src == nullptr || bytes == 0u || reserve_active_ ||
                            bytes > static_cast<size_t>(raw_->ring_.capacity()))) {
        return false;
      }
      return raw_->ring_.notify_helper().template wait_space_for<bool>(
          timeout, [&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->ring_.is_closed(); }, &raw_->ring_.stats_ref());
    }

    void write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1u && std::is_trivially_copyable_v<T>,
                    "write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(raw_ == nullptr || src == nullptr || bytes == 0u || reserve_active_ ||
                            bytes > static_cast<size_t>(raw_->ring_.capacity()))) {
        return;
      }
      (void)raw_->ring_.notify_helper().template wait_space_forever<bool>(
          [&]() noexcept { return try_write_bytes(src, bytes); }, [&]() noexcept { return raw_->ring_.is_closed(); },
          &raw_->ring_.stats_ref());
    }

    template <typename Pod>
    ZERORING_NODISCARD bool try_write_pod(const Pod& pod) noexcept {
      static_assert(std::is_trivially_copyable_v<Pod>, "try_write_pod requires trivially copyable Pod");
      return try_write_bytes(&pod, sizeof(Pod));
    }

    void push(const T& value) { emplace(value); }
    void push(T&& value) { emplace(std::move(value)); }

    bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept { return flush_for(timeout); }
    bool flush_for(std::chrono::nanoseconds timeout) noexcept { return raw_ != nullptr && raw_->flush(timeout); }

   private:
    SpscRing* raw_{nullptr};
    uint32_t cached_out_{0};
    bool reserve_active_{false};
  };

  // ---------------------------------------------------------------------------
  // Consumer
  // ---------------------------------------------------------------------------
  class Consumer {
   public:
    explicit Consumer(const std::shared_ptr<SpscRing>& ring) noexcept
        : raw_(ring.get()),
          cached_in_(ring ? ring->ring_.core().load_in_acquire() : 0u),
          cached_last_(ring ? ring->ring_.core().load_last_relaxed() : 0u) {}

    explicit Consumer(SpscRing& ring) noexcept
        : raw_(&ring),
          cached_in_(ring.ring_.core().load_in_acquire()),
          cached_last_(ring.ring_.core().load_last_relaxed()) {}

    ~Consumer() = default;
    Consumer(const Consumer&) = delete;
    Consumer& operator=(const Consumer&) = delete;
    Consumer(Consumer&&) = delete;
    Consumer& operator=(Consumer&&) = delete;

    bool valid() const noexcept { return raw_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    Batch try_read() noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr)) return {};
      detail::SpscCoreBase::RawReadPlan plan;
      if (ZERORING_UNLIKELY(!raw_->ring_.try_read_raw(cached_in_, cached_last_, read_active_, plan))) {
        return {};
      }
      return Batch(raw_, &read_active_, plan.end_index, raw_->slot_ptr(plan.c0_off), plan.c0_size,
                   plan.c1_size != 0u ? raw_->slot_ptr(plan.c1_off) : nullptr, plan.c1_size);
    }

    Batch read() noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return {};
      return raw_->ring_.notify_helper().template wait_data_forever<Batch>(
          [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &raw_->ring_.stats_ref());
    }

    Batch read_for(std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return {};
      return raw_->ring_.notify_helper().template wait_data_for<Batch>(
          timeout, [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &raw_->ring_.stats_ref());
    }

    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return {};
      return raw_->ring_.notify_helper().template wait_data_until<Batch>(
          deadline, [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &raw_->ring_.stats_ref());
    }

    template <typename WakePred>
    Batch pop_batch_for(std::chrono::nanoseconds timeout, WakePred&& wake_pred) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return {};
      bool woke_by_pred = false;
      auto batch = raw_->ring_.notify_helper().template wait_data_for<Batch>(
          timeout, [&]() noexcept { return try_read(); },
          [&]() noexcept {
            if (is_drained_and_closed()) return true;
            if (static_cast<bool>(wake_pred())) {
              woke_by_pred = true;
              return true;
            }
            return false;
          },
          &raw_->ring_.stats_ref());
      if (!batch && woke_by_pred) {
        batch = try_read();
      }
      return batch;
    }

    ZERORING_NODISCARD bool try_pop(T& out) noexcept(ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> ||
                                                     std::is_nothrow_move_assignable_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr && raw_->ring_.try_pop_bytes_one_ring(&out, cached_in_, cached_last_, read_active_);
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return false;
        auto& rc = raw_->ring_;
        detail::SpscCore<T> typed(rc.capacity(), raw_->slot_ptr(0));
        // Non-trivial fallback: plan via SpscCoreBase directly to avoid constructing another SpscCore.
        detail::SpscCoreBase::RawReadPlan plan;
        if (ZERORING_UNLIKELY(!rc.core().plan_read_raw(cached_in_, cached_last_, plan))) {
          if (ZERORING_UNLIKELY(rc.stats_enabled())) rc.stats_ref().spsc_on_read_empty();
          return false;
        }
        T* elem = raw_->slot_ptr(plan.c0_off);
        const uint32_t cur = rc.core().load_out_acquire();
        const uint32_t new_out = (plan.c0_off == (cur & rc.core().mask())) ? (cur + 1u) : (rc.core().next_buffer(cur) + 1u);
        out = std::move(*elem);
        detail::DestroyOne(elem);
        rc.core().publish_release(new_out);
        if (ZERORING_UNLIKELY(rc.notify_helper().has_hooks())) rc.notify_producers();
        if (ZERORING_UNLIKELY(rc.stats_enabled())) {
          rc.stats_ref().spsc_on_read_ok(1u);
          rc.stats_ref().spsc_on_release();
        }
        return true;
      }
    }

    ZERORING_NODISCARD size_t try_pop_batch(T* out, size_t max_count) noexcept(
        ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr
                   ? raw_->ring_.try_pop_bytes_bulk_ring(out, max_count, cached_in_, cached_last_, read_active_)
                   : 0u;
      } else if constexpr (!std::is_move_assignable_v<T>) {
        (void)out;
        (void)max_count;
        return 0u;
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_ || out == nullptr || max_count == 0u)) return 0u;
        auto& rc = raw_->ring_;
        uint32_t src_off = 0u;
        uint32_t avail = 0u;
        uint32_t base_out = 0u;
        if (ZERORING_UNLIKELY(!rc.core().plan_pop_bulk(max_count, cached_in_, cached_last_, src_off, avail, base_out))) {
          if (ZERORING_UNLIKELY(rc.stats_enabled())) rc.stats_ref().spsc_on_read_empty();
          return 0u;
        }
        const size_t n = std::min<size_t>(max_count, static_cast<size_t>(avail));
        T* src_ptr = raw_->slot_ptr(src_off);
        size_t popped = 0u;
#if ZERORING_HAS_EXCEPTIONS
        if constexpr (std::is_nothrow_move_assignable_v<T>) {
          for (; popped < n; ++popped) {
            out[popped] = std::move(src_ptr[popped]);
            detail::DestroyOne(src_ptr + popped);
          }
        } else {
          try {
            for (; popped < n; ++popped) {
              out[popped] = std::move(src_ptr[popped]);
              detail::DestroyOne(src_ptr + popped);
            }
          } catch (...) {
            if (popped > 0u) {
              rc.core().publish_release(base_out + static_cast<uint32_t>(popped));
              if (ZERORING_UNLIKELY(rc.notify_helper().has_hooks())) rc.notify_producers();
            }
            throw;
          }
        }
#else
        for (; popped < n; ++popped) {
          out[popped] = std::move(src_ptr[popped]);
          detail::DestroyOne(src_ptr + popped);
        }
#endif
        rc.core().publish_release(base_out + static_cast<uint32_t>(n));
        if (ZERORING_UNLIKELY(rc.notify_helper().has_hooks())) rc.notify_producers();
        if (ZERORING_UNLIKELY(rc.stats_enabled())) {
          rc.stats_ref().spsc_on_read_ok(n);
          rc.stats_ref().spsc_on_release();
        }
        return n;
      }
    }

    ZERORING_NODISCARD size_t try_pop_stream(T* out, size_t max_count) noexcept(
        ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr
                   ? raw_->ring_.try_pop_bytes_stream_ring(out, max_count, cached_in_, cached_last_, read_active_)
                   : 0u;
      } else {
        size_t total = 0u;
        for (int pass = 0; pass < 2 && total < max_count; ++pass) {
          const size_t n = try_pop_batch(out + total, max_count - total);
          if (n == 0u) break;
          total += n;
        }
        return total;
      }
    }

    ZERORING_NODISCARD size_t try_read_stream(void* dst, size_t max_bytes) noexcept {
      static_assert(sizeof(T) == 1u && std::is_trivially_copyable_v<T>,
                    "try_read_stream requires byte-like element type (std::byte, uint8_t, char)");
      return try_pop_stream(static_cast<T*>(dst), max_bytes);
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept(
        ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return false;
      return raw_->ring_.notify_helper().template wait_data_for<bool>(
          timeout, [&]() noexcept(noexcept(try_pop(out))) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->ring_.stats_ref());
    }

    void pop(T& out) {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return;
      (void)raw_->ring_.notify_helper().template wait_data_forever<bool>(
          [&]() noexcept(noexcept(try_pop(out))) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->ring_.stats_ref());
    }

   private:
    bool is_drained_and_closed() const noexcept { return raw_->ring_.is_closed() && raw_->ring_.empty(); }

    SpscRing* raw_{nullptr};
    uint32_t cached_in_{0};
    uint32_t cached_last_{0};
    bool read_active_{false};
  };

  // ---------------------------------------------------------------------------
  // Factory & Lifecycle
  // ---------------------------------------------------------------------------
  static constexpr size_t StaticRequiredBytes(size_t capacity) noexcept {
    const size_t min_cap = capacity == 0 ? size_t{1} : capacity;
    return sizeof(T) * static_cast<size_t>(core::RoundUpPowOfTwo(static_cast<uint32_t>(min_cap)));
  }

  static size_t RequiredBufferBytes(const SpscOptions& options = SpscOptions{}) {
    return core::CheckedSizeMul(sizeof(T), detail::SpscRingCore::NormalizeCapacity(options.capacity),
                                "zeroring::SpscRing backing allocation exceeds size_t");
  }

  using SharedProducer = SharedHandle<SpscRing, Producer>;
  using SharedConsumer = SharedHandle<SpscRing, Consumer>;

  static std::shared_ptr<SpscRing> Create(const SpscOptions& options = SpscOptions{}) {
    return std::shared_ptr<SpscRing>(new SpscRing(options));
  }

  explicit SpscRing(const SpscOptions& options = SpscOptions{}) : ring_(options, sizeof(T), alignof(T)) {}

  ~SpscRing() noexcept {
    if constexpr (!std::is_trivially_destructible_v<T>) {
      ring_.core().destroy_remaining_raw(ring_.data(), sizeof(T), &detail::DestroyRangeVoid<T>);
    }
  }

  SpscRing(const SpscRing&) = delete;
  SpscRing& operator=(const SpscRing&) = delete;

  void close() noexcept { ring_.close(); }
  bool is_closed() const noexcept { return ring_.is_closed(); }
  bool empty() const noexcept { return ring_.empty(); }
  size_t readable() const noexcept { return ring_.readable(); }
  size_t capacity() const noexcept { return ring_.capacity(); }
  QueueStats stats() const noexcept { return ring_.stats(); }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { ring_.set_notify_hooks(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return ring_.notify_hooks(); }

  bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept { return ring_.flush(timeout); }

  void notify_consumers() noexcept { ring_.notify_consumers(); }
  void notify_producers() noexcept { ring_.notify_producers(); }
  void notify() noexcept { ring_.notify(); }

 private:
  ZERORING_TEST_HOOK_FRIEND
  friend Reservation;
  friend Batch;

  T* slot_ptr(uint32_t offset) const noexcept { return static_cast<T*>(ring_.data()) + offset; }
  T* spsc_slot(bool*, uint32_t offset) const noexcept { return slot_ptr(offset); }

  void on_spsc_commit(bool* producer_active, uint32_t start_index, uint32_t committable, bool wrapped) noexcept {
    ring_.on_spsc_commit(producer_active, start_index, committable, wrapped);
  }
  void on_spsc_cancel(bool* producer_active) noexcept { ring_.on_spsc_cancel(producer_active); }
  void on_spsc_batch_release(uint32_t end_index) noexcept { ring_.on_spsc_batch_release(end_index); }

  detail::SpscRingCore ring_;
};

using ByteSpscRing = SpscRing<std::byte>;

}  // namespace zeroring

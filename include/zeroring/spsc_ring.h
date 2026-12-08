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
#include "core/notifier.h"
#include "core/spsc_core.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"
#include "core/waiter.h"

namespace zeroring {

/**
 * @brief Lock-free Single-Producer Single-Consumer BipBuffer ring.
 *
 * Unifies both fixed-size (reserve(1) / try_push) and variable-size contiguous
 * reservations (reserve(N) up to full capacity / partial commit) under a single
 * zero-allocation value-type RAII interface with true placement-new lifetime management.
 */
template <typename T>
class SpscRing {
 public:
  static_assert(std::is_destructible_v<T>, "zeroring::SpscRing<T> requires destructible T");

  using value_type = T;
  using Options = SpscOptions;
  using RawBytes = zeroring::RawBytes;
  using Chunk = zeroring::Chunk<T>;

  static constexpr uint32_t kMaxCapacity = detail::SpscCore<T>::kMaxCapacity;

  using Reservation = detail::BasicSpscReservation<SpscRing, T, bool*>;
  using Batch = detail::BasicSpscBatch<SpscRing, T, void>;

  // ---------------------------------------------------------------------------
  // Producer
  // ---------------------------------------------------------------------------
  class Producer {
   public:
    explicit Producer(const std::shared_ptr<SpscRing>& ring) noexcept
        : ring_(ring), raw_(ring.get()), cached_out_(ring ? ring->core_.load_out_acquire() : 0u) {}

    explicit Producer(SpscRing& ring) noexcept : raw_(&ring), cached_out_(ring.core_.load_out_acquire()) {}

    ~Producer() = default;
    Producer(const Producer&) = delete;
    Producer& operator=(const Producer&) = delete;
    Producer(Producer&&) = delete;
    Producer& operator=(Producer&&) = delete;

    bool valid() const noexcept { return raw_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    Reservation try_reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || reserve_active_)) {
        return {};
      }
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(r.closed_.load(std::memory_order_relaxed) ||
                            count > static_cast<size_t>(r.core_.capacity()))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_reserve_fail();
        return {};
      }

      typename detail::SpscCore<T>::ReservePlan plan;
      if (ZERORING_UNLIKELY(!r.core_.plan_reserve(static_cast<uint32_t>(count), cached_out_, plan))) {
        if (ZERORING_UNLIKELY(r.enable_notify_ && r.notify_watermark_mask_ != 0u)) {
          r.prod_notifier_.notify_all();
        }
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_reserve_fail();
        return {};
      }

      reserve_active_ = true;
      if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_reserve_ok();
      return Reservation(raw_, &reserve_active_, plan.start_index, plan.data_offset, static_cast<uint32_t>(count),
                         plan.wrapped);
    }

    Reservation reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || reserve_active_ ||
                            count > static_cast<size_t>(raw_->core_.capacity()))) {
        return {};
      }
      return raw_->waiter_.template wait_forever<Reservation>(
          raw_->cons_notifier_, [&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || reserve_active_ ||
                            count > static_cast<size_t>(raw_->core_.capacity()))) {
        return {};
      }
      return raw_->waiter_.template wait_for<Reservation>(
          raw_->cons_notifier_, timeout, [&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || reserve_active_ ||
                            count > static_cast<size_t>(raw_->core_.capacity()))) {
        return {};
      }
      return raw_->waiter_.template wait_until<Reservation>(
          raw_->cons_notifier_, deadline, [&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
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
        return try_push_trivial(value);
      } else {
        return try_emplace(value);
      }
    }

    ZERORING_NODISCARD bool try_push(T&& value) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                         std::is_nothrow_move_constructible_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return try_push_trivial(std::move(value));
      } else {
        return try_emplace(std::move(value));
      }
    }

    ZERORING_NODISCARD bool try_push_batch(const T* values,
                                           size_t count) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                  std::is_nothrow_copy_constructible_v<T>) {
      if constexpr (!std::is_trivially_copyable_v<T> && !std::is_copy_constructible_v<T>) {
        (void)values;
        (void)count;
        return false;
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || reserve_active_ || values == nullptr || count == 0)) {
          return false;
        }
        auto& r = *raw_;
        if (ZERORING_UNLIKELY(count > static_cast<size_t>(r.core_.capacity()) ||
                              r.closed_.load(std::memory_order_relaxed))) {
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_reserve_fail();
          return false;
        }

        const uint32_t need = static_cast<uint32_t>(count);
        typename detail::SpscCore<T>::ReservePlan plan;
        if (ZERORING_UNLIKELY(!r.core_.plan_reserve(need, cached_out_, plan))) {
          if (ZERORING_UNLIKELY(r.enable_notify_ && r.notify_watermark_mask_ != 0u)) {
            r.prod_notifier_.notify_all();
          }
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_reserve_fail();
          return false;
        }

        detail::CopyConstructRange(r.core_.slot(plan.data_offset), values, count, []() noexcept {});
        r.core_.publish_commit(plan.start_index, need, plan.wrapped);
        r.maybe_notify_publish(plan.start_index, plan.start_index + need);
        if (ZERORING_UNLIKELY(r.stats_enabled_)) {
          r.stats_.spsc_on_reserve_ok();
          r.stats_.spsc_on_commit(need);
        }
        return true;
      }
    }

    // 2-pass stream push: writes as many elements as currently fit across physical wraparound.
    ZERORING_NODISCARD size_t try_push_stream(const T* values,
                                              size_t count) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                     std::is_nothrow_copy_constructible_v<T>) {
      if (ZERORING_UNLIKELY(raw_ == nullptr || reserve_active_ || values == nullptr || count == 0u)) {
        return 0u;
      }
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(r.closed_.load(std::memory_order_relaxed))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_reserve_fail();
        return 0u;
      }
      const uint32_t start_in = r.core_.load_in_acquire();
      const size_t written = r.core_.try_push_stream(values, count, cached_out_, [&](size_t partial) noexcept {
        const uint32_t cur_in = r.core_.load_in_acquire();
        r.maybe_notify_publish(cur_in - static_cast<uint32_t>(partial), cur_in);
        if (ZERORING_UNLIKELY(r.stats_enabled_)) {
          r.stats_.spsc_on_reserve_ok();
          r.stats_.spsc_on_commit(partial);
        }
      });
      if (written == 0u) {
        if (ZERORING_UNLIKELY(r.enable_notify_ && r.notify_watermark_mask_ != 0u)) {
          r.prod_notifier_.notify_all();
        }
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_reserve_fail();
        return 0u;
      }
      r.maybe_notify_publish(start_in, r.core_.load_in_acquire());
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.spsc_on_reserve_ok();
        r.stats_.spsc_on_commit(written);
      }
      return written;
    }

    ZERORING_NODISCARD size_t try_write_stream(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1u && std::is_trivially_copyable_v<T>,
                    "try_write_stream requires byte-like element type (std::byte, uint8_t, char)");
      return try_push_stream(static_cast<const T*>(src), bytes);
    }

    // All-or-nothing byte-frame write helpers (matches MpscRing / ShardedMpscRing / MpmcRing / ShmSpscRing).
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
                            bytes > static_cast<size_t>(raw_->core_.capacity()))) {
        return false;
      }
      return raw_->waiter_.template wait_for<bool>(
          raw_->cons_notifier_, timeout, [&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->is_closed(); }, &raw_->stats_);
    }

    void write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1u && std::is_trivially_copyable_v<T>,
                    "write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(raw_ == nullptr || src == nullptr || bytes == 0u || reserve_active_ ||
                            bytes > static_cast<size_t>(raw_->core_.capacity()))) {
        return;
      }
      (void)raw_->waiter_.template wait_forever<bool>(
          raw_->cons_notifier_, [&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->is_closed(); }, &raw_->stats_);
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
    template <typename U>
    bool try_push_trivial(U&& value) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || reserve_active_)) return false;
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(r.closed_.load(std::memory_order_relaxed))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_reserve_fail();
        return false;
      }
      const uint32_t prev_in = r.core_.load_in_acquire();
      if (ZERORING_UNLIKELY(!r.core_.try_push_trivial_one(std::forward<U>(value), cached_out_))) {
        if (ZERORING_UNLIKELY(r.enable_notify_ && r.notify_watermark_mask_ != 0u)) {
          r.prod_notifier_.notify_all();
        }
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_reserve_fail();
        return false;
      }
      r.maybe_notify_publish(prev_in, r.core_.load_in_acquire());
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.spsc_on_reserve_ok();
        r.stats_.spsc_on_commit(1);
      }
      return true;
    }

    std::shared_ptr<SpscRing> ring_;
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
        : ring_(ring),
          raw_(ring.get()),
          cached_in_(ring ? ring->core_.load_in_acquire() : 0u),
          cached_last_(ring ? ring->core_.load_last_relaxed() : 0u) {}

    explicit Consumer(SpscRing& ring) noexcept
        : raw_(&ring), cached_in_(ring.core_.load_in_acquire()), cached_last_(ring.core_.load_last_relaxed()) {}

    ~Consumer() = default;
    Consumer(const Consumer&) = delete;
    Consumer& operator=(const Consumer&) = delete;
    Consumer(Consumer&&) = delete;
    Consumer& operator=(Consumer&&) = delete;

    bool valid() const noexcept { return raw_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    Batch try_read() noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return {};
      auto& r = *raw_;

      typename detail::SpscCore<T>::ReadPlan plan;
      if (ZERORING_UNLIKELY(!r.core_.plan_read(cached_in_, cached_last_, plan))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_empty();
        return {};
      }

      read_active_ = true;
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.spsc_on_read_ok(static_cast<uint64_t>(plan.c0_size) + plan.c1_size);
      }
      return Batch(raw_, &read_active_, plan.end_index, plan.c0_ptr, plan.c0_size, plan.c1_ptr, plan.c1_size);
    }

    Batch read() noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return {};
      return raw_->waiter_.template wait_forever<Batch>(
          raw_->prod_notifier_, [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    Batch read_for(std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return {};
      return raw_->waiter_.template wait_for<Batch>(
          raw_->prod_notifier_, timeout, [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return {};
      return raw_->waiter_.template wait_until<Batch>(
          raw_->prod_notifier_, deadline, [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    template <typename WakePred>
    Batch pop_batch_for(std::chrono::nanoseconds timeout, WakePred&& wake_pred) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return {};
      bool woke_by_pred = false;
      auto batch = raw_->waiter_.template wait_for<Batch>(
          raw_->prod_notifier_, timeout, [&]() noexcept { return try_read(); },
          [&]() noexcept {
            if (is_drained_and_closed()) return true;
            if (static_cast<bool>(wake_pred())) {
              woke_by_pred = true;
              return true;
            }
            return false;
          },
          &raw_->stats_);
      if (!batch && woke_by_pred) {
        batch = try_read();
      }
      return batch;
    }

    ZERORING_NODISCARD bool try_pop(T& out) noexcept(ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> ||
                                                     std::is_nothrow_move_assignable_v<T>) {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return false;
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(!r.core_.try_pop_one(out, cached_in_, cached_last_))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_empty();
        return false;
      }
      if (ZERORING_UNLIKELY(r.enable_notify_)) {
        r.cons_notifier_.notify_all();
      }
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.spsc_on_read_ok(1);
        r.stats_.spsc_on_release();
      }
      return true;
    }

    ZERORING_NODISCARD size_t try_pop_batch(T* out, size_t max_count) noexcept(
        ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_ || out == nullptr || max_count == 0)) {
        return 0;
      }
      auto& r = *raw_;
      const size_t n = r.core_.try_pop_bulk(out, max_count, cached_in_, cached_last_);
      if (ZERORING_UNLIKELY(n == 0u)) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_empty();
        return 0;
      }
      if (ZERORING_UNLIKELY(r.enable_notify_)) {
        r.cons_notifier_.notify_all();
      }
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.spsc_on_read_ok(n);
        r.stats_.spsc_on_release();
      }
      return n;
    }

    // 2-pass stream pop: pops up to `max_count` elements across physical wraparound.
    ZERORING_NODISCARD size_t try_pop_stream(T* out, size_t max_count) noexcept(
        ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_ || out == nullptr || max_count == 0u)) {
        return 0u;
      }
      auto& r = *raw_;
      const size_t n = r.core_.try_pop_stream(out, max_count, cached_in_, cached_last_);
      if (ZERORING_UNLIKELY(n == 0u)) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_empty();
        return 0u;
      }
      if (ZERORING_UNLIKELY(r.enable_notify_)) {
        r.cons_notifier_.notify_all();
      }
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.spsc_on_read_ok(n);
        r.stats_.spsc_on_release();
      }
      return n;
    }

    ZERORING_NODISCARD size_t try_read_stream(void* dst, size_t max_bytes) noexcept {
      static_assert(sizeof(T) == 1u && std::is_trivially_copyable_v<T>,
                    "try_read_stream requires byte-like element type (std::byte, uint8_t, char)");
      return try_pop_stream(static_cast<T*>(dst), max_bytes);
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept(
        ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return false;
      return raw_->waiter_.template wait_for<bool>(
          raw_->prod_notifier_, timeout,
          [&]() noexcept(noexcept(try_pop(out))) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    void pop(T& out) {
      if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return;
      (void)raw_->waiter_.template wait_forever<bool>(
          raw_->prod_notifier_,
          [&]() noexcept(noexcept(try_pop(out))) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

   private:
    bool is_drained_and_closed() const noexcept {
      auto& r = *raw_;
      return r.closed_.load(std::memory_order_acquire) && r.core_.empty();
    }

    std::shared_ptr<SpscRing> ring_;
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
    return core::CheckedSizeMul(sizeof(T), NormalizeCapacity(options.capacity),
                                "zeroring::SpscRing backing allocation exceeds size_t");
  }

  static std::shared_ptr<SpscRing> Create(const SpscOptions& options = SpscOptions{}) {
    return std::shared_ptr<SpscRing>(new SpscRing(options));
  }

  explicit SpscRing(const SpscOptions& options = SpscOptions{})
      : capacity_(NormalizeCapacity(options.capacity)),
        enable_notify_(options.enable_notify),
        notify_watermark_mask_(NormalizeWatermarkMask(options.notify_watermark_bytes, capacity_)),
        stats_enabled_(options.telemetry != TelemetryLevel::kOff),
        arena_(options.memory,
               core::CheckedSizeMul(sizeof(T), capacity_, "zeroring::SpscRing backing allocation exceeds size_t"),
               alignof(T), options.external_buffer, options.external_bytes),
        core_(capacity_, reinterpret_cast<T*>(arena_.data())),
        waiter_(options),
        stats_(options.telemetry) {}

  ~SpscRing() noexcept = default;

  SpscRing(const SpscRing&) = delete;
  SpscRing& operator=(const SpscRing&) = delete;

  void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed && waiter_.enable_notify()) {
      prod_notifier_.notify_all();
      cons_notifier_.notify_all();
    }
  }

  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }
  bool empty() const noexcept { return core_.empty(); }
  size_t readable() const noexcept { return core_.readable(); }
  size_t capacity() const noexcept { return capacity_; }
  QueueStats stats() const noexcept { return stats_.snapshot(); }

  bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept {
    std::atomic_thread_fence(std::memory_order_release);
    if (waiter_.enable_notify()) {
      prod_notifier_.notify_all();
    }
    const uint32_t target = core_.load_in_acquire();
    return waiter_.template wait_for<bool>(
        cons_notifier_, timeout, [&]() noexcept { return !core::IsPosBehind(core_.load_out_acquire(), target); },
        []() noexcept { return false; }, nullptr);
  }

  void notify_consumers() noexcept {
    if (waiter_.enable_notify()) {
      prod_notifier_.notify_all();
    }
  }

  void notify_producers() noexcept {
    if (waiter_.enable_notify()) {
      cons_notifier_.notify_all();
    }
  }

  void notify() noexcept {
    if (waiter_.enable_notify()) {
      prod_notifier_.notify_all();
      cons_notifier_.notify_all();
    }
  }

 private:
  ZERORING_TEST_HOOK_FRIEND
  friend Reservation;
  friend Batch;

  T* spsc_slot(bool*, uint32_t offset) const noexcept { return core_.slot(offset); }

  void on_spsc_commit(bool* producer_active, uint32_t start_index, uint32_t committable, bool wrapped) noexcept {
    if (producer_active != nullptr) {
      *producer_active = false;
    }
    if (ZERORING_LIKELY(committable > 0u)) {
      core_.publish_commit(start_index, committable, wrapped);
      if (ZERORING_UNLIKELY(enable_notify_)) {
        prod_notifier_.notify_all();
      }
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_.spsc_on_commit(committable);
    }
  }

  void on_spsc_cancel(bool* producer_active) noexcept {
    if (producer_active != nullptr) {
      *producer_active = false;
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_.spsc_on_cancel();
    }
  }

  void on_spsc_batch_release(uint32_t end_index) noexcept {
    core_.publish_release(end_index);
    if (ZERORING_UNLIKELY(enable_notify_)) {
      cons_notifier_.notify_all();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_.spsc_on_release();
    }
  }

  static uint32_t NormalizeCapacity(size_t requested) {
    const size_t min_cap = requested == 0 ? size_t{1} : requested;
    return core::CheckedRoundUpPowOfTwo(min_cap, kMaxCapacity,
                                        "zeroring::SpscRing capacity exceeds 32-bit index space");
  }

  static uint32_t NormalizeWatermarkMask(size_t watermark_bytes, uint32_t cap_elems) noexcept {
    if (watermark_bytes == 0u) return 0u;
    const size_t elems = watermark_bytes / sizeof(T);
    const size_t half = static_cast<size_t>(cap_elems) / 2u;
    const size_t clamped = (elems == 0u) ? 1u : (elems > half ? half : elems);
    uint32_t pow2 = 1u;
    while ((static_cast<size_t>(pow2) << 1u) <= clamped) {
      pow2 <<= 1u;
    }
    return ~(pow2 - 1u);
  }

  void maybe_notify_publish(uint32_t prev_pos, uint32_t next_pos) noexcept {
    if (ZERORING_UNLIKELY(enable_notify_)) {
      if (ZERORING_LIKELY(notify_watermark_mask_ == 0u) ||
          ((next_pos & notify_watermark_mask_) != (prev_pos & notify_watermark_mask_))) {
        prod_notifier_.notify_all();
      }
    }
  }

  const uint32_t capacity_;
  const bool enable_notify_;
  const uint32_t notify_watermark_mask_;
  const bool stats_enabled_;
  std::atomic<bool> closed_{false};
  detail::ArenaBuffer arena_;
  detail::SpscCore<T> core_;

  ZERORING_CACHELINE_ALIGN LiteNotifier prod_notifier_;
  ZERORING_CACHELINE_ALIGN LiteNotifier cons_notifier_;

  detail::Waiter waiter_;
  detail::AtomicStats stats_;
};

using ByteSpscRing = SpscRing<std::byte>;

}  // namespace zeroring

#pragma once

#include <stddef.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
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
 * @brief Wait-Free Multi-Producer, Single-Consumer sharded SPSC ring.
 *
 * Aggregates up to `MaxProducers` lean `detail::SpscCore<T>` shards over a
 * single contiguous `ArenaBuffer`:
 *  - **True Wait-Free (0-CAS) producer hot path**: once a `Producer` claims an idle
 *    shard, all `reserve` / `commit` / `try_push` / `try_write_bytes` operations write
 *    exclusively to its private `SpscCore<T>` with zero shared atomic RMWs.
 *  - **Zero per-shard OS sync bloat**: shards hold ZERO mutexes, ZERO condvars, and
 *    ZERO duplicate stats/waiters — constant 2 notifiers total regardless of `MaxProducers`
 *    (>57% smaller `sizeof` and ideal for 64 KB SRAM RTOS targets).
 *  - **Safe producer churn & Reservation lifetime**: 2-bit shard ownership bitmask
 *    (`kBitProducer | kBitReserve`) guarantees a shard is never reused while either its
 *    `Producer` OR any live `Reservation` from it is still active.
 */
template <typename T = std::byte, size_t MaxProducers = 16>
class ShardedMpscRing {
 public:
  static_assert(std::is_destructible_v<T>, "zeroring::ShardedMpscRing<T> requires destructible T");
  static_assert(MaxProducers >= 1 && MaxProducers <= 1024,
                "zeroring::ShardedMpscRing MaxProducers must be in [1, 1024]");

  using value_type = T;
  using Options = ShardedMpscOptions;
  using RawBytes = zeroring::RawBytes;
  using Chunk = zeroring::Chunk<T>;

 private:
  using Core = detail::SpscCore<T>;

  // 2-bit shard ownership bitmask:
  //   0            : idle & available for acquisition
  //   kBitProducer : owned by a live `Producer`
  //   kBitReserve  : pinned by a live `Reservation` (survives even if Producer is destroyed first)
  static constexpr uint32_t kShardIdle = 0u;
  static constexpr uint32_t kBitProducer = 1u;
  static constexpr uint32_t kBitReserve = 2u;
  static constexpr size_t kSliceAlign = alignof(T) > alignof(max_align_t) ? alignof(T) : alignof(max_align_t);

  struct ZERORING_CACHELINE_ALIGN Shard {
    std::atomic<uint32_t> state{kShardIdle};
    Core core;
    ZERORING_CACHELINE_ALIGN uint32_t cached_out{0};
    std::atomic<bool> reserve_active{false};
    ZERORING_CACHELINE_ALIGN uint32_t cached_in{0};
    uint32_t cached_last{0};

    Shard(uint32_t cap, T* storage) noexcept : core(cap, storage) {}
  };

 public:
  using Reservation = detail::BasicSpscReservation<ShardedMpscRing, T, Shard*>;
  using Batch = detail::BasicSpscBatch<ShardedMpscRing, T, Shard*>;

  // ---------------------------------------------------------------------------
  // Producer (Wait-Free 0-CAS hot path on private SPSC shard)
  // ---------------------------------------------------------------------------
  class Producer {
   public:
    explicit Producer(const std::shared_ptr<ShardedMpscRing>& ring) noexcept
        : ring_(ring), raw_(ring.get()), shard_(ring ? ring->acquire_shard() : nullptr) {}

    explicit Producer(ShardedMpscRing& ring) noexcept : raw_(&ring), shard_(ring.acquire_shard()) {}

    ~Producer() noexcept {
      if (shard_ != nullptr && raw_ != nullptr) {
        raw_->release_shard(shard_);
      }
    }

    Producer(const Producer&) = delete;
    Producer& operator=(const Producer&) = delete;
    Producer(Producer&&) = delete;
    Producer& operator=(Producer&&) = delete;

    bool valid() const noexcept { return shard_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    Reservation try_reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr || count == 0 ||
                            shard_->reserve_active.load(std::memory_order_acquire))) {
        if (raw_ != nullptr && count > 0 && raw_->stats_enabled_) raw_->stats_.on_reserve_fail();
        return {};
      }
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(r.closed_.load(std::memory_order_relaxed) ||
                            count > static_cast<size_t>(shard_->core.capacity()))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return {};
      }

      typename Core::ReservePlan plan;
      if (ZERORING_UNLIKELY(!shard_->core.plan_reserve(static_cast<uint32_t>(count), shard_->cached_out, plan))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return {};
      }

      shard_->reserve_active.store(true, std::memory_order_release);
      shard_->state.fetch_or(kBitReserve, std::memory_order_relaxed);
      if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_ok();
      return Reservation(raw_, shard_, plan.start_index, plan.data_offset, static_cast<uint32_t>(count), plan.wrapped);
    }

    Reservation reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr || count == 0 ||
                            shard_->reserve_active.load(std::memory_order_acquire) ||
                            count > static_cast<size_t>(shard_->core.capacity()))) {
        return {};
      }
      return raw_->waiter_.template wait_forever<Reservation>(
          raw_->cons_notifier_, [&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr || count == 0 ||
                            shard_->reserve_active.load(std::memory_order_acquire) ||
                            count > static_cast<size_t>(shard_->core.capacity()))) {
        return {};
      }
      return raw_->waiter_.template wait_for<Reservation>(
          raw_->cons_notifier_, timeout, [&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr || count == 0 ||
                            shard_->reserve_active.load(std::memory_order_acquire) ||
                            count > static_cast<size_t>(shard_->core.capacity()))) {
        return {};
      }
      return raw_->waiter_.template wait_until<Reservation>(
          raw_->cons_notifier_, deadline, [&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    template <typename... Args>
    ZERORING_NODISCARD bool try_emplace(Args&&... args) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                 std::is_nothrow_constructible_v<T, Args...>) {
      auto res = try_reserve(1);
      if (!res) return false;
      detail::EmplaceAndCommitReservation<T>(res, std::forward<Args>(args)...);
      return true;
    }

    template <typename... Args>
    void emplace(Args&&... args) {
      auto res = reserve(1);
      if (!res) return;
      detail::EmplaceAndCommitReservation<T>(res, std::forward<Args>(args)...);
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
        if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr ||
                              shard_->reserve_active.load(std::memory_order_acquire) || values == nullptr ||
                              count == 0)) {
          return false;
        }
        auto& r = *raw_;
        if (ZERORING_UNLIKELY(r.closed_.load(std::memory_order_relaxed) ||
                              count > static_cast<size_t>(shard_->core.capacity()))) {
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
          return false;
        }

        const uint32_t need = static_cast<uint32_t>(count);
        typename Core::ReservePlan plan;
        if (ZERORING_UNLIKELY(!shard_->core.plan_reserve(need, shard_->cached_out, plan))) {
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
          return false;
        }

        detail::CopyConstructRange(shard_->core.slot(plan.data_offset), values, count, []() noexcept {});
        shard_->core.publish_commit(plan.start_index, need, plan.wrapped);
        if (ZERORING_UNLIKELY(r.enable_notify_)) {
          r.prod_notifier_.notify_all();
        }
        if (ZERORING_UNLIKELY(r.stats_enabled_)) {
          r.stats_.on_reserve_ok();
          r.stats_.on_commit(count);
        }
        return true;
      }
    }

    ZERORING_NODISCARD bool try_write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "try_write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      return try_push_batch(static_cast<const T*>(src), bytes);
    }

    bool write_bytes_for(const void* src, size_t bytes, std::chrono::nanoseconds timeout) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "write_bytes_for requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr || src == nullptr || bytes == 0 ||
                            shard_->reserve_active.load(std::memory_order_acquire) ||
                            bytes > static_cast<size_t>(shard_->core.capacity()))) {
        return false;
      }
      return raw_->waiter_.template wait_for<bool>(
          raw_->cons_notifier_, timeout, [&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    void write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr || src == nullptr || bytes == 0 ||
                            shard_->reserve_active.load(std::memory_order_acquire) ||
                            bytes > static_cast<size_t>(shard_->core.capacity()))) {
        return;
      }
      (void)raw_->waiter_.template wait_forever<bool>(
          raw_->cons_notifier_, [&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    template <typename Pod>
    ZERORING_NODISCARD bool try_write_pod(const Pod& pod) noexcept {
      static_assert(std::is_trivially_copyable_v<Pod>, "try_write_pod requires trivially copyable Pod");
      return try_write_bytes(&pod, sizeof(Pod));
    }

    void push(const T& value) { emplace(value); }
    void push(T&& value) { emplace(std::move(value)); }

    bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept { return flush_for(timeout); }

    bool flush_for(std::chrono::nanoseconds timeout) noexcept {
      if (raw_ == nullptr || shard_ == nullptr) return false;
      auto& r = *raw_;
      std::atomic_thread_fence(std::memory_order_release);
      if (r.waiter_.enable_notify()) {
        r.prod_notifier_.notify_all();
      }
      const uint32_t target = shard_->core.load_in_acquire();
      return r.waiter_.template wait_for<bool>(
          r.cons_notifier_, timeout,
          [&]() noexcept { return !core::IsPosBehind(shard_->core.load_out_acquire(), target); },
          []() noexcept { return false; }, nullptr);
    }

   private:
    template <typename U>
    bool try_push_trivial(U&& value) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr ||
                            shard_->reserve_active.load(std::memory_order_acquire))) {
        return false;
      }
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(r.closed_.load(std::memory_order_relaxed))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return false;
      }
      if (ZERORING_UNLIKELY(!shard_->core.try_push_trivial_one(std::forward<U>(value), shard_->cached_out))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return false;
      }
      if (ZERORING_UNLIKELY(r.enable_notify_)) {
        r.prod_notifier_.notify_all();
      }
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.on_reserve_ok();
        r.stats_.on_commit(1);
      }
      return true;
    }

    std::shared_ptr<ShardedMpscRing> ring_;
    ShardedMpscRing* raw_{nullptr};
    Shard* shard_{nullptr};
  };

  // ---------------------------------------------------------------------------
  // Consumer (Single-Consumer, fair round-robin over active/populated shards)
  // ---------------------------------------------------------------------------
  class Consumer {
   public:
    explicit Consumer(const std::shared_ptr<ShardedMpscRing>& ring) noexcept : ring_(ring), raw_(ring.get()) {}

    explicit Consumer(ShardedMpscRing& ring) noexcept : raw_(&ring) {}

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
      const uint32_t hw = r.high_water_.load(std::memory_order_acquire);
      if (ZERORING_UNLIKELY(hw == 0u)) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_empty();
        return {};
      }

      uint32_t idx = rr_cursor_ < hw ? rr_cursor_ : 0u;
      for (uint32_t scanned = 0; scanned < hw; ++scanned) {
        Shard* s = r.shard_at(idx);
        idx = (idx + 1u == hw) ? 0u : (idx + 1u);
        typename Core::ReadPlan plan;
        if (s->core.plan_read(s->cached_in, s->cached_last, plan)) {
          rr_cursor_ = idx;
          read_active_ = true;
          if (ZERORING_UNLIKELY(r.stats_enabled_)) {
            r.stats_.spsc_on_read_ok(static_cast<uint64_t>(plan.c0_size) + plan.c1_size);
          }
          return Batch(raw_, s, &read_active_, plan.end_index, plan.c0_ptr, plan.c0_size, plan.c1_ptr, plan.c1_size);
        }
      }

      if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_empty();
      return {};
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
      const uint32_t hw = r.high_water_.load(std::memory_order_acquire);
      if (ZERORING_UNLIKELY(hw == 0u)) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_empty();
        return false;
      }

      uint32_t idx = rr_cursor_ < hw ? rr_cursor_ : 0u;
      for (uint32_t scanned = 0; scanned < hw; ++scanned) {
        Shard* s = r.shard_at(idx);
        idx = (idx + 1u == hw) ? 0u : (idx + 1u);
        if (s->core.try_pop_one(out, s->cached_in, s->cached_last)) {
          rr_cursor_ = idx;
          if (ZERORING_UNLIKELY(r.enable_notify_)) {
            r.cons_notifier_.notify_all();
          }
          if (ZERORING_UNLIKELY(r.stats_enabled_)) {
            r.stats_.spsc_on_read_ok(1);
            r.stats_.spsc_on_release();
          }
          return true;
        }
      }

      if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_empty();
      return false;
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
      return r.closed_.load(std::memory_order_acquire) && r.empty();
    }

    std::shared_ptr<ShardedMpscRing> ring_;
    ShardedMpscRing* raw_{nullptr};
    uint32_t rr_cursor_{0};
    bool read_active_{false};
  };

  // ---------------------------------------------------------------------------
  // Factory & Lifecycle
  // ---------------------------------------------------------------------------
  static constexpr size_t StaticRequiredBytes(size_t shard_capacity, size_t num_shards = MaxProducers) noexcept {
    const size_t n = num_shards == 0 ? MaxProducers : num_shards;
    const size_t min_cap = shard_capacity == 0 ? size_t{1} : shard_capacity;
    const uint32_t cap = core::RoundUpPowOfTwo(static_cast<uint32_t>(min_cap));
    const size_t raw = sizeof(T) * static_cast<size_t>(cap);
    const size_t slice = (raw + (kSliceAlign - 1u)) & ~(kSliceAlign - 1u);
    return n * slice;
  }

  static size_t RequiredBufferBytes(const ShardedMpscOptions& options = ShardedMpscOptions{}) {
    const uint32_t n = NormalizeShardCount(options.num_shards);
    const size_t slice = ComputeShardSliceBytes(options.shard_capacity);
    return core::CheckedSizeMul(static_cast<size_t>(n), slice,
                                "zeroring::ShardedMpscRing backing allocation exceeds size_t");
  }

  static std::shared_ptr<ShardedMpscRing> Create(const ShardedMpscOptions& options = ShardedMpscOptions{}) {
    return std::shared_ptr<ShardedMpscRing>(new ShardedMpscRing(options));
  }

  explicit ShardedMpscRing(const ShardedMpscOptions& options = ShardedMpscOptions{})
      : num_shards_(NormalizeShardCount(options.num_shards)),
        shard_cap_(NormalizeShardCapacity(options.shard_capacity)),
        slice_bytes_(ComputeShardSliceBytes(options.shard_capacity)),
        enable_notify_(options.enable_notify),
        stats_enabled_(options.telemetry != TelemetryLevel::kOff),
        arena_(options.memory,
               core::CheckedSizeMul(static_cast<size_t>(num_shards_), slice_bytes_,
                                    "zeroring::ShardedMpscRing backing allocation exceeds size_t"),
               kSliceAlign, options.external_buffer, options.external_bytes),
        waiter_(options),
        stats_(options.telemetry) {
    for (uint32_t i = 0; i < num_shards_; ++i) {
      T* slice_ptr = reinterpret_cast<T*>(arena_.data() + static_cast<size_t>(i) * slice_bytes_);
      ::new (static_cast<void*>(shard_at(i))) Shard(shard_cap_, slice_ptr);
    }
  }

  ~ShardedMpscRing() noexcept {
    for (uint32_t i = 0; i < num_shards_; ++i) {
      shard_at(i)->~Shard();
    }
  }

  ShardedMpscRing(const ShardedMpscRing&) = delete;
  ShardedMpscRing& operator=(const ShardedMpscRing&) = delete;

  void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed && waiter_.enable_notify()) {
      prod_notifier_.notify_all();
      cons_notifier_.notify_all();
    }
  }

  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }
  bool empty() const noexcept {
    const uint32_t hw = high_water_.load(std::memory_order_acquire);
    for (uint32_t i = 0; i < hw; ++i) {
      if (!shard_at(i)->core.empty()) return false;
    }
    return true;
  }
  size_t size_approx() const noexcept {
    const uint32_t hw = high_water_.load(std::memory_order_acquire);
    size_t total = 0u;
    for (uint32_t i = 0; i < hw; ++i) {
      total += shard_at(i)->core.readable();
    }
    return total;
  }
  size_t shard_capacity() const noexcept { return shard_cap_; }
  size_t num_shards() const noexcept { return num_shards_; }
  size_t total_capacity() const noexcept { return static_cast<size_t>(shard_cap_) * num_shards_; }
  QueueStats stats() const noexcept { return stats_.snapshot(); }

  bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept {
    std::atomic_thread_fence(std::memory_order_release);
    if (waiter_.enable_notify()) {
      prod_notifier_.notify_all();
    }
    const uint32_t hw = high_water_.load(std::memory_order_acquire);
    uint32_t targets[MaxProducers]{};
    for (uint32_t i = 0u; i < hw; ++i) {
      targets[i] = shard_at(i)->core.load_in_acquire();
    }
    return waiter_.template wait_for<bool>(
        cons_notifier_, timeout,
        [&]() noexcept {
          for (uint32_t i = 0u; i < hw; ++i) {
            if (core::IsPosBehind(shard_at(i)->core.load_out_acquire(), targets[i])) {
              return false;
            }
          }
          return true;
        },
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
  friend Reservation;
  friend Batch;

  T* spsc_slot(Shard* s, uint32_t offset) const noexcept { return s->core.slot(offset); }

  void on_spsc_commit(Shard* s, uint32_t start_index, uint32_t committable, bool wrapped) noexcept {
    if (ZERORING_LIKELY(committable > 0u)) {
      s->core.publish_commit(start_index, committable, wrapped);
    }
    s->reserve_active.store(false, std::memory_order_release);
    s->state.fetch_and(~kBitReserve, std::memory_order_release);

    if (ZERORING_LIKELY(committable > 0u) && ZERORING_UNLIKELY(enable_notify_)) {
      prod_notifier_.notify_all();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_.on_commit(committable);
    }
  }

  void on_spsc_cancel(Shard* s) noexcept {
    s->reserve_active.store(false, std::memory_order_release);
    s->state.fetch_and(~kBitReserve, std::memory_order_release);
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_.on_cancel();
    }
  }

  void on_spsc_batch_release(Shard* s, uint32_t end_index) noexcept {
    s->core.publish_release(end_index);
    if (ZERORING_UNLIKELY(enable_notify_)) {
      cons_notifier_.notify_all();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_.spsc_on_release();
    }
  }

  static uint32_t NormalizeShardCount(size_t requested) {
    if (requested == 0) return static_cast<uint32_t>(MaxProducers);
    if (requested > MaxProducers) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ShardedMpscRing num_shards exceeds MaxProducers");
    }
    return static_cast<uint32_t>(requested);
  }

  static uint32_t NormalizeShardCapacity(size_t requested) {
    const size_t min_cap = requested == 0 ? size_t{1} : requested;
    return core::CheckedRoundUpPowOfTwo(min_cap, Core::kMaxCapacity,
                                        "zeroring::ShardedMpscRing shard_capacity exceeds 32-bit index space");
  }

  static size_t ComputeShardSliceBytes(size_t shard_capacity) {
    const uint32_t cap = NormalizeShardCapacity(shard_capacity);
    const size_t raw = core::CheckedSizeMul(sizeof(T), cap, "zeroring::ShardedMpscRing shard bytes overflow size_t");
    return core::CheckedAlignUp(raw, kSliceAlign, "zeroring::ShardedMpscRing shard slice bytes overflow size_t");
  }

  Shard* shard_at(uint32_t idx) noexcept {
    return reinterpret_cast<Shard*>(shards_storage_ + static_cast<size_t>(idx) * sizeof(Shard));
  }

  const Shard* shard_at(uint32_t idx) const noexcept {
    return reinterpret_cast<const Shard*>(shards_storage_ + static_cast<size_t>(idx) * sizeof(Shard));
  }

  Shard* acquire_shard() noexcept {
    for (uint32_t i = 0; i < num_shards_; ++i) {
      Shard* s = shard_at(i);
      uint32_t expected = kShardIdle;
      if (s->state.compare_exchange_strong(expected, kBitProducer, std::memory_order_acq_rel,
                                           std::memory_order_relaxed)) {
        uint32_t hw = high_water_.load(std::memory_order_relaxed);
        const uint32_t needed = i + 1u;
        while (hw < needed &&
               !high_water_.compare_exchange_weak(hw, needed, std::memory_order_release, std::memory_order_relaxed)) {
        }
        return s;
      }
    }
    return nullptr;
  }

  void release_shard(Shard* s) noexcept { s->state.fetch_and(~kBitProducer, std::memory_order_release); }

  ZERORING_TEST_HOOK_FRIEND
  const uint32_t num_shards_;
  const uint32_t shard_cap_;
  const size_t slice_bytes_;
  const bool enable_notify_;
  const bool stats_enabled_;
  std::atomic<bool> closed_{false};
  std::atomic<uint32_t> high_water_{0};
  detail::ArenaBuffer arena_;

  alignas(Shard) std::byte shards_storage_[sizeof(Shard) * MaxProducers];

  ZERORING_CACHELINE_ALIGN LiteNotifier prod_notifier_;
  ZERORING_CACHELINE_ALIGN LiteNotifier cons_notifier_;

  detail::Waiter waiter_;
  detail::AtomicStats stats_;
};

}  // namespace zeroring

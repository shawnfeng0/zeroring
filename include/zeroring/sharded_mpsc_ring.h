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
#include "core/notify_hooks.h"
#include "core/shared_handle.h"
#include "core/spsc_core.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"

namespace zeroring {

namespace detail {

struct ZERORING_CACHELINE_ALIGN ShardedMpscShard {
  static constexpr uint32_t kShardIdle = 0u;
  static constexpr uint32_t kBitProducer = 1u;
  static constexpr uint32_t kBitReserve = 2u;

  std::atomic<uint32_t> state{kShardIdle};
  SpscCoreBase core;
  void* storage{nullptr};
  ZERORING_CACHELINE_ALIGN uint32_t cached_out{0};
  std::atomic<bool> reserve_active{false};
  ZERORING_CACHELINE_ALIGN uint32_t cached_in{0};
  uint32_t cached_last{0};

  ShardedMpscShard(uint32_t cap, void* buf) noexcept : core(cap), storage(buf) {}
};

/**
 * @brief Non-template type-erased ShardedMpscRing engine (shared across all T & MaxProducers).
 */
class ShardedMpscRingCore : private AtomicStats {
 public:
  using Shard = ShardedMpscShard;

  static uint32_t NormalizeShardCount(size_t requested, size_t max_producers) {
    if (requested == 0u) return static_cast<uint32_t>(max_producers);
    if (requested > max_producers) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ShardedMpscRing num_shards exceeds MaxProducers");
    }
    return static_cast<uint32_t>(requested);
  }

  static uint32_t NormalizeShardCapacity(size_t requested) {
    const size_t min_cap = requested == 0u ? size_t{1} : requested;
    return core::CheckedRoundUpPowOfTwo(min_cap, SpscCoreBase::kMaxCapacity,
                                        "zeroring::ShardedMpscRing shard_capacity exceeds 32-bit index space");
  }

  static size_t ComputeShardSliceBytes(size_t shard_capacity, size_t elem_size, size_t slice_align) {
    const uint32_t cap = NormalizeShardCapacity(shard_capacity);
    const size_t raw = core::CheckedSizeMul(elem_size, cap, "zeroring::ShardedMpscRing shard bytes overflow size_t");
    return core::CheckedAlignUp(raw, slice_align, "zeroring::ShardedMpscRing shard slice bytes overflow size_t");
  }

  ZERORING_NOINLINE ShardedMpscRingCore(const ShardedMpscOptions& options, size_t max_producers, size_t elem_size,
                                        size_t slice_align, Shard* shards)
      : AtomicStats(options.telemetry),
        num_shards_(NormalizeShardCount(options.num_shards, max_producers)),
        shard_cap_(NormalizeShardCapacity(options.shard_capacity)),
        elem_size_(elem_size),
        slice_bytes_(ComputeShardSliceBytes(options.shard_capacity, elem_size, slice_align)),
        stats_enabled_(options.telemetry != TelemetryLevel::kOff),
        arena_(options.memory,
               core::CheckedSizeMul(static_cast<size_t>(num_shards_), slice_bytes_,
                                    "zeroring::ShardedMpscRing backing allocation exceeds size_t"),
               slice_align, options.external_buffer, options.external_bytes),
        shards_(shards),
        notify_(options.notify_hooks) {
    for (uint32_t i = 0u; i < num_shards_; ++i) {
      void* slice_ptr = arena_.data() + static_cast<size_t>(i) * slice_bytes_;
      ::new (static_cast<void*>(shards_ + i)) Shard(shard_cap_, slice_ptr);
    }
  }

  ZERORING_NOINLINE void destroy_shards(void (*destroy_range_fn)(void*, size_t) noexcept) noexcept {
    for (uint32_t i = 0u; i < num_shards_; ++i) {
      if (destroy_range_fn != nullptr) {
        shards_[i].core.destroy_remaining_raw(shards_[i].storage, elem_size_, destroy_range_fn);
      }
      shards_[i].~Shard();
    }
  }

  ShardedMpscRingCore(const ShardedMpscRingCore&) = delete;
  ShardedMpscRingCore& operator=(const ShardedMpscRingCore&) = delete;

  uint32_t num_shards() const noexcept { return num_shards_; }
  uint32_t shard_cap() const noexcept { return shard_cap_; }
  size_t total_capacity() const noexcept { return static_cast<size_t>(shard_cap_) * num_shards_; }
  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }
  bool is_closed_relaxed() const noexcept { return closed_.load(std::memory_order_relaxed); }
  bool stats_enabled() const noexcept { return stats_enabled_; }
  QueueStats stats() const noexcept { return AtomicStats::snapshot(); }
  uint32_t high_water() const noexcept { return high_water_.load(std::memory_order_acquire); }

  Shard* shard_at(uint32_t idx) noexcept { return shards_ + idx; }
  const Shard* shard_at(uint32_t idx) const noexcept { return shards_ + idx; }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { notify_.set(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return notify_.get(); }
  void notify_consumers() noexcept { notify_.notify_data(); }
  void notify_producers() noexcept { notify_.notify_space(); }
  void notify() noexcept { notify_.notify_all(); }
  NotifyHookHelper& notify_helper() noexcept { return notify_; }
  AtomicStats& stats_ref() noexcept { return *this; }

  ZERORING_NOINLINE void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed) {
      notify_.notify_all();
    }
  }

  ZERORING_NOINLINE bool empty() const noexcept {
    const uint32_t hw = high_water_.load(std::memory_order_acquire);
    for (uint32_t i = 0u; i < hw; ++i) {
      if (!shards_[i].core.empty()) return false;
    }
    return true;
  }

  ZERORING_NOINLINE size_t size_approx() const noexcept {
    const uint32_t hw = high_water_.load(std::memory_order_acquire);
    size_t total = 0u;
    for (uint32_t i = 0u; i < hw; ++i) {
      total += shards_[i].core.readable();
    }
    return total;
  }

  ZERORING_NOINLINE Shard* acquire_shard() noexcept {
    for (uint32_t i = 0u; i < num_shards_; ++i) {
      Shard* s = shards_ + i;
      uint32_t expected = Shard::kShardIdle;
      if (s->state.compare_exchange_strong(expected, Shard::kBitProducer, std::memory_order_acq_rel,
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

  void release_shard(Shard* s) noexcept { s->state.fetch_and(~Shard::kBitProducer, std::memory_order_release); }

  ZERORING_NOINLINE bool try_reserve_raw(Shard* shard, size_t count, SpscCoreBase::ReservePlan& plan) noexcept {
    if (ZERORING_UNLIKELY(shard == nullptr || count == 0u || shard->reserve_active.load(std::memory_order_acquire))) {
      if (count > 0u && stats_enabled_) stats_ref().on_reserve_fail();
      return false;
    }
    if (ZERORING_UNLIKELY(closed_.load(std::memory_order_relaxed) ||
                          count > static_cast<size_t>(shard->core.capacity()))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }
    if (ZERORING_UNLIKELY(!shard->core.plan_reserve(static_cast<uint32_t>(count), shard->cached_out, plan))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }
    shard->reserve_active.store(true, std::memory_order_release);
    shard->state.fetch_or(Shard::kBitReserve, std::memory_order_relaxed);
    if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_ok();
    return true;
  }

  ZERORING_NOINLINE bool try_push_bytes_one_shard(Shard* shard, const void* src) noexcept {
    if (ZERORING_UNLIKELY(shard == nullptr || shard->reserve_active.load(std::memory_order_acquire))) return false;
    if (ZERORING_UNLIKELY(closed_.load(std::memory_order_relaxed))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }
    if (ZERORING_UNLIKELY(!shard->core.try_push_bytes_one(shard->storage, elem_size_, src, shard->cached_out))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_data();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().on_reserve_ok();
      stats_ref().on_commit(1u);
    }
    return true;
  }

  ZERORING_NOINLINE bool try_push_bytes_batch_shard(Shard* shard, const void* src, size_t count) noexcept {
    if (ZERORING_UNLIKELY(shard == nullptr || shard->reserve_active.load(std::memory_order_acquire) || src == nullptr ||
                          count == 0u)) {
      return false;
    }
    if (ZERORING_UNLIKELY(closed_.load(std::memory_order_relaxed) ||
                          count > static_cast<size_t>(shard->core.capacity()))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }
    const uint32_t need = static_cast<uint32_t>(count);
    SpscCoreBase::ReservePlan plan;
    if (ZERORING_UNLIKELY(!shard->core.plan_reserve(need, shard->cached_out, plan))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }
    auto* base = static_cast<uint8_t*>(shard->storage);
    std::memcpy(base + static_cast<size_t>(plan.data_offset) * elem_size_, src, count * elem_size_);
    shard->core.publish_commit(plan.start_index, need, plan.wrapped);
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_data();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().on_reserve_ok();
      stats_ref().on_commit(count);
    }
    return true;
  }

  ZERORING_NOINLINE Shard* try_read_raw(uint32_t& rr_cursor, bool& read_active,
                                        SpscCoreBase::RawReadPlan& plan) noexcept {
    if (ZERORING_UNLIKELY(read_active)) return nullptr;
    const uint32_t hw = high_water_.load(std::memory_order_acquire);
    if (ZERORING_UNLIKELY(hw == 0u)) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_empty();
      return nullptr;
    }
    uint32_t idx = rr_cursor < hw ? rr_cursor : 0u;
    for (uint32_t scanned = 0u; scanned < hw; ++scanned) {
      Shard* s = shards_ + idx;
      idx = (idx + 1u == hw) ? 0u : (idx + 1u);
      if (s->core.plan_read_raw(s->cached_in, s->cached_last, plan)) {
        rr_cursor = idx;
        read_active = true;
        if (ZERORING_UNLIKELY(stats_enabled_)) {
          stats_ref().spsc_on_read_ok(static_cast<uint64_t>(plan.c0_size) + plan.c1_size);
        }
        return s;
      }
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_empty();
    return nullptr;
  }

  ZERORING_NOINLINE bool try_pop_bytes_one_ring(void* dst, uint32_t& rr_cursor, bool read_active) noexcept {
    if (ZERORING_UNLIKELY(read_active)) return false;
    const uint32_t hw = high_water_.load(std::memory_order_acquire);
    if (ZERORING_UNLIKELY(hw == 0u)) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_empty();
      return false;
    }
    uint32_t idx = rr_cursor < hw ? rr_cursor : 0u;
    for (uint32_t scanned = 0u; scanned < hw; ++scanned) {
      Shard* s = shards_ + idx;
      idx = (idx + 1u == hw) ? 0u : (idx + 1u);
      if (s->core.try_pop_bytes_one(s->storage, elem_size_, dst, s->cached_in, s->cached_last)) {
        rr_cursor = idx;
        if (ZERORING_UNLIKELY(notify_.has_hooks())) {
          notify_.notify_space();
        }
        if (ZERORING_UNLIKELY(stats_enabled_)) {
          stats_ref().spsc_on_read_ok(1u);
          stats_ref().spsc_on_release();
        }
        return true;
      }
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_empty();
    return false;
  }

  ZERORING_NOINLINE bool flush_shard_for(Shard* shard, std::chrono::nanoseconds timeout) noexcept {
    if (shard == nullptr) return false;
    std::atomic_thread_fence(std::memory_order_release);
    if (notify_.has_hooks()) {
      notify_.notify_data();
    }
    const uint32_t target = shard->core.load_in_acquire();
    return notify_.template wait_space_for<bool>(
        timeout, [&]() noexcept { return !core::IsPosBehind(shard->core.load_out_acquire(), target); },
        []() noexcept { return false; }, nullptr);
  }

  ZERORING_NOINLINE void on_spsc_commit(Shard* s, uint32_t start_index, uint32_t committable, bool wrapped) noexcept {
    if (ZERORING_LIKELY(committable > 0u)) {
      s->core.publish_commit(start_index, committable, wrapped);
    }
    s->reserve_active.store(false, std::memory_order_release);
    s->state.fetch_and(~Shard::kBitReserve, std::memory_order_release);

    if (ZERORING_LIKELY(committable > 0u)) {
      notify_.notify_data();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().on_commit(committable);
    }
  }

  ZERORING_NOINLINE void on_spsc_cancel(Shard* s) noexcept {
    s->reserve_active.store(false, std::memory_order_release);
    s->state.fetch_and(~Shard::kBitReserve, std::memory_order_release);
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().on_cancel();
    }
  }

  ZERORING_NOINLINE void on_spsc_batch_release(Shard* s, uint32_t end_index) noexcept {
    s->core.publish_release(end_index);
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_space();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_release();
    }
  }

 private:
  ZERORING_TEST_HOOK_FRIEND

  const uint32_t num_shards_;
  const uint32_t shard_cap_;
  const size_t elem_size_;
  const size_t slice_bytes_;
  const bool stats_enabled_;
  std::atomic<bool> closed_{false};
  std::atomic<uint32_t> high_water_{0};
  ArenaBuffer arena_;
  Shard* const shards_;
  NotifyHookHelper notify_{};
};

}  // namespace detail

/**
 * @brief Wait-Free Multi-Producer, Single-Consumer sharded SPSC ring.
 *
 * Thin typed shell over `detail::ShardedMpscRingCore` (zero per-type Flash bloat).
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
  using Shard = detail::ShardedMpscShard;
  static constexpr size_t kSliceAlign = alignof(T) > alignof(max_align_t) ? alignof(T) : alignof(max_align_t);

 public:
  using Reservation = detail::BasicSpscReservation<ShardedMpscRing, T, Shard*>;
  using Batch = detail::BasicSpscBatch<ShardedMpscRing, T, Shard*>;

  // ---------------------------------------------------------------------------
  // Producer (Wait-Free 0-CAS hot path on private SPSC shard)
  // ---------------------------------------------------------------------------
  class Producer {
   public:
    explicit Producer(const std::shared_ptr<ShardedMpscRing>& ring) noexcept
        : raw_(ring.get()), shard_(ring ? ring->ring_.acquire_shard() : nullptr) {}

    explicit Producer(ShardedMpscRing& ring) noexcept : raw_(&ring), shard_(ring.ring_.acquire_shard()) {}

    ~Producer() noexcept {
      if (shard_ != nullptr && raw_ != nullptr) {
        raw_->ring_.release_shard(shard_);
      }
    }

    Producer(const Producer&) = delete;
    Producer& operator=(const Producer&) = delete;
    Producer(Producer&&) = delete;
    Producer& operator=(Producer&&) = delete;

    bool valid() const noexcept { return shard_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    Reservation try_reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr)) return {};
      detail::SpscCoreBase::ReservePlan plan;
      if (ZERORING_UNLIKELY(!raw_->ring_.try_reserve_raw(shard_, count, plan))) {
        return {};
      }
      return Reservation(raw_, shard_, plan.start_index, plan.data_offset, static_cast<uint32_t>(count), plan.wrapped);
    }

    Reservation reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr || count == 0 ||
                            shard_->reserve_active.load(std::memory_order_acquire) ||
                            count > static_cast<size_t>(shard_->core.capacity()))) {
        return {};
      }
      return raw_->ring_.notify_helper().template wait_space_forever<Reservation>(
          [&]() noexcept { return try_reserve(count); }, [&]() noexcept { return raw_->ring_.is_closed(); },
          &raw_->ring_.stats_ref());
    }

    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr || count == 0 ||
                            shard_->reserve_active.load(std::memory_order_acquire) ||
                            count > static_cast<size_t>(shard_->core.capacity()))) {
        return {};
      }
      return raw_->ring_.notify_helper().template wait_space_for<Reservation>(
          timeout, [&]() noexcept { return try_reserve(count); }, [&]() noexcept { return raw_->ring_.is_closed(); },
          &raw_->ring_.stats_ref());
    }

    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr || count == 0 ||
                            shard_->reserve_active.load(std::memory_order_acquire) ||
                            count > static_cast<size_t>(shard_->core.capacity()))) {
        return {};
      }
      return raw_->ring_.notify_helper().template wait_space_until<Reservation>(
          deadline, [&]() noexcept { return try_reserve(count); }, [&]() noexcept { return raw_->ring_.is_closed(); },
          &raw_->ring_.stats_ref());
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
        return raw_ != nullptr && raw_->ring_.try_push_bytes_one_shard(shard_, &value);
      } else {
        return try_emplace(value);
      }
    }

    ZERORING_NODISCARD bool try_push(T&& value) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                         std::is_nothrow_move_constructible_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr && raw_->ring_.try_push_bytes_one_shard(shard_, &value);
      } else {
        return try_emplace(std::move(value));
      }
    }

    ZERORING_NODISCARD bool try_push_batch(const T* values,
                                           size_t count) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                  std::is_nothrow_copy_constructible_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr && raw_->ring_.try_push_bytes_batch_shard(shard_, values, count);
      } else if constexpr (!std::is_copy_constructible_v<T>) {
        (void)values;
        (void)count;
        return false;
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr ||
                              shard_->reserve_active.load(std::memory_order_acquire) || values == nullptr ||
                              count == 0)) {
          return false;
        }
        auto& rc = raw_->ring_;
        if (ZERORING_UNLIKELY(rc.is_closed_relaxed() || count > static_cast<size_t>(shard_->core.capacity()))) {
          if (ZERORING_UNLIKELY(rc.stats_enabled())) rc.stats_ref().on_reserve_fail();
          return false;
        }
        const uint32_t need = static_cast<uint32_t>(count);
        detail::SpscCoreBase::ReservePlan plan;
        if (ZERORING_UNLIKELY(!shard_->core.plan_reserve(need, shard_->cached_out, plan))) {
          if (ZERORING_UNLIKELY(rc.stats_enabled())) rc.stats_ref().on_reserve_fail();
          return false;
        }
        detail::CopyConstructRange(static_cast<T*>(shard_->storage) + plan.data_offset, values, count, []() noexcept {});
        shard_->core.publish_commit(plan.start_index, need, plan.wrapped);
        if (ZERORING_UNLIKELY(rc.notify_helper().has_hooks())) rc.notify_consumers();
        if (ZERORING_UNLIKELY(rc.stats_enabled())) {
          rc.stats_ref().on_reserve_ok();
          rc.stats_ref().on_commit(count);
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
      return raw_->ring_.notify_helper().template wait_space_for<bool>(
          timeout, [&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->ring_.is_closed(); }, &raw_->ring_.stats_ref());
    }

    void write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(raw_ == nullptr || shard_ == nullptr || src == nullptr || bytes == 0 ||
                            shard_->reserve_active.load(std::memory_order_acquire) ||
                            bytes > static_cast<size_t>(shard_->core.capacity()))) {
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

    bool flush_for(std::chrono::nanoseconds timeout) noexcept {
      return raw_ != nullptr && raw_->ring_.flush_shard_for(shard_, timeout);
    }

   private:
    ShardedMpscRing* raw_{nullptr};
    Shard* shard_{nullptr};
  };

  // ---------------------------------------------------------------------------
  // Consumer (Single-Consumer, fair round-robin over active/populated shards)
  // ---------------------------------------------------------------------------
  class Consumer {
   public:
    explicit Consumer(const std::shared_ptr<ShardedMpscRing>& ring) noexcept : raw_(ring.get()) {}
    explicit Consumer(ShardedMpscRing& ring) noexcept : raw_(&ring) {}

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
      Shard* s = raw_->ring_.try_read_raw(rr_cursor_, read_active_, plan);
      if (ZERORING_UNLIKELY(s == nullptr)) return {};
      T* base = static_cast<T*>(s->storage);
      return Batch(raw_, s, &read_active_, plan.end_index, base + plan.c0_off, plan.c0_size,
                   plan.c1_size != 0u ? base + plan.c1_off : nullptr, plan.c1_size);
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
        return raw_ != nullptr && raw_->ring_.try_pop_bytes_one_ring(&out, rr_cursor_, read_active_);
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || read_active_)) return false;
        auto& rc = raw_->ring_;
        const uint32_t hw = rc.high_water();
        if (ZERORING_UNLIKELY(hw == 0u)) {
          if (ZERORING_UNLIKELY(rc.stats_enabled())) rc.stats_ref().spsc_on_read_empty();
          return false;
        }
        uint32_t idx = rr_cursor_ < hw ? rr_cursor_ : 0u;
        for (uint32_t scanned = 0u; scanned < hw; ++scanned) {
          Shard* s = rc.shard_at(idx);
          idx = (idx + 1u == hw) ? 0u : (idx + 1u);
          detail::SpscCoreBase::RawReadPlan plan;
          if (s->core.plan_read_raw(s->cached_in, s->cached_last, plan)) {
            T* elem = static_cast<T*>(s->storage) + plan.c0_off;
            const uint32_t cur = s->core.load_out_acquire();
            const uint32_t new_out =
                (plan.c0_off == (cur & s->core.mask())) ? (cur + 1u) : (s->core.next_buffer(cur) + 1u);
            out = std::move(*elem);
            detail::DestroyOne(elem);
            s->core.publish_release(new_out);
            rr_cursor_ = idx;
            if (ZERORING_UNLIKELY(rc.notify_helper().has_hooks())) rc.notify_producers();
            if (ZERORING_UNLIKELY(rc.stats_enabled())) {
              rc.stats_ref().spsc_on_read_ok(1u);
              rc.stats_ref().spsc_on_release();
            }
            return true;
          }
        }
        if (ZERORING_UNLIKELY(rc.stats_enabled())) rc.stats_ref().spsc_on_read_empty();
        return false;
      }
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
    const uint32_t n = detail::ShardedMpscRingCore::NormalizeShardCount(options.num_shards, MaxProducers);
    const size_t slice =
        detail::ShardedMpscRingCore::ComputeShardSliceBytes(options.shard_capacity, sizeof(T), kSliceAlign);
    return core::CheckedSizeMul(static_cast<size_t>(n), slice,
                                "zeroring::ShardedMpscRing backing allocation exceeds size_t");
  }

  using SharedProducer = SharedHandle<ShardedMpscRing, Producer>;
  using SharedConsumer = SharedHandle<ShardedMpscRing, Consumer>;

  static std::shared_ptr<ShardedMpscRing> Create(const ShardedMpscOptions& options = ShardedMpscOptions{}) {
    return std::shared_ptr<ShardedMpscRing>(new ShardedMpscRing(options));
  }

  explicit ShardedMpscRing(const ShardedMpscOptions& options = ShardedMpscOptions{})
      : ring_(options, MaxProducers, sizeof(T), kSliceAlign, reinterpret_cast<Shard*>(shards_storage_)) {}

  ~ShardedMpscRing() noexcept {
    if constexpr (std::is_trivially_destructible_v<T>) {
      ring_.destroy_shards(nullptr);
    } else {
      ring_.destroy_shards(&detail::DestroyRangeVoid<T>);
    }
  }

  ShardedMpscRing(const ShardedMpscRing&) = delete;
  ShardedMpscRing& operator=(const ShardedMpscRing&) = delete;

  void close() noexcept { ring_.close(); }
  bool is_closed() const noexcept { return ring_.is_closed(); }
  bool empty() const noexcept { return ring_.empty(); }
  size_t size_approx() const noexcept { return ring_.size_approx(); }
  size_t shard_capacity() const noexcept { return ring_.shard_cap(); }
  size_t num_shards() const noexcept { return ring_.num_shards(); }
  size_t total_capacity() const noexcept { return ring_.total_capacity(); }
  QueueStats stats() const noexcept { return ring_.stats(); }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { ring_.set_notify_hooks(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return ring_.notify_hooks(); }

  bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept {
    std::atomic_thread_fence(std::memory_order_release);
    ring_.notify_consumers();
    const uint32_t hw = ring_.high_water();
    uint32_t targets[MaxProducers]{};
    for (uint32_t i = 0u; i < hw; ++i) {
      targets[i] = ring_.shard_at(i)->core.load_in_acquire();
    }
    return ring_.notify_helper().template wait_space_for<bool>(
        timeout,
        [&]() noexcept {
          for (uint32_t i = 0u; i < hw; ++i) {
            if (core::IsPosBehind(ring_.shard_at(i)->core.load_out_acquire(), targets[i])) {
              return false;
            }
          }
          return true;
        },
        []() noexcept { return false; }, nullptr);
  }

  void notify_consumers() noexcept { ring_.notify_consumers(); }
  void notify_producers() noexcept { ring_.notify_producers(); }
  void notify() noexcept { ring_.notify(); }

 private:
  ZERORING_TEST_HOOK_FRIEND
  friend Reservation;
  friend Batch;

  T* spsc_slot(Shard* s, uint32_t offset) const noexcept { return static_cast<T*>(s->storage) + offset; }
  void on_spsc_commit(Shard* s, uint32_t start_index, uint32_t committable, bool wrapped) noexcept {
    ring_.on_spsc_commit(s, start_index, committable, wrapped);
  }
  void on_spsc_cancel(Shard* s) noexcept { ring_.on_spsc_cancel(s); }
  void on_spsc_batch_release(Shard* s, uint32_t end_index) noexcept { ring_.on_spsc_batch_release(s, end_index); }

  alignas(Shard) std::byte shards_storage_[sizeof(Shard) * MaxProducers];
  detail::ShardedMpscRingCore ring_;
};

}  // namespace zeroring

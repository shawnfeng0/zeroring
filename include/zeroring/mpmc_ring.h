#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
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
#include "core/frame_common.h"
#include "core/math.h"
#include "core/notify_hooks.h"
#include "core/shared_handle.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"
#include "detail/mpmc_tables.h"

namespace zeroring {

/**
 * @brief Lock-free Multi-Producer, Multi-Consumer inline-framed variable-length ring
 *        with full Kafka-style Multi-Consumer-Group & Dynamic Unbounded Pub/Sub support.
 *
 * Unifies competing work queues, multiple independent multi-worker consumer groups,
 * and dynamic unbounded publish-subscribe broadcast on a single contiguous power-of-two
 * byte arena with 4-byte inline headers and strictly 32-bit lock-free atomics:
 *  - **Zero `SlotMeta[]` waste & zero consumer writes to data arena**:
 *    4-byte inline headers encode pure 2-bit state (`FREE`, `DATA`, `SKIP`) + 30-bit
 *    count/length (up to 512 MiB). Readers never mutate frame headers (`HazardPinTable`
 *    tracks both scanning and live `Batch`/`SubBatch` lifetimes), eliminating arena
 *    cache-line ping-pong across concurrent consumer groups.
 *  - **Full Kafka-style role coexistence**:
 *    - Multiple competing groups (`Consumer(ring, group_id)`): workers sharing a `group_id`
 *      compete via that group's `cons_pos` CAS; different `group_id`s each receive the full
 *      stream independently.
 *    - Dynamic unbounded `Subscriber`s (`Subscriber(ring, start)`): each subscriber gets
 *      an exclusive auto-assigned group; group & pin tables start inline (zero heap for
 *      embedded workloads) and dynamically grow via lock-free append-only PMR chunks.
 *  - **Both overflow policies supported**: `kWaitAllReaders` (backpressure) and
 *    `kDropOldest` (two-watermark active head-eviction with hazard-pin protection).
 *  - **Strictly 32-bit lock-free atomics**: zero `__atomic_*_8` symbols on ARM Cortex-M3/M4.
 */
template <typename T = std::byte, size_t InlineGroups = 1>
class MpmcRing {
 public:
  static_assert(std::is_destructible_v<T>, "zeroring::MpmcRing<T> requires destructible T");
  static_assert(InlineGroups >= 1u, "zeroring::MpmcRing requires InlineGroups >= 1");

  using value_type = T;
  using Options = MpmcOptions;
  using RawBytes = zeroring::RawBytes;
  using Chunk = zeroring::Chunk<T>;
  using ConstChunk = zeroring::Chunk<const T>;
  using ReadResult = zeroring::PubSubReadResult;
  using Geo = detail::FrameGeometry<T>;

  static constexpr uint32_t kDefaultGroupId = detail::ConsumerGroupTable<InlineGroups>::kDefaultGroupId;
  static constexpr size_t kHeaderBytes = Geo::kHeaderBytes;
  static constexpr size_t kFrameAlign = Geo::kFrameAlign;
  static constexpr size_t kPayloadOffset = Geo::kPayloadOffset;
  static constexpr uint32_t kMaxBufferBytes = uint32_t{1} << 29;  // 512 MiB (fits 30-bit length/count)
  static constexpr uint32_t kMaxBatchFrames = 32;

 private:
  static constexpr uint32_t kPayloadMask = detail::kFramePayloadMask;
  static constexpr uint32_t kKindMask = detail::kFrameKindMask;
  static constexpr uint32_t kKindFree = detail::kFrameKindFree;
  static constexpr uint32_t kKindData = detail::kFrameKindData;
  static constexpr uint32_t kKindSkip = detail::kFrameKindSkip;
  static constexpr uint32_t kKindDataConsumed = detail::kFrameKindDataConsumed;
  static constexpr uint32_t kKindConsumedOrSkipBit = detail::kFrameConsumedOrSkipBit;

  using GroupTable = detail::ConsumerGroupTable<InlineGroups>;
  using GroupSlot = typename GroupTable::GroupSlot;
  using PinTable = detail::HazardPinTable;
  using PinSlot = typename PinTable::PinSlot;


 public:
  using Reservation = detail::FrameReservation<MpmcRing, T>;

  // ---------------------------------------------------------------------------
  // BasicBatch (Unified O(1) pin-based zero-copy RAII handle for Batch & SubBatch)
  // ---------------------------------------------------------------------------
  template <bool ReadOnly>
  class ZERORING_NODISCARD BasicBatch {
   public:
    using ChunkType = std::conditional_t<ReadOnly, ConstChunk, Chunk>;

    BasicBatch() noexcept = default;
    BasicBatch(const BasicBatch&) = delete;
    BasicBatch& operator=(const BasicBatch&) = delete;

    BasicBatch(BasicBatch&& other) noexcept
        : ring_(other.ring_),
          pin_slot_(other.pin_slot_),
          cursor_pos_(other.cursor_pos_),
          end_pos_(other.end_pos_),
          total_items_(other.total_items_),
          pending_head_(other.pending_head_) {
      other.ring_ = nullptr;
      other.pin_slot_ = nullptr;
      other.cursor_pos_ = 0;
      other.end_pos_ = 0;
      other.total_items_ = 0;
      other.pending_head_ = {};
    }

    BasicBatch& operator=(BasicBatch&& other) noexcept {
      if (this != &other) {
        release();
        ring_ = other.ring_;
        pin_slot_ = other.pin_slot_;
        cursor_pos_ = other.cursor_pos_;
        end_pos_ = other.end_pos_;
        total_items_ = other.total_items_;
        pending_head_ = other.pending_head_;
        other.ring_ = nullptr;
        other.pin_slot_ = nullptr;
        other.cursor_pos_ = 0;
        other.end_pos_ = 0;
        other.total_items_ = 0;
        other.pending_head_ = {};
      }
      return *this;
    }

    ~BasicBatch() noexcept { release(); }

    bool valid() const noexcept { return ring_ != nullptr; }
    explicit operator bool() const noexcept { return ring_ != nullptr; }
    size_t size() const noexcept { return total_items_; }

    ChunkType next() noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr)) return {};
      if (ZERORING_UNLIKELY(pending_head_.size > 0u)) {
        ChunkType out = pending_head_;
        pending_head_ = {};
        return out;
      }
      return ring_->arena_.template next_chunk<ChunkType>(cursor_pos_, end_pos_, ring_->mask_);
    }

    template <typename Fn>
    void for_each(Fn&& fn) {
      while (auto ch = next()) {
        for (auto& elem : ch) {
          fn(elem);
        }
      }
    }

    template <typename Fn>
    void consume_all(Fn&& fn) {
      for_each(static_cast<Fn&&>(fn));
      release();
    }

    void release() noexcept {
      if (ring_ == nullptr) return;
      MpmcRing* const r = ring_;
      PinSlot* const p = pin_slot_;

      ring_ = nullptr;
      pin_slot_ = nullptr;
      cursor_pos_ = 0;
      end_pos_ = 0;
      total_items_ = 0;
      pending_head_ = {};

      // Zero writes to ring data arena! Clear pin, release kBitBatch, then advance release_pos_.
      p->pin.store(0u, std::memory_order_release);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      p->owner.fetch_and(~PinSlot::kBitBatch, std::memory_order_acq_rel);
      r->try_advance_release(/*from_reader=*/true);
      if (ZERORING_UNLIKELY(!r->allow_dynamic_chunks_)) {
        r->notify_data();
      }
      if (ZERORING_UNLIKELY(r->stats_enabled_)) {
        r->stats_.on_release();
      }
    }

   private:
    friend class MpmcRing;

    BasicBatch(MpmcRing* ring, PinSlot* pin_slot, uint32_t start_pos, uint32_t end_pos, size_t total_items) noexcept
        : ring_(ring), pin_slot_(pin_slot), cursor_pos_(start_pos), end_pos_(end_pos), total_items_(total_items) {}

    MpmcRing* ring_{nullptr};
    PinSlot* pin_slot_{nullptr};
    uint32_t cursor_pos_{0};
    uint32_t end_pos_{0};
    size_t total_items_{0};
    ChunkType pending_head_{};
  };

  using Batch = BasicBatch<false>;
  using SubBatch = BasicBatch<true>;

 private:
  // Compact 24B (16B on 32-bit MCU) single-frame pending cursor for `try_pop()`
  // (replaces 72B PendingBatchCursor while keeping 100% identical try_pop/try_read semantics).
  struct CompactPendingFrame {
    PinSlot* pin{nullptr};
    uint32_t data_off{0u};
    uint32_t idx{0u};
    uint32_t count{0u};

    explicit operator bool() const noexcept { return pin != nullptr; }

    void release(MpmcRing* r) noexcept {
      if (pin == nullptr) return;
      PinSlot* s = pin;
      pin = nullptr;
      idx = 0u;
      count = 0u;
      s->pin.store(0u, std::memory_order_release);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      s->owner.fetch_and(~PinSlot::kBitBatch, std::memory_order_acq_rel);
      if (r != nullptr) {
        r->try_advance_release(/*from_reader=*/true);
        if (ZERORING_UNLIKELY(!r->allow_dynamic_chunks_)) {
          r->notify_data();
        }
        if (ZERORING_UNLIKELY(r->stats_enabled_)) {
          r->stats_.on_release();
        }
      }
    }

    template <bool ReadOnly>
    BasicBatch<ReadOnly> take_as_batch(MpmcRing* r) noexcept {
      using ChunkT = typename BasicBatch<ReadOnly>::ChunkType;
      PinSlot* s = pin;
      const uint32_t rem = count - idx;
      auto* ptr = r->payload_at(data_off) + idx;
      pin = nullptr;
      idx = 0u;
      count = 0u;
      BasicBatch<ReadOnly> b(r, s, 0u, 0u, rem);
      b.pending_head_ = ChunkT{ptr, rem};
      return b;
    }

    template <bool ReadOnly, typename AssignFn>
    bool consume_first_or_stash(MpmcRing* r, BasicBatch<ReadOnly>& b, T& out, AssignFn&& assign_fn) noexcept(
        ZERORING_HAS_EXCEPTIONS == 0 || noexcept(assign_fn(out, std::declval<typename BasicBatch<ReadOnly>::ChunkType&>().data[0]))) {
      auto ch = b.next();
      if (!ch) {
        b.release();
        return false;
      }
      assign_fn(out, ch.data[0]);
      if (ch.size == 1u) {
        b.release();
        return true;
      }
      const uint32_t fb = r->frame_bytes(static_cast<uint32_t>(ch.size));
      pin = b.pin_slot_;
      data_off = (b.cursor_pos_ - fb) & r->mask_;
      idx = 1u;
      count = static_cast<uint32_t>(ch.size);
      b.ring_ = nullptr;
      b.pin_slot_ = nullptr;
      b.cursor_pos_ = 0u;
      b.end_pos_ = 0u;
      b.total_items_ = 0u;
      return true;
    }

    template <typename AssignFn>
    bool try_consume(MpmcRing* r, T& out, AssignFn&& assign_fn) noexcept(
        ZERORING_HAS_EXCEPTIONS == 0 || noexcept(assign_fn(out, *r->payload_at(0u)))) {
      if (pin == nullptr || r == nullptr) return false;
      T* elems = r->payload_at(data_off);
      assign_fn(out, elems[idx]);
      ++idx;
      if (idx == count) {
        release(r);
      }
      return true;
    }
  };

 public:

  // ---------------------------------------------------------------------------
  // Producer (also aliased as Publisher)
  // ---------------------------------------------------------------------------
  class Producer {
   public:
    explicit Producer(const std::shared_ptr<MpmcRing>& ring) noexcept : raw_(ring.get()) {}

    explicit Producer(MpmcRing& ring) noexcept : raw_(&ring) {}

    ~Producer() = default;
    Producer(const Producer&) = delete;
    Producer& operator=(const Producer&) = delete;
    Producer(Producer&&) = delete;
    Producer& operator=(Producer&&) = delete;

    bool valid() const noexcept { return raw_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    Reservation try_reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0)) return {};
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(count > r.max_frame_elements_ || r.closed_.load(std::memory_order_relaxed))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return {};
      }

      const uint32_t elem_count = static_cast<uint32_t>(count);
      const uint32_t fb = r.frame_bytes(elem_count);
      uint32_t frame_pos = 0;
      if (!r.claim_frame(fb, frame_pos)) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return {};
      }
      if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_ok();
      return Reservation(raw_, frame_pos, elem_count, fb);
    }

    Reservation reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || count > raw_->max_frame_elements_)) {
        return {};
      }
      return raw_->notify_.template wait_space_forever<Reservation>( [&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || count > raw_->max_frame_elements_)) {
        return {};
      }
      return raw_->notify_.template wait_space_for<Reservation>( timeout, [&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || count > raw_->max_frame_elements_)) {
        return {};
      }
      return raw_->notify_.template wait_space_until<Reservation>( deadline, [&]() noexcept { return try_reserve(count); },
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

    ZERORING_NODISCARD bool try_publish(const T& value) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                 std::is_nothrow_copy_constructible_v<T>) {
      return try_push(value);
    }
    ZERORING_NODISCARD bool try_publish(T&& value) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                            std::is_nothrow_move_constructible_v<T>) {
      return try_push(std::move(value));
    }
    void publish(const T& value) { push(value); }
    void publish(T&& value) { push(std::move(value)); }

    ZERORING_NODISCARD bool try_push_batch(const T* values,
                                           size_t count) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                  std::is_nothrow_copy_constructible_v<T>) {
      if constexpr (!std::is_trivially_copyable_v<T> && !std::is_copy_constructible_v<T>) {
        (void)values;
        (void)count;
        return false;
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || values == nullptr || count == 0)) return false;
        auto& r = *raw_;
        if (ZERORING_UNLIKELY(count > r.max_frame_elements_ || r.closed_.load(std::memory_order_relaxed))) {
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
          return false;
        }

        const uint32_t elem_count = static_cast<uint32_t>(count);
        const uint32_t fb = r.frame_bytes(elem_count);
        uint32_t frame_pos = 0;
        if (!r.claim_frame(fb, frame_pos)) {
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
          return false;
        }
        const uint32_t frame_off = frame_pos & r.mask_;

        detail::CopyConstructRange(r.payload_at(frame_off), values, count, [&]() noexcept {
          r.store_header(frame_off, kKindSkip | fb, std::memory_order_release);
          r.notify_after_publish();
        });
        r.store_header(frame_off, kKindData | elem_count, std::memory_order_release);
        r.maybe_notify_after_publish(frame_pos, frame_pos + fb);
        if (ZERORING_UNLIKELY(r.stats_enabled_)) {
          r.stats_.on_reserve_ok();
          r.stats_.on_commit(elem_count);
        }
        return true;
      }
    }

    ZERORING_NODISCARD bool try_publish_batch(const T* values,
                                              size_t count) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                     std::is_nothrow_copy_constructible_v<T>) {
      return try_push_batch(values, count);
    }

    ZERORING_NODISCARD bool try_write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "try_write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      return try_push_batch(static_cast<const T*>(src), bytes);
    }

    bool write_bytes_for(const void* src, size_t bytes, std::chrono::nanoseconds timeout) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "write_bytes_for requires byte-like element type");
      if (ZERORING_UNLIKELY(raw_ == nullptr || src == nullptr || bytes == 0 || bytes > raw_->max_frame_elements_)) {
        return false;
      }
      return raw_->notify_.template wait_space_for<bool>( timeout, [&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    void write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>, "write_bytes requires byte-like element type");
      if (ZERORING_UNLIKELY(raw_ == nullptr || src == nullptr || bytes == 0 || bytes > raw_->max_frame_elements_)) {
        return;
      }
      (void)raw_->notify_.template wait_space_forever<bool>( [&]() noexcept { return try_write_bytes(src, bytes); },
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

    bool flush_for(std::chrono::nanoseconds timeout) noexcept { return raw_ != nullptr && raw_->flush(timeout); }

   private:
    template <typename U>
    bool try_push_trivial(U&& value) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr)) return false;
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(r.closed_.load(std::memory_order_relaxed))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return false;
      }

      constexpr uint32_t kOneElemBytes = FrameBytesConst(1u);
      uint32_t frame_pos = 0;
      if (!r.claim_frame(kOneElemBytes, frame_pos)) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return false;
      }
      const uint32_t frame_off = frame_pos & r.mask_;

      *r.payload_at(frame_off) = std::forward<U>(value);
      r.store_header(frame_off, kKindData | 1u, std::memory_order_release);
      r.maybe_notify_after_publish(frame_pos, frame_pos + kOneElemBytes);
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.on_reserve_ok();
        r.stats_.on_commit(1);
      }
      return true;
    }

    MpmcRing* raw_{nullptr};
  };

  using Publisher = Producer;

  // ---------------------------------------------------------------------------
  // Consumer (Competing Multi-Consumer endpoint joining any Kafka-style group_id)
  // ---------------------------------------------------------------------------
  class Consumer {
   public:
    explicit Consumer(const std::shared_ptr<MpmcRing>& ring, uint32_t group_id = kDefaultGroupId,
                      SubscribeStart start = SubscribeStart::kOldestAvailable) noexcept
        : Consumer(ring, ConsumerOptions{group_id, start, DeliveryMode::kAuto, ConsumePolicy::kSequential}) {}

    explicit Consumer(MpmcRing& ring, uint32_t group_id = kDefaultGroupId,
                      SubscribeStart start = SubscribeStart::kOldestAvailable) noexcept
        : Consumer(ring, ConsumerOptions{group_id, start, DeliveryMode::kAuto, ConsumePolicy::kSequential}) {}

    explicit Consumer(const std::shared_ptr<MpmcRing>& ring, const ConsumerOptions& opts) noexcept
        : raw_(ring.get()) {
      init_attach(opts);
    }

    explicit Consumer(MpmcRing& ring, const ConsumerOptions& opts) noexcept : raw_(&ring) { init_attach(opts); }

    ~Consumer() noexcept {
      pending_.release(raw_);
      if (raw_ != nullptr) {
        if (primary_pin_ != nullptr) {
          PinTable::release_primary(primary_pin_);
        }
        if (group_ != nullptr) {
          raw_->detach_group(group_, /*is_subscriber=*/false);
        }
      }
    }

    Consumer(const Consumer&) = delete;
    Consumer& operator=(const Consumer&) = delete;
    Consumer(Consumer&&) = delete;
    Consumer& operator=(Consumer&&) = delete;

    bool valid() const noexcept { return group_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }
    uint32_t group_id() const noexcept { return group_id_; }
    bool is_strict() const noexcept { return is_strict_; }
    DeliveryMode delivery_mode() const noexcept { return delivery_mode_; }
    ConsumePolicy consume_policy() const noexcept { return consume_policy_; }

    uint64_t dropped_frames() const noexcept {
      return group_ != nullptr ? static_cast<uint64_t>(group_->dropped_frames.load(std::memory_order_acquire)) : 0u;
    }
    uint64_t dropped_bytes() const noexcept {
      return group_ != nullptr ? static_cast<uint64_t>(group_->dropped_bytes.load(std::memory_order_acquire)) : 0u;
    }
    uint64_t take_dropped_frames() noexcept {
      return group_ != nullptr ? static_cast<uint64_t>(group_->dropped_frames.exchange(0u, std::memory_order_acq_rel))
                               : 0u;
    }
    uint64_t take_dropped_bytes() noexcept {
      return group_ != nullptr ? static_cast<uint64_t>(group_->dropped_bytes.exchange(0u, std::memory_order_acq_rel))
                               : 0u;
    }

    Batch try_read() noexcept {
      if (ZERORING_UNLIKELY(static_cast<bool>(pending_))) {
        return take_pending_batch();
      }
      return claim_batch(kMaxBatchFrames);
    }

    Batch read() noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || group_ == nullptr)) return {};
      if (ZERORING_UNLIKELY(static_cast<bool>(pending_))) {
        return take_pending_batch();
      }
      return raw_->notify_.template wait_data_forever<Batch>( [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    Batch read_for(std::chrono::nanoseconds timeout) noexcept {
      if (raw_ == nullptr || group_ == nullptr) return {};
      return raw_->notify_.template wait_data_for<Batch>( timeout, [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept {
      if (raw_ == nullptr || group_ == nullptr) return {};
      return raw_->notify_.template wait_data_until<Batch>( deadline, [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    template <typename WakePred>
    Batch pop_batch_for(std::chrono::nanoseconds timeout, WakePred&& wake_pred) noexcept {
      if (raw_ == nullptr || group_ == nullptr) return {};
      bool woke_by_pred = false;
      auto batch = raw_->notify_.template wait_data_for<Batch>( timeout, [&]() noexcept { return try_read(); },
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

    static constexpr bool kNothrowPop =
        (ZERORING_HAS_EXCEPTIONS == 0) || std::is_trivially_copyable_v<T> ||
        (std::is_copy_assignable_v<T> ? (std::is_nothrow_copy_assignable_v<T> && std::is_nothrow_move_assignable_v<T>)
                                      : std::is_nothrow_move_assignable_v<T>);

    ZERORING_NODISCARD bool try_pop(T& out) noexcept(kNothrowPop) {
      if (try_consume_pending(out)) {
        return true;
      }
      if (ZERORING_UNLIKELY(raw_ == nullptr || group_ == nullptr)) return false;

      // Guard non-trivial Group 0 move-stealing against concurrent first extra-group attach.
      if constexpr (!std::is_trivially_copyable_v<T>) {
        if (group_ == &raw_->groups_.default_group() && !raw_->groups_.extra_groups_ever_used()) {
          struct G0MoveGuard {
            GroupTable* groups;
            ~G0MoveGuard() noexcept { groups->end_g0_move(); }
          };
          raw_->groups_.begin_g0_move();
          G0MoveGuard guard{&raw_->groups_};
          std::atomic_thread_fence(std::memory_order_seq_cst);
          ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kMpmcGroup0MoveInflight);
          if (ZERORING_LIKELY(!raw_->groups_.extra_groups_ever_used())) {
            return try_pop_impl(out, /*allow_move=*/true);
          }
        }
        if constexpr (!std::is_copy_assignable_v<T>) {
          // Move-only T cannot be safely moved out once multiple groups coexist; use try_read()/read().
          return false;
        }
      }
      return try_pop_impl(out, /*allow_move=*/false);
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept(kNothrowPop) {
      if (try_consume_pending(out)) return true;
      if (raw_ == nullptr || group_ == nullptr || move_only_blocked()) return false;
      return raw_->notify_.template wait_data_for<bool>( timeout, [&]() noexcept(kNothrowPop) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed() || move_only_blocked(); }, &raw_->stats_);
    }

    void pop(T& out) {
      if (try_consume_pending(out)) return;
      if (raw_ == nullptr || group_ == nullptr || move_only_blocked()) return;
      (void)raw_->notify_.template wait_data_forever<bool>( [&]() noexcept(kNothrowPop) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed() || move_only_blocked(); }, &raw_->stats_);
    }

   private:
    bool move_only_blocked() const noexcept {
      if constexpr (!std::is_trivially_copyable_v<T> && !std::is_copy_assignable_v<T>) {
        return group_ != &raw_->groups_.default_group() || raw_->groups_.extra_groups_ever_used();
      } else {
        return false;
      }
    }

    void init_attach(const ConsumerOptions& opts) noexcept {
      if (raw_ == nullptr || (opts.group_id & GroupTable::kExclusiveSubBit) != 0u) return;
      group_id_ = opts.group_id & GroupTable::kGroupIdMask;
      delivery_mode_ = opts.delivery;
      consume_policy_ = opts.consume;
      is_strict_ = raw_->resolve_strict(opts.delivery);
      if (is_strict_ && opts.consume == ConsumePolicy::kLatest) {
        return;
      }
      primary_pin_ = raw_->acquire_primary_pin();
      if (primary_pin_ == nullptr) {
        return;
      }
      group_ = raw_->attach_consumer_group(group_id_, opts.start, is_strict_, primary_pin_);
      if (group_ == nullptr) {
        PinTable::release_primary(primary_pin_);
        primary_pin_ = nullptr;
      }
    }

    struct ClaimedSpan {
      uint32_t start_pos{0};
      uint32_t end_pos{0};
      size_t total_items{0};
      uint32_t first_data_off{0};
      uint32_t first_data_count{0};
    };

    // Unified competing claim loop shared by `claim_batch` and `try_pop_direct`.
    // On success, `slot->pin == (out.start_pos | 1u)` remains ACTIVE until caller releases it.
    bool try_claim_competing_span(PinSlot* slot, uint32_t max_committed_frames, ClaimedSpan& out) noexcept {
      auto& r = *raw_;
      auto& g = *group_;
      const bool take_latest = (consume_policy_ == ConsumePolicy::kLatest);
      const bool check_evict = !is_strict_ || r.overflow_policy_ == OverflowPolicy::kDropOldest;

      uint32_t cp = g.cons_pos.load(std::memory_order_acquire);
      uint32_t spins = 0u;
      while (true) {
        uint32_t wp = r.write_pos_.load(std::memory_order_acquire);
        if (wp == cp) {
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_read_empty();
          return false;
        }
        if (ZERORING_UNLIKELY(static_cast<uint32_t>(wp - cp) > r.capacity_bytes_)) {
          cp = g.cons_pos.load(std::memory_order_acquire);
          detail::SpinBackoffStep(spins);
          continue;
        }

        // Hazard-pin `cp` (release + seq_cst fence). Pin stays active seamlessly until release.
        const uint32_t pinned_cp = cp;
        slot->pin.store(pinned_cp | 1u, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (ZERORING_UNLIKELY(g.cons_pos.load(std::memory_order_acquire) != pinned_cp)) {
          r.unpin_aborted(slot, g, pinned_cp);
          cp = g.cons_pos.load(std::memory_order_acquire);
          detail::SpinBackoffStep(spins);
          continue;
        }

        wp = r.write_pos_.load(std::memory_order_acquire);
        const uint32_t avail_bytes = wp - pinned_cp;
        if (avail_bytes == 0u) {
          r.unpin_aborted(slot, g, pinned_cp);
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_read_empty();
          return false;
        }
        if (ZERORING_UNLIKELY(avail_bytes > r.capacity_bytes_)) {
          r.unpin_aborted(slot, g, pinned_cp);
          cp = g.cons_pos.load(std::memory_order_acquire);
          detail::SpinBackoffStep(spins);
          continue;
        }
        if (ZERORING_UNLIKELY(check_evict)) {
          const uint32_t ev = r.evict_probe_pos_.load(std::memory_order_acquire);
          if (core::IsPosBehind(pinned_cp, ev)) {
            r.unpin_aborted(slot, g, pinned_cp);
            cp = g.cons_pos.load(std::memory_order_acquire);
            detail::SpinBackoffStep(spins);
            continue;
          }
        }

        uint32_t scan = pinned_cp;
        size_t total_items = 0;
        uint32_t committed_frames = 0;
        uint32_t first_off = 0u;
        uint32_t first_count = 0u;
        uint32_t last_data_pos = pinned_cp;
        uint32_t last_data_end = pinned_cp;
        uint32_t last_data_off = 0u;
        uint32_t last_data_count = 0u;
        uint32_t data_bytes_sum = 0u;
        uint32_t last_data_fb = 0u;
        bool stale = false;

        while ((take_latest || committed_frames < max_committed_frames) && (scan - pinned_cp) < avail_bytes) {
          if (ZERORING_UNLIKELY(g.cons_pos.load(std::memory_order_relaxed) != pinned_cp)) {
            stale = true;
            break;
          }
          const uint32_t off = scan & r.mask_;
          const uint32_t hdr = r.load_header(off, std::memory_order_acquire);
          if (ZERORING_UNLIKELY(g.cons_pos.load(std::memory_order_relaxed) != pinned_cp)) {
            stale = true;
            break;
          }

          const uint32_t kind = hdr & kKindMask;
          if (detail::IsFrameDataKind(kind)) {
            const uint32_t count = hdr & kPayloadMask;
            if (ZERORING_UNLIKELY(count == 0u || count > r.max_frame_elements_)) {
              stale = true;
              break;
            }
            const uint32_t fb = r.frame_bytes(count);
            if (ZERORING_UNLIKELY(fb > avail_bytes - (scan - pinned_cp))) {
              stale = true;
              break;
            }
            if (committed_frames == 0u) {
              first_off = off;
              first_count = count;
            }
            last_data_pos = scan;
            last_data_end = scan + fb;
            last_data_off = off;
            last_data_count = count;
            data_bytes_sum += fb;
            last_data_fb = fb;
            total_items += count;
            scan += fb;
            ++committed_frames;
            continue;
          }
          if (kind == kKindSkip) {
            const uint32_t skip_b = hdr & kPayloadMask;
            if (ZERORING_UNLIKELY(skip_b < kFrameAlign || skip_b > avail_bytes - (scan - pinned_cp) ||
                                  (skip_b & (kFrameAlign - 1u)) != 0u)) {
              stale = true;
              break;
            }
            scan += skip_b;
            continue;
          }
          break;  // kKindFree: producer still writing at `scan`.
        }

        if (ZERORING_UNLIKELY(stale)) {
          r.unpin_aborted(slot, g, pinned_cp);
          cp = g.cons_pos.load(std::memory_order_acquire);
          detail::SpinBackoffStep(spins);
          continue;
        }
        if (scan == pinned_cp) {
          r.unpin_aborted(slot, g, pinned_cp);
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_read_empty();
          return false;
        }

        const uint32_t target_end = (take_latest && committed_frames > 0u) ? last_data_end : scan;
        if (g.cons_pos.compare_exchange_weak(cp, target_end, std::memory_order_seq_cst, std::memory_order_acquire)) {
          if (ZERORING_UNLIKELY(committed_frames == 0u)) {
            // Claimed only SKIP frames: unpin immediately, trigger reclaim, and continue.
            slot->pin.store(0u, std::memory_order_release);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            r.try_advance_release(/*from_reader=*/true);
            cp = g.cons_pos.load(std::memory_order_acquire);
            continue;
          }
          if (ZERORING_UNLIKELY(take_latest)) {
            if (committed_frames > 1u) {
              g.dropped_frames.fetch_add(committed_frames - 1u, std::memory_order_relaxed);
              g.dropped_bytes.fetch_add(data_bytes_sum - last_data_fb, std::memory_order_relaxed);
            }
            // Only the delivered latest frame is marked consumed; skipped frames remain protected
            // under `RetentionPolicy::kAtLeastOneConsumed` until a sequential reader consumes them.
            r.mark_frame_consumed(last_data_off, last_data_count);
            if (last_data_pos != pinned_cp) {
              slot->pin.store(last_data_pos | 1u, std::memory_order_release);
              std::atomic_thread_fence(std::memory_order_seq_cst);
              r.try_advance_release(/*from_reader=*/true);
            }
            out = ClaimedSpan{last_data_pos, last_data_end, last_data_count, last_data_off, last_data_count};
            return true;
          }
          r.mark_span_consumed(pinned_cp, scan);
          out = ClaimedSpan{pinned_cp, scan, total_items, first_off, first_count};
          return true;
        }

        r.unpin_aborted(slot, g, pinned_cp);
        detail::SpinBackoffStep(spins);
      }
    }

    Batch take_pending_batch() noexcept {
      return pending_.template take_as_batch<false>(raw_);
    }

    Batch claim_batch(uint32_t max_committed_frames) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || group_ == nullptr)) return {};
      auto& r = *raw_;
      bool is_primary = false;
      PinSlot* const slot = r.pins_.acquire_reader_pin(primary_pin_, is_primary, r.memory_, r.allow_dynamic_chunks_);
      if (ZERORING_UNLIKELY(slot == nullptr)) return {};

      ClaimedSpan span;
      if (!try_claim_competing_span(slot, max_committed_frames, span)) {
        PinTable::release_unused(slot, is_primary);
        return {};
      }
      if (is_primary) {
        slot->owner.fetch_or(PinSlot::kBitBatch, std::memory_order_release);
      }
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.on_read_ok(span.total_items);
      }
      return Batch(raw_, slot, span.start_pos, span.end_pos, span.total_items);
    }

    bool try_pop_impl(T& out, bool allow_move) noexcept(kNothrowPop) {
      // Direct single-frame fast path using `primary_pin_` without `kBitBatch` RMWs when count == 1.
      if (ZERORING_LIKELY(primary_pin_ != nullptr &&
                          (primary_pin_->owner.load(std::memory_order_acquire) & PinSlot::kBitBatch) == 0u)) {
        return try_pop_direct(out, allow_move);
      }

      auto batch = claim_batch(1u);
      if (!batch) {
        return false;
      }
      pending_allow_move_ = allow_move;
      return pending_.consume_first_or_stash(
          raw_, batch, out, [allow_move](T& dst, T& src) noexcept(kNothrowPop) { assign_item_out(dst, src, allow_move); });
    }

    bool try_pop_direct(T& out, bool allow_move) noexcept(kNothrowPop) {
      auto& r = *raw_;
      PinSlot* const slot = primary_pin_;

      ClaimedSpan span;
      if (!try_claim_competing_span(slot, 1u, span)) {
        return false;
      }

      T* ptr = r.payload_at(span.first_data_off);
      if constexpr (kNothrowPop) {
        assign_item_out(out, ptr[0], allow_move);
      } else {
        struct DirectPinGuard {
          MpmcRing* ring;
          PinSlot* pin_slot;
          bool active;
          ~DirectPinGuard() noexcept {
            if (ZERORING_UNLIKELY(active)) {
              pin_slot->pin.store(0u, std::memory_order_release);
              std::atomic_thread_fence(std::memory_order_seq_cst);
              ring->try_advance_release(/*from_reader=*/true);
            }
          }
        };
        DirectPinGuard guard{&r, slot, true};
        assign_item_out(out, ptr[0], allow_move);
        guard.active = false;
      }

      if (ZERORING_LIKELY(span.first_data_count == 1u)) {
        slot->pin.store(0u, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        r.try_advance_release(/*from_reader=*/true);
        if (ZERORING_UNLIKELY(r.stats_enabled_)) {
          r.stats_.on_read_ok(1);
          r.stats_.on_release();
        }
        return true;
      }

      // Multi-element frame: hand off active `slot` to `pending_` for remaining elements.
      slot->owner.fetch_or(PinSlot::kBitBatch, std::memory_order_release);
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.on_read_ok(span.first_data_count);
      }
      pending_allow_move_ = allow_move;
      pending_.pin = slot;
      pending_.data_off = span.first_data_off;
      pending_.idx = 1u;
      pending_.count = span.first_data_count;
      return true;
    }

    static void assign_item_out(T& out, T& src, bool allow_move) noexcept(kNothrowPop) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        (void)allow_move;
        out = src;
      } else if constexpr (std::is_copy_assignable_v<T>) {
        if (allow_move) {
          out = std::move(src);
        } else {
          out = src;
        }
      } else {
        (void)allow_move;
        out = std::move(src);
      }
    }

    bool try_consume_pending(T& out) noexcept(kNothrowPop) {
      const bool allow_move = pending_allow_move_;
      return pending_.try_consume(
          raw_, out, [allow_move](T& dst, T& src) noexcept(kNothrowPop) { assign_item_out(dst, src, allow_move); });
    }

    bool is_drained_and_closed() const noexcept {
      if (raw_ == nullptr || group_ == nullptr) return true;
      auto& r = *raw_;
      return !pending_ && r.closed_.load(std::memory_order_acquire) &&
             group_->cons_pos.load(std::memory_order_acquire) == r.write_pos_.load(std::memory_order_acquire);
    }

    MpmcRing* raw_{nullptr};
    uint32_t group_id_{kDefaultGroupId};
    DeliveryMode delivery_mode_{DeliveryMode::kAuto};
    ConsumePolicy consume_policy_{ConsumePolicy::kSequential};
    bool is_strict_{true};
    bool pending_allow_move_{false};
    GroupSlot* group_{nullptr};
    PinSlot* primary_pin_{nullptr};
    CompactPendingFrame pending_{};
  };

  // ---------------------------------------------------------------------------
  // Subscriber (Dynamic exclusive 1-member broadcast group — zero-copy & copy-out)
  // ---------------------------------------------------------------------------
  class Subscriber {
   public:
    explicit Subscriber(const std::shared_ptr<MpmcRing>& ring, SubscribeStart start = SubscribeStart::kTail) noexcept
        : Subscriber(ring, SubscriberOptions{start, DeliveryMode::kAuto, ConsumePolicy::kSequential}) {}

    explicit Subscriber(MpmcRing& ring, SubscribeStart start = SubscribeStart::kTail) noexcept
        : Subscriber(ring, SubscriberOptions{start, DeliveryMode::kAuto, ConsumePolicy::kSequential}) {}

    explicit Subscriber(const std::shared_ptr<MpmcRing>& ring, const SubscriberOptions& opts) noexcept
        : raw_(ring.get()) {
      init_attach(opts);
    }

    explicit Subscriber(MpmcRing& ring, const SubscriberOptions& opts) noexcept : raw_(&ring) { init_attach(opts); }

    ~Subscriber() noexcept {
      pending_.release(raw_);
      if (raw_ != nullptr) {
        if (primary_pin_ != nullptr) {
          PinTable::release_primary(primary_pin_);
        }
        if (group_ != nullptr) {
          raw_->detach_group(group_, /*is_subscriber=*/true);
        }
      }
    }

    Subscriber(const Subscriber&) = delete;
    Subscriber& operator=(const Subscriber&) = delete;
    Subscriber(Subscriber&&) = delete;
    Subscriber& operator=(Subscriber&&) = delete;

    bool valid() const noexcept { return group_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }
    bool is_strict() const noexcept { return is_strict_; }
    DeliveryMode delivery_mode() const noexcept { return delivery_mode_; }
    ConsumePolicy consume_policy() const noexcept { return consume_policy_; }

    uint64_t dropped_frames() const noexcept {
      return group_ != nullptr ? static_cast<uint64_t>(group_->dropped_frames.load(std::memory_order_acquire)) : 0u;
    }
    uint64_t dropped_bytes() const noexcept {
      return group_ != nullptr ? static_cast<uint64_t>(group_->dropped_bytes.load(std::memory_order_acquire)) : 0u;
    }
    uint64_t take_dropped_frames() noexcept {
      return group_ != nullptr ? static_cast<uint64_t>(group_->dropped_frames.exchange(0u, std::memory_order_acq_rel))
                               : 0u;
    }
    uint64_t take_dropped_bytes() noexcept {
      last_reported_dropped_bytes_ = 0u;
      return group_ != nullptr ? static_cast<uint64_t>(group_->dropped_bytes.exchange(0u, std::memory_order_acq_rel))
                               : 0u;
    }

    // Non-blocking zero-copy batch read yielding `Chunk<const T>`. Holds hazard pin until `SubBatch::release()`.
    SubBatch try_read() noexcept {
      if (ZERORING_UNLIKELY(pending_)) {
        return take_pending_sub_batch();
      }
      return claim_sub_batch(kMaxBatchFrames);
    }

    // Blocking zero-copy batch read (returns empty batch only when closed and drained or invalid).
    SubBatch read() noexcept {
      if (raw_ == nullptr || group_ == nullptr) return {};
      return raw_->notify_.template wait_data_forever<SubBatch>( [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    SubBatch read_for(std::chrono::nanoseconds timeout) noexcept {
      if (raw_ == nullptr || group_ == nullptr) return {};
      return raw_->notify_.template wait_data_for<SubBatch>( timeout, [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    SubBatch read_until(std::chrono::steady_clock::time_point deadline) noexcept {
      if (raw_ == nullptr || group_ == nullptr) return {};
      return raw_->notify_.template wait_data_until<SubBatch>( deadline, [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    template <typename WakePred>
    SubBatch pop_batch_for(std::chrono::nanoseconds timeout, WakePred&& wake_pred) noexcept {
      if (raw_ == nullptr || group_ == nullptr) return {};
      bool woke_by_pred = false;
      auto batch = raw_->notify_.template wait_data_for<SubBatch>( timeout, [&]() noexcept { return try_read(); },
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

    static constexpr bool kNothrowCopyOut =
        (ZERORING_HAS_EXCEPTIONS == 0) || std::is_trivially_copyable_v<T> || std::is_nothrow_copy_assignable_v<T>;

    // Non-blocking single-frame copy-out read (ideal under `kDropOldest`: pins ONLY during copy, never stalls
    // producers).
    ReadResult try_read(T* dst, size_t max_count) noexcept(kNothrowCopyOut) {
      static_assert(std::is_copy_assignable_v<T>,
                    "MpmcRing::Subscriber::try_read requires copy-assignable T (use zero-copy try_read() for "
                    "move-only T)");
      ReadResult res{};
      if (ZERORING_UNLIKELY(raw_ == nullptr || group_ == nullptr)) return res;

      if (ZERORING_UNLIKELY(pending_)) {
        const size_t avail = pending_.count - pending_.idx;
        res.required = avail;
        if (ZERORING_UNLIKELY(dst == nullptr || max_count < avail)) {
          res.dropped_bytes = peek_dropped_bytes_delta();
          res.truncated = true;
          return res;
        }
        const T* src = raw_->payload_at(pending_.data_off) + pending_.idx;
        if constexpr (std::is_trivially_copyable_v<T>) {
          std::memcpy(dst, src, avail * sizeof(T));
        } else {
          for (size_t i = 0; i < avail; ++i) {
            dst[i] = src[i];
          }
        }
        res.count = avail;
        res.dropped_bytes = consume_dropped_bytes_delta();
        pending_.release(raw_);
        return res;
      }

      auto& r = *raw_;
      auto& g = *group_;

      bool is_primary = false;
      PinSlot* const slot = r.pins_.acquire_reader_pin(primary_pin_, is_primary, r.memory_, r.allow_dynamic_chunks_);
      if (ZERORING_UNLIKELY(slot == nullptr)) return res;

      for (;;) {
        uint32_t rp = 0u;
        uint32_t dist_rp = 0u;
        if (!pin_exclusive_cursor(slot, rp, dist_rp)) {
          PinTable::release_unused(slot, is_primary);
          res.dropped_bytes = peek_dropped_bytes_delta();
          return res;
        }

        const bool take_latest = (consume_policy_ == ConsumePolicy::kLatest);
        uint32_t scan = rp;
        uint32_t data_pos = rp;
        uint32_t data_off = 0u;
        uint32_t data_count = 0u;
        uint32_t data_end = rp;
        uint32_t data_frames_seen = 0u;
        uint32_t data_bytes_sum = 0u;
        uint32_t last_data_fb = 0u;
        bool found_data = false;

        while ((scan - rp) < dist_rp) {
          const uint32_t off = scan & r.mask_;
          const uint32_t hdr = r.load_header(off, std::memory_order_acquire);
          const uint32_t kind = hdr & kKindMask;
          if (detail::IsFrameDataKind(kind)) {
            const uint32_t cnt = hdr & kPayloadMask;
            const uint32_t fb = r.frame_bytes(cnt);
            data_pos = scan;
            data_off = off;
            data_count = cnt;
            data_bytes_sum += fb;
            last_data_fb = fb;
            scan += fb;
            data_end = scan;
            ++data_frames_seen;
            found_data = true;
            if (!take_latest) {
              break;
            }
            continue;
          }
          if (kind == kKindSkip) {
            scan += (hdr & kPayloadMask);
            continue;
          }
          break;
        }

        if (!found_data) {
          if (scan != rp) {
            g.cons_pos.store(scan, std::memory_order_release);
            slot->pin.store(0u, std::memory_order_release);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            r.try_advance_release(/*from_reader=*/true);
            continue;
          }
          unpin_and_finish_empty(slot, is_primary);
          res.dropped_bytes = peek_dropped_bytes_delta();
          return res;
        }

        res.required = data_count;
        if (ZERORING_UNLIKELY(dst == nullptr || max_count < data_count)) {
          res.dropped_bytes = peek_dropped_bytes_delta();
          res.truncated = true;
          unpin_and_finish_empty(slot, is_primary);
          return res;
        }

        const T* src = r.payload_at(data_off);
        if constexpr (std::is_trivially_copyable_v<T>) {
          std::memcpy(dst, src, data_count * sizeof(T));
        } else if constexpr (kNothrowCopyOut) {
          for (uint32_t i = 0; i < data_count; ++i) {
            dst[i] = src[i];
          }
        } else {
          struct SubPinGuard {
            Subscriber* self;
            PinSlot* pin_slot;
            bool primary;
            bool active;
            ~SubPinGuard() noexcept {
              if (ZERORING_UNLIKELY(active)) {
                self->unpin_and_finish_empty(pin_slot, primary);
              }
            }
          };
          SubPinGuard guard{this, slot, is_primary, true};
          for (uint32_t i = 0; i < data_count; ++i) {
            dst[i] = src[i];
          }
          guard.active = false;
        }
        res.count = data_count;

        r.mark_frame_consumed(data_off, data_count);
        if (ZERORING_UNLIKELY(take_latest && data_frames_seen > 1u)) {
          g.dropped_frames.fetch_add(data_frames_seen - 1u, std::memory_order_relaxed);
          g.dropped_bytes.fetch_add(data_bytes_sum - last_data_fb, std::memory_order_relaxed);
        }
        res.dropped_bytes = consume_dropped_bytes_delta();

        // Advance `cons_pos` while `pin` still owns exclusive access, then unpin immediately.
        g.cons_pos.store(data_end, std::memory_order_release);
        slot->pin.store(0u, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        PinTable::release_unused(slot, is_primary);
        r.try_advance_release(/*from_reader=*/true);
        if (ZERORING_UNLIKELY(r.stats_enabled_)) {
          r.stats_.on_read_ok(data_count);
          r.stats_.on_release();
        }
        return res;
      }
    }

    // Blocking single-frame copy-out read (returns truncated immediately or empty on close + drain).
    ReadResult read(T* dst, size_t max_count) noexcept(kNothrowCopyOut) {
      if (raw_ == nullptr || group_ == nullptr) return {};
      bool truncated_flag = false;
      ReadResult last_truncated{};
      auto out = raw_->notify_.template wait_data_forever<ReadResult>(
          [&]() noexcept(kNothrowCopyOut) -> ReadResult {
            auto res = try_read(dst, max_count);
            if (res.truncated) {
              truncated_flag = true;
              last_truncated = res;
            }
            return res;
          },
          [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &raw_->stats_);
      return truncated_flag ? last_truncated : out;
    }

    ReadResult read_for(T* dst, size_t max_count, std::chrono::nanoseconds timeout) noexcept(kNothrowCopyOut) {
      if (raw_ == nullptr || group_ == nullptr) return {};
      bool truncated_flag = false;
      ReadResult last_truncated{};
      auto out = raw_->notify_.template wait_data_for<ReadResult>( timeout,
          [&]() noexcept(kNothrowCopyOut) -> ReadResult {
            auto res = try_read(dst, max_count);
            if (res.truncated) {
              truncated_flag = true;
              last_truncated = res;
            }
            return res;
          },
          [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &raw_->stats_);
      return truncated_flag ? last_truncated : out;
    }

    ReadResult read_until(T* dst, size_t max_count,
                          std::chrono::steady_clock::time_point deadline) noexcept(kNothrowCopyOut) {
      if (raw_ == nullptr || group_ == nullptr) return {};
      bool truncated_flag = false;
      ReadResult last_truncated{};
      auto out = raw_->notify_.template wait_data_until<ReadResult>( deadline,
          [&]() noexcept(kNothrowCopyOut) -> ReadResult {
            auto res = try_read(dst, max_count);
            if (res.truncated) {
              truncated_flag = true;
              last_truncated = res;
            }
            return res;
          },
          [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &raw_->stats_);
      return truncated_flag ? last_truncated : out;
    }

    ZERORING_NODISCARD bool try_pop(T& out) noexcept(kNothrowCopyOut) {
      static_assert(std::is_copy_assignable_v<T>,
                    "MpmcRing::Subscriber::try_pop requires copy-assignable T (use zero-copy read() for move-only T)");
      if (try_consume_pending(out)) {
        return true;
      }
      auto batch = claim_sub_batch(1u);
      if (!batch) {
        return false;
      }
      return pending_.consume_first_or_stash(
          raw_, batch, out, [](T& dst, const T& src) noexcept(kNothrowCopyOut) { dst = src; });
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept(kNothrowCopyOut) {
      if (try_consume_pending(out)) return true;
      if (raw_ == nullptr || group_ == nullptr) return false;
      return raw_->notify_.template wait_data_for<bool>( timeout, [&]() noexcept(kNothrowCopyOut) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    void pop(T& out) {
      if (try_consume_pending(out)) return;
      if (raw_ == nullptr || group_ == nullptr) return;
      (void)raw_->notify_.template wait_data_forever<bool>( [&]() noexcept(kNothrowCopyOut) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

   private:
    void init_attach(const SubscriberOptions& opts) noexcept {
      if (raw_ == nullptr) return;
      delivery_mode_ = opts.delivery;
      consume_policy_ = opts.consume;
      is_strict_ = raw_->resolve_strict(opts.delivery);
      if (is_strict_ && opts.consume == ConsumePolicy::kLatest) {
        return;
      }
      primary_pin_ = raw_->acquire_primary_pin();
      if (primary_pin_ == nullptr) {
        return;
      }
      group_ = raw_->attach_subscriber_group(&embedded_group_, opts.start, is_strict_, primary_pin_);
      if (group_ == nullptr) {
        PinTable::release_primary(primary_pin_);
        primary_pin_ = nullptr;
      }
    }

    bool pin_exclusive_cursor(PinSlot* slot, uint32_t& out_rp, uint32_t& out_dist_rp) noexcept {
      auto& r = *raw_;
      auto& g = *group_;
      uint32_t spins = 0u;
      for (;;) {
        const uint32_t rp = g.cons_pos.load(std::memory_order_acquire);
        uint32_t wp = r.write_pos_.load(std::memory_order_acquire);
        if (rp == wp) {
          return false;
        }
        if (ZERORING_UNLIKELY(static_cast<uint32_t>(wp - rp) > r.capacity_bytes_)) {
          detail::SpinBackoffStep(spins);
          continue;
        }

        slot->pin.store(rp | 1u, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        const uint32_t ev = r.evict_probe_pos_.load(std::memory_order_acquire);
        const uint32_t rp_check = g.cons_pos.load(std::memory_order_acquire);
        wp = r.write_pos_.load(std::memory_order_acquire);

        const uint32_t dist_rp = wp - rp;
        if (ZERORING_UNLIKELY(rp_check != rp || dist_rp > r.capacity_bytes_ || core::IsPosBehind(rp, ev))) {
          slot->pin.store(0u, std::memory_order_release);
          std::atomic_thread_fence(std::memory_order_seq_cst);
          detail::SpinBackoffStep(spins);
          continue;
        }
        out_rp = rp;
        out_dist_rp = dist_rp;
        return true;
      }
    }

    uint64_t peek_dropped_bytes_delta() const noexcept {
      if (group_ == nullptr) return 0u;
      const uint32_t cur = group_->dropped_bytes.load(std::memory_order_acquire);
      return static_cast<uint64_t>(static_cast<uint32_t>(cur - last_reported_dropped_bytes_));
    }

    uint64_t consume_dropped_bytes_delta() noexcept {
      if (group_ == nullptr) return 0u;
      const uint32_t cur = group_->dropped_bytes.load(std::memory_order_acquire);
      const uint32_t delta = static_cast<uint32_t>(cur - last_reported_dropped_bytes_);
      last_reported_dropped_bytes_ = cur;
      return static_cast<uint64_t>(delta);
    }

    SubBatch take_pending_sub_batch() noexcept {
      return pending_.template take_as_batch<true>(raw_);
    }

    void unpin_and_finish_empty(PinSlot* slot, bool is_primary) noexcept {
      auto& r = *raw_;
      slot->pin.store(0u, std::memory_order_release);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      PinTable::release_unused(slot, is_primary);
      if (ZERORING_UNLIKELY(r.evict_request_bytes_.load(std::memory_order_acquire) != 0u)) {
        r.try_advance_release();
      }
    }

    SubBatch claim_sub_batch(uint32_t max_committed_frames) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || group_ == nullptr)) return {};
      auto& r = *raw_;
      auto& g = *group_;

      bool is_primary = false;
      PinSlot* const slot = r.pins_.acquire_reader_pin(primary_pin_, is_primary, r.memory_, r.allow_dynamic_chunks_);
      if (ZERORING_UNLIKELY(slot == nullptr)) return {};

      for (;;) {
        uint32_t rp = 0u;
        uint32_t dist_rp = 0u;
        if (!pin_exclusive_cursor(slot, rp, dist_rp)) {
          PinTable::release_unused(slot, is_primary);
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_read_empty();
          return {};
        }

        const bool take_latest = (consume_policy_ == ConsumePolicy::kLatest);
        uint32_t scan = rp;
        size_t total_items = 0;
        uint32_t committed_frames = 0;
        uint32_t last_data_pos = rp;
        uint32_t last_data_off = 0u;
        uint32_t last_data_count = 0u;
        uint32_t last_data_end = rp;
        uint32_t data_bytes_sum = 0u;
        uint32_t last_data_fb = 0u;

        while ((take_latest || committed_frames < max_committed_frames) && (scan - rp) < dist_rp) {
          const uint32_t off = scan & r.mask_;
          const uint32_t hdr = r.load_header(off, std::memory_order_acquire);
          const uint32_t kind = hdr & kKindMask;
          if (detail::IsFrameDataKind(kind)) {
            const uint32_t count = hdr & kPayloadMask;
            const uint32_t fb = r.frame_bytes(count);
            last_data_pos = scan;
            last_data_off = off;
            last_data_count = count;
            data_bytes_sum += fb;
            last_data_fb = fb;
            total_items += count;
            scan += fb;
            last_data_end = scan;
            ++committed_frames;
            continue;
          }
          if (kind == kKindSkip) {
            scan += (hdr & kPayloadMask);
            continue;
          }
          break;
        }

        if (scan == rp) {
          unpin_and_finish_empty(slot, is_primary);
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_read_empty();
          return {};
        }

        if (ZERORING_UNLIKELY(committed_frames == 0u)) {
          g.cons_pos.store(scan, std::memory_order_release);
          slot->pin.store(0u, std::memory_order_release);
          std::atomic_thread_fence(std::memory_order_seq_cst);
          r.try_advance_release(/*from_reader=*/true);
          continue;
        }

        if (ZERORING_UNLIKELY(take_latest)) {
          r.mark_frame_consumed(last_data_off, last_data_count);
          if (committed_frames > 1u) {
            g.dropped_frames.fetch_add(committed_frames - 1u, std::memory_order_relaxed);
            g.dropped_bytes.fetch_add(data_bytes_sum - last_data_fb, std::memory_order_relaxed);
          }
          // Advance `g.cons_pos` BEFORE narrowing `slot->pin` so `try_advance_release` sees
          // `g.cons_pos >= last_data_end` and can reclaim `[rp, last_data_pos)` immediately.
          g.cons_pos.store(last_data_end, std::memory_order_release);
          if (is_primary) {
            slot->owner.fetch_or(PinSlot::kBitBatch, std::memory_order_release);
          }
          if (last_data_pos != rp) {
            slot->pin.store(last_data_pos | 1u, std::memory_order_release);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            r.try_advance_release(/*from_reader=*/true);
          }
          if (ZERORING_UNLIKELY(r.stats_enabled_)) {
            r.stats_.on_read_ok(last_data_count);
          }
          return SubBatch(raw_, slot, last_data_pos, last_data_end, last_data_count);
        }

        r.mark_span_consumed(rp, scan);
        // Advance `g.cons_pos` while `slot->pin == (rp | 1u)` stays active inside `SubBatch`.
        g.cons_pos.store(scan, std::memory_order_release);
        if (is_primary) {
          slot->owner.fetch_or(PinSlot::kBitBatch, std::memory_order_release);
        }
        if (ZERORING_UNLIKELY(r.stats_enabled_)) {
          r.stats_.on_read_ok(total_items);
        }
        return SubBatch(raw_, slot, rp, scan, total_items);
      }
    }

    bool try_consume_pending(T& out) noexcept(kNothrowCopyOut) {
      return pending_.try_consume(raw_, out, [](T& dst, const T& src) noexcept(kNothrowCopyOut) { dst = src; });
    }

    bool is_drained_and_closed() const noexcept {
      if (raw_ == nullptr || group_ == nullptr) return true;
      auto& r = *raw_;
      return !pending_ && r.closed_.load(std::memory_order_acquire) &&
             group_->cons_pos.load(std::memory_order_acquire) == r.write_pos_.load(std::memory_order_acquire);
    }

    MpmcRing* raw_{nullptr};
    DeliveryMode delivery_mode_{DeliveryMode::kAuto};
    ConsumePolicy consume_policy_{ConsumePolicy::kSequential};
    bool is_strict_{true};
    uint32_t last_reported_dropped_bytes_{0u};
    GroupSlot embedded_group_{};
    GroupSlot* group_{nullptr};
    PinSlot* primary_pin_{nullptr};
    CompactPendingFrame pending_{};
  };

  // ---------------------------------------------------------------------------
  // Factory & Lifecycle
  // ---------------------------------------------------------------------------
  static constexpr uint32_t FrameBytesConst(uint32_t elem_count) noexcept { return Geo::FrameBytesConst(elem_count); }

  static constexpr size_t StaticRequiredBytes(size_t capacity_bytes) noexcept {
    const size_t min_frame = static_cast<size_t>(FrameBytesConst(1u));
    const size_t min_arena = (kFrameAlign * 2u) > min_frame ? (kFrameAlign * 2u) : min_frame;
    const size_t req = capacity_bytes > min_arena ? capacity_bytes : min_arena;
    return static_cast<size_t>(core::RoundUpPowOfTwo(static_cast<uint32_t>(req)));
  }

  static size_t RequiredBufferBytes(const MpmcOptions& options = MpmcOptions{}) {
    return NormalizeCapacityBytes(options);
  }

  using SharedProducer = SharedHandle<MpmcRing, Producer>;
  using SharedConsumer = SharedHandle<MpmcRing, Consumer>;
  using SharedSubscriber = SharedHandle<MpmcRing, Subscriber>;

  static std::shared_ptr<MpmcRing> Create(const MpmcOptions& options = MpmcOptions{}) {
    return std::shared_ptr<MpmcRing>(new MpmcRing(options));
  }

  explicit MpmcRing(const MpmcOptions& options = MpmcOptions{})
      : capacity_bytes_(NormalizeCapacityBytes(options)),
        mask_(capacity_bytes_ - 1u),
        max_subscribers_(options.max_subscribers),
        max_frame_elements_(Geo::ComputeMaxFrameElements(capacity_bytes_)),
        overflow_policy_(options.overflow_policy),
        retention_policy_(options.retention_policy),
        drop_when_no_readers_(options.drop_when_no_readers),
        allow_dynamic_chunks_(options.external_buffer == nullptr),
        notify_watermark_mask_(NormalizeWatermarkMask(options.notify_watermark_bytes, capacity_bytes_)),
        stats_enabled_(options.telemetry != TelemetryLevel::kOff),
        memory_(options.memory != nullptr ? options.memory : DefaultMemoryResource()),
        notify_(options.notify_hooks),
        arena_(memory_, capacity_bytes_, options.external_buffer, options.external_bytes),
        stats_(options.telemetry) {}

  ~MpmcRing() noexcept {
    arena_.destroy_frames_in_span(release_pos_.load(std::memory_order_relaxed),
                                  write_pos_.load(std::memory_order_relaxed), capacity_bytes_, mask_);
    groups_.destroy(memory_);
    pins_.destroy(memory_);
  }

  MpmcRing(const MpmcRing&) = delete;
  MpmcRing& operator=(const MpmcRing&) = delete;

  void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed) {
      notify_data();
      notify_space();
    }
  }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { notify_.set(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return notify_.get(); }

  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }

  bool empty() const noexcept {
    const uint32_t wp = write_pos_.load(std::memory_order_acquire);
    const size_t ag = groups_.active_groups();
    const auto& g0 = groups_.default_group();
    if (ag == 1u && g0.state.load(std::memory_order_acquire) == GroupSlot::kActive) {
      return g0.cons_pos.load(std::memory_order_acquire) == wp;
    }
    return release_pos_.load(std::memory_order_acquire) == wp;
  }

  size_t capacity_bytes() const noexcept { return capacity_bytes_; }
  size_t max_frame_elements() const noexcept { return max_frame_elements_; }
  size_t max_subscribers() const noexcept { return max_subscribers_; }
  size_t active_groups() const noexcept { return groups_.active_groups(); }
  size_t active_subscribers() const noexcept { return groups_.active_subscribers(); }
  size_t active_consumers() const noexcept { return groups_.active_consumers(); }
  size_t strict_groups() const noexcept { return groups_.strict_groups(); }
  size_t best_effort_groups() const noexcept { return groups_.best_effort_groups(); }
  OverflowPolicy overflow_policy() const noexcept { return overflow_policy_; }
  RetentionPolicy retention_policy() const noexcept { return retention_policy_; }
  size_t evicted_frames() const noexcept { return evicted_frames_.load(std::memory_order_acquire); }
  size_t evicted_bytes() const noexcept { return evicted_bytes_.load(std::memory_order_acquire); }
  QueueStats stats() const noexcept { return stats_.snapshot(); }
  size_t group_members(uint32_t group_id) const noexcept { return groups_.group_members(group_id); }

  bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept {
    std::atomic_thread_fence(std::memory_order_release);
    notify_data();
    uint32_t target = write_pos_.load(std::memory_order_acquire);
    return notify_.template wait_space_for<bool>(
        timeout,
        [&]() noexcept {
          const uint32_t wp = write_pos_.load(std::memory_order_acquire);
          if (ZERORING_UNLIKELY(core::IsPosBehind(wp, target))) {
            target = wp;
          }
          return !core::IsPosBehind(release_pos_.load(std::memory_order_acquire), target);
        },
        []() noexcept { return false; }, nullptr);
  }

  void notify_consumers() noexcept { notify_data(); }
  void notify_producers() noexcept { notify_space(); }
  void notify() noexcept {
    notify_data();
    notify_space();
  }

 private:
  friend Reservation;

  uint32_t arena_mask() const noexcept { return mask_; }

  // Uncontended Shrink-on-Commit / Cancel tail rewind: reclaims unused reserved bytes
  // immediately without emitting a trailing SKIP frame. Strictly zeroes the rewound
  // payload region before rewinding `write_pos_` to uphold the Aeron zero-arena invariant.
  bool try_shrink_frame_tail(uint32_t frame_pos, uint32_t reserved_bytes, uint32_t used_bytes) noexcept {
    const uint32_t claim_end = frame_pos + reserved_bytes;
    if (write_pos_.load(std::memory_order_relaxed) != claim_end) {
      return false;
    }
    const uint32_t frame_off = frame_pos & mask_;
    if (used_bytes == 0u) {
      if (reserved_bytes > static_cast<uint32_t>(kPayloadOffset)) {
        arena_.zero_bytes(frame_off + static_cast<uint32_t>(kPayloadOffset),
                          reserved_bytes - static_cast<uint32_t>(kPayloadOffset));
      }
    } else {
      arena_.zero_bytes(frame_off + used_bytes, reserved_bytes - used_bytes);
    }
    uint32_t expected = claim_end;
    const uint32_t shrunk_end = frame_pos + used_bytes;
    if (write_pos_.compare_exchange_strong(expected, shrunk_end, std::memory_order_acq_rel,
                                           std::memory_order_relaxed)) {
      notify_space();
      return true;
    }
    return false;
  }

  void on_frame_committed(uint32_t committable) noexcept {
    notify_after_publish();
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_.on_commit(committable);
    }
  }

  void on_frame_cancelled() noexcept {
    notify_after_publish();
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_.on_cancel();
    }
  }

  static uint32_t NormalizeCapacityBytes(const MpmcOptions& opt) {
    const size_t min_arena = std::max<size_t>(kFrameAlign * 2u, static_cast<size_t>(FrameBytesConst(1u)));
    return Geo::NormalizeCapacityBytes(
        opt.capacity_bytes, opt.capacity, min_arena, kMaxBufferBytes, "zeroring::MpmcRing capacity overflows size_t",
        "zeroring::MpmcRing default overflows", "zeroring::MpmcRing capacity_bytes exceeds 512 MiB limit");
  }

  uint32_t frame_bytes(uint32_t elem_count) const noexcept { return FrameBytesConst(elem_count); }
  uint32_t header_step(uint32_t hdr) const noexcept { return Geo::HeaderStep(hdr); }
  T* payload_at(uint32_t frame_offset) const noexcept { return arena_.payload_at(frame_offset); }
  uint32_t load_header(uint32_t byte_offset, std::memory_order order) const noexcept {
    return arena_.load_header(byte_offset, order);
  }
  void store_header(uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    arena_.store_header(byte_offset, value, order);
  }

  bool resolve_strict(DeliveryMode mode) const noexcept {
    if (mode == DeliveryMode::kStrict) return true;
    if (mode == DeliveryMode::kBestEffort) return false;
    return overflow_policy_ == OverflowPolicy::kWaitAllReaders;
  }

  bool can_evict() const noexcept {
    return overflow_policy_ == OverflowPolicy::kDropOldest || groups_.best_effort_groups() > 0u;
  }

  void mark_frame_consumed(uint32_t byte_off, uint32_t elem_count) noexcept {
    if (ZERORING_LIKELY(retention_policy_ == RetentionPolicy::kDefault)) return;
    const uint32_t hdr = load_header(byte_off, std::memory_order_relaxed);
    if ((hdr & kKindMask) == kKindData) {
      store_header(byte_off, kKindDataConsumed | elem_count, std::memory_order_release);
    }
  }

  void mark_span_consumed(uint32_t start_pos, uint32_t end_pos) noexcept {
    if (ZERORING_LIKELY(retention_policy_ == RetentionPolicy::kDefault)) return;
    uint32_t p = start_pos;
    while (p != end_pos && static_cast<uint32_t>(end_pos - p) <= capacity_bytes_) {
      const uint32_t off = p & mask_;
      const uint32_t hdr = load_header(off, std::memory_order_relaxed);
      const uint32_t kind = hdr & kKindMask;
      if (kind == kKindData) {
        const uint32_t cnt = hdr & kPayloadMask;
        store_header(off, kKindDataConsumed | cnt, std::memory_order_release);
        p += frame_bytes(cnt);
      } else if (kind == kKindDataConsumed) {
        p += frame_bytes(hdr & kPayloadMask);
      } else if (kind == kKindSkip) {
        p += (hdr & kPayloadMask);
      } else {
        break;
      }
    }
  }

  // Called strictly inside `reclaim_serializer_` when `retention_policy_ == kAtLeastOneConsumed`.
  uint32_t advance_consumed_pos_locked() noexcept {
    uint32_t cp = consumed_pos_.load(std::memory_order_relaxed);
    const uint32_t rel = release_pos_.load(std::memory_order_relaxed);
    if (core::IsPosBehind(cp, rel)) {
      cp = rel;
    }
    const uint32_t wp = write_pos_.load(std::memory_order_acquire);
    while (cp != wp && static_cast<uint32_t>(wp - cp) <= capacity_bytes_ &&
           static_cast<uint32_t>(cp - rel) < capacity_bytes_) {
      const uint32_t off = cp & mask_;
      const uint32_t hdr = load_header(off, std::memory_order_acquire);
      if ((hdr & kKindConsumedOrSkipBit) == 0u) {
        break;
      }
      const uint32_t step = header_step(hdr);
      if (step == 0u || static_cast<uint32_t>(wp - cp) < step) {
        break;
      }
      cp += step;
    }
    consumed_pos_.store(cp, std::memory_order_release);
    return cp;
  }

  // Resolves the attach cursor for `SubscribeStart::kTail` and `SubscribeStart::kLatestSample`.
  // Stops at the first uncommitted (`kKindFree`) header so `g.cons_pos` never lands past an
  // in-flight reservation that might later rewind `write_pos_` via Shrink-on-Commit.
  // Leaves `attach_pin->pin` active if a scan occurred so caller can publish `g.cons_pos` & `kActive`
  // before releasing the pin (eliminating any eviction race window).
  uint32_t resolve_attach_pos(SubscribeStart start_mode, PinSlot* attach_pin, uint32_t min_floor,
                              bool use_min_floor) noexcept {
    uint32_t spins = 0u;
    for (;;) {
      const uint32_t ev = evict_pos_.load(std::memory_order_acquire);
      const uint32_t start = (use_min_floor && core::IsPosBehind(ev, min_floor)) ? min_floor : ev;
      uint32_t wp = write_pos_.load(std::memory_order_acquire);
      if (start == wp) {
        return start;
      }
      if (ZERORING_UNLIKELY(static_cast<uint32_t>(wp - start) > capacity_bytes_)) {
        detail::SpinBackoffStep(spins);
        continue;
      }
      if (attach_pin != nullptr) {
        attach_pin->pin.store(start | 1u, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        const uint32_t ev2 = evict_probe_pos_.load(std::memory_order_acquire);
        wp = write_pos_.load(std::memory_order_acquire);
        if (ZERORING_UNLIKELY(core::IsPosBehind(start, ev2) || static_cast<uint32_t>(wp - start) > capacity_bytes_)) {
          attach_pin->pin.store(0u, std::memory_order_release);
          std::atomic_thread_fence(std::memory_order_seq_cst);
          detail::SpinBackoffStep(spins);
          continue;
        }
      }

      if (start_mode == SubscribeStart::kOldestAvailable) {
        return start;
      }

      uint32_t scan = start;
      uint32_t last_data = start;
      bool found = false;
      while (scan != wp && static_cast<uint32_t>(wp - scan) <= capacity_bytes_) {
        const uint32_t off = scan & mask_;
        const uint32_t hdr = load_header(off, std::memory_order_acquire);
        const uint32_t step = header_step(hdr);
        if (step == 0u || static_cast<uint32_t>(wp - scan) < step) {
          break;
        }
        if (detail::IsFrameDataKind(hdr & kKindMask)) {
          last_data = scan;
          found = true;
        }
        scan += step;
      }
      if (start_mode == SubscribeStart::kLatestSample && found) {
        return last_data;
      }
      return scan;
    }
  }

  void notify_data() const noexcept { notify_.notify_data(); }
  void notify_space() const noexcept { notify_.notify_space(); }

  void notify_after_publish() noexcept {
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_data();
      if (ZERORING_UNLIKELY(can_evict() || (drop_when_no_readers_ && groups_.active_groups() == 0u))) {
        notify_.notify_space();
      }
    }
  }

  GroupSlot* attach_consumer_group(uint32_t group_id, SubscribeStart start, bool is_strict,
                                   PinSlot* attach_pin) noexcept {
    GroupSlot* g = groups_.attach_consumer(
        group_id, start, is_strict, !std::is_trivially_copyable_v<T>, evict_pos_, memory_, allow_dynamic_chunks_,
        attach_pin, [this](SubscribeStart mode, PinSlot* pin, uint32_t min_floor, bool use_floor) noexcept {
          return resolve_attach_pos(mode, pin, min_floor, use_floor);
        });
    if constexpr (!std::is_trivially_copyable_v<T> && !std::is_copy_assignable_v<T>) {
      if (g != nullptr && groups_.extra_groups_ever_used()) {
        notify_data();
      }
    }
    if (g != nullptr &&
        (start != SubscribeStart::kOldestAvailable || evict_request_bytes_.load(std::memory_order_acquire) != 0u)) {
      try_advance_release(/*from_reader=*/true);
    }
    return g;
  }

  GroupSlot* attach_subscriber_group(GroupSlot* intrusive_slot, SubscribeStart start, bool is_strict,
                                     PinSlot* attach_pin) noexcept {
    GroupSlot* g = groups_.attach_subscriber(
        intrusive_slot, start, is_strict, max_subscribers_, !std::is_trivially_copyable_v<T>, evict_pos_, memory_,
        allow_dynamic_chunks_, attach_pin,
        [this](SubscribeStart mode, PinSlot* pin, uint32_t min_floor, bool use_floor) noexcept {
          return resolve_attach_pos(mode, pin, min_floor, use_floor);
        });
    if constexpr (!std::is_trivially_copyable_v<T> && !std::is_copy_assignable_v<T>) {
      if (g != nullptr && groups_.extra_groups_ever_used()) {
        notify_data();
      }
    }
    if (g != nullptr &&
        (start != SubscribeStart::kOldestAvailable || evict_request_bytes_.load(std::memory_order_acquire) != 0u)) {
      try_advance_release(/*from_reader=*/true);
    }
    return g;
  }

  void detach_group(GroupSlot* g, bool is_subscriber) noexcept {
    const bool was_strict = (g->is_strict.load(std::memory_order_relaxed) != 0u);
    if (groups_.detach(g, is_subscriber)) {
      try_advance_release(/*from_reader=*/true);
      if (was_strict || (drop_when_no_readers_ && groups_.active_groups() == 0u)) {
        notify_space();
      }
    }
  }

  PinSlot* acquire_primary_pin() noexcept {
    return pins_.acquire_slot(PinSlot::kBitReader, memory_, allow_dynamic_chunks_);
  }

  void unpin_aborted(PinSlot* s, GroupSlot& g, uint32_t pinned_cp) noexcept {
    s->pin.store(0u, std::memory_order_release);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (ZERORING_UNLIKELY(g.cons_pos.load(std::memory_order_acquire) != pinned_cp ||
                          evict_request_bytes_.load(std::memory_order_acquire) != 0u)) {
      try_advance_release();
    }
  }

  // Normal non-destructive reclamation of already-consumed prefix `[release_pos_, limit)`.
  bool drain_released_prefix() noexcept {
    // Lean fast path for pure default-Group-0 MPMC (zero extra groups/subscribers ever attached).
    if (ZERORING_LIKELY(!groups_.extra_groups_ever_used() && !drop_when_no_readers_ &&
                        retention_policy_ == RetentionPolicy::kDefault)) {
      bool advanced = false;
      bool fallback_to_general = false;
      for (;;) {
        const uint32_t rel = release_pos_.load(std::memory_order_relaxed);
        const uint32_t cp = groups_.default_group().cons_pos.load(std::memory_order_acquire);
        if (cp == rel || static_cast<uint32_t>(cp - rel) > capacity_bytes_) {
          break;
        }

        uint32_t limit = cp;
        const bool clamped = pins_.clamp_limit_seq_cst(rel, limit);
        if (limit != rel) {
          evict_probe_pos_.store(limit, std::memory_order_release);
          std::atomic_thread_fence(std::memory_order_seq_cst);
          if (ZERORING_UNLIKELY(groups_.extra_groups_ever_used())) {
            evict_probe_pos_.store(rel, std::memory_order_release);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            fallback_to_general = true;
            break;
          }
          evict_pos_.store(limit, std::memory_order_release);
          arena_.destroy_frames_in_span(rel, limit, capacity_bytes_, mask_);
          arena_.zero_wrapped_range(rel, limit - rel, capacity_bytes_, mask_);
          release_pos_.store(limit, std::memory_order_release);
          advanced = true;
        }

        if (ZERORING_UNLIKELY(clamped && !pins_.is_pos_pinned_seq_cst(limit))) {
          continue;
        }
        break;
      }
      if (!fallback_to_general) {
        return advanced;
      }
    }

    // General Kafka Multi-Consumer-Group + Dynamic Subscriber reclamation path.
    bool advanced = false;
    for (;;) {
      const uint32_t rel = release_pos_.load(std::memory_order_relaxed);
      const uint32_t wp = write_pos_.load(std::memory_order_acquire);
      if (rel == wp || static_cast<uint32_t>(wp - rel) > capacity_bytes_) {
        break;
      }

      uint32_t min_cons = wp;
      bool any_active_group = false;
      bool any_attaching = false;
      groups_.for_each_slot([&](GroupSlot& g, bool /*is_default_g0*/) noexcept {
        const uint32_t st = g.state.load(std::memory_order_acquire);
        if (st == GroupSlot::kActive) {
          any_active_group = true;
          const uint32_t gp = g.cons_pos.load(std::memory_order_acquire);
          if (core::IsPosBehind(gp, min_cons)) {
            min_cons = core::IsPosBehind(gp, rel) ? rel : gp;
          }
        } else if (st == GroupSlot::kAttaching) {
          any_attaching = true;
        }
      });

      if (any_attaching) {
        break;
      }

      if (!any_active_group && !drop_when_no_readers_) {
        const uint32_t g0_cp = groups_.default_group().cons_pos.load(std::memory_order_acquire);
        if (core::IsPosBehind(g0_cp, min_cons)) {
          min_cons = core::IsPosBehind(g0_cp, rel) ? rel : g0_cp;
        }
      }

      if (ZERORING_UNLIKELY(retention_policy_ == RetentionPolicy::kAtLeastOneConsumed)) {
        const uint32_t cpos = advance_consumed_pos_locked();
        if (core::IsPosBehind(cpos, min_cons)) {
          min_cons = core::IsPosBehind(cpos, rel) ? rel : cpos;
        }
      }

      // Snap `scan` to committed frame boundaries (never cross an uncommitted `kKindFree` header).
      uint32_t scan = rel;
      while (scan != min_cons && static_cast<uint32_t>(min_cons - scan) <= capacity_bytes_ &&
             static_cast<uint32_t>(scan - rel) < capacity_bytes_) {
        const uint32_t off = scan & mask_;
        const uint32_t hdr = load_header(off, std::memory_order_acquire);
        const uint32_t step = header_step(hdr);
        if (step == 0u || static_cast<uint32_t>(min_cons - scan) < step) {
          break;
        }
        scan += step;
      }

      if (scan == rel) {
        break;
      }

      uint32_t limit = scan;
      bool clamped = pins_.clamp_limit_seq_cst(rel, limit);
      if (limit == rel) {
        if (ZERORING_UNLIKELY(clamped && !pins_.is_pos_pinned_seq_cst(limit))) {
          continue;
        }
        break;
      }

      // Publish speculative probe frontier, then Dekker `seq_cst` fence + re-verify ALL groups & pins.
      // `evict_pos_` itself advances monotonically ONLY after the final committed `limit != rel` is fixed.
      evict_probe_pos_.store(limit, std::memory_order_release);
      std::atomic_thread_fence(std::memory_order_seq_cst);

      const uint32_t limit_before_recheck = limit;
      groups_.for_each_slot([&](GroupSlot& g, bool /*is_default_g0*/) noexcept {
        const uint32_t st = g.state.load(std::memory_order_acquire);
        if (st == GroupSlot::kActive) {
          const uint32_t gp = g.cons_pos.load(std::memory_order_acquire);
          if (core::IsPosBehind(gp, limit)) {
            limit = core::IsPosBehind(gp, rel) ? rel : gp;
          }
        } else if (st == GroupSlot::kAttaching) {
          limit = rel;
        }
      });
      clamped |= pins_.clamp_limit_seq_cst(rel, limit);

      if (limit != limit_before_recheck) {
        evict_probe_pos_.store(limit, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
      }

      if (limit == rel) {
        if (ZERORING_UNLIKELY(clamped && !pins_.is_pos_pinned_seq_cst(limit))) {
          continue;
        }
        break;
      }

      evict_pos_.store(limit, std::memory_order_release);
      auto& g0 = groups_.default_group();
      if (g0.state.load(std::memory_order_acquire) != GroupSlot::kActive) {
        GroupTable::advance_cursor_at_least(g0, limit);
      }

      arena_.destroy_frames_in_span(rel, limit, capacity_bytes_, mask_);
      arena_.zero_wrapped_range(rel, limit - rel, capacity_bytes_, mask_);
      release_pos_.store(limit, std::memory_order_release);
      advanced = true;

      if (ZERORING_UNLIKELY(clamped && !pins_.is_pos_pinned_seq_cst(limit))) {
        continue;
      }
      break;
    }
    return advanced;
  }

  // Two-watermark active head-eviction for `kDropOldest` rings and/or mixed `kBestEffort` groups.
  // Strictly respects every active `kStrict` group, `RetentionPolicy::kAtLeastOneConsumed`, and active `HazardPin`s.
  bool evict_oldest_to_free(uint32_t needed_bytes) noexcept {
    const uint32_t rel = release_pos_.load(std::memory_order_relaxed);
    const uint32_t wp = write_pos_.load(std::memory_order_acquire);
    const uint32_t used = wp - rel;
    if (used > capacity_bytes_) return false;
    const uint32_t free_bytes = capacity_bytes_ - used;
    if (free_bytes >= needed_bytes) return false;

    const uint32_t deficit = needed_bytes - free_bytes;

    // Step 0: Compute strict protection ceiling `max_evict` (strict groups + retention policy).
    uint32_t max_evict = wp;
    bool any_active_group = false;
    bool any_attaching = false;
    groups_.for_each_slot([&](GroupSlot& g, bool /*is_default_g0*/) noexcept {
      const uint32_t st = g.state.load(std::memory_order_acquire);
      if (st == GroupSlot::kActive) {
        any_active_group = true;
        if (g.is_strict.load(std::memory_order_relaxed) != 0u) {
          const uint32_t gp = g.cons_pos.load(std::memory_order_acquire);
          if (core::IsPosBehind(gp, max_evict)) {
            max_evict = core::IsPosBehind(gp, rel) ? rel : gp;
          }
        }
      } else if (st == GroupSlot::kAttaching) {
        any_attaching = true;
      }
    });

    if (any_attaching) {
      return false;
    }
    if (!any_active_group && overflow_policy_ == OverflowPolicy::kWaitAllReaders && !drop_when_no_readers_) {
      return false;
    }
    if (ZERORING_UNLIKELY(retention_policy_ == RetentionPolicy::kAtLeastOneConsumed)) {
      const uint32_t cpos = advance_consumed_pos_locked();
      if (core::IsPosBehind(cpos, max_evict)) {
        max_evict = core::IsPosBehind(cpos, rel) ? rel : cpos;
      }
    }
    if (max_evict == rel || static_cast<uint32_t>(max_evict - rel) > capacity_bytes_) {
      return false;
    }

    // Step 1: Find smallest committed prefix `[rel, candidate)` within `[rel, max_evict]` covering `deficit` bytes.
    uint32_t candidate = rel;
    while (candidate != max_evict && static_cast<uint32_t>(max_evict - candidate) <= capacity_bytes_ &&
           (candidate - rel) < deficit) {
      const uint32_t off = candidate & mask_;
      const uint32_t hdr = load_header(off, std::memory_order_acquire);
      const uint32_t step = header_step(hdr);
      if (step == 0u || static_cast<uint32_t>(max_evict - candidate) < step) {
        break;
      }
      candidate += step;
    }

    (void)pins_.clamp_limit_seq_cst(rel, candidate);
    if (candidate == rel) {
      return false;
    }

    // Step 2-3: Publish speculative probe frontier, then Dekker `seq_cst` re-scan across all pins & strict groups.
    // `evict_pos_` advances strictly monotonically ONLY once `candidate != rel` is finalized.
    evict_probe_pos_.store(candidate, std::memory_order_release);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    const uint32_t cand_before_recheck = candidate;
    groups_.for_each_slot([&](GroupSlot& g, bool /*is_default_g0*/) noexcept {
      const uint32_t st = g.state.load(std::memory_order_acquire);
      if (st == GroupSlot::kActive && g.is_strict.load(std::memory_order_relaxed) != 0u) {
        const uint32_t gp = g.cons_pos.load(std::memory_order_acquire);
        if (core::IsPosBehind(gp, candidate)) {
          candidate = core::IsPosBehind(gp, rel) ? rel : gp;
        }
      } else if (st == GroupSlot::kAttaching) {
        candidate = rel;
      }
    });
    (void)pins_.clamp_limit_seq_cst(rel, candidate);
    if (candidate != cand_before_recheck) {
      evict_probe_pos_.store(candidate, std::memory_order_release);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (candidate == rel) {
        return false;
      }
    }
    evict_pos_.store(candidate, std::memory_order_release);

    // Step 4: Drag lagging kBestEffort groups (and inactive default Group 0) forward to `candidate` & tally drops.
    const uint32_t total_evicted_frames = arena_.count_data_frames_in_span(rel, candidate, capacity_bytes_, mask_);
    const uint32_t total_evicted_bytes = candidate - rel;
    evicted_frames_.fetch_add(total_evicted_frames, std::memory_order_relaxed);
    evicted_bytes_.fetch_add(total_evicted_bytes, std::memory_order_relaxed);

    groups_.for_each_slot([&](GroupSlot& g, bool is_default_g0) noexcept {
      const uint32_t st = g.state.load(std::memory_order_acquire);
      const bool drag_active_be = (st == GroupSlot::kActive && g.is_strict.load(std::memory_order_relaxed) == 0u);
      const bool drag_inactive_g0 = (st != GroupSlot::kActive && is_default_g0);
      if (drag_active_be || drag_inactive_g0) {
        uint32_t gp = g.cons_pos.load(std::memory_order_acquire);
        while (core::IsPosBehind(gp, candidate)) {
          const uint32_t eff_gp = core::IsPosBehind(gp, rel) ? rel : gp;
          const uint32_t missed_bytes = candidate - eff_gp;
          const uint32_t missed_frames = arena_.count_data_frames_in_span(eff_gp, candidate, capacity_bytes_, mask_);
          if (g.cons_pos.compare_exchange_strong(gp, candidate, std::memory_order_acq_rel, std::memory_order_acquire)) {
            if (drag_active_be) {
              g.dropped_frames.fetch_add(missed_frames, std::memory_order_relaxed);
              g.dropped_bytes.fetch_add(missed_bytes, std::memory_order_relaxed);
            }
            break;
          }
        }
      }
    });

    // Step 5: Destroy non-trivial objects, zero `[rel, candidate)`, and advance physical `release_pos_`.
    arena_.destroy_frames_in_span(rel, candidate, capacity_bytes_, mask_);
    arena_.zero_wrapped_range(rel, total_evicted_bytes, capacity_bytes_, mask_);
    release_pos_.store(candidate, std::memory_order_release);
    return true;
  }

  void try_advance_release(bool from_reader = false) noexcept {
    const bool evictable = can_evict();
    const bool track_pass =
        evictable || drop_when_no_readers_ || retention_policy_ == RetentionPolicy::kAtLeastOneConsumed;
    const bool any_advanced = reclaim_serializer_.run([this, evictable, track_pass]() noexcept {
      bool advanced = drain_released_prefix();
      const bool had_evict_req = evict_request_bytes_.load(std::memory_order_relaxed) != 0u;
      if (ZERORING_UNLIKELY(evictable || had_evict_req)) {
        const uint32_t req = evict_request_bytes_.exchange(0u, std::memory_order_acq_rel);
        if (req > 0u && can_evict()) {
          advanced |= evict_oldest_to_free(req);
        }
      }
      if (ZERORING_UNLIKELY(track_pass || had_evict_req)) {
        reclaim_pass_epoch_.fetch_add(1u, std::memory_order_release);
      }
      return advanced;
    });
    if (any_advanced ||
        (from_reader && (evictable || retention_policy_ == RetentionPolicy::kAtLeastOneConsumed))) {
      notify_space();
    }
  }

  bool request_eviction(uint32_t needed_bytes) noexcept {
    const uint32_t prev_rel = release_pos_.load(std::memory_order_acquire);
    const uint32_t start_pass = reclaim_pass_epoch_.load(std::memory_order_acquire);

    uint32_t cur = evict_request_bytes_.load(std::memory_order_relaxed);
    while (needed_bytes > cur && !evict_request_bytes_.compare_exchange_weak(
                                     cur, needed_bytes, std::memory_order_release, std::memory_order_relaxed)) {
    }

    try_advance_release(/*from_reader=*/false);

    uint32_t spins = 0u;
    while (reclaim_serializer_.is_busy()) {
      if (release_pos_.load(std::memory_order_acquire) != prev_rel) {
        return true;
      }
      if (static_cast<uint32_t>(reclaim_pass_epoch_.load(std::memory_order_acquire) - start_pass) >= 2u) {
        break;
      }
      detail::SpinBackoffStep(spins);
    }
    return release_pos_.load(std::memory_order_acquire) != prev_rel;
  }

  bool try_reclaim_or_evict(uint32_t needed_bytes, bool& tried_reclaim) noexcept {
    if (ZERORING_UNLIKELY(can_evict())) {
      return request_eviction(needed_bytes);
    }
    if (ZERORING_UNLIKELY(drop_when_no_readers_ || retention_policy_ == RetentionPolicy::kAtLeastOneConsumed)) {
      const uint32_t prev_rel = release_pos_.load(std::memory_order_acquire);
      const uint32_t start_pass = reclaim_pass_epoch_.load(std::memory_order_acquire);
      try_advance_release(/*from_reader=*/false);
      uint32_t spins = 0u;
      while (reclaim_serializer_.is_busy()) {
        if (release_pos_.load(std::memory_order_acquire) != prev_rel) {
          return true;
        }
        if (static_cast<uint32_t>(reclaim_pass_epoch_.load(std::memory_order_acquire) - start_pass) >= 2u) {
          break;
        }
        detail::SpinBackoffStep(spins);
      }
      if (release_pos_.load(std::memory_order_acquire) != prev_rel) {
        return true;
      }
      if (!tried_reclaim) {
        tried_reclaim = true;
        return true;
      }
    }
    return false;
  }

  bool claim_frame(uint32_t fb, uint32_t& out_pos) noexcept {
    uint32_t wp = write_pos_.load(std::memory_order_relaxed);
    uint32_t rp = release_pos_.load(std::memory_order_acquire);
    bool tried_reclaim = false;
    while (true) {
      uint32_t used = wp - rp;
      if (ZERORING_UNLIKELY(used > capacity_bytes_)) {
        rp = release_pos_.load(std::memory_order_acquire);
        wp = write_pos_.load(std::memory_order_relaxed);
        continue;
      }

      uint32_t free_bytes = capacity_bytes_ - used;
      const uint32_t offset = wp & mask_;
      const uint32_t to_end = capacity_bytes_ - offset;

      if (ZERORING_LIKELY(fb <= to_end)) {
        if (ZERORING_UNLIKELY(free_bytes < fb)) {
          const uint32_t fresh_rp = release_pos_.load(std::memory_order_acquire);
          if (fresh_rp != rp) {
            rp = fresh_rp;
            continue;
          }
          if (try_reclaim_or_evict(fb, tried_reclaim)) {
            rp = release_pos_.load(std::memory_order_acquire);
            wp = write_pos_.load(std::memory_order_relaxed);
            continue;
          }
          if (ZERORING_UNLIKELY(notify_watermark_mask_ != 0u)) {
            notify_data();
          }
          return false;
        }
        if (ZERORING_LIKELY(
                write_pos_.compare_exchange_weak(wp, wp + fb, std::memory_order_acq_rel, std::memory_order_relaxed))) {
          out_pos = wp;
          return true;
        }
        zeroring::CpuRelax();
        continue;
      }

      const uint32_t total_claim = to_end + fb;
      if (ZERORING_UNLIKELY(total_claim > free_bytes)) {
        const uint32_t fresh_rp = release_pos_.load(std::memory_order_acquire);
        if (fresh_rp != rp) {
          rp = fresh_rp;
          continue;
        }
      }
      if (ZERORING_LIKELY(total_claim <= free_bytes)) {
        if (ZERORING_LIKELY(write_pos_.compare_exchange_weak(wp, wp + total_claim, std::memory_order_acq_rel,
                                                             std::memory_order_relaxed))) {
          store_header(offset, kKindSkip | to_end, std::memory_order_release);
          out_pos = wp + to_end;
          return true;
        }
        zeroring::CpuRelax();
        continue;
      }

      if (ZERORING_UNLIKELY(total_claim > capacity_bytes_)) {
        if (to_end <= free_bytes) {
          if (write_pos_.compare_exchange_weak(wp, wp + to_end, std::memory_order_acq_rel, std::memory_order_relaxed)) {
            store_header(offset, kKindSkip | to_end, std::memory_order_release);
            notify_after_publish();
            if (ZERORING_UNLIKELY(can_evict())) {
              wp += to_end;
              continue;
            }
            if (ZERORING_UNLIKELY(drop_when_no_readers_ && groups_.active_groups() == 0u)) {
              wp += to_end;
              try_advance_release(/*from_reader=*/false);
              rp = release_pos_.load(std::memory_order_acquire);
              continue;
            }
            return false;
          }
          zeroring::CpuRelax();
          continue;
        }
        if (try_reclaim_or_evict(to_end, tried_reclaim)) {
          rp = release_pos_.load(std::memory_order_acquire);
          wp = write_pos_.load(std::memory_order_relaxed);
          continue;
        }
        return false;
      }

      if (try_reclaim_or_evict(total_claim, tried_reclaim)) {
        rp = release_pos_.load(std::memory_order_acquire);
        wp = write_pos_.load(std::memory_order_relaxed);
        continue;
      }
      if (ZERORING_UNLIKELY(notify_watermark_mask_ != 0u)) {
        notify_data();
      }
      return false;
    }
  }

  static uint32_t NormalizeWatermarkMask(size_t watermark_bytes, uint32_t cap_bytes) noexcept {
    if (watermark_bytes == 0u) return 0u;
    const size_t half = static_cast<size_t>(cap_bytes) / 2u;
    const size_t clamped = watermark_bytes > half ? half : watermark_bytes;
    uint32_t pow2 = 1u;
    while ((static_cast<size_t>(pow2) << 1u) <= clamped) {
      pow2 <<= 1u;
    }
    return ~(pow2 - 1u);
  }

  void maybe_notify_after_publish(uint32_t prev_pos, uint32_t next_pos) noexcept {
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      if (ZERORING_LIKELY(notify_watermark_mask_ == 0u) ||
          ((next_pos & notify_watermark_mask_) != (prev_pos & notify_watermark_mask_))) {
        notify_after_publish();
      }
    }
  }

  const uint32_t capacity_bytes_;
  ZERORING_TEST_HOOK_FRIEND
  const uint32_t mask_;
  const size_t max_subscribers_;
  const size_t max_frame_elements_;
  const OverflowPolicy overflow_policy_;
  const RetentionPolicy retention_policy_;
  const bool drop_when_no_readers_;
  const bool allow_dynamic_chunks_;
  const uint32_t notify_watermark_mask_;
  const bool stats_enabled_;
  MemoryResource* const memory_;
  detail::NotifyHookHelper notify_{};
  std::atomic<bool> closed_{false};

  detail::FrameArena<T> arena_;

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> write_pos_{0};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> evict_pos_{0};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> evict_probe_pos_{0};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> release_pos_{0};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> consumed_pos_{0};
  ZERORING_CACHELINE_ALIGN detail::TicketSerializer reclaim_serializer_{};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> evict_request_bytes_{0};
  std::atomic<uint32_t> reclaim_pass_epoch_{0};
  std::atomic<uint32_t> evicted_frames_{0};
  std::atomic<uint32_t> evicted_bytes_{0};

  GroupTable groups_{};
  PinTable pins_{};

  detail::AtomicStats stats_;
};

using ByteMpmcRing = MpmcRing<std::byte>;

}  // namespace zeroring

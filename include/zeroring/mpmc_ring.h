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
#include "detail/mpmc_core.h"

namespace zeroring {

/**
 * @brief Lock-free Multi-Producer, Multi-Consumer inline-framed variable-length ring
 *        with full Kafka-style Multi-Consumer-Group & Dynamic Unbounded Pub/Sub support.
 *
 * Thin typed shell over non-template `detail::MpmcRingCore` (eliminates per-type Flash bloat).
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

  static constexpr uint32_t kDefaultGroupId = detail::MpmcRingCore::kDefaultGroupId;
  static constexpr size_t kHeaderBytes = Geo::kHeaderBytes;
  static constexpr size_t kFrameAlign = Geo::kFrameAlign;
  static constexpr size_t kPayloadOffset = Geo::kPayloadOffset;
  static constexpr uint32_t kMaxBufferBytes = detail::MpmcRingCore::kMaxBufferBytes;
  static constexpr uint32_t kMaxBatchFrames = detail::MpmcRingCore::kMaxBatchFrames;

 private:
  static constexpr uint32_t kPayloadMask = detail::kFramePayloadMask;
  static constexpr uint32_t kKindMask = detail::kFrameKindMask;
  static constexpr uint32_t kKindData = detail::kFrameKindData;
  static constexpr uint32_t kKindSkip = detail::kFrameKindSkip;

  using GroupTable = detail::ConsumerGroupTable;
  using GroupSlot = GroupTable::GroupSlot;
  using PinTable = detail::HazardPinTable;
  using PinSlot = PinTable::PinSlot;
  using PendingFrame = detail::MpmcCompactPendingFrame;

  static constexpr detail::TypeErasedDestroyRangeFn DestroyFn() noexcept {
    if constexpr (std::is_trivially_destructible_v<T>) {
      return nullptr;
    } else {
      return &detail::FrameDestroyRangeVoid<T>;
    }
  }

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
        : core_(other.core_),
          pin_slot_(other.pin_slot_),
          cursor_pos_(other.cursor_pos_),
          end_pos_(other.end_pos_),
          total_items_(other.total_items_),
          pending_head_(other.pending_head_) {
      other.core_ = nullptr;
      other.pin_slot_ = nullptr;
      other.cursor_pos_ = 0u;
      other.end_pos_ = 0u;
      other.total_items_ = 0u;
      other.pending_head_ = {};
    }

    BasicBatch& operator=(BasicBatch&& other) noexcept {
      if (this != &other) {
        release();
        core_ = other.core_;
        pin_slot_ = other.pin_slot_;
        cursor_pos_ = other.cursor_pos_;
        end_pos_ = other.end_pos_;
        total_items_ = other.total_items_;
        pending_head_ = other.pending_head_;
        other.core_ = nullptr;
        other.pin_slot_ = nullptr;
        other.cursor_pos_ = 0u;
        other.end_pos_ = 0u;
        other.total_items_ = 0u;
        other.pending_head_ = {};
      }
      return *this;
    }

    ~BasicBatch() noexcept { release(); }

    bool valid() const noexcept { return core_ != nullptr; }
    explicit operator bool() const noexcept { return core_ != nullptr; }
    size_t size() const noexcept { return total_items_; }

    ChunkType next() noexcept {
      if (ZERORING_UNLIKELY(core_ == nullptr)) return {};
      if (ZERORING_UNLIKELY(pending_head_.size > 0u)) {
        ChunkType out = pending_head_;
        pending_head_ = {};
        return out;
      }
      void* ptr = nullptr;
      size_t count = 0u;
      if (!core_->arena().next_chunk_raw(cursor_pos_, end_pos_, core_->mask(), nullptr, ptr, count)) {
        return {};
      }
      using ElemPtr = std::conditional_t<ReadOnly, const T*, T*>;
      return ChunkType{static_cast<ElemPtr>(ptr), count};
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
      if (core_ == nullptr) return;
      detail::MpmcRingCore* const c = core_;
      PinSlot* const p = pin_slot_;
      core_ = nullptr;
      pin_slot_ = nullptr;
      cursor_pos_ = 0u;
      end_pos_ = 0u;
      total_items_ = 0u;
      pending_head_ = {};
      c->release_pin_batch(p);
    }

   private:
    friend class MpmcRing;

    BasicBatch(detail::MpmcRingCore* core, PinSlot* pin_slot, uint32_t start_pos, uint32_t end_pos,
               size_t total_items) noexcept
        : core_(core), pin_slot_(pin_slot), cursor_pos_(start_pos), end_pos_(end_pos), total_items_(total_items) {}

    detail::MpmcRingCore* core_{nullptr};
    PinSlot* pin_slot_{nullptr};
    uint32_t cursor_pos_{0};
    uint32_t end_pos_{0};
    size_t total_items_{0};
    ChunkType pending_head_{};
  };

  using Batch = BasicBatch<false>;
  using SubBatch = BasicBatch<true>;

 private:
  template <bool ReadOnly>
  static BasicBatch<ReadOnly> TakePendingAsBatch(detail::MpmcRingCore* c, PendingFrame& pend) noexcept {
    using ChunkT = typename BasicBatch<ReadOnly>::ChunkType;
    using ElemPtr = std::conditional_t<ReadOnly, const T*, T*>;
    PinSlot* s = pend.pin;
    const uint32_t rem = pend.count - pend.idx;
    auto* ptr = static_cast<ElemPtr>(c->payload_ptr(pend.data_off)) + pend.idx;
    pend.pin = nullptr;
    pend.idx = 0u;
    pend.count = 0u;
    BasicBatch<ReadOnly> b(c, s, 0u, 0u, rem);
    b.pending_head_ = ChunkT{ptr, rem};
    return b;
  }

  template <bool ReadOnly, typename AssignFn>
  static bool ConsumeFirstOrStash(detail::MpmcRingCore* c, PendingFrame& pend, BasicBatch<ReadOnly>& b, T& out,
                                  AssignFn&& assign_fn) noexcept(
      ZERORING_HAS_EXCEPTIONS == 0 ||
      noexcept(assign_fn(out, std::declval<typename BasicBatch<ReadOnly>::ChunkType&>().data[0]))) {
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
    const uint32_t fb = c->frame_bytes(static_cast<uint32_t>(ch.size));
    pend.pin = b.pin_slot_;
    pend.data_off = (b.cursor_pos_ - fb) & c->mask();
    pend.idx = 1u;
    pend.count = static_cast<uint32_t>(ch.size);
    b.core_ = nullptr;
    b.pin_slot_ = nullptr;
    b.cursor_pos_ = 0u;
    b.end_pos_ = 0u;
    b.total_items_ = 0u;
    return true;
  }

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
      if (ZERORING_UNLIKELY(raw_ == nullptr)) return {};
      uint32_t frame_pos = 0u;
      uint32_t fb = 0u;
      if (!raw_->core_.try_reserve_raw(count, frame_pos, fb)) return {};
      return Reservation(raw_, frame_pos, static_cast<uint32_t>(count), fb);
    }

    Reservation reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || count > raw_->core_.max_frame_elements())) return {};
      return raw_->core_.notify_helper().template wait_space_forever<Reservation>(
          [&]() noexcept { return try_reserve(count); }, [&]() noexcept { return raw_->core_.is_closed(); },
          &raw_->core_.stats_ref());
    }

    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || count > raw_->core_.max_frame_elements())) return {};
      return raw_->core_.notify_helper().template wait_space_for<Reservation>(
          timeout, [&]() noexcept { return try_reserve(count); }, [&]() noexcept { return raw_->core_.is_closed(); },
          &raw_->core_.stats_ref());
    }

    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || count > raw_->core_.max_frame_elements())) return {};
      return raw_->core_.notify_helper().template wait_space_until<Reservation>(
          deadline, [&]() noexcept { return try_reserve(count); }, [&]() noexcept { return raw_->core_.is_closed(); },
          &raw_->core_.stats_ref());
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
        return raw_ != nullptr && raw_->core_.try_push_bytes_batch(&value, 1u);
      } else {
        return try_emplace(value);
      }
    }

    ZERORING_NODISCARD bool try_push(T&& value) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                         std::is_nothrow_move_constructible_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr && raw_->core_.try_push_bytes_batch(&value, 1u);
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
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr && raw_->core_.try_push_bytes_batch(values, count);
      } else if constexpr (!std::is_copy_constructible_v<T>) {
        (void)values;
        (void)count;
        return false;
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || values == nullptr || count == 0)) return false;
        auto& c = raw_->core_;
        if (ZERORING_UNLIKELY(count > c.max_frame_elements() || c.is_closed_relaxed())) {
          if (ZERORING_UNLIKELY(c.stats_enabled())) c.stats_ref().on_reserve_fail();
          return false;
        }
        const uint32_t elem_count = static_cast<uint32_t>(count);
        const uint32_t fb = c.frame_bytes(elem_count);
        uint32_t frame_pos = 0u;
        if (!c.claim_frame(fb, frame_pos)) {
          if (ZERORING_UNLIKELY(c.stats_enabled())) c.stats_ref().on_reserve_fail();
          return false;
        }
        const uint32_t frame_off = frame_pos & c.mask();
        detail::CopyConstructRange(static_cast<T*>(c.payload_ptr(frame_off)), values, count, [&]() noexcept {
          c.store_header(frame_off, kKindSkip | fb, std::memory_order_release);
          c.notify_after_publish();
        });
        c.store_header(frame_off, kKindData | elem_count, std::memory_order_release);
        c.maybe_notify_after_publish(frame_pos, frame_pos + fb);
        if (ZERORING_UNLIKELY(c.stats_enabled())) {
          c.stats_ref().on_reserve_ok();
          c.stats_ref().on_commit(elem_count);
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
      return raw_ != nullptr && raw_->core_.try_push_bytes_batch(src, bytes);
    }

    bool write_bytes_for(const void* src, size_t bytes, std::chrono::nanoseconds timeout) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "write_bytes_for requires byte-like element type");
      if (ZERORING_UNLIKELY(raw_ == nullptr || src == nullptr || bytes == 0 ||
                            bytes > raw_->core_.max_frame_elements())) {
        return false;
      }
      return raw_->core_.notify_helper().template wait_space_for<bool>(
          timeout, [&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->core_.is_closed(); }, &raw_->core_.stats_ref());
    }

    void write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>, "write_bytes requires byte-like element type");
      if (ZERORING_UNLIKELY(raw_ == nullptr || src == nullptr || bytes == 0 ||
                            bytes > raw_->core_.max_frame_elements())) {
        return;
      }
      (void)raw_->core_.notify_helper().template wait_space_forever<bool>(
          [&]() noexcept { return try_write_bytes(src, bytes); }, [&]() noexcept { return raw_->core_.is_closed(); },
          &raw_->core_.stats_ref());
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
        : core_(ring ? &ring->core_ : nullptr) {
      if (core_ != nullptr) {
        (void)core_->init_consumer(opts, group_id_, delivery_mode_, consume_policy_, is_strict_, group_, primary_pin_);
      }
    }

    explicit Consumer(MpmcRing& ring, const ConsumerOptions& opts) noexcept : core_(&ring.core_) {
      (void)core_->init_consumer(opts, group_id_, delivery_mode_, consume_policy_, is_strict_, group_, primary_pin_);
    }

    ~Consumer() noexcept {
      if (core_ != nullptr) {
        core_->teardown_reader(pending_, primary_pin_, group_, /*is_subscriber=*/false);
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
        return TakePendingAsBatch<false>(core_, pending_);
      }
      return claim_batch(kMaxBatchFrames);
    }

    Batch read() noexcept {
      if (ZERORING_UNLIKELY(core_ == nullptr || group_ == nullptr)) return {};
      if (ZERORING_UNLIKELY(static_cast<bool>(pending_))) {
        return TakePendingAsBatch<false>(core_, pending_);
      }
      return core_->notify_helper().template wait_data_forever<Batch>(
          [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &core_->stats_ref());
    }

    Batch read_for(std::chrono::nanoseconds timeout) noexcept {
      if (core_ == nullptr || group_ == nullptr) return {};
      return core_->notify_helper().template wait_data_for<Batch>(
          timeout, [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &core_->stats_ref());
    }

    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept {
      if (core_ == nullptr || group_ == nullptr) return {};
      return core_->notify_helper().template wait_data_until<Batch>(
          deadline, [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &core_->stats_ref());
    }

    template <typename WakePred>
    Batch pop_batch_for(std::chrono::nanoseconds timeout, WakePred&& wake_pred) noexcept {
      if (core_ == nullptr || group_ == nullptr) return {};
      bool woke_by_pred = false;
      auto batch = core_->notify_helper().template wait_data_for<Batch>(
          timeout, [&]() noexcept { return try_read(); },
          [&]() noexcept {
            if (is_drained_and_closed()) return true;
            if (static_cast<bool>(wake_pred())) {
              woke_by_pred = true;
              return true;
            }
            return false;
          },
          &core_->stats_ref());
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
      if constexpr (std::is_trivially_copyable_v<T>) {
        return core_ != nullptr &&
               core_->try_pop_competing_bytes(&out, group_, primary_pin_, consume_policy_, is_strict_, pending_);
      } else {
        if (try_consume_pending(out)) return true;
        if (ZERORING_UNLIKELY(core_ == nullptr || group_ == nullptr)) return false;

        if (group_ == &core_->groups().default_group() && !core_->groups().extra_groups_ever_used()) {
          struct G0MoveGuard {
            GroupTable* groups;
            ~G0MoveGuard() noexcept { groups->end_g0_move(); }
          };
          core_->groups().begin_g0_move();
          G0MoveGuard guard{&core_->groups()};
          std::atomic_thread_fence(std::memory_order_seq_cst);
          ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kMpmcGroup0MoveInflight);
          if (ZERORING_LIKELY(!core_->groups().extra_groups_ever_used())) {
            return try_pop_nontrivial(out, /*allow_move=*/true);
          }
        }
        if constexpr (!std::is_copy_assignable_v<T>) {
          return false;
        }
        return try_pop_nontrivial(out, /*allow_move=*/false);
      }
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept(kNothrowPop) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        if (core_ == nullptr || group_ == nullptr) return false;
        if (pending_) return try_pop(out);
      } else {
        if (try_consume_pending(out)) return true;
        if (core_ == nullptr || group_ == nullptr || move_only_blocked()) return false;
      }
      return core_->notify_helper().template wait_data_for<bool>(
          timeout, [&]() noexcept(kNothrowPop) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed() || move_only_blocked(); }, &core_->stats_ref());
    }

    void pop(T& out) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        if (core_ == nullptr || group_ == nullptr) return;
        if (pending_) {
          (void)try_pop(out);
          return;
        }
      } else {
        if (try_consume_pending(out)) return;
        if (core_ == nullptr || group_ == nullptr || move_only_blocked()) return;
      }
      (void)core_->notify_helper().template wait_data_forever<bool>(
          [&]() noexcept(kNothrowPop) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed() || move_only_blocked(); }, &core_->stats_ref());
    }

   private:
    bool move_only_blocked() const noexcept {
      if constexpr (!std::is_trivially_copyable_v<T> && !std::is_copy_assignable_v<T>) {
        return group_ != &core_->groups().default_group() || core_->groups().extra_groups_ever_used();
      } else {
        return false;
      }
    }

    Batch claim_batch(uint32_t max_committed_frames) noexcept {
      if (ZERORING_UNLIKELY(core_ == nullptr || group_ == nullptr)) return {};
      detail::MpmcClaimedSpan span;
      PinSlot* slot = core_->claim_competing_batch_raw(group_, primary_pin_, consume_policy_, is_strict_,
                                                       max_committed_frames, span);
      if (slot == nullptr) return {};
      return Batch(core_, slot, span.start_pos, span.end_pos, span.total_items);
    }

    static void assign_item_out(T& out, T& src, bool allow_move) noexcept(kNothrowPop) {
      if constexpr (std::is_copy_assignable_v<T>) {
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
      if (!pending_ || core_ == nullptr) return false;
      T* elems = static_cast<T*>(core_->payload_ptr(pending_.data_off));
      assign_item_out(out, elems[pending_.idx], pending_allow_move_);
      ++pending_.idx;
      if (pending_.idx == pending_.count) {
        core_->release_pending(pending_);
      }
      return true;
    }

    bool try_pop_nontrivial(T& out, bool allow_move) noexcept(kNothrowPop) {
      if (ZERORING_LIKELY(primary_pin_ != nullptr &&
                          (primary_pin_->owner.load(std::memory_order_acquire) & PinSlot::kBitBatch) == 0u)) {
        detail::MpmcClaimedSpan span;
        if (!core_->try_claim_competing_span(*group_, primary_pin_, consume_policy_, is_strict_, 1u, span)) {
          return false;
        }
        T* ptr = static_cast<T*>(core_->payload_ptr(span.first_data_off));
        if constexpr (kNothrowPop) {
          assign_item_out(out, ptr[0], allow_move);
        } else {
          struct DirectPinGuard {
            detail::MpmcRingCore* core;
            PinSlot* pin_slot;
            bool active;
            ~DirectPinGuard() noexcept {
              if (ZERORING_UNLIKELY(active)) {
                pin_slot->pin.store(0u, std::memory_order_release);
                std::atomic_thread_fence(std::memory_order_seq_cst);
                core->try_advance_release(/*from_reader=*/true);
              }
            }
          };
          DirectPinGuard guard{core_, primary_pin_, true};
          assign_item_out(out, ptr[0], allow_move);
          guard.active = false;
        }
        if (ZERORING_LIKELY(span.first_data_count == 1u)) {
          primary_pin_->pin.store(0u, std::memory_order_release);
          std::atomic_thread_fence(std::memory_order_seq_cst);
          core_->try_advance_release(/*from_reader=*/true);
          if (ZERORING_UNLIKELY(core_->stats_enabled())) {
            core_->stats_ref().on_read_ok(1u);
            core_->stats_ref().on_release();
          }
          return true;
        }
        primary_pin_->owner.fetch_or(PinSlot::kBitBatch, std::memory_order_release);
        if (ZERORING_UNLIKELY(core_->stats_enabled())) core_->stats_ref().on_read_ok(span.first_data_count);
        pending_allow_move_ = allow_move;
        pending_.pin = primary_pin_;
        pending_.data_off = span.first_data_off;
        pending_.idx = 1u;
        pending_.count = span.first_data_count;
        return true;
      }

      auto batch = claim_batch(1u);
      if (!batch) return false;
      pending_allow_move_ = allow_move;
      return ConsumeFirstOrStash(core_, pending_, batch, out,
                                 [allow_move](T& dst, T& src) noexcept(kNothrowPop) { assign_item_out(dst, src, allow_move); });
    }

    bool is_drained_and_closed() const noexcept {
      if (core_ == nullptr || group_ == nullptr) return true;
      return !pending_ && core_->is_closed() &&
             group_->cons_pos.load(std::memory_order_acquire) == core_->load_write_pos_acquire();
    }

    detail::MpmcRingCore* core_{nullptr};
    uint32_t group_id_{kDefaultGroupId};
    DeliveryMode delivery_mode_{DeliveryMode::kAuto};
    ConsumePolicy consume_policy_{ConsumePolicy::kSequential};
    bool is_strict_{true};
    bool pending_allow_move_{false};
    GroupSlot* group_{nullptr};
    PinSlot* primary_pin_{nullptr};
    PendingFrame pending_{};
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
        : core_(ring ? &ring->core_ : nullptr) {
      if (core_ != nullptr) {
        (void)core_->init_subscriber(opts, &embedded_group_, delivery_mode_, consume_policy_, is_strict_, group_,
                                     primary_pin_);
      }
    }

    explicit Subscriber(MpmcRing& ring, const SubscriberOptions& opts) noexcept : core_(&ring.core_) {
      (void)core_->init_subscriber(opts, &embedded_group_, delivery_mode_, consume_policy_, is_strict_, group_,
                                   primary_pin_);
    }

    ~Subscriber() noexcept {
      if (core_ != nullptr) {
        core_->teardown_reader(pending_, primary_pin_, group_, /*is_subscriber=*/true);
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

    SubBatch try_read() noexcept {
      if (ZERORING_UNLIKELY(pending_)) {
        return TakePendingAsBatch<true>(core_, pending_);
      }
      return claim_sub_batch(kMaxBatchFrames);
    }

    SubBatch read() noexcept {
      if (core_ == nullptr || group_ == nullptr) return {};
      return core_->notify_helper().template wait_data_forever<SubBatch>(
          [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &core_->stats_ref());
    }

    SubBatch read_for(std::chrono::nanoseconds timeout) noexcept {
      if (core_ == nullptr || group_ == nullptr) return {};
      return core_->notify_helper().template wait_data_for<SubBatch>(
          timeout, [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &core_->stats_ref());
    }

    SubBatch read_until(std::chrono::steady_clock::time_point deadline) noexcept {
      if (core_ == nullptr || group_ == nullptr) return {};
      return core_->notify_helper().template wait_data_until<SubBatch>(
          deadline, [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &core_->stats_ref());
    }

    template <typename WakePred>
    SubBatch pop_batch_for(std::chrono::nanoseconds timeout, WakePred&& wake_pred) noexcept {
      if (core_ == nullptr || group_ == nullptr) return {};
      bool woke_by_pred = false;
      auto batch = core_->notify_helper().template wait_data_for<SubBatch>(
          timeout, [&]() noexcept { return try_read(); },
          [&]() noexcept {
            if (is_drained_and_closed()) return true;
            if (static_cast<bool>(wake_pred())) {
              woke_by_pred = true;
              return true;
            }
            return false;
          },
          &core_->stats_ref());
      if (!batch && woke_by_pred) {
        batch = try_read();
      }
      return batch;
    }

    static constexpr bool kNothrowCopyOut =
        (ZERORING_HAS_EXCEPTIONS == 0) || std::is_trivially_copyable_v<T> || std::is_nothrow_copy_assignable_v<T>;

    ReadResult try_read(T* dst, size_t max_count) noexcept(kNothrowCopyOut) {
      static_assert(std::is_copy_assignable_v<T>,
                    "MpmcRing::Subscriber::try_read requires copy-assignable T (use zero-copy try_read() for "
                    "move-only T)");
      if constexpr (std::is_trivially_copyable_v<T>) {
        if (ZERORING_UNLIKELY(core_ == nullptr)) return {};
        return core_->try_read_sub_bytes(dst, max_count, group_, primary_pin_, consume_policy_,
                                         last_reported_dropped_bytes_, pending_);
      } else {
        ReadResult res{};
        if (ZERORING_UNLIKELY(core_ == nullptr || group_ == nullptr)) return res;
        auto& c = *core_;
        auto& g = *group_;
        if (ZERORING_UNLIKELY(pending_)) {
          const size_t avail = pending_.count - pending_.idx;
          res.required = avail;
          if (ZERORING_UNLIKELY(dst == nullptr || max_count < avail)) {
            res.dropped_bytes = peek_dropped_bytes_delta();
            res.truncated = true;
            return res;
          }
          const T* src = static_cast<const T*>(c.payload_ptr(pending_.data_off)) + pending_.idx;
          for (size_t i = 0; i < avail; ++i) dst[i] = src[i];
          res.count = avail;
          res.dropped_bytes = consume_dropped_bytes_delta();
          c.release_pending(pending_);
          return res;
        }
        bool is_primary = false;
        PinSlot* const slot = c.pins().acquire_reader_pin(primary_pin_, is_primary, c.memory(), c.allow_dynamic_chunks());
        if (ZERORING_UNLIKELY(slot == nullptr)) return res;
        for (;;) {
          uint32_t rp = 0u;
          uint32_t dist_rp = 0u;
          if (!c.pin_exclusive_cursor(g, slot, rp, dist_rp)) {
            PinTable::release_unused(slot, is_primary);
            res.dropped_bytes = peek_dropped_bytes_delta();
            return res;
          }
          const bool take_latest = (consume_policy_ == ConsumePolicy::kLatest);
          uint32_t scan = rp;
          uint32_t data_off = 0u;
          uint32_t data_count = 0u;
          uint32_t data_end = rp;
          uint32_t data_frames_seen = 0u;
          uint32_t data_bytes_sum = 0u;
          uint32_t last_data_fb = 0u;
          bool found_data = false;
          while ((scan - rp) < dist_rp) {
            const uint32_t off = scan & c.mask();
            const uint32_t hdr = c.load_header(off, std::memory_order_acquire);
            const uint32_t kind = hdr & kKindMask;
            if (detail::IsFrameDataKind(kind)) {
              const uint32_t cnt = hdr & kPayloadMask;
              const uint32_t fb = c.frame_bytes(cnt);
              data_off = off;
              data_count = cnt;
              data_bytes_sum += fb;
              last_data_fb = fb;
              scan += fb;
              data_end = scan;
              ++data_frames_seen;
              found_data = true;
              if (!take_latest) break;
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
              c.try_advance_release(/*from_reader=*/true);
              continue;
            }
            c.unpin_and_finish_empty(slot, is_primary);
            res.dropped_bytes = peek_dropped_bytes_delta();
            return res;
          }
          res.required = data_count;
          if (ZERORING_UNLIKELY(dst == nullptr || max_count < data_count)) {
            res.dropped_bytes = peek_dropped_bytes_delta();
            res.truncated = true;
            c.unpin_and_finish_empty(slot, is_primary);
            return res;
          }
          const T* src = static_cast<const T*>(c.payload_ptr(data_off));
          if constexpr (kNothrowCopyOut) {
            for (uint32_t i = 0; i < data_count; ++i) dst[i] = src[i];
          } else {
            struct SubPinGuard {
              detail::MpmcRingCore* core;
              PinSlot* pin_slot;
              bool primary;
              bool active;
              ~SubPinGuard() noexcept {
                if (ZERORING_UNLIKELY(active)) core->unpin_and_finish_empty(pin_slot, primary);
              }
            };
            SubPinGuard guard{core_, slot, is_primary, true};
            for (uint32_t i = 0; i < data_count; ++i) dst[i] = src[i];
            guard.active = false;
          }
          res.count = data_count;
          c.mark_frame_consumed(data_off, data_count);
          if (ZERORING_UNLIKELY(take_latest && data_frames_seen > 1u)) {
            g.dropped_frames.fetch_add(data_frames_seen - 1u, std::memory_order_relaxed);
            g.dropped_bytes.fetch_add(data_bytes_sum - last_data_fb, std::memory_order_relaxed);
          }
          res.dropped_bytes = consume_dropped_bytes_delta();
          g.cons_pos.store(data_end, std::memory_order_release);
          slot->pin.store(0u, std::memory_order_release);
          std::atomic_thread_fence(std::memory_order_seq_cst);
          PinTable::release_unused(slot, is_primary);
          c.try_advance_release(/*from_reader=*/true);
          if (ZERORING_UNLIKELY(c.stats_enabled())) {
            c.stats_ref().on_read_ok(data_count);
            c.stats_ref().on_release();
          }
          return res;
        }
      }
    }

    ReadResult read(T* dst, size_t max_count) noexcept(kNothrowCopyOut) {
      if (core_ == nullptr || group_ == nullptr) return {};
      bool truncated_flag = false;
      ReadResult last_truncated{};
      auto out = core_->notify_helper().template wait_data_forever<ReadResult>(
          [&]() noexcept(kNothrowCopyOut) -> ReadResult {
            auto res = try_read(dst, max_count);
            if (res.truncated) {
              truncated_flag = true;
              last_truncated = res;
            }
            return res;
          },
          [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &core_->stats_ref());
      return truncated_flag ? last_truncated : out;
    }

    ReadResult read_for(T* dst, size_t max_count, std::chrono::nanoseconds timeout) noexcept(kNothrowCopyOut) {
      if (core_ == nullptr || group_ == nullptr) return {};
      bool truncated_flag = false;
      ReadResult last_truncated{};
      auto out = core_->notify_helper().template wait_data_for<ReadResult>(
          timeout,
          [&]() noexcept(kNothrowCopyOut) -> ReadResult {
            auto res = try_read(dst, max_count);
            if (res.truncated) {
              truncated_flag = true;
              last_truncated = res;
            }
            return res;
          },
          [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &core_->stats_ref());
      return truncated_flag ? last_truncated : out;
    }

    ReadResult read_until(T* dst, size_t max_count,
                          std::chrono::steady_clock::time_point deadline) noexcept(kNothrowCopyOut) {
      if (core_ == nullptr || group_ == nullptr) return {};
      bool truncated_flag = false;
      ReadResult last_truncated{};
      auto out = core_->notify_helper().template wait_data_until<ReadResult>(
          deadline,
          [&]() noexcept(kNothrowCopyOut) -> ReadResult {
            auto res = try_read(dst, max_count);
            if (res.truncated) {
              truncated_flag = true;
              last_truncated = res;
            }
            return res;
          },
          [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &core_->stats_ref());
      return truncated_flag ? last_truncated : out;
    }

    ZERORING_NODISCARD bool try_pop(T& out) noexcept(kNothrowCopyOut) {
      static_assert(std::is_copy_assignable_v<T>,
                    "MpmcRing::Subscriber::try_pop requires copy-assignable T (use zero-copy read() for move-only T)");
      if constexpr (std::is_trivially_copyable_v<T>) {
        return core_ != nullptr && core_->try_pop_sub_bytes(&out, group_, primary_pin_, consume_policy_, pending_);
      } else {
        if (pending_ && core_ != nullptr) {
          const T* elems = static_cast<const T*>(core_->payload_ptr(pending_.data_off));
          out = elems[pending_.idx];
          ++pending_.idx;
          if (pending_.idx == pending_.count) core_->release_pending(pending_);
          return true;
        }
        auto batch = claim_sub_batch(1u);
        if (!batch) return false;
        return ConsumeFirstOrStash(core_, pending_, batch, out,
                                   [](T& dst, const T& src) noexcept(kNothrowCopyOut) { dst = src; });
      }
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept(kNothrowCopyOut) {
      if (core_ == nullptr || group_ == nullptr) return false;
      if (pending_) return try_pop(out);
      return core_->notify_helper().template wait_data_for<bool>(
          timeout, [&]() noexcept(kNothrowCopyOut) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &core_->stats_ref());
    }

    void pop(T& out) {
      if (core_ == nullptr || group_ == nullptr) return;
      if (pending_) {
        (void)try_pop(out);
        return;
      }
      (void)core_->notify_helper().template wait_data_forever<bool>(
          [&]() noexcept(kNothrowCopyOut) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &core_->stats_ref());
    }

   private:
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

    SubBatch claim_sub_batch(uint32_t max_committed_frames) noexcept {
      if (ZERORING_UNLIKELY(core_ == nullptr || group_ == nullptr)) return {};
      detail::MpmcClaimedSpan span;
      PinSlot* slot = core_->claim_sub_batch_raw(group_, primary_pin_, consume_policy_, max_committed_frames, span);
      if (slot == nullptr) return {};
      return SubBatch(core_, slot, span.start_pos, span.end_pos, span.total_items);
    }

    bool is_drained_and_closed() const noexcept {
      if (core_ == nullptr || group_ == nullptr) return true;
      return !pending_ && core_->is_closed() &&
             group_->cons_pos.load(std::memory_order_acquire) == core_->load_write_pos_acquire();
    }

    detail::MpmcRingCore* core_{nullptr};
    DeliveryMode delivery_mode_{DeliveryMode::kAuto};
    ConsumePolicy consume_policy_{ConsumePolicy::kSequential};
    bool is_strict_{true};
    uint32_t last_reported_dropped_bytes_{0u};
    GroupSlot embedded_group_{};
    GroupSlot* group_{nullptr};
    PinSlot* primary_pin_{nullptr};
    PendingFrame pending_{};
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
    return detail::MpmcRingCore::NormalizeCapacityBytes(options, static_cast<uint32_t>(sizeof(T)),
                                                        static_cast<uint32_t>(kFrameAlign),
                                                        static_cast<uint32_t>(kPayloadOffset));
  }

  using SharedProducer = SharedHandle<MpmcRing, Producer>;
  using SharedConsumer = SharedHandle<MpmcRing, Consumer>;
  using SharedSubscriber = SharedHandle<MpmcRing, Subscriber>;

  static std::shared_ptr<MpmcRing> Create(const MpmcOptions& options = MpmcOptions{}) {
    return std::shared_ptr<MpmcRing>(new MpmcRing(options));
  }

  explicit MpmcRing(const MpmcOptions& options = MpmcOptions{})
      : core_(options, static_cast<uint32_t>(sizeof(T)), static_cast<uint32_t>(kFrameAlign),
              static_cast<uint32_t>(kPayloadOffset), std::is_trivially_copyable_v<T>, std::is_copy_assignable_v<T>,
              DestroyFn(), inline_groups_, static_cast<uint32_t>(InlineGroups)) {}

  ~MpmcRing() noexcept = default;
  MpmcRing(const MpmcRing&) = delete;
  MpmcRing& operator=(const MpmcRing&) = delete;

  void close() noexcept { core_.close(); }
  void set_notify_hooks(const NotifyHooks* hooks) noexcept { core_.set_notify_hooks(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return core_.notify_hooks(); }
  bool is_closed() const noexcept { return core_.is_closed(); }
  bool empty() const noexcept { return core_.empty(); }
  size_t capacity_bytes() const noexcept { return core_.capacity_bytes(); }
  size_t max_frame_elements() const noexcept { return core_.max_frame_elements(); }
  size_t max_subscribers() const noexcept { return core_.max_subscribers(); }
  size_t active_groups() const noexcept { return core_.active_groups(); }
  size_t active_subscribers() const noexcept { return core_.active_subscribers(); }
  size_t active_consumers() const noexcept { return core_.active_consumers(); }
  size_t strict_groups() const noexcept { return core_.strict_groups(); }
  size_t best_effort_groups() const noexcept { return core_.best_effort_groups(); }
  OverflowPolicy overflow_policy() const noexcept { return core_.overflow_policy(); }
  RetentionPolicy retention_policy() const noexcept { return core_.retention_policy(); }
  size_t evicted_frames() const noexcept { return core_.evicted_frames(); }
  size_t evicted_bytes() const noexcept { return core_.evicted_bytes(); }
  QueueStats stats() const noexcept { return core_.stats(); }
  size_t group_members(uint32_t group_id) const noexcept { return core_.group_members(group_id); }

  bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept { return core_.flush(timeout); }
  void notify_consumers() noexcept { core_.notify_consumers(); }
  void notify_producers() noexcept { core_.notify_producers(); }
  void notify() noexcept { core_.notify(); }

 private:
  ZERORING_TEST_HOOK_FRIEND
  friend Reservation;

  uint32_t arena_mask() const noexcept { return core_.mask(); }
  uint32_t frame_bytes(uint32_t elem_count) const noexcept { return core_.frame_bytes(elem_count); }
  T* payload_at(uint32_t frame_offset) const noexcept { return static_cast<T*>(core_.payload_ptr(frame_offset)); }
  void store_header(uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    core_.store_header(byte_offset, value, order);
  }
  bool try_shrink_frame_tail(uint32_t frame_pos, uint32_t reserved_bytes, uint32_t used_bytes) noexcept {
    return core_.try_shrink_frame_tail(frame_pos, reserved_bytes, used_bytes);
  }
  void on_frame_committed(uint32_t committable) noexcept { core_.on_frame_committed(committable); }
  void on_frame_cancelled() noexcept { core_.on_frame_cancelled(); }

  GroupSlot inline_groups_[InlineGroups]{};
  detail::MpmcRingCore core_;
};

using ByteMpmcRing = MpmcRing<std::byte>;

}  // namespace zeroring

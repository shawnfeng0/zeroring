#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>

#include "../core/config.h"
#include "../core/frame_common.h"
#include "../core/math.h"
#include "../core/notify_hooks.h"
#include "../core/storage.h"
#include "../core/sync.h"
#include "../core/types.h"
#include "mpmc_tables.h"

namespace zeroring {
namespace detail {

struct MpmcClaimedSpan {
  uint32_t start_pos{0};
  uint32_t end_pos{0};
  size_t total_items{0};
  uint32_t first_data_off{0};
  uint32_t first_data_count{0};
};

struct MpmcCompactPendingFrame {
  HazardPinTable::PinSlot* pin{nullptr};
  uint32_t data_off{0u};
  uint32_t idx{0u};
  uint32_t count{0u};

  explicit operator bool() const noexcept { return pin != nullptr; }
};

/**
 * @brief Non-template type-erased MpmcRing engine.
 *
 * Houses 100% of lock-free MPMC frame claiming, Kafka-style multi-consumer-group
 * & intrusive subscriber management, hazard-pin reclamation, two-watermark
 * DropOldest head-eviction, and byte-level fast paths so every `MpmcRing<T, N>`
 * instantiation shares a single compiled Flash implementation (~90 KB saved
 * across 10 message types).
 */
class MpmcRingCore : private AtomicStats {
 public:
  using GroupTable = ConsumerGroupTable;
  using GroupSlot = GroupTable::GroupSlot;
  using PinTable = HazardPinTable;
  using PinSlot = PinTable::PinSlot;

  static constexpr uint32_t kDefaultGroupId = GroupTable::kDefaultGroupId;
  static constexpr uint32_t kMaxBufferBytes = uint32_t{1} << 29;  // 512 MiB
  static constexpr uint32_t kMaxBatchFrames = 32u;
  static constexpr uint32_t kPayloadMask = kFramePayloadMask;
  static constexpr uint32_t kKindMask = kFrameKindMask;
  static constexpr uint32_t kKindFree = kFrameKindFree;
  static constexpr uint32_t kKindData = kFrameKindData;
  static constexpr uint32_t kKindSkip = kFrameKindSkip;
  static constexpr uint32_t kKindDataConsumed = kFrameKindDataConsumed;
  static constexpr uint32_t kKindConsumedOrSkipBit = kFrameConsumedOrSkipBit;

  static uint32_t NormalizeCapacityBytes(const MpmcOptions& opt, uint32_t elem_size, uint32_t frame_align,
                                         uint32_t payload_offset) {
    const size_t min_frame = static_cast<size_t>(FrameBytesRuntime(1u, elem_size, frame_align, payload_offset));
    const size_t min_arena = std::max<size_t>(static_cast<size_t>(frame_align) * 2u, min_frame);
    return NormalizeFrameCapacityBytesRuntime(
        opt.capacity_bytes, opt.capacity, min_frame, min_arena, kMaxBufferBytes,
        "zeroring::MpmcRing capacity overflows size_t", "zeroring::MpmcRing default overflows",
        "zeroring::MpmcRing capacity_bytes exceeds 512 MiB limit");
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

  static constexpr uint8_t kFlagOverflowDropOldest = uint8_t{1} << 0;
  static constexpr uint8_t kFlagRetentionAtLeastOne = uint8_t{1} << 1;
  static constexpr uint8_t kFlagDropWhenNoReaders = uint8_t{1} << 2;
  static constexpr uint8_t kFlagAllowDynamicChunks = uint8_t{1} << 3;
  static constexpr uint8_t kFlagIsTriviallyCopyable = uint8_t{1} << 4;
  static constexpr uint8_t kFlagNotifyOnExtraGroup = uint8_t{1} << 5;
  static constexpr uint8_t kFlagStatsEnabled = uint8_t{1} << 6;

  static uint8_t BuildFlags(const MpmcOptions& options, bool is_trivially_copyable,
                            bool is_copy_assignable) noexcept {
    return static_cast<uint8_t>(
        ((options.overflow_policy == OverflowPolicy::kDropOldest) ? kFlagOverflowDropOldest : 0u) |
        ((options.retention_policy == RetentionPolicy::kAtLeastOneConsumed) ? kFlagRetentionAtLeastOne : 0u) |
        (options.drop_when_no_readers ? kFlagDropWhenNoReaders : 0u) |
        ((options.external_buffer == nullptr) ? kFlagAllowDynamicChunks : 0u) |
        (is_trivially_copyable ? kFlagIsTriviallyCopyable : 0u) |
        ((!is_trivially_copyable && !is_copy_assignable) ? kFlagNotifyOnExtraGroup : 0u) |
        ((options.telemetry != TelemetryLevel::kOff) ? kFlagStatsEnabled : 0u));
  }

  ZERORING_NOINLINE MpmcRingCore(const MpmcOptions& options, uint32_t elem_size, uint32_t frame_align,
                                 uint32_t payload_offset, bool is_trivially_copyable, bool is_copy_assignable,
                                 TypeErasedDestroyRangeFn destroy_fn, GroupSlot* inline_slots, uint32_t inline_count)
      : AtomicStats(options.telemetry),
        capacity_bytes_(NormalizeCapacityBytes(options, elem_size, frame_align, payload_offset)),
        max_frame_elements_(static_cast<uint32_t>(ComputeMaxFrameElementsRuntime(capacity_bytes_, elem_size, payload_offset))),
        max_subscribers_(static_cast<uint32_t>(options.max_subscribers)),
        notify_watermark_mask_(NormalizeWatermarkMask(options.notify_watermark_bytes, capacity_bytes_)),
        destroy_fn_(destroy_fn),
        notify_(options.notify_hooks),
        arena_(options.memory != nullptr ? options.memory : DefaultMemoryResource(), capacity_bytes_, elem_size,
               frame_align, payload_offset, options.external_buffer, options.external_bytes),
        flags_(BuildFlags(options, is_trivially_copyable, is_copy_assignable)),
        groups_(inline_slots, inline_count) {}

  ZERORING_NOINLINE ~MpmcRingCore() noexcept {
    arena_.destroy_frames_in_span(release_pos_.load(std::memory_order_relaxed),
                                  write_pos_.load(std::memory_order_relaxed), capacity_bytes_, mask(), destroy_fn_);
    groups_.destroy(memory());
    pins_.destroy(memory());
  }

  MpmcRingCore(const MpmcRingCore&) = delete;
  MpmcRingCore& operator=(const MpmcRingCore&) = delete;

  ZERORING_NOINLINE void close() noexcept {
    const uint8_t was_closed = closed_.exchange(uint8_t{1}, std::memory_order_acq_rel);
    if (was_closed == 0u) {
      notify_data();
      notify_space();
    }
  }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { notify_.set(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return notify_.get(); }
  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire) != 0u; }
  bool is_closed_relaxed() const noexcept { return closed_.load(std::memory_order_relaxed) != 0u; }

  ZERORING_NOINLINE bool empty() const noexcept {
    const uint32_t wp = write_pos_.load(std::memory_order_acquire);
    const size_t ag = groups_.active_groups();
    const auto& g0 = groups_.default_group();
    if (ag == 1u && g0.state.load(std::memory_order_acquire) == GroupSlot::kActive) {
      return g0.cons_pos.load(std::memory_order_acquire) == wp;
    }
    return release_pos_.load(std::memory_order_acquire) == wp;
  }

  uint32_t capacity_bytes() const noexcept { return capacity_bytes_; }
  uint32_t mask() const noexcept { return capacity_bytes_ - 1u; }
  size_t max_frame_elements() const noexcept { return max_frame_elements_; }
  size_t max_subscribers() const noexcept { return max_subscribers_; }
  size_t active_groups() const noexcept { return groups_.active_groups(); }
  size_t active_subscribers() const noexcept { return groups_.active_subscribers(); }
  size_t active_consumers() const noexcept { return groups_.active_consumers(); }
  size_t strict_groups() const noexcept { return groups_.strict_groups(); }
  size_t best_effort_groups() const noexcept { return groups_.best_effort_groups(); }
  OverflowPolicy overflow_policy() const noexcept {
    return (flags_ & kFlagOverflowDropOldest) != 0u ? OverflowPolicy::kDropOldest : OverflowPolicy::kWaitAllReaders;
  }
  RetentionPolicy retention_policy() const noexcept {
    return (flags_ & kFlagRetentionAtLeastOne) != 0u ? RetentionPolicy::kAtLeastOneConsumed
                                                     : RetentionPolicy::kDefault;
  }
  bool drop_when_no_readers() const noexcept { return (flags_ & kFlagDropWhenNoReaders) != 0u; }
  bool is_trivially_copyable() const noexcept { return (flags_ & kFlagIsTriviallyCopyable) != 0u; }
  bool notify_on_extra_group() const noexcept { return (flags_ & kFlagNotifyOnExtraGroup) != 0u; }
  size_t evicted_frames() const noexcept { return evicted_frames_.load(std::memory_order_acquire); }
  size_t evicted_bytes() const noexcept { return evicted_bytes_.load(std::memory_order_acquire); }
  QueueStats stats() const noexcept { return AtomicStats::snapshot(); }
  size_t group_members(uint32_t group_id) const noexcept { return groups_.group_members(group_id); }
  bool stats_enabled() const noexcept { return (flags_ & kFlagStatsEnabled) != 0u; }

  RawFrameArena& arena() noexcept { return arena_; }
  const RawFrameArena& arena() const noexcept { return arena_; }
  GroupTable& groups() noexcept { return groups_; }
  const GroupTable& groups() const noexcept { return groups_; }
  PinTable& pins() noexcept { return pins_; }
  NotifyHookHelper& notify_helper() noexcept { return notify_; }
  AtomicStats& stats_ref() noexcept { return *this; }

  uint32_t frame_bytes(uint32_t elem_count) const noexcept { return arena_.frame_bytes(elem_count); }
  uint32_t header_step(uint32_t hdr) const noexcept { return arena_.header_step(hdr); }
  void* payload_ptr(uint32_t frame_offset) const noexcept { return arena_.payload_ptr(frame_offset); }
  uint32_t load_header(uint32_t byte_offset, std::memory_order order) const noexcept {
    return arena_.load_header(byte_offset, order);
  }
  void store_header(uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    arena_.store_header(byte_offset, value, order);
  }
  uint32_t load_write_pos_acquire() const noexcept { return write_pos_.load(std::memory_order_acquire); }

  void notify_data() const noexcept { notify_.notify_data(); }
  void notify_space() const noexcept { notify_.notify_space(); }
  void notify_consumers() noexcept { notify_data(); }
  void notify_producers() noexcept { notify_space(); }
  void notify() noexcept {
    notify_data();
    notify_space();
  }

  bool resolve_strict(DeliveryMode mode) const noexcept {
    if (mode == DeliveryMode::kStrict) return true;
    if (mode == DeliveryMode::kBestEffort) return false;
    return overflow_policy() == OverflowPolicy::kWaitAllReaders;
  }

  bool can_evict() const noexcept {
    return overflow_policy() == OverflowPolicy::kDropOldest || groups_.best_effort_groups() > 0u;
  }

  ZERORING_NOINLINE bool flush(std::chrono::nanoseconds timeout) noexcept {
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

  ZERORING_NOINLINE bool try_shrink_frame_tail(uint32_t frame_pos, uint32_t reserved_bytes,
                                               uint32_t used_bytes) noexcept {
    const uint32_t claim_end = frame_pos + reserved_bytes;
    if (write_pos_.load(std::memory_order_relaxed) != claim_end) {
      return false;
    }
    const uint32_t frame_off = frame_pos & mask();
    const uint32_t pay_off = arena_.payload_offset();
    if (used_bytes == 0u) {
      if (reserved_bytes > pay_off) {
        arena_.zero_bytes(frame_off + pay_off, reserved_bytes - pay_off);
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

  ZERORING_NOINLINE void on_frame_committed(uint32_t committable) noexcept {
    notify_after_publish();
    if (ZERORING_UNLIKELY(stats_enabled())) {
      stats_ref().on_commit(committable);
    }
  }

  ZERORING_NOINLINE void on_frame_cancelled() noexcept {
    notify_after_publish();
    if (ZERORING_UNLIKELY(stats_enabled())) {
      stats_ref().on_cancel();
    }
  }

  void notify_after_publish() noexcept {
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_data();
      if (ZERORING_UNLIKELY(can_evict() || (drop_when_no_readers() && groups_.active_groups() == 0u))) {
        notify_.notify_space();
      }
    }
  }

  void maybe_notify_after_publish(uint32_t prev_pos, uint32_t next_pos) noexcept {
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      if (ZERORING_LIKELY(notify_watermark_mask_ == 0u) ||
          ((next_pos & notify_watermark_mask_) != (prev_pos & notify_watermark_mask_))) {
        notify_after_publish();
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Producer operations (type-erased)
  // ---------------------------------------------------------------------------
  ZERORING_NOINLINE bool try_reserve_raw(size_t count, uint32_t& out_frame_pos, uint32_t& out_fb) noexcept {
    if (ZERORING_UNLIKELY(count == 0u)) return false;
    if (ZERORING_UNLIKELY(count > max_frame_elements_ || is_closed_relaxed())) {
      if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_reserve_fail();
      return false;
    }
    const uint32_t fb = arena_.frame_bytes(static_cast<uint32_t>(count));
    if (!claim_frame(fb, out_frame_pos)) {
      if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_reserve_fail();
      return false;
    }
    out_fb = fb;
    if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_reserve_ok();
    return true;
  }

  ZERORING_NOINLINE bool try_push_bytes_batch(const void* values, size_t count) noexcept {
    if (ZERORING_UNLIKELY(values == nullptr || count == 0u)) return false;
    if (ZERORING_UNLIKELY(count > max_frame_elements_ || is_closed_relaxed())) {
      if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_reserve_fail();
      return false;
    }
    const uint32_t elem_count = static_cast<uint32_t>(count);
    const uint32_t fb = arena_.frame_bytes(elem_count);
    uint32_t frame_pos = 0u;
    if (!claim_frame(fb, frame_pos)) {
      if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_reserve_fail();
      return false;
    }
    const uint32_t frame_off = frame_pos & mask();
    std::memcpy(arena_.payload_ptr(frame_off), values, count * static_cast<size_t>(arena_.elem_size()));
    arena_.store_header(frame_off, kKindData | elem_count, std::memory_order_release);
    maybe_notify_after_publish(frame_pos, frame_pos + fb);
    if (ZERORING_UNLIKELY(stats_enabled())) {
      stats_ref().on_reserve_ok();
      stats_ref().on_commit(elem_count);
    }
    return true;
  }

  ZERORING_NOINLINE bool claim_frame(uint32_t fb, uint32_t& out_pos) noexcept {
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
      const uint32_t offset = wp & mask();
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
            if (ZERORING_UNLIKELY(drop_when_no_readers() && groups_.active_groups() == 0u)) {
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

  // ---------------------------------------------------------------------------
  // Batch / Pending pin release & Reader attach/detach
  // ---------------------------------------------------------------------------
  ZERORING_NOINLINE void release_pin_batch(PinSlot* p) noexcept {
    if (p == nullptr) return;
    p->pin.store(0u, std::memory_order_release);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    p->owner.fetch_and(~PinSlot::kBitBatch, std::memory_order_acq_rel);
    try_advance_release(/*from_reader=*/true);
    if (ZERORING_UNLIKELY(!allow_dynamic_chunks())) {
      notify_data();
    }
    if (ZERORING_UNLIKELY(stats_enabled())) {
      stats_ref().on_release();
    }
  }

  void release_pending(MpmcCompactPendingFrame& pend) noexcept {
    if (pend.pin == nullptr) return;
    PinSlot* s = pend.pin;
    pend.pin = nullptr;
    pend.idx = 0u;
    pend.count = 0u;
    release_pin_batch(s);
  }

  ZERORING_NOINLINE bool init_consumer(const ConsumerOptions& opts, uint32_t& out_group_id, DeliveryMode& out_delivery,
                                       ConsumePolicy& out_consume, bool& out_is_strict, GroupSlot*& out_group,
                                       PinSlot*& out_primary_pin) noexcept {
    if ((opts.group_id & GroupTable::kExclusiveSubBit) != 0u) return false;
    out_group_id = opts.group_id & GroupTable::kGroupIdMask;
    out_delivery = opts.delivery;
    out_consume = opts.consume;
    out_is_strict = resolve_strict(opts.delivery);
    if (out_is_strict && opts.consume == ConsumePolicy::kLatest) {
      return false;
    }
    out_primary_pin = acquire_primary_pin();
    if (out_primary_pin == nullptr) {
      return false;
    }
    out_group = attach_consumer_group(out_group_id, opts.start, out_is_strict, out_primary_pin);
    if (out_group == nullptr) {
      PinTable::release_primary(out_primary_pin);
      out_primary_pin = nullptr;
      return false;
    }
    return true;
  }

  ZERORING_NOINLINE bool init_subscriber(const SubscriberOptions& opts, GroupSlot* embedded_group,
                                         DeliveryMode& out_delivery, ConsumePolicy& out_consume, bool& out_is_strict,
                                         PinSlot*& out_primary_pin) noexcept {
    out_delivery = opts.delivery;
    out_consume = opts.consume;
    out_is_strict = resolve_strict(opts.delivery);
    if (out_is_strict && opts.consume == ConsumePolicy::kLatest) {
      return false;
    }
    out_primary_pin = acquire_primary_pin();
    if (out_primary_pin == nullptr) {
      return false;
    }
    if (attach_subscriber_group(embedded_group, opts.start, out_is_strict, out_primary_pin) == nullptr) {
      PinTable::release_primary(out_primary_pin);
      out_primary_pin = nullptr;
      return false;
    }
    return true;
  }

  ZERORING_NOINLINE void teardown_reader(MpmcCompactPendingFrame& pend, PinSlot* primary_pin, GroupSlot* group,
                                         bool is_subscriber) noexcept {
    release_pending(pend);
    if (primary_pin != nullptr) {
      PinTable::release_primary(primary_pin);
    }
    if (group != nullptr) {
      detach_group(group, is_subscriber);
    }
  }

  ZERORING_NOINLINE GroupSlot* attach_consumer_group(uint32_t group_id, SubscribeStart start, bool is_strict,
                                                     PinSlot* attach_pin) noexcept {
    GroupSlot* g = groups_.attach_consumer(
        group_id, start, is_strict, !is_trivially_copyable(), evict_pos_, memory(), allow_dynamic_chunks(), attach_pin,
        [this](SubscribeStart mode, PinSlot* pin, uint32_t min_floor, bool use_floor) noexcept {
          return resolve_attach_pos(mode, pin, min_floor, use_floor);
        });
    if (notify_on_extra_group() && g != nullptr && groups_.extra_groups_ever_used()) {
      notify_data();
    }
    if (g != nullptr &&
        (start != SubscribeStart::kOldestAvailable || evict_request_bytes_.load(std::memory_order_acquire) != 0u)) {
      try_advance_release(/*from_reader=*/true);
    }
    return g;
  }

  ZERORING_NOINLINE GroupSlot* attach_subscriber_group(GroupSlot* intrusive_slot, SubscribeStart start, bool is_strict,
                                                       PinSlot* attach_pin) noexcept {
    GroupSlot* g = groups_.attach_subscriber(
        intrusive_slot, start, is_strict, max_subscribers_, !is_trivially_copyable(), evict_pos_, memory(),
        allow_dynamic_chunks(), attach_pin,
        [this](SubscribeStart mode, PinSlot* pin, uint32_t min_floor, bool use_floor) noexcept {
          return resolve_attach_pos(mode, pin, min_floor, use_floor);
        });
    if (notify_on_extra_group() && g != nullptr && groups_.extra_groups_ever_used()) {
      notify_data();
    }
    if (g != nullptr &&
        (start != SubscribeStart::kOldestAvailable || evict_request_bytes_.load(std::memory_order_acquire) != 0u)) {
      try_advance_release(/*from_reader=*/true);
    }
    return g;
  }

  ZERORING_NOINLINE void detach_group(GroupSlot* g, bool is_subscriber) noexcept {
    const bool was_strict = (g->is_strict.load(std::memory_order_relaxed) != 0u);
    if (groups_.detach(g, is_subscriber)) {
      try_advance_release(/*from_reader=*/true);
      if (was_strict || (drop_when_no_readers() && groups_.active_groups() == 0u)) {
        notify_space();
      }
    }
  }

  PinSlot* acquire_primary_pin() noexcept {
    return pins_.acquire_slot(PinSlot::kBitReader, memory(), allow_dynamic_chunks());
  }

  // ---------------------------------------------------------------------------
  // Competing Consumer operations (type-erased)
  // ---------------------------------------------------------------------------
  ZERORING_NOINLINE bool try_claim_competing_span(GroupSlot& g, PinSlot* slot, ConsumePolicy consume_policy,
                                                  bool is_strict, uint32_t max_committed_frames,
                                                  MpmcClaimedSpan& out) noexcept {
    const bool take_latest = (consume_policy == ConsumePolicy::kLatest);
    const bool check_evict = !is_strict || overflow_policy() == OverflowPolicy::kDropOldest;
    const uint32_t frame_align = arena_.frame_align();

    uint32_t cp = g.cons_pos.load(std::memory_order_acquire);
    uint32_t spins = 0u;
    while (true) {
      uint32_t wp = write_pos_.load(std::memory_order_acquire);
      if (wp == cp) {
        if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_read_empty();
        return false;
      }
      if (ZERORING_UNLIKELY(static_cast<uint32_t>(wp - cp) > capacity_bytes_)) {
        cp = g.cons_pos.load(std::memory_order_acquire);
        SpinBackoffStep(spins);
        continue;
      }

      const uint32_t pinned_cp = cp;
      slot->pin.store(pinned_cp | 1u, std::memory_order_release);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (ZERORING_UNLIKELY(g.cons_pos.load(std::memory_order_acquire) != pinned_cp)) {
        unpin_aborted(slot, g, pinned_cp);
        cp = g.cons_pos.load(std::memory_order_acquire);
        SpinBackoffStep(spins);
        continue;
      }

      wp = write_pos_.load(std::memory_order_acquire);
      const uint32_t avail_bytes = wp - pinned_cp;
      if (avail_bytes == 0u) {
        unpin_aborted(slot, g, pinned_cp);
        if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_read_empty();
        return false;
      }
      if (ZERORING_UNLIKELY(avail_bytes > capacity_bytes_)) {
        unpin_aborted(slot, g, pinned_cp);
        cp = g.cons_pos.load(std::memory_order_acquire);
        SpinBackoffStep(spins);
        continue;
      }
      if (ZERORING_UNLIKELY(check_evict)) {
        const uint32_t ev = evict_probe_pos_.load(std::memory_order_acquire);
        if (core::IsPosBehind(pinned_cp, ev)) {
          unpin_aborted(slot, g, pinned_cp);
          cp = g.cons_pos.load(std::memory_order_acquire);
          SpinBackoffStep(spins);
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
        const uint32_t off = scan & mask();
        const uint32_t hdr = load_header(off, std::memory_order_acquire);
        if (ZERORING_UNLIKELY(g.cons_pos.load(std::memory_order_relaxed) != pinned_cp)) {
          stale = true;
          break;
        }

        const uint32_t kind = hdr & kKindMask;
        if (IsFrameDataKind(kind)) {
          const uint32_t count = hdr & kPayloadMask;
          if (ZERORING_UNLIKELY(count == 0u || count > max_frame_elements_)) {
            stale = true;
            break;
          }
          const uint32_t fb = frame_bytes(count);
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
          if (ZERORING_UNLIKELY(skip_b < frame_align || skip_b > avail_bytes - (scan - pinned_cp) ||
                                (skip_b & (frame_align - 1u)) != 0u)) {
            stale = true;
            break;
          }
          scan += skip_b;
          continue;
        }
        break;
      }

      if (ZERORING_UNLIKELY(stale)) {
        unpin_aborted(slot, g, pinned_cp);
        cp = g.cons_pos.load(std::memory_order_acquire);
        SpinBackoffStep(spins);
        continue;
      }
      if (scan == pinned_cp) {
        unpin_aborted(slot, g, pinned_cp);
        if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_read_empty();
        return false;
      }

      const uint32_t target_end = (take_latest && committed_frames > 0u) ? last_data_end : scan;
      if (g.cons_pos.compare_exchange_weak(cp, target_end, std::memory_order_seq_cst, std::memory_order_acquire)) {
        if (ZERORING_UNLIKELY(committed_frames == 0u)) {
          slot->pin.store(0u, std::memory_order_release);
          std::atomic_thread_fence(std::memory_order_seq_cst);
          try_advance_release(/*from_reader=*/true);
          cp = g.cons_pos.load(std::memory_order_acquire);
          continue;
        }
        if (ZERORING_UNLIKELY(take_latest)) {
          if (committed_frames > 1u) {
            g.dropped_frames.fetch_add(committed_frames - 1u, std::memory_order_relaxed);
            g.dropped_bytes.fetch_add(data_bytes_sum - last_data_fb, std::memory_order_relaxed);
          }
          mark_frame_consumed(last_data_off, last_data_count);
          if (last_data_pos != pinned_cp) {
            slot->pin.store(last_data_pos | 1u, std::memory_order_release);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            try_advance_release(/*from_reader=*/true);
          }
          out = MpmcClaimedSpan{last_data_pos, last_data_end, last_data_count, last_data_off, last_data_count};
          return true;
        }
        mark_span_consumed(pinned_cp, scan);
        out = MpmcClaimedSpan{pinned_cp, scan, total_items, first_off, first_count};
        return true;
      }

      unpin_aborted(slot, g, pinned_cp);
      SpinBackoffStep(spins);
    }
  }

  ZERORING_NOINLINE PinSlot* claim_competing_batch_raw(GroupSlot* group, PinSlot* primary_pin,
                                                       ConsumePolicy consume_policy, bool is_strict,
                                                       uint32_t max_committed_frames, MpmcClaimedSpan& out) noexcept {
    if (ZERORING_UNLIKELY(group == nullptr)) return nullptr;
    bool is_primary = false;
    PinSlot* const slot = pins_.acquire_reader_pin(primary_pin, is_primary, memory(), allow_dynamic_chunks());
    if (ZERORING_UNLIKELY(slot == nullptr)) return nullptr;
    if (!try_claim_competing_span(*group, slot, consume_policy, is_strict, max_committed_frames, out)) {
      PinTable::release_unused(slot, is_primary);
      return nullptr;
    }
    if (is_primary) {
      slot->owner.fetch_or(PinSlot::kBitBatch, std::memory_order_release);
    }
    if (ZERORING_UNLIKELY(stats_enabled())) {
      stats_ref().on_read_ok(out.total_items);
    }
    return slot;
  }

  ZERORING_NOINLINE bool try_pop_competing_bytes(void* dst, GroupSlot* group, PinSlot* primary_pin,
                                                 ConsumePolicy consume_policy, bool is_strict,
                                                 MpmcCompactPendingFrame& pend) noexcept {
    const size_t es = arena_.elem_size();
    if (ZERORING_UNLIKELY(pend.pin != nullptr)) {
      auto* elems = static_cast<const uint8_t*>(arena_.payload_ptr(pend.data_off));
      std::memcpy(dst, elems + static_cast<size_t>(pend.idx) * es, es);
      ++pend.idx;
      if (pend.idx == pend.count) {
        release_pending(pend);
      }
      return true;
    }
    if (ZERORING_UNLIKELY(group == nullptr)) return false;

    if (ZERORING_LIKELY(primary_pin != nullptr &&
                        (primary_pin->owner.load(std::memory_order_acquire) & PinSlot::kBitBatch) == 0u)) {
      MpmcClaimedSpan span;
      if (!try_claim_competing_span(*group, primary_pin, consume_policy, is_strict, 1u, span)) {
        return false;
      }
      std::memcpy(dst, arena_.payload_ptr(span.first_data_off), es);
      if (ZERORING_LIKELY(span.first_data_count == 1u)) {
        primary_pin->pin.store(0u, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        try_advance_release(/*from_reader=*/true);
        if (ZERORING_UNLIKELY(stats_enabled())) {
          stats_ref().on_read_ok(1u);
          stats_ref().on_release();
        }
        return true;
      }
      primary_pin->owner.fetch_or(PinSlot::kBitBatch, std::memory_order_release);
      if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_read_ok(span.first_data_count);
      pend.pin = primary_pin;
      pend.data_off = span.first_data_off;
      pend.idx = 1u;
      pend.count = span.first_data_count;
      return true;
    }

    MpmcClaimedSpan span;
    PinSlot* slot = claim_competing_batch_raw(group, primary_pin, consume_policy, is_strict, 1u, span);
    if (slot == nullptr) return false;
    std::memcpy(dst, arena_.payload_ptr(span.first_data_off), es);
    if (span.first_data_count == 1u) {
      release_pin_batch(slot);
      return true;
    }
    pend.pin = slot;
    pend.data_off = span.first_data_off;
    pend.idx = 1u;
    pend.count = span.first_data_count;
    return true;
  }

  // ---------------------------------------------------------------------------
  // Exclusive Subscriber operations (type-erased)
  // ---------------------------------------------------------------------------
  ZERORING_NOINLINE bool pin_exclusive_cursor(GroupSlot& g, PinSlot* slot, uint32_t& out_rp,
                                              uint32_t& out_dist_rp) noexcept {
    uint32_t spins = 0u;
    for (;;) {
      const uint32_t rp = g.cons_pos.load(std::memory_order_acquire);
      uint32_t wp = write_pos_.load(std::memory_order_acquire);
      if (rp == wp) {
        return false;
      }
      if (ZERORING_UNLIKELY(static_cast<uint32_t>(wp - rp) > capacity_bytes_)) {
        SpinBackoffStep(spins);
        continue;
      }

      slot->pin.store(rp | 1u, std::memory_order_release);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      const uint32_t ev = evict_probe_pos_.load(std::memory_order_acquire);
      const uint32_t rp_check = g.cons_pos.load(std::memory_order_acquire);
      wp = write_pos_.load(std::memory_order_acquire);

      const uint32_t dist_rp = wp - rp;
      if (ZERORING_UNLIKELY(rp_check != rp || dist_rp > capacity_bytes_ || core::IsPosBehind(rp, ev))) {
        slot->pin.store(0u, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        SpinBackoffStep(spins);
        continue;
      }
      out_rp = rp;
      out_dist_rp = dist_rp;
      return true;
    }
  }

  ZERORING_NOINLINE void unpin_and_finish_empty(PinSlot* slot, bool is_primary) noexcept {
    slot->pin.store(0u, std::memory_order_release);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    PinTable::release_unused(slot, is_primary);
    if (ZERORING_UNLIKELY(evict_request_bytes_.load(std::memory_order_acquire) != 0u)) {
      try_advance_release();
    }
  }

  ZERORING_NOINLINE PinSlot* claim_sub_batch_raw(GroupSlot* group, PinSlot* primary_pin, ConsumePolicy consume_policy,
                                                 uint32_t max_committed_frames, MpmcClaimedSpan& out) noexcept {
    if (ZERORING_UNLIKELY(group == nullptr)) return nullptr;
    auto& g = *group;

    bool is_primary = false;
    PinSlot* const slot = pins_.acquire_reader_pin(primary_pin, is_primary, memory(), allow_dynamic_chunks());
    if (ZERORING_UNLIKELY(slot == nullptr)) return nullptr;

    for (;;) {
      uint32_t rp = 0u;
      uint32_t dist_rp = 0u;
      if (!pin_exclusive_cursor(g, slot, rp, dist_rp)) {
        PinTable::release_unused(slot, is_primary);
        if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_read_empty();
        return nullptr;
      }

      const bool take_latest = (consume_policy == ConsumePolicy::kLatest);
      uint32_t scan = rp;
      size_t total_items = 0;
      uint32_t committed_frames = 0;
      uint32_t first_off = 0u;
      uint32_t first_count = 0u;
      uint32_t last_data_pos = rp;
      uint32_t last_data_off = 0u;
      uint32_t last_data_count = 0u;
      uint32_t last_data_end = rp;
      uint32_t data_bytes_sum = 0u;
      uint32_t last_data_fb = 0u;

      while ((take_latest || committed_frames < max_committed_frames) && (scan - rp) < dist_rp) {
        const uint32_t off = scan & mask();
        const uint32_t hdr = load_header(off, std::memory_order_acquire);
        const uint32_t kind = hdr & kKindMask;
        if (IsFrameDataKind(kind)) {
          const uint32_t count = hdr & kPayloadMask;
          const uint32_t fb = frame_bytes(count);
          if (committed_frames == 0u) {
            first_off = off;
            first_count = count;
          }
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
        if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_read_empty();
        return nullptr;
      }

      if (ZERORING_UNLIKELY(committed_frames == 0u)) {
        g.cons_pos.store(scan, std::memory_order_release);
        slot->pin.store(0u, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        try_advance_release(/*from_reader=*/true);
        continue;
      }

      if (ZERORING_UNLIKELY(take_latest)) {
        mark_frame_consumed(last_data_off, last_data_count);
        if (committed_frames > 1u) {
          g.dropped_frames.fetch_add(committed_frames - 1u, std::memory_order_relaxed);
          g.dropped_bytes.fetch_add(data_bytes_sum - last_data_fb, std::memory_order_relaxed);
        }
        g.cons_pos.store(last_data_end, std::memory_order_release);
        if (is_primary) {
          slot->owner.fetch_or(PinSlot::kBitBatch, std::memory_order_release);
        }
        if (last_data_pos != rp) {
          slot->pin.store(last_data_pos | 1u, std::memory_order_release);
          std::atomic_thread_fence(std::memory_order_seq_cst);
          try_advance_release(/*from_reader=*/true);
        }
        if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_read_ok(last_data_count);
        out = MpmcClaimedSpan{last_data_pos, last_data_end, last_data_count, last_data_off, last_data_count};
        return slot;
      }

      mark_span_consumed(rp, scan);
      g.cons_pos.store(scan, std::memory_order_release);
      if (is_primary) {
        slot->owner.fetch_or(PinSlot::kBitBatch, std::memory_order_release);
      }
      if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_read_ok(total_items);
      out = MpmcClaimedSpan{rp, scan, total_items, first_off, first_count};
      return slot;
    }
  }

  ZERORING_NOINLINE PubSubReadResult try_read_sub_bytes(void* dst, size_t max_count, GroupSlot* group,
                                                        PinSlot* primary_pin, ConsumePolicy consume_policy,
                                                        uint32_t& last_reported_dropped_bytes,
                                                        MpmcCompactPendingFrame& pend) noexcept {
    PubSubReadResult res{};
    if (ZERORING_UNLIKELY(group == nullptr)) return res;
    auto& g = *group;
    const size_t es = arena_.elem_size();

    auto peek_drop = [&]() noexcept -> uint64_t {
      const uint32_t cur = g.dropped_bytes.load(std::memory_order_acquire);
      return static_cast<uint64_t>(static_cast<uint32_t>(cur - last_reported_dropped_bytes));
    };
    auto consume_drop = [&]() noexcept -> uint64_t {
      const uint32_t cur = g.dropped_bytes.load(std::memory_order_acquire);
      const uint32_t delta = static_cast<uint32_t>(cur - last_reported_dropped_bytes);
      last_reported_dropped_bytes = cur;
      return static_cast<uint64_t>(delta);
    };

    if (ZERORING_UNLIKELY(pend.pin != nullptr)) {
      const size_t avail = pend.count - pend.idx;
      res.required = avail;
      if (ZERORING_UNLIKELY(dst == nullptr || max_count < avail)) {
        res.dropped_bytes = peek_drop();
        res.truncated = true;
        return res;
      }
      const auto* src = static_cast<const uint8_t*>(arena_.payload_ptr(pend.data_off)) + static_cast<size_t>(pend.idx) * es;
      std::memcpy(dst, src, avail * es);
      res.count = avail;
      res.dropped_bytes = consume_drop();
      release_pending(pend);
      return res;
    }

    bool is_primary = false;
    PinSlot* const slot = pins_.acquire_reader_pin(primary_pin, is_primary, memory(), allow_dynamic_chunks());
    if (ZERORING_UNLIKELY(slot == nullptr)) return res;

    for (;;) {
      uint32_t rp = 0u;
      uint32_t dist_rp = 0u;
      if (!pin_exclusive_cursor(g, slot, rp, dist_rp)) {
        PinTable::release_unused(slot, is_primary);
        res.dropped_bytes = peek_drop();
        return res;
      }

      const bool take_latest = (consume_policy == ConsumePolicy::kLatest);
      uint32_t scan = rp;
      uint32_t data_off = 0u;
      uint32_t data_count = 0u;
      uint32_t data_end = rp;
      uint32_t data_frames_seen = 0u;
      uint32_t data_bytes_sum = 0u;
      uint32_t last_data_fb = 0u;
      bool found_data = false;

      while ((scan - rp) < dist_rp) {
        const uint32_t off = scan & mask();
        const uint32_t hdr = load_header(off, std::memory_order_acquire);
        const uint32_t kind = hdr & kKindMask;
        if (IsFrameDataKind(kind)) {
          const uint32_t cnt = hdr & kPayloadMask;
          const uint32_t fb = frame_bytes(cnt);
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
          try_advance_release(/*from_reader=*/true);
          continue;
        }
        unpin_and_finish_empty(slot, is_primary);
        res.dropped_bytes = peek_drop();
        return res;
      }

      res.required = data_count;
      if (ZERORING_UNLIKELY(dst == nullptr || max_count < data_count)) {
        res.dropped_bytes = peek_drop();
        res.truncated = true;
        unpin_and_finish_empty(slot, is_primary);
        return res;
      }

      std::memcpy(dst, arena_.payload_ptr(data_off), static_cast<size_t>(data_count) * es);
      res.count = data_count;

      mark_frame_consumed(data_off, data_count);
      if (ZERORING_UNLIKELY(take_latest && data_frames_seen > 1u)) {
        g.dropped_frames.fetch_add(data_frames_seen - 1u, std::memory_order_relaxed);
        g.dropped_bytes.fetch_add(data_bytes_sum - last_data_fb, std::memory_order_relaxed);
      }
      res.dropped_bytes = consume_drop();

      g.cons_pos.store(data_end, std::memory_order_release);
      slot->pin.store(0u, std::memory_order_release);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      PinTable::release_unused(slot, is_primary);
      try_advance_release(/*from_reader=*/true);
      if (ZERORING_UNLIKELY(stats_enabled())) {
        stats_ref().on_read_ok(data_count);
        stats_ref().on_release();
      }
      return res;
    }
  }

  ZERORING_NOINLINE bool try_pop_sub_bytes(void* dst, GroupSlot* group, PinSlot* primary_pin,
                                           ConsumePolicy consume_policy, MpmcCompactPendingFrame& pend) noexcept {
    const size_t es = arena_.elem_size();
    if (ZERORING_UNLIKELY(pend.pin != nullptr)) {
      auto* elems = static_cast<const uint8_t*>(arena_.payload_ptr(pend.data_off));
      std::memcpy(dst, elems + static_cast<size_t>(pend.idx) * es, es);
      ++pend.idx;
      if (pend.idx == pend.count) {
        release_pending(pend);
      }
      return true;
    }
    MpmcClaimedSpan span;
    PinSlot* slot = claim_sub_batch_raw(group, primary_pin, consume_policy, 1u, span);
    if (slot == nullptr) return false;
    std::memcpy(dst, arena_.payload_ptr(span.first_data_off), es);
    if (span.first_data_count == 1u) {
      release_pin_batch(slot);
      return true;
    }
    pend.pin = slot;
    pend.data_off = span.first_data_off;
    pend.idx = 1u;
    pend.count = span.first_data_count;
    return true;
  }

  ZERORING_NOINLINE void try_advance_release(bool from_reader = false) noexcept {
    const bool evictable = can_evict();
    const bool track_pass =
        evictable || drop_when_no_readers() || retention_policy() == RetentionPolicy::kAtLeastOneConsumed;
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
        (from_reader && (evictable || retention_policy() == RetentionPolicy::kAtLeastOneConsumed))) {
      notify_space();
    }
  }

  void mark_frame_consumed(uint32_t byte_off, uint32_t elem_count) noexcept {
    if (ZERORING_LIKELY(retention_policy() == RetentionPolicy::kDefault)) return;
    const uint32_t hdr = load_header(byte_off, std::memory_order_relaxed);
    if ((hdr & kKindMask) == kKindData) {
      store_header(byte_off, kKindDataConsumed | elem_count, std::memory_order_release);
    }
  }

  void mark_span_consumed(uint32_t start_pos, uint32_t end_pos) noexcept {
    if (ZERORING_LIKELY(retention_policy() == RetentionPolicy::kDefault)) return;
    uint32_t p = start_pos;
    while (p != end_pos && static_cast<uint32_t>(end_pos - p) <= capacity_bytes_) {
      const uint32_t off = p & mask();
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

  MemoryResource* memory() const noexcept { return arena_.resource(); }
  bool allow_dynamic_chunks() const noexcept { return (flags_ & kFlagAllowDynamicChunks) != 0u; }

 private:
  ZERORING_TEST_HOOK_FRIEND

  void unpin_aborted(PinSlot* s, GroupSlot& g, uint32_t pinned_cp) noexcept {
    s->pin.store(0u, std::memory_order_release);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (ZERORING_UNLIKELY(g.cons_pos.load(std::memory_order_acquire) != pinned_cp ||
                          evict_request_bytes_.load(std::memory_order_acquire) != 0u)) {
      try_advance_release();
    }
  }

  uint32_t advance_consumed_pos_locked() noexcept {
    uint32_t cp = consumed_pos_.load(std::memory_order_relaxed);
    const uint32_t rel = release_pos_.load(std::memory_order_relaxed);
    if (core::IsPosBehind(cp, rel)) {
      cp = rel;
    }
    const uint32_t wp = write_pos_.load(std::memory_order_acquire);
    while (cp != wp && static_cast<uint32_t>(wp - cp) <= capacity_bytes_ &&
           static_cast<uint32_t>(cp - rel) < capacity_bytes_) {
      const uint32_t off = cp & mask();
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

  ZERORING_NOINLINE uint32_t resolve_attach_pos(SubscribeStart start_mode, PinSlot* attach_pin, uint32_t min_floor,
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
        SpinBackoffStep(spins);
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
          SpinBackoffStep(spins);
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
        const uint32_t off = scan & mask();
        const uint32_t hdr = load_header(off, std::memory_order_acquire);
        const uint32_t step = header_step(hdr);
        if (step == 0u || static_cast<uint32_t>(wp - scan) < step) {
          break;
        }
        if (IsFrameDataKind(hdr & kKindMask)) {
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

  ZERORING_NOINLINE bool drain_released_prefix() noexcept {
    if (ZERORING_LIKELY(!groups_.extra_groups_ever_used() && !drop_when_no_readers() &&
                        retention_policy() == RetentionPolicy::kDefault)) {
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
          arena_.destroy_frames_in_span(rel, limit, capacity_bytes_, mask(), destroy_fn_);
          arena_.zero_wrapped_range(rel, limit - rel, capacity_bytes_, mask());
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

      if (!any_active_group && !drop_when_no_readers()) {
        const uint32_t g0_cp = groups_.default_group().cons_pos.load(std::memory_order_acquire);
        if (core::IsPosBehind(g0_cp, min_cons)) {
          min_cons = core::IsPosBehind(g0_cp, rel) ? rel : g0_cp;
        }
      }

      if (ZERORING_UNLIKELY(retention_policy() == RetentionPolicy::kAtLeastOneConsumed)) {
        const uint32_t cpos = advance_consumed_pos_locked();
        if (core::IsPosBehind(cpos, min_cons)) {
          min_cons = core::IsPosBehind(cpos, rel) ? rel : cpos;
        }
      }

      uint32_t scan = rel;
      while (scan != min_cons && static_cast<uint32_t>(min_cons - scan) <= capacity_bytes_ &&
             static_cast<uint32_t>(scan - rel) < capacity_bytes_) {
        const uint32_t off = scan & mask();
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

      arena_.destroy_frames_in_span(rel, limit, capacity_bytes_, mask(), destroy_fn_);
      arena_.zero_wrapped_range(rel, limit - rel, capacity_bytes_, mask());
      release_pos_.store(limit, std::memory_order_release);
      advanced = true;

      if (ZERORING_UNLIKELY(clamped && !pins_.is_pos_pinned_seq_cst(limit))) {
        continue;
      }
      break;
    }
    return advanced;
  }

  ZERORING_NOINLINE bool evict_oldest_to_free(uint32_t needed_bytes) noexcept {
    const uint32_t rel = release_pos_.load(std::memory_order_relaxed);
    const uint32_t wp = write_pos_.load(std::memory_order_acquire);
    const uint32_t used = wp - rel;
    if (used > capacity_bytes_) return false;
    const uint32_t free_bytes = capacity_bytes_ - used;
    if (free_bytes >= needed_bytes) return false;

    const uint32_t deficit = needed_bytes - free_bytes;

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
    if (!any_active_group && overflow_policy() == OverflowPolicy::kWaitAllReaders && !drop_when_no_readers()) {
      return false;
    }
    if (ZERORING_UNLIKELY(retention_policy() == RetentionPolicy::kAtLeastOneConsumed)) {
      const uint32_t cpos = advance_consumed_pos_locked();
      if (core::IsPosBehind(cpos, max_evict)) {
        max_evict = core::IsPosBehind(cpos, rel) ? rel : cpos;
      }
    }
    if (max_evict == rel || static_cast<uint32_t>(max_evict - rel) > capacity_bytes_) {
      return false;
    }

    uint32_t candidate = rel;
    while (candidate != max_evict && static_cast<uint32_t>(max_evict - candidate) <= capacity_bytes_ &&
           (candidate - rel) < deficit) {
      const uint32_t off = candidate & mask();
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

    const uint32_t total_evicted_frames = arena_.count_data_frames_in_span(rel, candidate, capacity_bytes_, mask());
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
          const uint32_t missed_frames = arena_.count_data_frames_in_span(eff_gp, candidate, capacity_bytes_, mask());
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

    arena_.destroy_frames_in_span(rel, candidate, capacity_bytes_, mask(), destroy_fn_);
    arena_.zero_wrapped_range(rel, total_evicted_bytes, capacity_bytes_, mask());
    release_pos_.store(candidate, std::memory_order_release);
    return true;
  }

  ZERORING_NOINLINE bool request_eviction(uint32_t needed_bytes) noexcept {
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
      SpinBackoffStep(spins);
    }
    return release_pos_.load(std::memory_order_acquire) != prev_rel;
  }

  ZERORING_NOINLINE bool try_reclaim_or_evict(uint32_t needed_bytes, bool& tried_reclaim) noexcept {
    if (ZERORING_UNLIKELY(can_evict())) {
      return request_eviction(needed_bytes);
    }
    if (ZERORING_UNLIKELY(drop_when_no_readers() || retention_policy() == RetentionPolicy::kAtLeastOneConsumed)) {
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
        SpinBackoffStep(spins);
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

  const uint32_t capacity_bytes_;
  const uint32_t max_frame_elements_;
  const uint32_t max_subscribers_;
  const uint32_t notify_watermark_mask_;
  const TypeErasedDestroyRangeFn destroy_fn_;
  NotifyHookHelper notify_{};
  RawFrameArena arena_;
  const uint8_t flags_;
  std::atomic<uint8_t> closed_{0u};

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> write_pos_{0};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> release_pos_{0};
  // Cold in kWaitAllReaders mode: also serves as an L2 streamer-prefetcher guard line
  // between producer accesses (write_pos_ -> release_pos_) and consumer-owned reclaim_serializer_.
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> evict_pos_{0};
  std::atomic<uint32_t> evict_probe_pos_{0};
  std::atomic<uint32_t> consumed_pos_{0};
  std::atomic<uint32_t> evicted_frames_{0};
  std::atomic<uint32_t> evicted_bytes_{0};
  ZERORING_CACHELINE_ALIGN TicketSerializer reclaim_serializer_{};
  std::atomic<uint32_t> reclaim_pass_epoch_{0};
  std::atomic<uint32_t> evict_request_bytes_{0};

  ZERORING_CACHELINE_ALIGN GroupTable groups_;
  ZERORING_CACHELINE_ALIGN PinTable pins_{};
};

}  // namespace detail
}  // namespace zeroring

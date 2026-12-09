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

namespace zeroring {

namespace detail {

/**
 * @brief Non-template type-erased MpscRing engine.
 *
 * All lock-free MPSC frame claiming, wrap-skip handling, Aeron release-zeroing,
 * shrink-on-commit, and batch scanning live here so every `MpscRing<T>` shares
 * one compiled Flash implementation.
 */
class MpscRingCore : private AtomicStats {
 public:
  static constexpr uint32_t kMaxBufferBytes = uint32_t{1} << 29;
  static constexpr uint32_t kMaxBatchFrames = 64u;
  static constexpr uint32_t kStateMask = kFrameKindMask;
  static constexpr uint32_t kPayloadMask = kFramePayloadMask;
  static constexpr uint32_t kStateFree = kFrameKindFree;
  static constexpr uint32_t kStateCommitted = kFrameKindData;
  static constexpr uint32_t kStateSkip = kFrameKindSkip;

  static uint32_t NormalizeCapacityBytes(const MpscOptions& opt, uint32_t elem_size, uint32_t frame_align,
                                         uint32_t payload_offset) {
    const size_t min_frame = static_cast<size_t>(FrameBytesRuntime(1u, elem_size, frame_align, payload_offset));
    const size_t min_arena = std::max<size_t>(static_cast<size_t>(frame_align) * 2u, min_frame);
    return NormalizeFrameCapacityBytesRuntime(
        opt.capacity_bytes, opt.capacity, min_frame, min_arena, kMaxBufferBytes,
        "zeroring::MpscRing capacity overflows size_t", "zeroring::MpscRing default overflows",
        "zeroring::MpscRing capacity_bytes exceeds 512 MiB limit");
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

  ZERORING_NOINLINE MpscRingCore(const MpscOptions& options, uint32_t elem_size, uint32_t frame_align,
                                 uint32_t payload_offset, TypeErasedDestroyRangeFn destroy_fn)
      : AtomicStats(options.telemetry),
        capacity_bytes_(NormalizeCapacityBytes(options, elem_size, frame_align, payload_offset)),
        mask_(capacity_bytes_ - 1u),
        max_frame_elements_(ComputeMaxFrameElementsRuntime(capacity_bytes_, elem_size, payload_offset)),
        notify_watermark_mask_(NormalizeWatermarkMask(options.notify_watermark_bytes, capacity_bytes_)),
        enable_shrink_on_commit_(options.enable_shrink_on_commit),
        stats_enabled_(options.telemetry != TelemetryLevel::kOff),
        destroy_fn_(destroy_fn),
        arena_(options.memory, capacity_bytes_, elem_size, frame_align, payload_offset, options.external_buffer,
               options.external_bytes),
        notify_(options.notify_hooks) {}

  ZERORING_NOINLINE ~MpscRingCore() noexcept {
    arena_.destroy_frames_in_span(read_pos_.load(std::memory_order_relaxed), write_pos_.load(std::memory_order_relaxed),
                                  capacity_bytes_, mask_, destroy_fn_);
  }

  MpscRingCore(const MpscRingCore&) = delete;
  MpscRingCore& operator=(const MpscRingCore&) = delete;

  uint32_t capacity_bytes() const noexcept { return capacity_bytes_; }
  uint32_t mask() const noexcept { return mask_; }
  size_t max_frame_elements() const noexcept { return max_frame_elements_; }
  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }
  bool is_closed_relaxed() const noexcept { return closed_.load(std::memory_order_relaxed); }
  bool empty() const noexcept {
    return write_pos_.load(std::memory_order_acquire) == read_pos_.load(std::memory_order_acquire);
  }
  bool stats_enabled() const noexcept { return stats_enabled_; }
  QueueStats stats() const noexcept { return AtomicStats::snapshot(); }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { notify_.set(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return notify_.get(); }
  void notify_consumers() noexcept { notify_.notify_data(); }
  void notify_producers() noexcept { notify_.notify_space(); }
  void notify() noexcept { notify_.notify_all(); }

  RawFrameArena& arena() noexcept { return arena_; }
  const RawFrameArena& arena() const noexcept { return arena_; }
  NotifyHookHelper& notify_helper() noexcept { return notify_; }
  AtomicStats& stats_ref() noexcept { return *this; }

  uint32_t frame_bytes(uint32_t elem_count) const noexcept { return arena_.frame_bytes(elem_count); }
  void* payload_ptr(uint32_t frame_offset) const noexcept { return arena_.payload_ptr(frame_offset); }
  uint32_t load_header(uint32_t byte_offset, std::memory_order order) const noexcept {
    return arena_.load_header(byte_offset, order);
  }
  void store_header(uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    arena_.store_header(byte_offset, value, order);
  }

  ZERORING_NOINLINE void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed) {
      notify_.notify_all();
    }
  }

  ZERORING_NOINLINE bool flush(std::chrono::nanoseconds timeout) noexcept {
    std::atomic_thread_fence(std::memory_order_release);
    notify_.notify_data();
    uint32_t target = write_pos_.load(std::memory_order_acquire);
    return notify_.template wait_space_for<bool>(
        timeout,
        [&]() noexcept {
          const uint32_t wp = write_pos_.load(std::memory_order_acquire);
          if (ZERORING_UNLIKELY(core::IsPosBehind(wp, target))) {
            target = wp;
          }
          return !core::IsPosBehind(read_pos_.load(std::memory_order_acquire), target);
        },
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

  ZERORING_NOINLINE bool claim_frame(uint32_t fb, uint32_t& out_pos) noexcept {
    uint32_t wp = write_pos_.load(std::memory_order_relaxed);
    uint32_t rp = read_pos_.load(std::memory_order_acquire);
    while (true) {
      const uint32_t used = wp - rp;
      if (ZERORING_UNLIKELY(used > capacity_bytes_)) {
        rp = read_pos_.load(std::memory_order_acquire);
        wp = write_pos_.load(std::memory_order_relaxed);
        continue;
      }

      const uint32_t free_bytes = capacity_bytes_ - used;
      const uint32_t offset = wp & mask_;
      const uint32_t to_end = capacity_bytes_ - offset;

      if (ZERORING_LIKELY(fb <= to_end)) {
        if (ZERORING_UNLIKELY(free_bytes < fb)) {
          const uint32_t fresh_rp = read_pos_.load(std::memory_order_acquire);
          if (fresh_rp != rp) {
            rp = fresh_rp;
            wp = write_pos_.load(std::memory_order_relaxed);
            continue;
          }
          if (ZERORING_UNLIKELY(notify_watermark_mask_ != 0u)) {
            notify_.notify_data();
          }
          return false;
        }
        const auto cas_order = enable_shrink_on_commit_ ? std::memory_order_acquire : std::memory_order_relaxed;
        if (ZERORING_LIKELY(write_pos_.compare_exchange_weak(wp, wp + fb, cas_order, std::memory_order_relaxed))) {
          out_pos = wp;
          return true;
        }
        zeroring::CpuRelax();
        continue;
      }

      const uint32_t total_claim = to_end + fb;
      if (ZERORING_LIKELY(total_claim <= free_bytes)) {
        const auto cas_order = enable_shrink_on_commit_ ? std::memory_order_acquire : std::memory_order_relaxed;
        if (ZERORING_LIKELY(
                write_pos_.compare_exchange_weak(wp, wp + total_claim, cas_order, std::memory_order_relaxed))) {
          arena_.store_header(offset, kStateSkip | to_end, std::memory_order_release);
          out_pos = wp + to_end;
          return true;
        }
        zeroring::CpuRelax();
        continue;
      }

      const uint32_t fresh_rp = read_pos_.load(std::memory_order_acquire);
      if (fresh_rp != rp) {
        rp = fresh_rp;
        wp = write_pos_.load(std::memory_order_relaxed);
        continue;
      }

      if (ZERORING_UNLIKELY(total_claim > capacity_bytes_ && to_end <= free_bytes)) {
        if (write_pos_.compare_exchange_weak(wp, wp + to_end, std::memory_order_acquire, std::memory_order_relaxed)) {
          arena_.store_header(offset, kStateSkip | to_end, std::memory_order_release);
          if (ZERORING_UNLIKELY(notify_.has_hooks())) {
            notify_.notify_data();
          }
          return false;
        }
        zeroring::CpuRelax();
        continue;
      }

      if (ZERORING_UNLIKELY(notify_watermark_mask_ != 0u)) {
        notify_.notify_data();
      }
      return false;
    }
  }

  ZERORING_NOINLINE bool try_reserve_raw(size_t count, uint32_t& out_frame_pos, uint32_t& out_fb) noexcept {
    if (ZERORING_UNLIKELY(count == 0u)) return false;
    if (ZERORING_UNLIKELY(count > max_frame_elements_ || closed_.load(std::memory_order_relaxed))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }
    const uint32_t fb = arena_.frame_bytes(static_cast<uint32_t>(count));
    if (!claim_frame(fb, out_frame_pos)) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }
    out_fb = fb;
    if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_ok();
    return true;
  }

  ZERORING_NOINLINE bool try_push_bytes_batch(const void* values, size_t count) noexcept {
    if (ZERORING_UNLIKELY(values == nullptr || count == 0u)) return false;
    if (ZERORING_UNLIKELY(count > max_frame_elements_ || closed_.load(std::memory_order_relaxed))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }
    const uint32_t elem_count = static_cast<uint32_t>(count);
    const uint32_t fb = arena_.frame_bytes(elem_count);
    uint32_t frame_pos = 0u;
    if (!claim_frame(fb, frame_pos)) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }
    const uint32_t frame_off = frame_pos & mask_;
    std::memcpy(arena_.payload_ptr(frame_off), values, count * static_cast<size_t>(arena_.elem_size()));
    arena_.store_header(frame_off, kStateCommitted | elem_count, std::memory_order_release);
    maybe_notify_publish(frame_pos, frame_pos + fb);
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().on_reserve_ok();
      stats_ref().on_commit(elem_count);
    }
    return true;
  }

  ZERORING_NOINLINE bool advance_past_skips(uint32_t& rp, uint32_t& out_first_hdr) noexcept {
    uint32_t scan = rp;
    while ((scan - rp) < capacity_bytes_) {
      const uint32_t off = scan & mask_;
      const uint32_t hdr = arena_.load_header(off, std::memory_order_acquire);
      const uint32_t state = hdr & kStateMask;
      if (ZERORING_LIKELY(state == kStateCommitted)) {
        if (ZERORING_UNLIKELY(scan != rp)) {
          arena_.zero_wrapped_range(rp, scan - rp, capacity_bytes_, mask_);
          read_pos_.store(scan, std::memory_order_release);
          if (ZERORING_UNLIKELY(notify_.has_hooks())) {
            notify_.notify_space();
          }
          rp = scan;
        }
        out_first_hdr = hdr;
        return true;
      }
      if (ZERORING_UNLIKELY(state == kStateSkip)) {
        scan += (hdr & kPayloadMask);
        continue;
      }
      break;
    }
    if (ZERORING_UNLIKELY(scan != rp)) {
      arena_.zero_wrapped_range(rp, scan - rp, capacity_bytes_, mask_);
      read_pos_.store(scan, std::memory_order_release);
      if (ZERORING_UNLIKELY(notify_.has_hooks())) {
        notify_.notify_space();
      }
      rp = scan;
    }
    return false;
  }

  struct ReadBatchPlan {
    uint32_t start_pos{0};
    uint32_t end_pos{0};
    uint32_t first_skip{0};
    size_t total_items{0};
  };

  ZERORING_NOINLINE bool try_read_raw(uint32_t& pend_start, uint32_t& pend_idx, uint32_t& pend_count,
                                      bool& external_batch_active, ReadBatchPlan& out) noexcept {
    if (ZERORING_UNLIKELY(external_batch_active)) return false;
    if (ZERORING_UNLIKELY(pend_idx != 0u)) {
      out.start_pos = pend_start;
      out.end_pos = pend_start + arena_.frame_bytes(pend_count);
      out.first_skip = pend_idx;
      out.total_items = pend_count - pend_idx;
      pend_idx = 0u;
      pend_count = 0u;
      external_batch_active = true;
      return true;
    }
    uint32_t rp = read_pos_.load(std::memory_order_relaxed);
    uint32_t first_hdr = 0u;
    if (!advance_past_skips(rp, first_hdr)) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_empty();
      return false;
    }
    const uint32_t first_count = first_hdr & kPayloadMask;
    size_t total_items = first_count;
    uint32_t scan = rp + arena_.frame_bytes(first_count);
    uint32_t frames = 1u;
    while (frames < kMaxBatchFrames && (scan - rp) < capacity_bytes_) {
      const uint32_t off = scan & mask_;
      const uint32_t hdr = arena_.load_header(off, std::memory_order_acquire);
      const uint32_t state = hdr & kStateMask;
      if (state == kStateCommitted) {
        const uint32_t c = hdr & kPayloadMask;
        total_items += c;
        scan += arena_.frame_bytes(c);
        ++frames;
        continue;
      }
      if (state == kStateSkip) {
        scan += (hdr & kPayloadMask);
        continue;
      }
      break;
    }
    external_batch_active = true;
    if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_ok(total_items);
    out = ReadBatchPlan{rp, scan, 0u, total_items};
    return true;
  }

  ZERORING_NOINLINE bool try_pop_bytes(void* dst, uint32_t& pend_start, uint32_t& pend_idx, uint32_t& pend_count,
                                       bool external_batch_active) noexcept {
    if (ZERORING_UNLIKELY(external_batch_active)) return false;
    const size_t es = arena_.elem_size();
    if (ZERORING_UNLIKELY(pend_idx != 0u)) {
      auto* elems = static_cast<uint8_t*>(arena_.payload_ptr(pend_start & mask_));
      std::memcpy(dst, elems + static_cast<size_t>(pend_idx) * es, es);
      ++pend_idx;
      if (pend_idx == pend_count) {
        release_pending(pend_start, pend_idx, pend_count);
      }
      return true;
    }
    uint32_t rp = read_pos_.load(std::memory_order_relaxed);
    uint32_t hdr = 0u;
    if (!advance_past_skips(rp, hdr)) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_empty();
      return false;
    }
    const uint32_t count = hdr & kPayloadMask;
    const uint32_t off = rp & mask_;
    const uint32_t fb = arena_.frame_bytes(count);
    std::memcpy(dst, arena_.payload_ptr(off), es);
    if (ZERORING_LIKELY(count == 1u)) {
      arena_.zero_bytes(off, fb);
      read_pos_.store(rp + fb, std::memory_order_release);
      if (ZERORING_UNLIKELY(notify_.has_hooks())) {
        notify_.notify_space();
      }
      if (ZERORING_UNLIKELY(stats_enabled_)) {
        stats_ref().spsc_on_read_ok(1u);
        stats_ref().spsc_on_release();
      }
      return true;
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().spsc_on_read_ok(count);
    pend_start = rp;
    pend_idx = 1u;
    pend_count = count;
    return true;
  }

  ZERORING_NOINLINE void release_pending(uint32_t pend_start, uint32_t& pend_idx, uint32_t& pend_count) noexcept {
    if (pend_idx == 0u) return;
    const uint32_t fb = arena_.frame_bytes(pend_count);
    const uint32_t end = pend_start + fb;
    arena_.destroy_frames_in_span(pend_start, end, capacity_bytes_, mask_, destroy_fn_);
    arena_.zero_wrapped_range(pend_start, fb, capacity_bytes_, mask_);
    read_pos_.store(end, std::memory_order_release);
    pend_idx = 0u;
    pend_count = 0u;
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_space();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().spsc_on_release();
    }
  }

  ZERORING_NOINLINE void release_batch(uint32_t start_pos, uint32_t end_pos, bool count_release_stat,
                                       bool* consumer_active) noexcept {
    arena_.destroy_frames_in_span(start_pos, end_pos, capacity_bytes_, mask_, destroy_fn_);
    arena_.zero_wrapped_range(start_pos, end_pos - start_pos, capacity_bytes_, mask_);
    read_pos_.store(end_pos, std::memory_order_release);
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_space();
    }
    if (ZERORING_UNLIKELY(stats_enabled_ && count_release_stat)) {
      stats_ref().spsc_on_release();
    }
    if (consumer_active != nullptr) {
      *consumer_active = false;
    }
  }

  ZERORING_NOINLINE bool try_shrink_frame_tail(uint32_t frame_pos, uint32_t reserved_bytes,
                                               uint32_t used_bytes) noexcept {
    if (!enable_shrink_on_commit_) return false;
    const uint32_t claim_end = frame_pos + reserved_bytes;
    if (write_pos_.load(std::memory_order_relaxed) != claim_end) return false;
    const uint32_t frame_off = frame_pos & mask_;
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
      if (ZERORING_UNLIKELY(notify_.has_hooks())) {
        notify_.notify_space();
      }
      return true;
    }
    return false;
  }

  ZERORING_NOINLINE void on_frame_committed(uint32_t committable) noexcept {
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_data();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().on_commit(committable);
    }
  }

  ZERORING_NOINLINE void on_frame_cancelled() noexcept {
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_data();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().on_cancel();
    }
  }

  uint32_t load_read_pos_relaxed() const noexcept { return read_pos_.load(std::memory_order_relaxed); }
  void store_read_pos_release(uint32_t v) noexcept { read_pos_.store(v, std::memory_order_release); }

 private:
  ZERORING_TEST_HOOK_FRIEND

  const uint32_t capacity_bytes_;
  const uint32_t mask_;
  const uint32_t max_frame_elements_;
  const uint32_t notify_watermark_mask_;
  const bool enable_shrink_on_commit_;
  const bool stats_enabled_;
  std::atomic<bool> closed_{false};
  const TypeErasedDestroyRangeFn destroy_fn_;
  RawFrameArena arena_;

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> write_pos_{0};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> read_pos_{0};

  NotifyHookHelper notify_{};
};

}  // namespace detail

/**
 * @brief Lock-free Multi-Producer, Wait-Free Single-Consumer inline-framed ring.
 *
 * Thin typed shell over `detail::MpscRingCore` (zero per-type Flash bloat).
 */
template <typename T = std::byte>
class MpscRing {
 public:
  static_assert(std::is_destructible_v<T>, "zeroring::MpscRing<T> requires destructible T");

  using value_type = T;
  using Options = MpscOptions;
  using RawBytes = zeroring::RawBytes;
  using Chunk = zeroring::Chunk<T>;

  using Geo = detail::FrameGeometry<T>;

  static constexpr size_t kHeaderBytes = Geo::kHeaderBytes;
  static constexpr size_t kFrameAlign = Geo::kFrameAlign;
  static constexpr size_t kPayloadOffset = Geo::kPayloadOffset;
  static constexpr uint32_t kMaxBufferBytes = detail::MpscRingCore::kMaxBufferBytes;
  static constexpr uint32_t kMaxBatchFrames = detail::MpscRingCore::kMaxBatchFrames;

 private:
  static constexpr uint32_t kStateMask = detail::kFrameKindMask;
  static constexpr uint32_t kPayloadMask = detail::kFramePayloadMask;
  static constexpr uint32_t kStateFree = detail::kFrameKindFree;
  static constexpr uint32_t kStateCommitted = detail::kFrameKindData;
  static constexpr uint32_t kStateSkip = detail::kFrameKindSkip;

  static constexpr detail::TypeErasedDestroyRangeFn DestroyFn() noexcept {
    if constexpr (std::is_trivially_destructible_v<T>) {
      return nullptr;
    } else {
      return &detail::FrameDestroyRangeVoid<T>;
    }
  }

 public:
  using Reservation = detail::FrameReservation<MpscRing, T>;

  // ---------------------------------------------------------------------------
  // Batch (value-type, zero heap allocation, move-only RAII)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD Batch {
   public:
    Batch() noexcept = default;
    Batch(const Batch&) = delete;
    Batch& operator=(const Batch&) = delete;

    Batch(Batch&& other) noexcept
        : ring_(other.ring_),
          consumer_active_(other.consumer_active_),
          start_pos_(other.start_pos_),
          end_pos_(other.end_pos_),
          cursor_pos_(other.cursor_pos_),
          first_skip_elems_(other.first_skip_elems_),
          total_items_(other.total_items_),
          count_release_stat_(other.count_release_stat_) {
      other.ring_ = nullptr;
      other.consumer_active_ = nullptr;
      other.start_pos_ = 0;
      other.end_pos_ = 0;
      other.cursor_pos_ = 0;
      other.first_skip_elems_ = 0;
      other.total_items_ = 0;
      other.count_release_stat_ = false;
    }

    Batch& operator=(Batch&& other) noexcept {
      if (this != &other) {
        release();
        ring_ = other.ring_;
        consumer_active_ = other.consumer_active_;
        start_pos_ = other.start_pos_;
        end_pos_ = other.end_pos_;
        cursor_pos_ = other.cursor_pos_;
        first_skip_elems_ = other.first_skip_elems_;
        total_items_ = other.total_items_;
        count_release_stat_ = other.count_release_stat_;
        other.ring_ = nullptr;
        other.consumer_active_ = nullptr;
        other.start_pos_ = 0;
        other.end_pos_ = 0;
        other.cursor_pos_ = 0;
        other.first_skip_elems_ = 0;
        other.total_items_ = 0;
        other.count_release_stat_ = false;
      }
      return *this;
    }

    ~Batch() noexcept { release(); }

    explicit operator bool() const noexcept { return ring_ != nullptr; }
    size_t size() const noexcept { return total_items_; }

    Chunk next() noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr)) return {};
      void* ptr = nullptr;
      size_t count = 0u;
      if (!ring_->core_.arena().next_chunk_raw(cursor_pos_, end_pos_, ring_->core_.mask(), &first_skip_elems_, ptr,
                                               count)) {
        return {};
      }
      return Chunk{static_cast<T*>(ptr), count};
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

    void release() noexcept {
      if (ring_ == nullptr) return;
      MpscRing* const r = ring_;
      bool* const ca = consumer_active_;
      const uint32_t s = start_pos_;
      const uint32_t e = end_pos_;
      const bool stat = count_release_stat_;
      ring_ = nullptr;
      consumer_active_ = nullptr;
      start_pos_ = 0;
      end_pos_ = 0;
      cursor_pos_ = 0;
      first_skip_elems_ = 0;
      total_items_ = 0;
      count_release_stat_ = false;
      r->core_.release_batch(s, e, stat, ca);
    }

   private:
    friend class MpscRing;

    Batch(MpscRing* ring, bool* consumer_active, uint32_t start_pos, uint32_t end_pos, size_t total_items,
          bool count_release_stat = true, uint32_t first_skip_elems = 0) noexcept
        : ring_(ring),
          consumer_active_(consumer_active),
          start_pos_(start_pos),
          end_pos_(end_pos),
          cursor_pos_(start_pos),
          first_skip_elems_(first_skip_elems),
          total_items_(total_items),
          count_release_stat_(count_release_stat) {}

    MpscRing* ring_{nullptr};
    bool* consumer_active_{nullptr};
    uint32_t start_pos_{0};
    uint32_t end_pos_{0};
    uint32_t cursor_pos_{0};
    uint32_t first_skip_elems_{0};
    size_t total_items_{0};
    bool count_release_stat_{false};
  };

  // ---------------------------------------------------------------------------
  // Producer (Multi-Producer, Lock-Free single 32-bit CAS)
  // ---------------------------------------------------------------------------
  class Producer {
   public:
    explicit Producer(const std::shared_ptr<MpscRing>& ring) noexcept : raw_(ring.get()) {}
    explicit Producer(MpscRing& ring) noexcept : raw_(&ring) {}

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
          c.store_header(frame_off, kStateSkip | fb, std::memory_order_release);
          c.notify_consumers();
        });
        c.store_header(frame_off, kStateCommitted | elem_count, std::memory_order_release);
        c.maybe_notify_publish(frame_pos, frame_pos + fb);
        if (ZERORING_UNLIKELY(c.stats_enabled())) {
          c.stats_ref().on_reserve_ok();
          c.stats_ref().on_commit(elem_count);
        }
        return true;
      }
    }

    ZERORING_NODISCARD bool try_write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "try_write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      return raw_ != nullptr && raw_->core_.try_push_bytes_batch(src, bytes);
    }

    bool write_bytes_for(const void* src, size_t bytes, std::chrono::nanoseconds timeout) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "write_bytes_for requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(raw_ == nullptr || src == nullptr || bytes == 0 ||
                            bytes > raw_->core_.max_frame_elements())) {
        return false;
      }
      return raw_->core_.notify_helper().template wait_space_for<bool>(
          timeout, [&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->core_.is_closed(); }, &raw_->core_.stats_ref());
    }

    void write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "write_bytes requires byte-like element type (std::byte, uint8_t, char)");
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
    MpscRing* raw_{nullptr};
  };

  // ---------------------------------------------------------------------------
  // Consumer (Single-Consumer, Wait-Free 0-CAS)
  // ---------------------------------------------------------------------------
  class Consumer {
   public:
    explicit Consumer(const std::shared_ptr<MpscRing>& ring) noexcept : raw_(ring.get()) {}
    explicit Consumer(MpscRing& ring) noexcept : raw_(&ring) {}

    ~Consumer() noexcept {
      if (pend_idx_ != 0u && raw_ != nullptr) {
        raw_->core_.release_pending(pend_start_, pend_idx_, pend_count_);
      }
    }

    Consumer(const Consumer&) = delete;
    Consumer& operator=(const Consumer&) = delete;
    Consumer(Consumer&&) = delete;
    Consumer& operator=(Consumer&&) = delete;

    bool valid() const noexcept { return raw_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    Batch try_read() noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr)) return {};
      detail::MpscRingCore::ReadBatchPlan plan;
      if (!raw_->core_.try_read_raw(pend_start_, pend_idx_, pend_count_, external_batch_active_, plan)) {
        return {};
      }
      return Batch(raw_, &external_batch_active_, plan.start_pos, plan.end_pos, plan.total_items, true, plan.first_skip);
    }

    Batch read() noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return {};
      return raw_->core_.notify_helper().template wait_data_forever<Batch>(
          [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &raw_->core_.stats_ref());
    }

    Batch read_for(std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return {};
      return raw_->core_.notify_helper().template wait_data_for<Batch>(
          timeout, [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &raw_->core_.stats_ref());
    }

    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return {};
      return raw_->core_.notify_helper().template wait_data_until<Batch>(
          deadline, [&]() noexcept { return try_read(); }, [&]() noexcept { return is_drained_and_closed(); },
          &raw_->core_.stats_ref());
    }

    template <typename WakePred>
    Batch pop_batch_for(std::chrono::nanoseconds timeout, WakePred&& wake_pred) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return {};
      bool woke_by_pred = false;
      auto batch = raw_->core_.notify_helper().template wait_data_for<Batch>(
          timeout, [&]() noexcept { return try_read(); },
          [&]() noexcept {
            if (is_drained_and_closed()) return true;
            if (static_cast<bool>(wake_pred())) {
              woke_by_pred = true;
              return true;
            }
            return false;
          },
          &raw_->core_.stats_ref());
      if (!batch && woke_by_pred) {
        batch = try_read();
      }
      return batch;
    }

    ZERORING_NODISCARD bool try_pop(T& out) noexcept(ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> ||
                                                     std::is_nothrow_move_assignable_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return raw_ != nullptr &&
               raw_->core_.try_pop_bytes(&out, pend_start_, pend_idx_, pend_count_, external_batch_active_);
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return false;
        auto& c = raw_->core_;
        if (pend_idx_ != 0u) {
          T* elems = static_cast<T*>(c.payload_ptr(pend_start_ & c.mask()));
          out = std::move(elems[pend_idx_]);
          ++pend_idx_;
          if (pend_idx_ == pend_count_) {
            c.release_pending(pend_start_, pend_idx_, pend_count_);
          }
          return true;
        }
        uint32_t rp = c.load_read_pos_relaxed();
        uint32_t hdr = 0u;
        if (!c.advance_past_skips(rp, hdr)) {
          if (ZERORING_UNLIKELY(c.stats_enabled())) c.stats_ref().spsc_on_read_empty();
          return false;
        }
        const uint32_t count = hdr & kPayloadMask;
        const uint32_t off = rp & c.mask();
        const uint32_t fb = c.frame_bytes(count);
        T* elems = static_cast<T*>(c.payload_ptr(off));
        if (ZERORING_LIKELY(count == 1u)) {
          out = std::move(elems[0]);
          detail::DestroyOne(elems);
          c.arena().zero_bytes(off, fb);
          c.store_read_pos_release(rp + fb);
          if (ZERORING_UNLIKELY(c.notify_helper().has_hooks())) c.notify_producers();
          if (ZERORING_UNLIKELY(c.stats_enabled())) {
            c.stats_ref().spsc_on_read_ok(1u);
            c.stats_ref().spsc_on_release();
          }
          return true;
        }
        if (ZERORING_UNLIKELY(c.stats_enabled())) c.stats_ref().spsc_on_read_ok(count);
        out = std::move(elems[0]);
        pend_start_ = rp;
        pend_idx_ = 1u;
        pend_count_ = count;
        return true;
      }
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept(
        ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
      if (ZERORING_UNLIKELY(external_batch_active_ || raw_ == nullptr)) return false;
      if (pend_idx_ != 0u) return try_pop(out);
      return raw_->core_.notify_helper().template wait_data_for<bool>(
          timeout, [&]() noexcept(noexcept(try_pop(out))) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->core_.stats_ref());
    }

    void pop(T& out) {
      if (ZERORING_UNLIKELY(external_batch_active_ || raw_ == nullptr)) return;
      if (pend_idx_ != 0u) {
        (void)try_pop(out);
        return;
      }
      (void)raw_->core_.notify_helper().template wait_data_forever<bool>(
          [&]() noexcept(noexcept(try_pop(out))) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->core_.stats_ref());
    }

   private:
    bool is_drained_and_closed() const noexcept {
      return pend_idx_ == 0u && raw_->core_.is_closed() && raw_->core_.empty();
    }

    MpscRing* raw_{nullptr};
    uint32_t pend_start_{0};
    uint32_t pend_idx_{0};
    uint32_t pend_count_{0};
    bool external_batch_active_{false};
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

  static size_t RequiredBufferBytes(const MpscOptions& options = MpscOptions{}) {
    return detail::MpscRingCore::NormalizeCapacityBytes(options, static_cast<uint32_t>(sizeof(T)),
                                                        static_cast<uint32_t>(kFrameAlign),
                                                        static_cast<uint32_t>(kPayloadOffset));
  }

  using SharedProducer = SharedHandle<MpscRing, Producer>;
  using SharedConsumer = SharedHandle<MpscRing, Consumer>;

  static std::shared_ptr<MpscRing> Create(const MpscOptions& options = MpscOptions{}) {
    return std::shared_ptr<MpscRing>(new MpscRing(options));
  }

  explicit MpscRing(const MpscOptions& options = MpscOptions{})
      : core_(options, static_cast<uint32_t>(sizeof(T)), static_cast<uint32_t>(kFrameAlign),
              static_cast<uint32_t>(kPayloadOffset), DestroyFn()) {}

  ~MpscRing() noexcept = default;
  MpscRing(const MpscRing&) = delete;
  MpscRing& operator=(const MpscRing&) = delete;

  void close() noexcept { core_.close(); }
  bool is_closed() const noexcept { return core_.is_closed(); }
  bool empty() const noexcept { return core_.empty(); }
  size_t capacity_bytes() const noexcept { return core_.capacity_bytes(); }
  size_t max_frame_elements() const noexcept { return core_.max_frame_elements(); }
  QueueStats stats() const noexcept { return core_.stats(); }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { core_.set_notify_hooks(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return core_.notify_hooks(); }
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

  detail::MpscRingCore core_;
};

using ByteMpscRing = MpscRing<std::byte>;

}  // namespace zeroring

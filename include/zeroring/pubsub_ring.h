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

#include "core/frame_common.h"
#include "core/math.h"
#include "core/notifier.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"
#include "core/waiter.h"

namespace zeroring {

/**
 * @brief Lock-free variable-length Pub/Sub broadcast ring (`kDropOldest`).
 *
 * Designed for telemetry, sensor/state broadcast, and IPC topics (1W-NR primary,
 * lock-free few-writer supported with zero mutexes and zero RTOS priority inversion):
 *  - **Publisher never blocks**: overwrites oldest frames when full.
 *  - **Unlimited zero-registration Subscribers**: readers perform zero shared
 *    atomic writes/RMWs; each `Subscriber` maintains its own 64-bit stream cursor,
 *    validates Seqlock consistency after reading, and resynchronizes via 8-slice
 *    frame-boundary anchors on overwrite while reporting `dropped_bytes`.
 *  - **Zero false-header spoofing**: compact 2-bit per-granule lap-parity bitmap
 *    (`3.1%` arena overhead inside the same single `ArenaBuffer`) + 3-bit `lap_mod_8`
 *    inline header tag guarantees arbitrary binary payload bytes can never spoof a header.
 *  - **Strictly 32-bit atomics**: 64-bit monotonic cursor synthesized lock-free from
 *    two 32-bit atomics (`claim_units_` + `half_epochs_`) — zero `__atomic_*_8` on Cortex-M3/M4.
 */
template <typename T = std::byte>
class PubSubRing {
 public:
  static_assert(std::is_trivially_copyable_v<T>,
                "zeroring::PubSubRing<T> (Seqlock drop-oldest broadcast) requires trivially copyable T "
                "(use MpmcRing<T> for reliable/non-trivial broadcast or ZeroCopyBroadcast<T>)");

  using value_type = T;
  using Options = PubSubOptions;
  using ReadResult = PubSubReadResult;

  using Geo = detail::FrameGeometry<T, 8u>;

  static constexpr OverflowPolicy kPolicy = OverflowPolicy::kDropOldest;
  static constexpr size_t kHeaderBytes = Geo::kHeaderBytes;
  static constexpr size_t kFrameAlign = Geo::kFrameAlign;
  static constexpr uint32_t kUnitShift = core::Log2Pow2(static_cast<uint32_t>(kFrameAlign));
  static constexpr size_t kPayloadOffset = Geo::kPayloadOffset;
  static constexpr uint32_t kMaxBufferBytes = uint32_t{1} << 27;  // 128 MiB (fits 28-bit payload/skip)
  static constexpr size_t kNumAnchors = 8;

 private:
  // Inline 4B header layout:
  //   bit  31    : 1 = SKIP, 0 = COMMITTED_DATA
  //   bits 28..30: lap_mod_8 = (frame_units >> cap_unit_shift_) & 7u
  //   bits 0..27 : elem_count (for DATA) or skip_bytes (for SKIP)
  static constexpr uint32_t kSkipBit = 0x80000000u;
  static constexpr uint32_t kLapShift = 28u;
  static constexpr uint32_t kLapMask = 0x7u;
  static constexpr uint32_t kPayloadMask = 0x0FFFFFFFu;

  // 2-bit granule tag per kFrameAlign unit (16 granules per uint32_t word):
  //   00 = invalid / payload interior
  //   01 = valid header on even lap ((lap & 1) == 0)
  //   10 = valid header on odd  lap ((lap & 1) == 1)
  static constexpr uint32_t kGranulesPerWord = 16u;
#if ZERORING_SINGLE_CORE
  static constexpr size_t kMaxConcurrentWriters = 4u;
#else
  static constexpr size_t kMaxConcurrentWriters = 16u;
#endif

  struct ZERORING_CACHELINE_ALIGN WriterSlot {
    std::atomic<uint32_t> active{0};
    std::atomic<uint32_t> writing{0};
    std::atomic<uint32_t> claim_u{0};
  };

 public:
  // ---------------------------------------------------------------------------
  // Publisher (1W Wait-Free / Few-W Lock-Free, never blocks on slow subscribers)
  // ---------------------------------------------------------------------------
  class Publisher {
   public:
    explicit Publisher(const std::shared_ptr<PubSubRing>& ring) noexcept
        : ring_(ring), raw_(ring.get()), wslot_(ring ? ring->attach_writer(wslot_idx_) : nullptr) {}

    explicit Publisher(PubSubRing& ring) noexcept : raw_(&ring), wslot_(ring.attach_writer(wslot_idx_)) {}

    ~Publisher() noexcept {
      if (wslot_ != nullptr && raw_ != nullptr) {
        raw_->detach_writer(wslot_);
      }
    }
    Publisher(const Publisher&) = delete;
    Publisher& operator=(const Publisher&) = delete;
    Publisher(Publisher&&) = delete;
    Publisher& operator=(Publisher&&) = delete;

    bool valid() const noexcept { return wslot_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    ZERORING_NODISCARD bool try_publish(const T& value) noexcept { return try_publish_batch(&value, 1u); }

    bool publish(const T& value) noexcept { return try_publish_batch(&value, 1u); }

    ZERORING_NODISCARD bool try_push(const T& value) noexcept { return try_publish_batch(&value, 1u); }

    void push(const T& value) noexcept { (void)try_publish_batch(&value, 1u); }

    ZERORING_NODISCARD bool try_publish_batch(const T* values, size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || wslot_ == nullptr || values == nullptr || count == 0)) return false;
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(count > r.max_frame_elements_ || r.closed_.load(std::memory_order_relaxed))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return false;
      }

      const uint32_t elem_count = static_cast<uint32_t>(count);
      const uint32_t fb = r.frame_bytes(elem_count);
      const uint32_t fb_units = fb >> kUnitShift;

      uint32_t old_u = r.claim_units_.load(std::memory_order_relaxed);
      wslot_->claim_u.store(old_u, std::memory_order_relaxed);
      wslot_->writing.store(1u, std::memory_order_release);

      uint32_t frame_u = 0;
      uint32_t wrap_u = 0;
      uint32_t total_u = 0;
      uint32_t new_u = 0;

      while (true) {
        wslot_->claim_u.store(old_u, std::memory_order_release);
        const uint32_t off_u = old_u & r.unit_mask_;
        const uint32_t to_end_u = r.capacity_units_ - off_u;
        if (ZERORING_LIKELY(fb_units <= to_end_u)) {
          wrap_u = 0u;
          total_u = fb_units;
          frame_u = old_u;
        } else {
          wrap_u = to_end_u;
          total_u = to_end_u + fb_units;
          frame_u = old_u + to_end_u;
        }

        new_u = old_u + total_u;
        if (ZERORING_LIKELY(r.claim_units_.compare_exchange_weak(old_u, new_u, std::memory_order_seq_cst,
                                                                 std::memory_order_relaxed))) {
          if (ZERORING_UNLIKELY(((old_u ^ new_u) & 0x80000000u) != 0u)) {
            r.half_epochs_.fetch_add(1u, std::memory_order_acq_rel);
          }
          break;
        }
      }

      // Multi-writer lap-horizon guard: if another concurrent writer was preempted mid-copy on an
      // earlier lap overlapping [old_u, new_u), let it finish before reusing those physical bytes.
      const uint32_t hw = r.writer_high_water_.load(std::memory_order_acquire);
      if (ZERORING_UNLIKELY(hw > 1u)) {
        r.await_overlapping_writers(wslot_idx_, hw, new_u);
      }

      // Seqlock writer fence: ensure claim_units_ update is globally ordered BEFORE clearing tags or writing payload.
      std::atomic_thread_fence(std::memory_order_release);

      if (ZERORING_UNLIKELY(wrap_u > 0u)) {
        if (total_u <= r.capacity_units_) {
          // Disjoint wrap: clear [old_u, old_u + wrap_u) and [frame_u, frame_u + fb_units), then publish wrap SKIP.
          const uint32_t wrap_off_u = old_u & r.unit_mask_;
          r.clear_granules(wrap_off_u, wrap_u);
          r.clear_granules(0u, fb_units);

          const uint32_t wrap_bytes = wrap_u << kUnitShift;
          const uint32_t wrap_lap8 = (old_u >> r.cap_unit_shift_) & kLapMask;
          const uint32_t wrap_tag = (((old_u >> r.cap_unit_shift_) & 1u) == 0u) ? 1u : 2u;
          r.store_header(wrap_off_u << kUnitShift, kSkipBit | (wrap_lap8 << kLapShift) | wrap_bytes,
                         std::memory_order_release);
          r.set_granule_tag(wrap_off_u, wrap_tag, std::memory_order_release);
        } else {
          // Huge frame (> capacity/2) wrapped across entire ring: clear all granules and record
          // the wrap-skip range so subscribers jumping across the padding don't count it as dropped.
          r.clear_granules(0u, r.capacity_units_);
          r.wrap_skip_from_.store(old_u, std::memory_order_relaxed);
          r.wrap_skip_to_.store(frame_u, std::memory_order_release);
        }
      } else {
        r.clear_granules(frame_u & r.unit_mask_, fb_units);
      }

      const uint32_t frame_off_u = frame_u & r.unit_mask_;
      const uint32_t frame_off_bytes = frame_off_u << kUnitShift;
      r.headers_.copy_to_arena_relaxed(r.buf_, frame_off_bytes + static_cast<uint32_t>(kPayloadOffset), values,
                                       count * sizeof(T));

      const uint32_t lap8 = (frame_u >> r.cap_unit_shift_) & kLapMask;
      const uint32_t lap_tag = (((frame_u >> r.cap_unit_shift_) & 1u) == 0u) ? 1u : 2u;
      r.store_header(frame_off_bytes, (lap8 << kLapShift) | elem_count, std::memory_order_release);
      r.set_granule_tag(frame_off_u, lap_tag, std::memory_order_release);
      r.record_anchor(frame_u, frame_off_u);

      wslot_->writing.store(0u, std::memory_order_release);

      if (ZERORING_UNLIKELY(r.enable_notify_)) {
        r.pub_notifier_.notify_all();
      }
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.on_reserve_ok();
        r.stats_.on_commit(elem_count);
      }
      return true;
    }

    ZERORING_NODISCARD bool try_write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "try_write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      return try_publish_batch(static_cast<const T*>(src), bytes);
    }

    bool write_bytes(const void* src, size_t bytes) noexcept { return try_write_bytes(src, bytes); }

    template <typename Pod>
    ZERORING_NODISCARD bool try_write_pod(const Pod& pod) noexcept {
      static_assert(std::is_trivially_copyable_v<Pod>, "try_write_pod requires trivially copyable Pod");
      return try_write_bytes(&pod, sizeof(Pod));
    }

    bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept { return flush_for(timeout); }

    bool flush_for(std::chrono::nanoseconds /*timeout*/) noexcept {
      std::atomic_thread_fence(std::memory_order_release);
      if (raw_ != nullptr && raw_->waiter_.enable_notify()) {
        raw_->pub_notifier_.notify_all();
      }
      return raw_ != nullptr;
    }

   private:
    std::shared_ptr<PubSubRing> ring_;
    PubSubRing* raw_{nullptr};
    uint32_t wslot_idx_{0};
    WriterSlot* wslot_{nullptr};
  };

  // ---------------------------------------------------------------------------
  // Subscriber (Unlimited readers, zero shared writes/RMWs, Seqlock verified)
  // ---------------------------------------------------------------------------
  class Subscriber {
   public:
    explicit Subscriber(const std::shared_ptr<PubSubRing>& ring, SubscribeStart start = SubscribeStart::kTail) noexcept
        : ring_(ring), raw_(ring.get()) {
      init_cursor(start);
    }

    explicit Subscriber(PubSubRing& ring, SubscribeStart start = SubscribeStart::kTail) noexcept : raw_(&ring) {
      init_cursor(start);
    }

    ~Subscriber() = default;
    Subscriber(const Subscriber&) = delete;
    Subscriber& operator=(const Subscriber&) = delete;

    Subscriber(Subscriber&& other) noexcept
        : ring_(std::move(other.ring_)),
          raw_(other.raw_),
          cursor_units_(other.cursor_units_),
          pending_dropped_bytes_(other.pending_dropped_bytes_),
          total_dropped_bytes_(other.total_dropped_bytes_) {
      other.raw_ = nullptr;
      other.cursor_units_ = 0u;
      other.pending_dropped_bytes_ = 0u;
      other.total_dropped_bytes_ = 0u;
    }

    Subscriber& operator=(Subscriber&& other) noexcept {
      if (this != &other) {
        ring_ = std::move(other.ring_);
        raw_ = other.raw_;
        cursor_units_ = other.cursor_units_;
        pending_dropped_bytes_ = other.pending_dropped_bytes_;
        total_dropped_bytes_ = other.total_dropped_bytes_;
        other.raw_ = nullptr;
        other.cursor_units_ = 0u;
        other.pending_dropped_bytes_ = 0u;
        other.total_dropped_bytes_ = 0u;
      }
      return *this;
    }

    bool valid() const noexcept { return raw_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }
    bool has_data() const noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr)) return false;
      const auto& r = *raw_;
      uint64_t cur = cursor_units_;
      for (uint32_t hop = 0u; hop < 2u; ++hop) {
        const uint64_t claim1 = r.load_claim_units_64();
        if (cur >= claim1) return false;
        if ((claim1 - cur) > r.capacity_units_) {
          return has_live_anchor_ahead(r, claim1, cur);
        }
        const uint32_t off_u = static_cast<uint32_t>(cur) & r.unit_mask_;
        const uint32_t expected_tag = (((cur >> r.cap_unit_shift_) & 1ULL) == 0ULL) ? 1u : 2u;
        const uint32_t actual_tag = r.load_granule_tag(off_u, std::memory_order_acquire);
        if (actual_tag != expected_tag) {
          const uint64_t claim2 = r.load_claim_units_64();
          return (claim2 - cur) > r.capacity_units_ && has_live_anchor_ahead(r, claim2, cur);
        }
        const uint32_t off_bytes = off_u << kUnitShift;
        const uint32_t hdr = r.load_header(off_bytes, std::memory_order_acquire);
        if ((hdr & kSkipBit) == 0u) {
          return true;
        }
        const uint32_t skip_bytes = hdr & kPayloadMask;
        if (skip_bytes < kFrameAlign || skip_bytes > (r.capacity_bytes_ - off_bytes) ||
            (skip_bytes & (kFrameAlign - 1u)) != 0u) {
          return has_live_anchor_ahead(r, claim1, cur);
        }
        cur += (skip_bytes >> kUnitShift);
      }
      return false;
    }
    uint64_t dropped_bytes() const noexcept { return total_dropped_bytes_ + pending_dropped_bytes_; }

    ReadResult try_read(T* dst, size_t max_count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || (dst == nullptr && max_count > 0))) return {};
      auto& r = *raw_;

      while (true) {
        const uint64_t claim1 = r.load_claim_units_64();
        if (cursor_units_ >= claim1) {
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_read_empty();
          return {};
        }

        if (ZERORING_UNLIKELY((claim1 - cursor_units_) > r.capacity_units_)) {
          if (!resync_cursor(r, claim1)) {
            if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_read_empty();
            return {};
          }
          continue;
        }

        const uint32_t off_u = static_cast<uint32_t>(cursor_units_) & r.unit_mask_;
        const uint32_t expected_tag = (((cursor_units_ >> r.cap_unit_shift_) & 1ULL) == 0ULL) ? 1u : 2u;
        const uint32_t actual_tag = r.load_granule_tag(off_u, std::memory_order_acquire);

        if (ZERORING_UNLIKELY(actual_tag != expected_tag)) {
          const uint64_t claim2 = r.load_claim_units_64();
          if ((claim2 - cursor_units_) > r.capacity_units_) {
            continue;  // Overwritten while checking tag; resync on next iteration.
          }
          // Writer at stream head has claimed space but not committed yet.
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_read_empty();
          return {};
        }

        const uint32_t off_bytes = off_u << kUnitShift;
        const uint32_t hdr = r.load_header(off_bytes, std::memory_order_acquire);
        const uint32_t hdr_lap8 = (hdr >> kLapShift) & kLapMask;
        const uint32_t expected_lap8 = static_cast<uint32_t>((cursor_units_ >> r.cap_unit_shift_) & kLapMask);
        if (ZERORING_UNLIKELY(hdr_lap8 != expected_lap8)) {
          continue;  // Lapped concurrently; retry & resync.
        }

        if (ZERORING_UNLIKELY((hdr & kSkipBit) != 0u)) {
          const uint32_t skip_bytes = hdr & kPayloadMask;
          if (ZERORING_UNLIKELY(skip_bytes < kFrameAlign || skip_bytes > (r.capacity_bytes_ - off_bytes) ||
                                (skip_bytes & (kFrameAlign - 1u)) != 0u)) {
            continue;  // Torn header; retry & resync.
          }
          std::atomic_thread_fence(std::memory_order_acquire);
          if (ZERORING_UNLIKELY((r.load_claim_units_64() - cursor_units_) > r.capacity_units_)) {
            continue;
          }
          cursor_units_ += (skip_bytes >> kUnitShift);
          continue;
        }

        const uint32_t elem_count = hdr & kPayloadMask;
        if (ZERORING_UNLIKELY(elem_count == 0u || elem_count > r.max_frame_elements_)) {
          continue;  // Torn header; retry & resync.
        }
        const uint32_t fb_bytes = r.frame_bytes(elem_count);
        if (ZERORING_UNLIKELY(fb_bytes > (r.capacity_bytes_ - off_bytes))) {
          continue;  // Torn header crossing buffer end; retry & resync.
        }

        // Verify still in valid window BEFORE copying `elem_count` elements.
        std::atomic_thread_fence(std::memory_order_acquire);
        if (ZERORING_UNLIKELY((r.load_claim_units_64() - cursor_units_) > r.capacity_units_)) {
          continue;
        }

        if (ZERORING_UNLIKELY(dst == nullptr || max_count < elem_count)) {
          std::atomic_thread_fence(std::memory_order_acquire);
          if ((r.load_claim_units_64() - cursor_units_) > r.capacity_units_) {
            continue;
          }
          return ReadResult{0u, elem_count, 0u, true};
        }

        r.headers_.copy_from_arena_relaxed(dst, r.buf_, off_bytes + static_cast<uint32_t>(kPayloadOffset),
                                           static_cast<size_t>(elem_count) * sizeof(T));

        // Hans Boehm Seqlock reader fence: order relaxed payload loads strictly BEFORE post-check of claim_units_.
        std::atomic_thread_fence(std::memory_order_acquire);
        const uint64_t claim_post = r.load_claim_units_64();
        if (ZERORING_UNLIKELY((claim_post - cursor_units_) > r.capacity_units_)) {
          // Overwritten during payload copy! Discard and resync.
          continue;
        }

        const uint32_t fb_units = r.frame_bytes(elem_count) >> kUnitShift;
        cursor_units_ += fb_units;
        const uint64_t dropped = pending_dropped_bytes_;
        pending_dropped_bytes_ = 0;
        total_dropped_bytes_ += dropped;

        if (ZERORING_UNLIKELY(r.stats_enabled_)) {
          r.stats_.on_read_ok(elem_count);
          r.stats_.on_release();
        }
        return ReadResult{elem_count, elem_count, dropped, false};
      }
    }

    ReadResult read(T* dst, size_t max_count) noexcept {
      if (raw_ == nullptr) return {};
      bool truncated_flag = false;
      ReadResult last_truncated{};
      auto out = raw_->waiter_.template wait_forever<ReadResult>(
          raw_->pub_notifier_,
          [&]() noexcept -> ReadResult {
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

    ReadResult read_for(T* dst, size_t max_count, std::chrono::nanoseconds timeout) noexcept {
      if (raw_ == nullptr) return {};
      bool truncated_flag = false;
      ReadResult last_truncated{};
      auto out = raw_->waiter_.template wait_for<ReadResult>(
          raw_->pub_notifier_, timeout,
          [&]() noexcept -> ReadResult {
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

    ReadResult read_until(T* dst, size_t max_count, std::chrono::steady_clock::time_point deadline) noexcept {
      if (raw_ == nullptr) return {};
      bool truncated_flag = false;
      ReadResult last_truncated{};
      auto out = raw_->waiter_.template wait_until<ReadResult>(
          raw_->pub_notifier_, deadline,
          [&]() noexcept -> ReadResult {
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

    ReadResult try_read_bytes(void* dst, size_t max_bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "try_read_bytes requires byte-like element type (std::byte, uint8_t, char)");
      return try_read(static_cast<T*>(dst), max_bytes);
    }

    ZERORING_NODISCARD bool try_pop(T& out, uint64_t* out_dropped_bytes = nullptr) noexcept {
      const auto res = try_read(&out, 1u);
      if (!res) return false;
      if (out_dropped_bytes != nullptr) {
        *out_dropped_bytes = res.dropped_bytes;
      }
      return true;
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout, uint64_t* out_dropped_bytes = nullptr) noexcept {
      if (raw_ == nullptr) return false;
      uint64_t dropped = 0;
      bool truncated_flag = false;
      const bool ok = raw_->waiter_.template wait_for<bool>(
          raw_->pub_notifier_, timeout,
          [&]() noexcept {
            const auto res = try_read(&out, 1u);
            if (res.truncated) {
              truncated_flag = true;
              return false;
            }
            if (!res) return false;
            dropped = res.dropped_bytes;
            return true;
          },
          [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &raw_->stats_);
      if (ok && out_dropped_bytes != nullptr) {
        *out_dropped_bytes = dropped;
      }
      return ok;
    }

    bool pop(T& out, uint64_t* out_dropped_bytes = nullptr) noexcept {
      if (raw_ == nullptr) return false;
      uint64_t dropped = 0;
      bool truncated_flag = false;
      const bool ok = raw_->waiter_.template wait_forever<bool>(
          raw_->pub_notifier_,
          [&]() noexcept {
            const auto res = try_read(&out, 1u);
            if (res.truncated) {
              truncated_flag = true;
              return false;
            }
            if (!res) return false;
            dropped = res.dropped_bytes;
            return true;
          },
          [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &raw_->stats_);
      if (ok && out_dropped_bytes != nullptr) {
        *out_dropped_bytes = dropped;
      }
      return ok;
    }

   private:
    void init_cursor(SubscribeStart start) noexcept {
      if (raw_ == nullptr) return;
      const uint64_t claim = raw_->load_claim_units_64();
      if (start == SubscribeStart::kTail) {
        cursor_units_ = claim;
      } else if (start == SubscribeStart::kLatestSample) {
        cursor_units_ = find_latest_anchor(*raw_, claim);
      } else {
        if (claim <= raw_->capacity_units_) {
          cursor_units_ = 0u;
        } else {
          cursor_units_ = 0u;
          if (!resync_cursor(*raw_, claim)) {
            cursor_units_ = claim;
          }
          pending_dropped_bytes_ = 0u;  // Initial attach to oldest does not count as runtime drop.
        }
      }
    }

    static uint64_t find_latest_anchor(const PubSubRing& r, uint64_t claim_64) noexcept {
      if (claim_64 == 0u) return 0u;
      const uint32_t valid_mask = r.anchor_valid_mask_.load(std::memory_order_acquire);
      if (valid_mask == 0u) return claim_64;
      uint64_t best = 0u;
      bool found = false;
      for (size_t i = 0; i < kNumAnchors; ++i) {
        if ((valid_mask & (1u << i)) == 0u) continue;
        const uint32_t alo = r.anchors_[i].load(std::memory_order_acquire);
        const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
        if (diff > 0u && diff <= r.capacity_units_) {
          const uint64_t a64 = claim_64 - diff;
          if (!found || a64 > best) {
            best = a64;
            found = true;
          }
        }
      }
      return found ? best : claim_64;
    }

    static bool has_live_anchor_ahead(const PubSubRing& r, uint64_t claim_64, uint64_t cur) noexcept {
      const uint32_t valid_mask = r.anchor_valid_mask_.load(std::memory_order_acquire);
      if (valid_mask == 0u) return false;
      for (size_t i = 0; i < kNumAnchors; ++i) {
        if ((valid_mask & (1u << i)) == 0u) continue;
        const uint32_t alo = r.anchors_[i].load(std::memory_order_acquire);
        const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
        if (diff <= r.capacity_units_) {
          const uint64_t a64 = claim_64 - diff;
          if (a64 > cur) return true;
        }
      }
      return false;
    }

    bool resync_cursor(const PubSubRing& r, uint64_t claim_64) noexcept {
      const uint32_t valid_mask = r.anchor_valid_mask_.load(std::memory_order_acquire);
      if (valid_mask == 0u) return false;

      // Prefer the oldest anchor safely within the older 75% of the ring (25% headroom against immediate re-lap).
      const uint64_t safe_window = r.capacity_units_ - (r.capacity_units_ >> 2u);
      uint64_t best = std::numeric_limits<uint64_t>::max();

      for (size_t i = 0; i < kNumAnchors; ++i) {
        if ((valid_mask & (1u << i)) == 0u) continue;
        const uint32_t alo = r.anchors_[i].load(std::memory_order_acquire);
        const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
        if (diff <= safe_window) {
          const uint64_t a64 = claim_64 - diff;
          if (a64 > cursor_units_ && a64 < best) {
            best = a64;
          }
        }
      }

      // Fallback: accept any valid anchor inside full `capacity_units_` (e.g. single huge frame > 75% of ring).
      if (best == std::numeric_limits<uint64_t>::max()) {
        for (size_t i = 0; i < kNumAnchors; ++i) {
          if ((valid_mask & (1u << i)) == 0u) continue;
          const uint32_t alo = r.anchors_[i].load(std::memory_order_acquire);
          const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
          if (diff <= r.capacity_units_) {
            const uint64_t a64 = claim_64 - diff;
            if (a64 > cursor_units_ && a64 < best) {
              best = a64;
            }
          }
        }
      }

      if (best == std::numeric_limits<uint64_t>::max()) {
        return false;
      }

      uint64_t drop_units = best - cursor_units_;
      const uint32_t skip_to = r.wrap_skip_to_.load(std::memory_order_acquire);
      const uint32_t skip_from = r.wrap_skip_from_.load(std::memory_order_acquire);
      if (static_cast<uint32_t>(cursor_units_) == skip_from && static_cast<uint32_t>(best) == skip_to &&
          drop_units < r.capacity_units_) {
        drop_units = 0u;
      }
      pending_dropped_bytes_ += drop_units << kUnitShift;
      cursor_units_ = best;
      return true;
    }

    bool is_drained_and_closed() const noexcept {
      return raw_->closed_.load(std::memory_order_acquire) && cursor_units_ >= raw_->load_claim_units_64();
    }

    std::shared_ptr<PubSubRing> ring_;
    PubSubRing* raw_{nullptr};
    uint64_t cursor_units_{0};
    uint64_t pending_dropped_bytes_{0};
    uint64_t total_dropped_bytes_{0};
  };

  // ---------------------------------------------------------------------------
  // Factory & Lifecycle
  // ---------------------------------------------------------------------------
  static constexpr uint32_t FrameBytesConst(uint32_t elem_count) noexcept { return Geo::FrameBytesConst(elem_count); }

  static constexpr size_t StaticRequiredBytes(size_t capacity_bytes) noexcept {
    const size_t min_frame = static_cast<size_t>(FrameBytesConst(1u));
    const size_t min_gran = static_cast<size_t>(kGranulesPerWord) * kFrameAlign;
    const size_t min_arena = min_gran > (min_frame * 2u) ? min_gran : (min_frame * 2u);
    const size_t req = capacity_bytes > min_arena ? capacity_bytes : min_arena;
    const uint32_t cap_bytes = core::RoundUpPowOfTwo(static_cast<uint32_t>(req));
    const uint32_t cap_units = cap_bytes >> kUnitShift;
    const uint32_t tag_words = cap_units / kGranulesPerWord;
    const size_t tag_bytes = sizeof(std::atomic<uint32_t>) * static_cast<size_t>(tag_words);
    const size_t aligned_tag_off = (static_cast<size_t>(cap_bytes) + (alignof(std::atomic<uint32_t>) - 1u)) &
                                   ~(alignof(std::atomic<uint32_t>) - 1u);
    return aligned_tag_off + tag_bytes;
  }

  static size_t RequiredBufferBytes(const PubSubOptions& options = PubSubOptions{}) {
    const Layout lay = ComputeLayout(options);
    return lay.total_bytes;
  }

  static std::shared_ptr<PubSubRing> Create(const PubSubOptions& options = PubSubOptions{}) {
    return std::shared_ptr<PubSubRing>(new PubSubRing(options));
  }

  explicit PubSubRing(const PubSubOptions& options = PubSubOptions{}) : PubSubRing(options, ComputeLayout(options)) {}

  ~PubSubRing() noexcept {
    for (uint32_t i = 0; i < tag_word_count_; ++i) {
      tag_words_[i].~atomic();
    }
  }

  PubSubRing(const PubSubRing&) = delete;
  PubSubRing& operator=(const PubSubRing&) = delete;

  void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed && waiter_.enable_notify()) {
      pub_notifier_.notify_all();
    }
  }

  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }
  size_t capacity_bytes() const noexcept { return capacity_bytes_; }
  size_t max_frame_elements() const noexcept { return max_frame_elements_; }
  QueueStats stats() const noexcept { return stats_.snapshot(); }

  void notify_subscribers() noexcept {
    if (waiter_.enable_notify()) {
      pub_notifier_.notify_all();
    }
  }

  void notify_consumers() noexcept { notify_subscribers(); }

 private:
  ZERORING_TEST_HOOK_FRIEND
  struct Layout {
    uint32_t capacity_bytes;
    uint32_t capacity_units;
    uint32_t tag_word_count;
    size_t total_bytes;
  };

  static Layout ComputeLayout(const PubSubOptions& opt) {
    const size_t min_frame = static_cast<size_t>(FrameBytesConst(1u));
    const size_t min_arena = std::max<size_t>(kGranulesPerWord * kFrameAlign, min_frame * 2u);
    const uint32_t cap_bytes = Geo::NormalizeCapacityBytes(
        opt.capacity_bytes, opt.capacity, min_arena, kMaxBufferBytes, "zeroring::PubSubRing capacity overflows size_t",
        "zeroring::PubSubRing default overflows", "zeroring::PubSubRing capacity_bytes exceeds 128 MiB limit");
    const uint32_t cap_units = cap_bytes >> kUnitShift;
    const uint32_t tag_words = cap_units / kGranulesPerWord;
    const size_t tag_bytes =
        core::CheckedSizeMul(sizeof(std::atomic<uint32_t>), tag_words, "zeroring::PubSubRing tag table overflows");
    const size_t aligned_tag_off =
        core::CheckedAlignUp(cap_bytes, alignof(std::atomic<uint32_t>), "zeroring::PubSubRing tag align overflows");
    const size_t total = core::CheckedSizeAdd(aligned_tag_off, tag_bytes, "zeroring::PubSubRing total bytes overflow");
    return Layout{cap_bytes, cap_units, tag_words, total};
  }

  PubSubRing(const PubSubOptions& options, const Layout& lay)
      : capacity_bytes_(lay.capacity_bytes),
        capacity_units_(lay.capacity_units),
        unit_mask_(lay.capacity_units - 1u),
        cap_unit_shift_(core::Log2Pow2(lay.capacity_units)),
        seg_unit_shift_(lay.capacity_units >= kNumAnchors ? core::Log2Pow2(lay.capacity_units / kNumAnchors) : 0u),
        tag_word_count_(lay.tag_word_count),
        max_frame_elements_(Geo::ComputeMaxFrameElements(lay.capacity_bytes, kPayloadMask)),
        enable_notify_(options.enable_notify),
        stats_enabled_(options.telemetry != TelemetryLevel::kOff),
        arena_(options.memory, lay.total_bytes, std::max<size_t>(kFrameAlign, alignof(std::atomic<uint32_t>)),
               options.external_buffer, options.external_bytes),
        buf_(arena_.data()),
        headers_(buf_, lay.capacity_bytes),
        tag_words_(reinterpret_cast<std::atomic<uint32_t>*>(
            buf_ + core::CheckedAlignUp(lay.capacity_bytes, alignof(std::atomic<uint32_t>), "tag align"))),
        waiter_(options),
        stats_(options.telemetry) {
    for (uint32_t i = 0; i < tag_word_count_; ++i) {
      ::new (static_cast<void*>(tag_words_ + i)) std::atomic<uint32_t>(0u);
    }
    for (size_t i = 0; i < kNumAnchors; ++i) {
      anchors_[i].store(0u, std::memory_order_relaxed);
    }
  }

  uint32_t frame_bytes(uint32_t elem_count) const noexcept { return FrameBytesConst(elem_count); }

  uint32_t load_header(uint32_t byte_offset, std::memory_order order) const noexcept {
    return headers_.load(buf_, byte_offset, order);
  }

  void store_header(uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    headers_.store(buf_, byte_offset, value, order);
  }

  // Synthesizes a strictly monotonic 64-bit unit cursor from two 32-bit atomics (zero __atomic_*_8!).
  uint64_t load_claim_units_64() const noexcept {
    for (;;) {
      const uint32_t h1 = half_epochs_.load(std::memory_order_acquire);
      ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kPubSubHalfEpochSplitRead);
      const uint32_t u = claim_units_.load(std::memory_order_acquire);
      const uint32_t h2 = half_epochs_.load(std::memory_order_acquire);
      if (ZERORING_LIKELY(h1 == h2)) {
        uint64_t adj_h = h1;
        const uint32_t u_top = u >> 31u;
        if (ZERORING_UNLIKELY((h1 & 1u) != u_top)) {
          if ((u & 0x7FFFFFFFu) < 0x40000000u) {
            adj_h = static_cast<uint64_t>(h1) + 1ULL;
          } else if (h1 > 0u) {
            adj_h = static_cast<uint64_t>(h1) - 1ULL;
          }
        }
        return (adj_h << 31u) | static_cast<uint64_t>(u & 0x7FFFFFFFu);
      }
    }
  }

  uint32_t load_granule_tag(uint32_t unit_idx, std::memory_order order) const noexcept {
    const uint32_t w_idx = unit_idx / kGranulesPerWord;
    const uint32_t shift = (unit_idx % kGranulesPerWord) * 2u;
    return (tag_words_[w_idx].load(order) >> shift) & 3u;
  }

  void set_granule_tag(uint32_t unit_idx, uint32_t tag2, std::memory_order order) noexcept {
    const uint32_t w_idx = unit_idx / kGranulesPerWord;
    const uint32_t shift = (unit_idx % kGranulesPerWord) * 2u;
    tag_words_[w_idx].fetch_or((tag2 & 3u) << shift, order);
  }

  void clear_granules(uint32_t start_unit, uint32_t count_units) noexcept {
    uint32_t u = start_unit;
    uint32_t rem = count_units;
    while (rem > 0u) {
      const uint32_t w_idx = u / kGranulesPerWord;
      const uint32_t in_word = u % kGranulesPerWord;
      const uint32_t take = std::min<uint32_t>(rem, kGranulesPerWord - in_word);
      uint32_t clear_mask = 0u;
      if (take == kGranulesPerWord) {
        clear_mask = 0xFFFFFFFFu;
      } else {
        clear_mask = ((uint32_t{1} << (take * 2u)) - 1u) << (in_word * 2u);
      }
      tag_words_[w_idx].fetch_and(~clear_mask, std::memory_order_acq_rel);
      u += take;
      rem -= take;
    }
  }

  void record_anchor(uint32_t frame_u, uint32_t frame_off_u) noexcept {
    const size_t slot = (frame_off_u >> seg_unit_shift_) & (kNumAnchors - 1u);
    anchors_[slot].store(frame_u, std::memory_order_release);
    const uint32_t bit = uint32_t{1} << slot;
    if (ZERORING_UNLIKELY((anchor_valid_mask_.load(std::memory_order_relaxed) & bit) == 0u)) {
      anchor_valid_mask_.fetch_or(bit, std::memory_order_release);
    }
  }

  WriterSlot* attach_writer(uint32_t& out_idx) noexcept {
    for (uint32_t i = 0; i < kMaxConcurrentWriters; ++i) {
      uint32_t expected = 0u;
      if (writers_[i].active.compare_exchange_strong(expected, 1u, std::memory_order_acq_rel,
                                                     std::memory_order_relaxed)) {
        out_idx = i;
        uint32_t hw = writer_high_water_.load(std::memory_order_relaxed);
        const uint32_t needed = i + 1u;
        while (hw < needed && !writer_high_water_.compare_exchange_weak(hw, needed, std::memory_order_seq_cst,
                                                                        std::memory_order_relaxed)) {
        }
        return &writers_[i];
      }
    }
    return nullptr;
  }

  void detach_writer(WriterSlot* ws) noexcept {
    ws->writing.store(0u, std::memory_order_release);
    ws->active.store(0u, std::memory_order_release);
  }

  void await_overlapping_writers(uint32_t self_idx, uint32_t hw, uint32_t new_u) noexcept {
    for (uint32_t i = 0; i < hw; ++i) {
      if (i == self_idx) continue;
      uint32_t spins = 0u;
      while (writers_[i].writing.load(std::memory_order_acquire) != 0u) {
        const uint32_t other_u = writers_[i].claim_u.load(std::memory_order_acquire);
        const uint32_t diff = new_u - other_u;
        if (diff <= capacity_units_ || diff >= 0x80000000u) {
          break;
        }
        detail::SpinBackoffStep(spins, /*relax_limit=*/0u, /*yield_limit=*/4u);
      }
    }
  }

  const uint32_t capacity_bytes_;
  const uint32_t capacity_units_;
  const uint32_t unit_mask_;
  const uint32_t cap_unit_shift_;
  const uint32_t seg_unit_shift_;
  const uint32_t tag_word_count_;
  const size_t max_frame_elements_;
  const bool enable_notify_;
  const bool stats_enabled_;
  std::atomic<bool> closed_{false};

  detail::ArenaBuffer arena_;
  std::byte* const buf_;
  detail::InlineHeaderTable<kFrameAlign> headers_;
  std::atomic<uint32_t>* const tag_words_;

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> claim_units_{0};
  std::atomic<uint32_t> half_epochs_{0};
  std::atomic<uint32_t> wrap_skip_from_{0};
  std::atomic<uint32_t> wrap_skip_to_{0};

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> anchor_valid_mask_{0};
  std::atomic<uint32_t> anchors_[kNumAnchors];
  std::atomic<uint32_t> writer_high_water_{0};
  WriterSlot writers_[kMaxConcurrentWriters];

  ZERORING_CACHELINE_ALIGN LiteNotifier pub_notifier_;

  detail::Waiter waiter_;
  detail::AtomicStats stats_;
};

template <typename T = std::byte>
using BroadcastRing = PubSubRing<T>;

using BytePubSubRing = PubSubRing<std::byte>;

}  // namespace zeroring

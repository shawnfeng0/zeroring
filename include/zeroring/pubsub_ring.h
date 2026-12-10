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
#include "core/notify_hooks.h"
#include "core/shared_handle.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"

namespace zeroring {

namespace detail {

class PubSubSubscriberCore;

/**
 * @brief Non-template type-erased core for PubSubRing<T>.
 *
 * All lock-free Seqlock broadcast logic, 2-bit granule lap-parity tracking,
 * 8-slice anchor resynchronization, and 32-bit half-epoch 64-bit cursor
 * synthesis live here so every PubSubRing<T> instantiation shares a single
 * compiled machine-code implementation in Flash.
 */
class PubSubRingCore : private detail::InlineHeaderTable<4u>, private detail::AtomicStats {
 public:
  static constexpr uint32_t kMaxBufferBytes = uint32_t{1} << 27;  // 128 MiB (fits 28-bit payload/skip)
  static constexpr size_t kNumAnchors = 8;
  static constexpr uint32_t kSkipBit = 0x80000000u;
  static constexpr uint32_t kLapShift = 28u;
  static constexpr uint32_t kLapMask = 0x7u;
  static constexpr uint32_t kPayloadMask = 0x0FFFFFFFu;
  static constexpr uint32_t kGranulesPerWord = 16u;

  struct Layout {
    uint32_t capacity_bytes;
    uint32_t capacity_units;
    uint32_t tag_word_count;
    size_t total_bytes;
  };

  static uint32_t FrameBytesRuntime(uint32_t elem_count, uint32_t elem_size, uint32_t frame_align,
                                    uint32_t payload_offset) noexcept {
    const size_t raw = static_cast<size_t>(payload_offset) + static_cast<size_t>(elem_count) * elem_size;
    return static_cast<uint32_t>((raw + (frame_align - 1u)) & ~static_cast<size_t>(frame_align - 1u));
  }

  ZERORING_NOINLINE static Layout ComputeLayout(const PubSubOptions& opt, uint32_t elem_size, uint32_t frame_align,
                                                uint32_t payload_offset) {
    const uint32_t unit_shift = core::Log2Pow2(frame_align);
    const size_t min_frame = static_cast<size_t>(FrameBytesRuntime(1u, elem_size, frame_align, payload_offset));
    const size_t min_arena = std::max<size_t>(static_cast<size_t>(kGranulesPerWord) * frame_align, min_frame * 2u);
    size_t requested = opt.capacity_bytes;
    if (requested == 0u) {
      if (opt.capacity > 0u) {
        requested = core::CheckedSizeMul(opt.capacity, min_frame, "zeroring::PubSubRing capacity overflows size_t");
      } else {
        const size_t def_elems =
            min_frame <= (65536u / 1024u)
                ? size_t{65536}
                : core::CheckedSizeMul(size_t{1024}, min_frame, "zeroring::PubSubRing default overflows");
        requested = std::max<size_t>(65536u, def_elems);
      }
    }
    const uint32_t cap_bytes = core::CheckedRoundUpPowOfTwo(
        std::max<size_t>(requested, min_arena), kMaxBufferBytes, "zeroring::PubSubRing capacity_bytes exceeds 128 MiB limit");
    const uint32_t cap_units = cap_bytes >> unit_shift;
    const uint32_t tag_words = cap_units / kGranulesPerWord;
    const size_t tag_bytes =
        core::CheckedSizeMul(sizeof(std::atomic<uint32_t>), tag_words, "zeroring::PubSubRing tag table overflows");
    const size_t aligned_tag_off =
        core::CheckedAlignUp(cap_bytes, alignof(std::atomic<uint32_t>), "zeroring::PubSubRing tag align overflows");
    const size_t total = core::CheckedSizeAdd(aligned_tag_off, tag_bytes, "zeroring::PubSubRing total bytes overflow");
    return Layout{cap_bytes, cap_units, tag_words, total};
  }

  ZERORING_NOINLINE PubSubRingCore(const PubSubOptions& options, uint32_t elem_size, uint32_t frame_align,
                                   uint32_t payload_offset)
      : PubSubRingCore(options, elem_size, frame_align, payload_offset,
                       ComputeLayout(options, elem_size, frame_align, payload_offset)) {}

  ZERORING_NOINLINE ~PubSubRingCore() noexcept {
    std::atomic<uint32_t>* const tw = tag_words_ptr();
    const uint32_t n = tag_word_count_u32();
    for (uint32_t i = 0; i < n; ++i) {
      tw[i].~atomic();
    }
  }

  PubSubRingCore(const PubSubRingCore&) = delete;
  PubSubRingCore& operator=(const PubSubRingCore&) = delete;

  ZERORING_NOINLINE void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed) {
      notify_.notify_data();
    }
  }

  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }
  size_t capacity_bytes() const noexcept { return static_cast<size_t>(capacity_bytes_u32()); }
  size_t max_frame_elements() const noexcept { return max_frame_elements_; }
  QueueStats stats() const noexcept { return detail::AtomicStats::snapshot(); }
  detail::AtomicStats& stats_ref() noexcept { return *this; }
  detail::InlineHeaderTable<4u>& headers_ref() noexcept { return *this; }
  const detail::InlineHeaderTable<4u>& headers_ref() const noexcept { return *this; }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { notify_.set(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return notify_.get(); }
  void notify_subscribers() noexcept { notify_.notify_data(); }

  ZERORING_NOINLINE bool try_publish_batch_raw(const void* values, size_t count) noexcept {
    if (ZERORING_UNLIKELY(values == nullptr || count == 0u)) return false;
    if (ZERORING_UNLIKELY(count > max_frame_elements_ || closed_.load(std::memory_order_relaxed))) {
      if (ZERORING_UNLIKELY(stats_enabled_)) stats_ref().on_reserve_fail();
      return false;
    }

    // Hoist shift counts and arena pointers into registers before any std::byte*/memcpy stores
    // so C++ character-type strict aliasing never forces reloads of uint8_t members or arena_.ptr_.
    const uint32_t ushift = unit_shift_;
    const uint32_t cshift = cap_unit_shift_;
    const uint32_t falign = uint32_t{1} << ushift;
    const uint32_t cap_u = capacity_units_;
    const uint32_t umask = cap_u - 1u;
    const uint32_t esize = elem_size_;
    std::byte* const buf = arena_.data();
    std::atomic<uint32_t>* const tw = reinterpret_cast<std::atomic<uint32_t>*>(buf + (cap_u << ushift));

    const uint32_t elem_count = static_cast<uint32_t>(count);
    const uint32_t fb = FrameBytesRuntime(elem_count, esize, falign, falign);
    const uint32_t fb_units = fb >> ushift;

    const uint32_t old_u = claim_units_.load(std::memory_order_relaxed);
    const uint32_t off_u = old_u & umask;
    const uint32_t to_end_u = cap_u - off_u;
    uint32_t wrap_u = 0u;
    uint32_t total_u = 0u;
    uint32_t frame_u = 0u;
    if (ZERORING_LIKELY(fb_units <= to_end_u)) {
      wrap_u = 0u;
      total_u = fb_units;
      frame_u = old_u;
    } else {
      wrap_u = to_end_u;
      total_u = to_end_u + fb_units;
      frame_u = old_u + to_end_u;
    }

    const uint32_t new_u = old_u + total_u;
    claim_units_.store(new_u, std::memory_order_seq_cst);
    if (ZERORING_UNLIKELY(((old_u ^ new_u) & 0x80000000u) != 0u)) {
      half_epochs_.fetch_add(1u, std::memory_order_acq_rel);
    }

    // Seqlock writer fence: ensure claim_units_ update is globally ordered BEFORE clearing tags or writing payload.
    std::atomic_thread_fence(std::memory_order_release);

    if (ZERORING_UNLIKELY(wrap_u > 0u)) {
      if (total_u <= cap_u) {
        const uint32_t wrap_off_u = old_u & umask;
        clear_granules_at(tw, wrap_off_u, wrap_u);
        clear_granules_at(tw, 0u, fb_units);

        const uint32_t wrap_bytes = wrap_u << ushift;
        const uint32_t wrap_lap8 = (old_u >> cshift) & kLapMask;
        const uint32_t wrap_tag = (((old_u >> cshift) & 1u) == 0u) ? 1u : 2u;
        headers_ref().store(buf, wrap_off_u << ushift, kSkipBit | (wrap_lap8 << kLapShift) | wrap_bytes,
                            std::memory_order_release);
        set_granule_tag_at(tw, wrap_off_u, wrap_tag, std::memory_order_release);
      } else {
        clear_granules_at(tw, 0u, cap_u);
        wrap_skip_from_.store(old_u, std::memory_order_relaxed);
        wrap_skip_to_.store(frame_u, std::memory_order_release);
      }
    } else {
      clear_granules_at(tw, frame_u & umask, fb_units);
    }

    const uint32_t frame_off_u = frame_u & umask;
    const uint32_t frame_off_bytes = frame_off_u << ushift;
    headers_ref().copy_to_arena_relaxed(buf, frame_off_bytes + falign, values, count * static_cast<size_t>(esize));

    const uint32_t lap8 = (frame_u >> cshift) & kLapMask;
    const uint32_t lap_tag = (((frame_u >> cshift) & 1u) == 0u) ? 1u : 2u;
    headers_ref().store(buf, frame_off_bytes, (lap8 << kLapShift) | elem_count, std::memory_order_release);
    set_granule_tag_at(tw, frame_off_u, lap_tag, std::memory_order_release);
    record_anchor_with_cshift(frame_u, frame_off_u, cshift);

    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_data();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_ref().on_reserve_ok();
      stats_ref().on_commit(elem_count);
    }
    return true;
  }

  ZERORING_NOINLINE bool flush_for_raw(std::chrono::nanoseconds /*timeout*/) noexcept {
    std::atomic_thread_fence(std::memory_order_release);
    notify_.notify_data();
    return true;
  }

 private:
  friend class PubSubSubscriberCore;
  ZERORING_TEST_HOOK_FRIEND

  static_assert(kNumAnchors == 8u, "seg_unit_shift_u8 assumes kNumAnchors == 8");

  PubSubRingCore(const PubSubOptions& options, uint32_t elem_size, uint32_t frame_align, uint32_t payload_offset,
                 const Layout& lay)
      : detail::InlineHeaderTable<4u>(nullptr, 0u),
        detail::AtomicStats(options.telemetry),
        elem_size_(elem_size),
        capacity_units_(lay.capacity_units),
        max_frame_elements_(
            lay.capacity_bytes <= payload_offset
                ? 0u
                : std::min<size_t>((static_cast<size_t>(lay.capacity_bytes) - payload_offset) / elem_size,
                                   static_cast<size_t>(kPayloadMask))),
        unit_shift_(static_cast<uint8_t>(core::Log2Pow2(frame_align))),
        cap_unit_shift_(static_cast<uint8_t>(core::Log2Pow2(lay.capacity_units))),
        stats_enabled_(options.telemetry != TelemetryLevel::kOff),
        arena_(options.memory, lay.total_bytes, std::max<size_t>(frame_align, alignof(std::atomic<uint32_t>)),
               options.external_buffer, options.external_bytes),
        notify_(options.notify_hooks) {
    assert(payload_offset == frame_align);
    assert((capacity_bytes_u32() % alignof(std::atomic<uint32_t>)) == 0u);
    std::byte* const buf = buf_ptr();
#ifdef ZERORING_RELACY_MODE
    detail::InlineHeaderTable<4u>::~InlineHeaderTable();
    ::new (static_cast<detail::InlineHeaderTable<4u>*>(this)) detail::InlineHeaderTable<4u>(buf, lay.capacity_bytes);
#else
    if (buf != nullptr && lay.capacity_bytes > 0u) {
      std::memset(buf, 0, lay.capacity_bytes);
    }
#endif
    std::atomic<uint32_t>* const tw = tag_words_ptr();
    const uint32_t n = tag_word_count_u32();
    for (uint32_t i = 0; i < n; ++i) {
      ::new (static_cast<void*>(tw + i)) std::atomic<uint32_t>(0u);
    }
    for (size_t i = 0; i < kNumAnchors; ++i) {
      anchors_[i].store(0u, std::memory_order_relaxed);
    }
  }

  uint32_t frame_align_u32() const noexcept { return uint32_t{1} << unit_shift_; }
  uint32_t payload_offset_u32() const noexcept { return frame_align_u32(); }
  uint32_t capacity_units_u32() const noexcept { return capacity_units_; }
  uint32_t unit_mask_u32() const noexcept { return capacity_units_ - 1u; }
  uint32_t capacity_bytes_u32() const noexcept { return capacity_units_ << unit_shift_; }
  uint32_t tag_word_count_u32() const noexcept { return capacity_units_ / kGranulesPerWord; }
  std::byte* buf_ptr() noexcept { return arena_.data(); }
  const std::byte* buf_ptr() const noexcept { return arena_.data(); }
  std::atomic<uint32_t>* tag_words_ptr() noexcept {
    return reinterpret_cast<std::atomic<uint32_t>*>(arena_.data() + capacity_bytes_u32());
  }
  const std::atomic<uint32_t>* tag_words_ptr() const noexcept {
    return reinterpret_cast<const std::atomic<uint32_t>*>(arena_.data() + capacity_bytes_u32());
  }

  uint32_t frame_bytes(uint32_t elem_count) const noexcept {
    return FrameBytesRuntime(elem_count, elem_size_, frame_align_u32(), payload_offset_u32());
  }

  uint32_t load_header(uint32_t byte_offset, std::memory_order order) const noexcept {
    return headers_ref().load(buf_ptr(), byte_offset, order);
  }

  void store_header(uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    headers_ref().store(buf_ptr(), byte_offset, value, order);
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

  static uint32_t load_granule_tag_at(const std::atomic<uint32_t>* tw, uint32_t unit_idx,
                                      std::memory_order order) noexcept {
    const uint32_t w_idx = unit_idx / kGranulesPerWord;
    const uint32_t shift = (unit_idx % kGranulesPerWord) * 2u;
    return (tw[w_idx].load(order) >> shift) & 3u;
  }

  static void set_granule_tag_at(std::atomic<uint32_t>* tw, uint32_t unit_idx, uint32_t tag2,
                                 std::memory_order order) noexcept {
    const uint32_t w_idx = unit_idx / kGranulesPerWord;
    const uint32_t shift = (unit_idx % kGranulesPerWord) * 2u;
    tw[w_idx].fetch_or((tag2 & 3u) << shift, order);
  }

  static void clear_granules_at(std::atomic<uint32_t>* tw, uint32_t start_unit, uint32_t count_units) noexcept {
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
      tw[w_idx].fetch_and(~clear_mask, std::memory_order_acq_rel);
      u += take;
      rem -= take;
    }
  }

  void record_anchor_with_cshift(uint32_t frame_u, uint32_t frame_off_u, uint32_t cshift) noexcept {
    const uint32_t seg_shift = cshift >= 3u ? (cshift - 3u) : 0u;
    const size_t slot = (frame_off_u >> seg_shift) & (kNumAnchors - 1u);
    anchors_[slot].store(frame_u, std::memory_order_release);
    const uint32_t bit = uint32_t{1} << slot;
    if (ZERORING_UNLIKELY((anchor_valid_mask_.load(std::memory_order_relaxed) & bit) == 0u)) {
      anchor_valid_mask_.fetch_or(bit, std::memory_order_release);
    }
  }

  const uint32_t elem_size_;
  const uint32_t capacity_units_;
  const uint32_t max_frame_elements_;
  const uint8_t unit_shift_;
  const uint8_t cap_unit_shift_;
  const bool stats_enabled_;
  std::atomic<bool> closed_{false};

  detail::ArenaBuffer arena_;
  detail::NotifyHookHelper notify_;

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> claim_units_{0};
  std::atomic<uint32_t> half_epochs_{0};
  std::atomic<uint32_t> wrap_skip_from_{0};
  std::atomic<uint32_t> wrap_skip_to_{0};

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> anchor_valid_mask_{0};
  std::atomic<uint32_t> anchors_[kNumAnchors]{};
};

class PubSubSubscriberCore {
 public:
  PubSubSubscriberCore() noexcept = default;
  PubSubSubscriberCore(PubSubRingCore* raw, SubscribeStart start) noexcept : raw_(raw) { init_cursor(start); }

  ~PubSubSubscriberCore() = default;
  PubSubSubscriberCore(const PubSubSubscriberCore&) = delete;
  PubSubSubscriberCore& operator=(const PubSubSubscriberCore&) = delete;

  PubSubSubscriberCore(PubSubSubscriberCore&& other) noexcept
      : raw_(other.raw_),
        cursor_units_(other.cursor_units_),
        pending_dropped_bytes_(other.pending_dropped_bytes_),
        total_dropped_bytes_(other.total_dropped_bytes_) {
    other.raw_ = nullptr;
    other.cursor_units_ = 0u;
    other.pending_dropped_bytes_ = 0u;
    other.total_dropped_bytes_ = 0u;
  }

  PubSubSubscriberCore& operator=(PubSubSubscriberCore&& other) noexcept {
    if (this != &other) {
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
  uint64_t dropped_bytes() const noexcept { return total_dropped_bytes_ + pending_dropped_bytes_; }

  ZERORING_NOINLINE bool has_data() const noexcept {
    if (ZERORING_UNLIKELY(raw_ == nullptr)) return false;
    const auto& r = *raw_;
    const uint32_t ushift = r.unit_shift_;
    const uint32_t cshift = r.cap_unit_shift_;
    const uint32_t falign = uint32_t{1} << ushift;
    const uint32_t cap_u = r.capacity_units_;
    const uint32_t umask = cap_u - 1u;
    const uint32_t cap_b = cap_u << ushift;
    const std::byte* const buf = r.buf_ptr();
    const std::atomic<uint32_t>* const tw = reinterpret_cast<const std::atomic<uint32_t>*>(buf + cap_b);
    uint64_t cur = cursor_units_;
    for (uint32_t hop = 0u; hop < 2u; ++hop) {
      const uint64_t claim1 = r.load_claim_units_64();
      if (cur >= claim1) return false;
      if ((claim1 - cur) > cap_u) {
        return has_live_anchor_ahead(r, claim1, cur);
      }
      const uint32_t off_u = static_cast<uint32_t>(cur) & umask;
      const uint32_t expected_tag = (((cur >> cshift) & 1ULL) == 0ULL) ? 1u : 2u;
      const uint32_t actual_tag = PubSubRingCore::load_granule_tag_at(tw, off_u, std::memory_order_acquire);
      if (actual_tag != expected_tag) {
        const uint64_t claim2 = r.load_claim_units_64();
        return (claim2 - cur) > cap_u && has_live_anchor_ahead(r, claim2, cur);
      }
      const uint32_t off_bytes = off_u << ushift;
      const uint32_t hdr = r.headers_ref().load(buf, off_bytes, std::memory_order_acquire);
      if ((hdr & PubSubRingCore::kSkipBit) == 0u) {
        return true;
      }
      const uint32_t skip_bytes = hdr & PubSubRingCore::kPayloadMask;
      if (skip_bytes < falign || skip_bytes > (cap_b - off_bytes) || (skip_bytes & (falign - 1u)) != 0u) {
        return has_live_anchor_ahead(r, claim1, cur);
      }
      cur += (skip_bytes >> ushift);
    }
    return false;
  }

  ZERORING_NOINLINE PubSubReadResult try_read_raw(void* dst, size_t max_count) noexcept {
    if (ZERORING_UNLIKELY(raw_ == nullptr || (dst == nullptr && max_count > 0u))) return {};
    auto& r = *raw_;
    const uint32_t ushift = r.unit_shift_;
    const uint32_t cshift = r.cap_unit_shift_;
    const uint32_t falign = uint32_t{1} << ushift;
    const uint32_t cap_u = r.capacity_units_;
    const uint32_t umask = cap_u - 1u;
    const uint32_t cap_b = cap_u << ushift;
    const uint32_t esize = r.elem_size_;
    const uint32_t max_elems = r.max_frame_elements_;
    const bool stats_on = r.stats_enabled_;
    const std::byte* const buf = r.buf_ptr();
    const std::atomic<uint32_t>* const tw = reinterpret_cast<const std::atomic<uint32_t>*>(buf + cap_b);

    while (true) {
      const uint64_t claim1 = r.load_claim_units_64();
      if (cursor_units_ >= claim1) {
        if (ZERORING_UNLIKELY(stats_on)) r.stats_ref().on_read_empty();
        return {};
      }

      if (ZERORING_UNLIKELY((claim1 - cursor_units_) > cap_u)) {
        if (!resync_cursor(r, claim1)) {
          if (ZERORING_UNLIKELY(stats_on)) r.stats_ref().on_read_empty();
          return {};
        }
        continue;
      }

      const uint32_t off_u = static_cast<uint32_t>(cursor_units_) & umask;
      const uint32_t expected_tag = (((cursor_units_ >> cshift) & 1ULL) == 0ULL) ? 1u : 2u;
      const uint32_t actual_tag = PubSubRingCore::load_granule_tag_at(tw, off_u, std::memory_order_acquire);

      if (ZERORING_UNLIKELY(actual_tag != expected_tag)) {
        const uint64_t claim2 = r.load_claim_units_64();
        if ((claim2 - cursor_units_) > cap_u) {
          continue;
        }
        if (ZERORING_UNLIKELY(stats_on)) r.stats_ref().on_read_empty();
        return {};
      }

      const uint32_t off_bytes = off_u << ushift;
      const uint32_t hdr = r.headers_ref().load(buf, off_bytes, std::memory_order_acquire);
      const uint32_t hdr_lap8 = (hdr >> PubSubRingCore::kLapShift) & PubSubRingCore::kLapMask;
      const uint32_t expected_lap8 = static_cast<uint32_t>((cursor_units_ >> cshift) & PubSubRingCore::kLapMask);
      if (ZERORING_UNLIKELY(hdr_lap8 != expected_lap8)) {
        continue;
      }

      if (ZERORING_UNLIKELY((hdr & PubSubRingCore::kSkipBit) != 0u)) {
        const uint32_t skip_bytes = hdr & PubSubRingCore::kPayloadMask;
        if (ZERORING_UNLIKELY(skip_bytes < falign || skip_bytes > (cap_b - off_bytes) ||
                              (skip_bytes & (falign - 1u)) != 0u)) {
          continue;
        }
        std::atomic_thread_fence(std::memory_order_acquire);
        if (ZERORING_UNLIKELY((r.load_claim_units_64() - cursor_units_) > cap_u)) {
          continue;
        }
        cursor_units_ += (skip_bytes >> ushift);
        continue;
      }

      const uint32_t elem_count = hdr & PubSubRingCore::kPayloadMask;
      if (ZERORING_UNLIKELY(elem_count == 0u || elem_count > max_elems)) {
        continue;
      }
      const uint32_t fb_bytes = PubSubRingCore::FrameBytesRuntime(elem_count, esize, falign, falign);
      if (ZERORING_UNLIKELY(fb_bytes > (cap_b - off_bytes))) {
        continue;
      }

      std::atomic_thread_fence(std::memory_order_acquire);
      if (ZERORING_UNLIKELY((r.load_claim_units_64() - cursor_units_) > cap_u)) {
        continue;
      }

      if (ZERORING_UNLIKELY(dst == nullptr || max_count < elem_count)) {
        std::atomic_thread_fence(std::memory_order_acquire);
        if ((r.load_claim_units_64() - cursor_units_) > cap_u) {
          continue;
        }
        return PubSubReadResult{0u, elem_count, 0u, true};
      }

      r.headers_ref().copy_from_arena_relaxed(dst, buf, off_bytes + falign,
                                              static_cast<size_t>(elem_count) * static_cast<size_t>(esize));

      std::atomic_thread_fence(std::memory_order_acquire);
      const uint64_t claim_post = r.load_claim_units_64();
      if (ZERORING_UNLIKELY((claim_post - cursor_units_) > cap_u)) {
        continue;
      }

      const uint32_t fb_units = fb_bytes >> ushift;
      cursor_units_ += fb_units;
      const uint64_t dropped = pending_dropped_bytes_;
      pending_dropped_bytes_ = 0u;
      total_dropped_bytes_ += dropped;

      if (ZERORING_UNLIKELY(stats_on)) {
        r.stats_ref().on_read_ok(elem_count);
        r.stats_ref().on_release();
      }
      return PubSubReadResult{elem_count, elem_count, dropped, false};
    }
  }

  ZERORING_NOINLINE PubSubReadResult read_raw(void* dst, size_t max_count) noexcept {
    if (raw_ == nullptr) return {};
    bool truncated_flag = false;
    PubSubReadResult last_truncated{};
    auto out = raw_->notify_.template wait_data_forever<PubSubReadResult>(
        [&]() noexcept -> PubSubReadResult {
          auto res = try_read_raw(dst, max_count);
          if (res.truncated) {
            truncated_flag = true;
            last_truncated = res;
          }
          return res;
        },
        [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &raw_->stats_ref());
    return truncated_flag ? last_truncated : out;
  }

  ZERORING_NOINLINE PubSubReadResult read_for_raw(void* dst, size_t max_count,
                                                  std::chrono::nanoseconds timeout) noexcept {
    if (raw_ == nullptr) return {};
    bool truncated_flag = false;
    PubSubReadResult last_truncated{};
    auto out = raw_->notify_.template wait_data_for<PubSubReadResult>(
        timeout,
        [&]() noexcept -> PubSubReadResult {
          auto res = try_read_raw(dst, max_count);
          if (res.truncated) {
            truncated_flag = true;
            last_truncated = res;
          }
          return res;
        },
        [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &raw_->stats_ref());
    return truncated_flag ? last_truncated : out;
  }

  ZERORING_NOINLINE PubSubReadResult read_until_raw(void* dst, size_t max_count,
                                                    std::chrono::steady_clock::time_point deadline) noexcept {
    if (raw_ == nullptr) return {};
    bool truncated_flag = false;
    PubSubReadResult last_truncated{};
    auto out = raw_->notify_.template wait_data_until<PubSubReadResult>(
        deadline,
        [&]() noexcept -> PubSubReadResult {
          auto res = try_read_raw(dst, max_count);
          if (res.truncated) {
            truncated_flag = true;
            last_truncated = res;
          }
          return res;
        },
        [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &raw_->stats_ref());
    return truncated_flag ? last_truncated : out;
  }

  ZERORING_NOINLINE bool try_pop_raw(void* out, uint64_t* out_dropped_bytes) noexcept {
    const auto res = try_read_raw(out, 1u);
    if (!res) return false;
    if (out_dropped_bytes != nullptr) {
      *out_dropped_bytes = res.dropped_bytes;
    }
    return true;
  }

  ZERORING_NOINLINE bool pop_for_raw(void* out, std::chrono::nanoseconds timeout,
                                     uint64_t* out_dropped_bytes) noexcept {
    if (raw_ == nullptr) return false;
    uint64_t dropped = 0u;
    bool truncated_flag = false;
    const bool ok = raw_->notify_.template wait_data_for<bool>(
        timeout,
        [&]() noexcept {
          const auto res = try_read_raw(out, 1u);
          if (res.truncated) {
            truncated_flag = true;
            return false;
          }
          if (!res) return false;
          dropped = res.dropped_bytes;
          return true;
        },
        [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &raw_->stats_ref());
    if (ok && out_dropped_bytes != nullptr) {
      *out_dropped_bytes = dropped;
    }
    return ok;
  }

  ZERORING_NOINLINE bool pop_raw(void* out, uint64_t* out_dropped_bytes) noexcept {
    if (raw_ == nullptr) return false;
    uint64_t dropped = 0u;
    bool truncated_flag = false;
    const bool ok = raw_->notify_.template wait_data_forever<bool>(
        [&]() noexcept {
          const auto res = try_read_raw(out, 1u);
          if (res.truncated) {
            truncated_flag = true;
            return false;
          }
          if (!res) return false;
          dropped = res.dropped_bytes;
          return true;
        },
        [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &raw_->stats_ref());
    if (ok && out_dropped_bytes != nullptr) {
      *out_dropped_bytes = dropped;
    }
    return ok;
  }

 private:
  ZERORING_NOINLINE void init_cursor(SubscribeStart start) noexcept {
    if (raw_ == nullptr) return;
    const uint64_t claim = raw_->load_claim_units_64();
    if (start == SubscribeStart::kTail) {
      cursor_units_ = claim;
    } else if (start == SubscribeStart::kLatestSample) {
      cursor_units_ = find_latest_anchor(*raw_, claim);
    } else {
      if (claim <= raw_->capacity_units_u32()) {
        cursor_units_ = 0u;
      } else {
        cursor_units_ = 0u;
        if (!resync_cursor(*raw_, claim)) {
          cursor_units_ = claim;
        }
        pending_dropped_bytes_ = 0u;
      }
    }
  }

  static uint64_t find_latest_anchor(const PubSubRingCore& r, uint64_t claim_64) noexcept {
    if (claim_64 == 0u) return 0u;
    const uint32_t valid_mask = r.anchor_valid_mask_.load(std::memory_order_acquire);
    if (valid_mask == 0u) return claim_64;
    uint64_t best = 0u;
    bool found = false;
    for (size_t i = 0; i < PubSubRingCore::kNumAnchors; ++i) {
      if ((valid_mask & (1u << i)) == 0u) continue;
      const uint32_t alo = r.anchors_[i].load(std::memory_order_acquire);
      const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
      if (diff > 0u && diff <= r.capacity_units_u32()) {
        const uint64_t a64 = claim_64 - diff;
        if (!found || a64 > best) {
          best = a64;
          found = true;
        }
      }
    }
    return found ? best : claim_64;
  }

  static bool has_live_anchor_ahead(const PubSubRingCore& r, uint64_t claim_64, uint64_t cur) noexcept {
    const uint32_t valid_mask = r.anchor_valid_mask_.load(std::memory_order_acquire);
    if (valid_mask == 0u) return false;
    for (size_t i = 0; i < PubSubRingCore::kNumAnchors; ++i) {
      if ((valid_mask & (1u << i)) == 0u) continue;
      const uint32_t alo = r.anchors_[i].load(std::memory_order_acquire);
      const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
      if (diff <= r.capacity_units_u32()) {
        const uint64_t a64 = claim_64 - diff;
        if (a64 > cur) return true;
      }
    }
    return false;
  }

  bool resync_cursor(const PubSubRingCore& r, uint64_t claim_64) noexcept {
    const uint32_t valid_mask = r.anchor_valid_mask_.load(std::memory_order_acquire);
    if (valid_mask == 0u) return false;

    const uint64_t safe_window = r.capacity_units_u32() - (r.capacity_units_u32() >> 2u);
    uint64_t best = std::numeric_limits<uint64_t>::max();

    for (size_t i = 0; i < PubSubRingCore::kNumAnchors; ++i) {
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

    if (best == std::numeric_limits<uint64_t>::max()) {
      for (size_t i = 0; i < PubSubRingCore::kNumAnchors; ++i) {
        if ((valid_mask & (1u << i)) == 0u) continue;
        const uint32_t alo = r.anchors_[i].load(std::memory_order_acquire);
        const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
        if (diff <= r.capacity_units_u32()) {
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
        drop_units < r.capacity_units_u32()) {
      drop_units = 0u;
    }
    pending_dropped_bytes_ += drop_units << r.unit_shift_;
    cursor_units_ = best;
    return true;
  }

  bool is_drained_and_closed() const noexcept {
    return raw_->closed_.load(std::memory_order_acquire) && cursor_units_ >= raw_->load_claim_units_64();
  }

  PubSubRingCore* raw_{nullptr};
  uint64_t cursor_units_{0};
  uint64_t pending_dropped_bytes_{0};
  uint64_t total_dropped_bytes_{0};
};

template <bool MultiProducer>
struct PubSubWriteLock {
  struct Guard {};
  static Guard lock_writer() noexcept { return {}; }
};

template <>
struct PubSubWriteLock<true> {
  UniqueLock<DefaultMutex> lock_writer() noexcept { return UniqueLock<DefaultMutex>(mu_); }

 private:
  DefaultMutex mu_{};
};

}  // namespace detail

/**
 * @brief Lock-free variable-length Pub/Sub broadcast ring (`kDropOldest`).
 *
 * - Default (`MultiProducer == false`): **zero-lock SPMC** (single publisher, unlimited
 *   lock-free readers, 0 B lock overhead, zero spinlocks, ISR-safe publish).
 * - Multi-publisher (`MultiProducer == true` / `MultiPubSubRing<T>`): serializes concurrent
 *   publishers via `DefaultMutex` (OS sleeping mutex with RTOS priority inheritance, zero
 *   busy-spin), while readers remain 100% lock-free.
 *
 * Thin typed shell over `detail::PubSubRingCore` (zero per-type Flash bloat).
 */
template <typename T = std::byte, bool MultiProducer = false>
class PubSubRing : private detail::PubSubWriteLock<MultiProducer> {
 public:
  static_assert(std::is_trivially_copyable_v<T>,
                "zeroring::PubSubRing<T> (Seqlock drop-oldest broadcast) requires trivially copyable T "
                "(use MpmcRing<T> for reliable/non-trivial broadcast or ZeroCopyBroadcast<T>)");

  using value_type = T;
  using Options = PubSubOptions;
  using ReadResult = PubSubReadResult;

  using Geo = detail::FrameGeometry<T, 8u>;

  static constexpr bool kMultiProducer = MultiProducer;
  static constexpr OverflowPolicy kPolicy = OverflowPolicy::kDropOldest;
  static constexpr size_t kHeaderBytes = Geo::kHeaderBytes;
  static constexpr size_t kFrameAlign = Geo::kFrameAlign;
  static constexpr uint32_t kUnitShift = core::Log2Pow2(static_cast<uint32_t>(kFrameAlign));
  static constexpr size_t kPayloadOffset = Geo::kPayloadOffset;
  static constexpr uint32_t kMaxBufferBytes = detail::PubSubRingCore::kMaxBufferBytes;
  static constexpr size_t kNumAnchors = detail::PubSubRingCore::kNumAnchors;

  // ---------------------------------------------------------------------------
  // Publisher (Default SPMC zero-lock; MultiProducer=true uses DefaultMutex; 8B handle)
  // ---------------------------------------------------------------------------
  class Publisher {
   public:
    explicit Publisher(const std::shared_ptr<PubSubRing>& ring) noexcept : ring_(ring.get()) {}

    explicit Publisher(PubSubRing& ring) noexcept : ring_(&ring) {}

    ~Publisher() noexcept = default;
    Publisher(const Publisher&) = delete;
    Publisher& operator=(const Publisher&) = delete;
    Publisher(Publisher&&) = delete;
    Publisher& operator=(Publisher&&) = delete;

    bool valid() const noexcept { return ring_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    ZERORING_NODISCARD bool try_publish(const T& value) noexcept { return try_publish_batch(&value, 1u); }
    bool publish(const T& value) noexcept { return try_publish_batch(&value, 1u); }
    ZERORING_NODISCARD bool try_push(const T& value) noexcept { return try_publish_batch(&value, 1u); }
    void push(const T& value) noexcept { (void)try_publish_batch(&value, 1u); }

    ZERORING_NODISCARD bool try_publish_batch(const T* values, size_t count) noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr)) return false;
      auto guard = ring_->lock_writer();
      (void)guard;
      return ring_->core_.try_publish_batch_raw(values, count);
    }

    ZERORING_NODISCARD bool try_write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "try_write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(ring_ == nullptr)) return false;
      auto guard = ring_->lock_writer();
      (void)guard;
      return ring_->core_.try_publish_batch_raw(src, bytes);
    }

    bool write_bytes(const void* src, size_t bytes) noexcept { return try_write_bytes(src, bytes); }

    template <typename Pod>
    ZERORING_NODISCARD bool try_write_pod(const Pod& pod) noexcept {
      static_assert(std::is_trivially_copyable_v<Pod>, "try_write_pod requires trivially copyable Pod");
      return try_write_bytes(&pod, sizeof(Pod));
    }

    bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept { return flush_for(timeout); }

    bool flush_for(std::chrono::nanoseconds timeout) noexcept {
      return ring_ != nullptr && ring_->core_.flush_for_raw(timeout);
    }

   private:
    PubSubRing* ring_{nullptr};
  };

  // ---------------------------------------------------------------------------
  // Subscriber (Unlimited readers, zero shared writes/RMWs, Seqlock verified)
  // ---------------------------------------------------------------------------
  class Subscriber {
   public:
    explicit Subscriber(const std::shared_ptr<PubSubRing>& ring, SubscribeStart start = SubscribeStart::kTail) noexcept
        : sub_(ring ? &ring->core_ : nullptr, start) {}

    explicit Subscriber(PubSubRing& ring, SubscribeStart start = SubscribeStart::kTail) noexcept
        : sub_(&ring.core_, start) {}

    ~Subscriber() = default;
    Subscriber(const Subscriber&) = delete;
    Subscriber& operator=(const Subscriber&) = delete;
    Subscriber(Subscriber&&) noexcept = default;
    Subscriber& operator=(Subscriber&&) noexcept = default;

    bool valid() const noexcept { return sub_.valid(); }
    explicit operator bool() const noexcept { return valid(); }
    bool has_data() const noexcept { return sub_.has_data(); }
    uint64_t dropped_bytes() const noexcept { return sub_.dropped_bytes(); }

    ReadResult try_read(T* dst, size_t max_count) noexcept { return sub_.try_read_raw(dst, max_count); }
    ReadResult read(T* dst, size_t max_count) noexcept { return sub_.read_raw(dst, max_count); }
    ReadResult read_for(T* dst, size_t max_count, std::chrono::nanoseconds timeout) noexcept {
      return sub_.read_for_raw(dst, max_count, timeout);
    }
    ReadResult read_until(T* dst, size_t max_count, std::chrono::steady_clock::time_point deadline) noexcept {
      return sub_.read_until_raw(dst, max_count, deadline);
    }

    ReadResult try_read_bytes(void* dst, size_t max_bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "try_read_bytes requires byte-like element type (std::byte, uint8_t, char)");
      return sub_.try_read_raw(dst, max_bytes);
    }

    ZERORING_NODISCARD bool try_pop(T& out, uint64_t* out_dropped_bytes = nullptr) noexcept {
      return sub_.try_pop_raw(&out, out_dropped_bytes);
    }
    bool pop_for(T& out, std::chrono::nanoseconds timeout, uint64_t* out_dropped_bytes = nullptr) noexcept {
      return sub_.pop_for_raw(&out, timeout, out_dropped_bytes);
    }
    bool pop(T& out, uint64_t* out_dropped_bytes = nullptr) noexcept { return sub_.pop_raw(&out, out_dropped_bytes); }

   private:
    detail::PubSubSubscriberCore sub_;
  };

  // ---------------------------------------------------------------------------
  // Factory & Lifecycle
  // ---------------------------------------------------------------------------
  static constexpr uint32_t FrameBytesConst(uint32_t elem_count) noexcept { return Geo::FrameBytesConst(elem_count); }

  static constexpr size_t StaticRequiredBytes(size_t capacity_bytes) noexcept {
    const size_t min_frame = static_cast<size_t>(FrameBytesConst(1u));
    const size_t min_gran = static_cast<size_t>(detail::PubSubRingCore::kGranulesPerWord) * kFrameAlign;
    const size_t min_arena = min_gran > (min_frame * 2u) ? min_gran : (min_frame * 2u);
    const size_t req = capacity_bytes > min_arena ? capacity_bytes : min_arena;
    const uint32_t cap_bytes = core::RoundUpPowOfTwo(static_cast<uint32_t>(req));
    const uint32_t cap_units = cap_bytes >> kUnitShift;
    const uint32_t tag_words = cap_units / detail::PubSubRingCore::kGranulesPerWord;
    const size_t tag_bytes = sizeof(std::atomic<uint32_t>) * static_cast<size_t>(tag_words);
    const size_t aligned_tag_off = (static_cast<size_t>(cap_bytes) + (alignof(std::atomic<uint32_t>) - 1u)) &
                                   ~(alignof(std::atomic<uint32_t>) - 1u);
    return aligned_tag_off + tag_bytes;
  }

  static size_t RequiredBufferBytes(const PubSubOptions& options = PubSubOptions{}) {
    return detail::PubSubRingCore::ComputeLayout(options, static_cast<uint32_t>(sizeof(T)),
                                                 static_cast<uint32_t>(kFrameAlign),
                                                 static_cast<uint32_t>(kPayloadOffset))
        .total_bytes;
  }

  using SharedPublisher = SharedHandle<PubSubRing, Publisher>;
  using SharedSubscriber = SharedHandle<PubSubRing, Subscriber>;

  static std::shared_ptr<PubSubRing> Create(const PubSubOptions& options = PubSubOptions{}) {
    return std::shared_ptr<PubSubRing>(new PubSubRing(options));
  }

  explicit PubSubRing(const PubSubOptions& options = PubSubOptions{})
      : core_(options, static_cast<uint32_t>(sizeof(T)), static_cast<uint32_t>(kFrameAlign),
              static_cast<uint32_t>(kPayloadOffset)) {}

  ~PubSubRing() noexcept = default;
  PubSubRing(const PubSubRing&) = delete;
  PubSubRing& operator=(const PubSubRing&) = delete;

  void close() noexcept { core_.close(); }
  bool is_closed() const noexcept { return core_.is_closed(); }
  size_t capacity_bytes() const noexcept { return core_.capacity_bytes(); }
  size_t max_frame_elements() const noexcept { return core_.max_frame_elements(); }
  QueueStats stats() const noexcept { return core_.stats(); }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { core_.set_notify_hooks(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return core_.notify_hooks(); }
  void notify_subscribers() noexcept { core_.notify_subscribers(); }
  void notify_consumers() noexcept { core_.notify_subscribers(); }

 private:
  ZERORING_TEST_HOOK_FRIEND

  detail::PubSubRingCore core_;
};

using BytePubSubRing = PubSubRing<std::byte, false>;

template <typename T = std::byte>
using MultiPubSubRing = PubSubRing<T, true>;

using ByteMultiPubSubRing = PubSubRing<std::byte, true>;

}  // namespace zeroring

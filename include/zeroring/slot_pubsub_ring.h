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

#include "core/inline_atomic.h"
#include "core/math.h"
#include "core/notify_hooks.h"
#include "core/shared_handle.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"

namespace zeroring {

namespace detail {

class SlotPubSubSubscriberCore;

template <bool HasPmr>
struct SlotPmrStorageBase {
  MemoryResource* mr() const noexcept { return nullptr; }
  void set_mr(MemoryResource*) noexcept {}
};

template <>
struct SlotPmrStorageBase<true> {
  MemoryResource* mr() const noexcept { return mr_; }
  void set_mr(MemoryResource* mr) noexcept { mr_ = mr; }

 private:
  MemoryResource* mr_{nullptr};
};

using SlotPmrStorage = SlotPmrStorageBase<ZERORING_HAS_PMR != 0>;

/**
 * @brief Non-template type-erased 5-state separated `ver[N] + data[N * G]` Seqlock engine.
 *
 * - Zero locks, zero busy-wait spinlocks, unlimited multi-producer & zero-registration
 *   multi-subscriber broadcast (`kDropOldest` semantics).
 * - Uses C++17 EBO for `InlineHeaderTable<4u>`, `SlotPmrStorage`, and `AtomicStats`.
 * - Fixed-size (`K = 1`) and multi-slot variable-length (`1 <= K <= N/2`) publish/read
 *   paths live in separate `ZERORING_NOINLINE` methods so linker GC strips unused paths.
 */
class SlotPubSubRingCore : private InlineHeaderTable<4u>, private SlotPmrStorage, private AtomicStats {
 public:
  static_assert(sizeof(std::atomic<uint32_t>) == sizeof(uint32_t),
                "zeroring::SlotPubSubRing requires lock-free 4-byte std::atomic<uint32_t>");

  // 29-bit sequence + 3-bit 5-state encoding in each slot's ver[i]:
  //   000 = kStateFree              (empty or skipped; bit0 == 0)
  //   001 = kStateWriting           (write-locked by 1 writer; bit0 == 1)
  //   010 = kStateCommittedHead     (committed head of 1-slot or K-slot message; bit0 == 0)
  //   011 = kStateWritingSuperseded (write-locked, superseded by newer lap; bit0 == 1)
  //   100 = kStateCommittedCont     (committed continuation slot of K-slot message; bit0 == 0)
  static constexpr uint32_t kSeqShift = 3u;
  static constexpr uint32_t kStateMask = 0x7u;
  static constexpr uint32_t kSeqMask = 0x1FFFFFFFu;
  static constexpr uint32_t kMaxSlots = uint32_t{1} << 26;

  static constexpr uint32_t kStateFree = 0u;
  static constexpr uint32_t kStateWriting = 1u;
  static constexpr uint32_t kStateCommittedHead = 2u;
  static constexpr uint32_t kStateWritingSuperseded = 3u;
  static constexpr uint32_t kStateCommittedCont = 4u;

  static constexpr uint8_t kFlagVarLen = uint8_t{1} << 0;
  static constexpr uint8_t kFlagOwnsMemory = uint8_t{1} << 1;
  static constexpr uint8_t kFlagStatsEnabled = uint8_t{1} << 2;

  struct Layout {
    uint32_t slot_count;
    uint32_t granule_size;
    uint32_t data_align;
    uint32_t data_off;
    size_t total_bytes;
    uint8_t slot_shift;
    uint8_t align_shift;
    bool var_len;
  };

  static constexpr uint32_t MakeVer(uint32_t seq, uint32_t state) noexcept {
    return ((seq & kSeqMask) << kSeqShift) | (state & kStateMask);
  }

  static constexpr uint32_t VerSeq(uint32_t ver) noexcept { return ver >> kSeqShift; }
  static constexpr uint32_t VerState(uint32_t ver) noexcept { return ver & kStateMask; }
  static constexpr bool IsWriteLocked(uint32_t ver) noexcept { return (ver & 1u) != 0u; }

  static constexpr int32_t SeqDiff(uint32_t a, uint32_t b) noexcept {
    const uint32_t d = (a - b) & kSeqMask;
    constexpr uint32_t kHalfMod = uint32_t{1} << 28;
    constexpr uint32_t kFullMod = uint32_t{1} << 29;
    return (d >= kHalfMod) ? (static_cast<int32_t>(d) - static_cast<int32_t>(kFullMod)) : static_cast<int32_t>(d);
  }

  ZERORING_NOINLINE static Layout ComputeLayout(const SlotPubSubOptions& opt, uint32_t elem_size, uint32_t elem_align,
                                                bool var_len) {
    const size_t min_slots = opt.capacity < size_t{2} ? size_t{2} : opt.capacity;
    const uint32_t slot_count = core::CheckedRoundUpPowOfTwo(
        min_slots, kMaxSlots, "zeroring::SlotPubSubRing capacity exceeds 29-bit index space");

    const size_t raw_align = elem_align < sizeof(std::atomic<uint32_t>) ? sizeof(std::atomic<uint32_t>) : elem_align;
    const uint32_t data_align = core::CheckedRoundUpPowOfTwo(
        raw_align, uint32_t{1} << 20, "zeroring::SlotPubSubRing alignment exceeds limit");

    size_t raw_granule = 0u;
    if (var_len) {
      raw_granule = opt.granule_bytes < size_t{8} ? size_t{8} : opt.granule_bytes;
    } else {
      raw_granule = elem_size < size_t{4} ? size_t{4} : elem_size;
    }
    const size_t aligned_granule =
        core::CheckedAlignUp(raw_granule, data_align, "zeroring::SlotPubSubRing granule size overflows size_t");
    if (aligned_granule > std::numeric_limits<uint32_t>::max()) {
      ZERORING_THROW(std::overflow_error, "zeroring::SlotPubSubRing granule size exceeds 32-bit");
    }
    const uint32_t granule_size = static_cast<uint32_t>(aligned_granule);

    const size_t ver_bytes = static_cast<size_t>(slot_count) * sizeof(std::atomic<uint32_t>);
    const size_t data_off =
        core::CheckedAlignUp(ver_bytes, data_align, "zeroring::SlotPubSubRing data offset overflows size_t");
    if (data_off > std::numeric_limits<uint32_t>::max()) {
      ZERORING_THROW(std::overflow_error, "zeroring::SlotPubSubRing data offset exceeds 32-bit");
    }

    const size_t data_bytes = core::CheckedSizeMul(static_cast<size_t>(slot_count), static_cast<size_t>(granule_size),
                                                   "zeroring::SlotPubSubRing arena bytes overflow size_t");
    const size_t total =
        core::CheckedSizeAdd(data_off, data_bytes, "zeroring::SlotPubSubRing total bytes overflow size_t");

    return Layout{slot_count,
                  granule_size,
                  data_align,
                  static_cast<uint32_t>(data_off),
                  total,
                  static_cast<uint8_t>(core::Log2Pow2(slot_count)),
                  static_cast<uint8_t>(core::Log2Pow2(data_align)),
                  var_len};
  }

  ZERORING_NOINLINE SlotPubSubRingCore(const SlotPubSubOptions& options, uint32_t elem_size, uint32_t elem_align,
                                       bool var_len)
      : SlotPubSubRingCore(options, ComputeLayout(options, elem_size, elem_align, var_len)) {}

  ZERORING_NOINLINE ~SlotPubSubRingCore() noexcept {
    if (buf_ != nullptr) {
      std::atomic<uint32_t>* vw = ver_words();
      const uint32_t n = slot_count();
      for (uint32_t i = 0u; i < n; ++i) {
        vw[i].~atomic();
      }
      if ((flags_ & kFlagOwnsMemory) != 0u) {
        DeallocateAligned(mr(), buf_, total_bytes(), size_t{1} << align_shift_);
      }
    }
  }

  SlotPubSubRingCore(const SlotPubSubRingCore&) = delete;
  SlotPubSubRingCore& operator=(const SlotPubSubRingCore&) = delete;

  uint32_t slot_count() const noexcept { return uint32_t{1} << slot_shift_; }
  uint32_t slot_mask() const noexcept { return slot_count() - 1u; }
  uint32_t granule_size() const noexcept { return granule_size_; }
  uint32_t data_align() const noexcept { return uint32_t{1} << align_shift_; }
  bool is_var_len() const noexcept { return (flags_ & kFlagVarLen) != 0u; }
  bool stats_enabled() const noexcept { return (flags_ & kFlagStatsEnabled) != 0u; }
  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire) != 0u; }
  bool is_closed_relaxed() const noexcept { return closed_.load(std::memory_order_relaxed) != 0u; }

  uint32_t data_offset() const noexcept {
    const uint32_t vb = slot_count() * static_cast<uint32_t>(sizeof(std::atomic<uint32_t>));
    const uint32_t am = data_align() - 1u;
    return (vb + am) & ~am;
  }

  size_t total_bytes() const noexcept {
    return static_cast<size_t>(data_offset()) + static_cast<size_t>(slot_count()) * granule_size_;
  }

  size_t max_var_payload_bytes() const noexcept {
    return (static_cast<size_t>(slot_count() >> 1u) * static_cast<size_t>(granule_size_)) - sizeof(uint32_t);
  }

  QueueStats stats() const noexcept { return AtomicStats::snapshot(); }
  AtomicStats& stats_ref() noexcept { return *this; }
  NotifyHookHelper& notify_helper() noexcept { return notify_; }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { notify_.set(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return notify_.get(); }
  void notify_subscribers() noexcept { notify_.notify_data(); }

  ZERORING_NOINLINE void close() noexcept {
    const uint8_t was_closed = closed_.exchange(uint8_t{1}, std::memory_order_acq_rel);
    if (was_closed == 0u) {
      notify_.notify_data();
    }
  }

  ZERORING_NOINLINE bool flush_for_raw(std::chrono::nanoseconds /*timeout*/) noexcept {
    std::atomic_thread_fence(std::memory_order_release);
    notify_.notify_data();
    return true;
  }

  ZERORING_NOINLINE bool try_publish_fixed_raw(const void* src, uint32_t elem_size) noexcept {
    if (ZERORING_UNLIKELY(src == nullptr || is_closed_relaxed())) {
      if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_reserve_fail();
      return false;
    }

    const uint32_t n = slot_count();
    const uint32_t mask = n - 1u;
    const uint32_t d_off = data_offset();
    const uint32_t g = granule_size_;
    const uint32_t max_attempts = (n < 16u) ? n : 16u;

    for (uint32_t attempt = 0u; attempt < max_attempts; ++attempt) {
      const uint32_t seq = write_seq_.fetch_add(1u, std::memory_order_relaxed);
      if (ZERORING_UNLIKELY(!try_acquire_slot(seq))) {
        continue;
      }

      const uint32_t idx = seq & mask;
      const uint32_t byte_off = d_off + idx * g;
      InlineHeaderTable<4u>::copy_to_arena_relaxed(buf_, byte_off, src, elem_size);

      if (ZERORING_UNLIKELY(!try_commit_owned_slot(seq, kStateCommittedHead))) {
        continue;
      }

      if (ZERORING_UNLIKELY(notify_.has_hooks())) {
        notify_.notify_data();
      }
      if (ZERORING_UNLIKELY(stats_enabled())) {
        stats_ref().on_reserve_ok();
        stats_ref().on_commit(1u);
      }
      return true;
    }

    if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_reserve_fail();
    return false;
  }

  ZERORING_NOINLINE bool try_publish_var_raw(const void* src, size_t len) noexcept {
    if (ZERORING_UNLIKELY(src == nullptr || len == 0u || len > max_var_payload_bytes() || is_closed_relaxed())) {
      if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_reserve_fail();
      return false;
    }

    const uint32_t n = slot_count();
    const uint32_t mask = n - 1u;
    const uint32_t g = granule_size_;
    const uint32_t d_off = data_offset();
    const uint32_t k = (static_cast<uint32_t>(len) + static_cast<uint32_t>(sizeof(uint32_t)) + g - 1u) / g;
    const uint32_t per_span = std::max<uint32_t>(2u, n / k);
    const uint32_t max_attempts = std::min<uint32_t>(8u, per_span);

    for (uint32_t attempt = 0u; attempt < max_attempts; ++attempt) {
      uint32_t w = write_seq_.load(std::memory_order_relaxed);
      uint32_t skip = 0u;
      uint32_t msg_seq = 0u;
      for (;;) {
        const uint32_t off = w & mask;
        const uint32_t to_end = n - off;
        if (ZERORING_LIKELY(k <= to_end)) {
          skip = 0u;
          msg_seq = w;
        } else {
          skip = to_end;
          msg_seq = w + to_end;
        }
        const uint32_t next_w = msg_seq + k;
        if (write_seq_.compare_exchange_weak(w, next_w, std::memory_order_relaxed, std::memory_order_relaxed)) {
          break;
        }
      }

      for (uint32_t i = 0u; i < skip; ++i) {
        mark_slot_skipped(w + i);
      }

      uint32_t acquired = 0u;
      bool all_acquired = true;
      for (; acquired < k; ++acquired) {
        if (ZERORING_UNLIKELY(!try_acquire_slot(msg_seq + acquired))) {
          all_acquired = false;
          break;
        }
      }
      if (ZERORING_UNLIKELY(!all_acquired)) {
        for (uint32_t r = 0u; r < acquired; ++r) {
          release_owned_as_skipped((msg_seq + r) & mask);
        }
        // `acquired` was already updated by `try_acquire_slot`; advance remaining tail slots.
        for (uint32_t r = acquired + 1u; r < k; ++r) {
          mark_slot_skipped(msg_seq + r);
        }
        continue;
      }

      const uint32_t head_idx = msg_seq & mask;
      const uint32_t head_off = d_off + head_idx * g;
      InlineHeaderTable<4u>::store(buf_, head_off, static_cast<uint32_t>(len), std::memory_order_relaxed);
      InlineHeaderTable<4u>::copy_to_arena_relaxed(buf_, head_off + static_cast<uint32_t>(sizeof(uint32_t)), src, len);

      bool intact = true;
      for (uint32_t i = k - 1u; i >= 1u; --i) {
        if (ZERORING_UNLIKELY(!try_commit_owned_slot(msg_seq + i, kStateCommittedCont))) {
          intact = false;
          for (uint32_t r = 0u; r < i; ++r) {
            release_owned_as_skipped((msg_seq + r) & mask);
          }
          break;
        }
      }
      if (ZERORING_UNLIKELY(!intact)) {
        continue;
      }
      if (ZERORING_UNLIKELY(!try_commit_owned_slot(msg_seq, kStateCommittedHead))) {
        continue;
      }

      if (ZERORING_UNLIKELY(notify_.has_hooks())) {
        notify_.notify_data();
      }
      if (ZERORING_UNLIKELY(stats_enabled())) {
        stats_ref().on_reserve_ok();
        stats_ref().on_commit(len);
      }
      return true;
    }

    if (ZERORING_UNLIKELY(stats_enabled())) stats_ref().on_reserve_fail();
    return false;
  }

 private:
  friend class SlotPubSubSubscriberCore;
  ZERORING_TEST_HOOK_FRIEND

  SlotPubSubRingCore(const SlotPubSubOptions& options, const Layout& lay)
      : InlineHeaderTable<4u>(nullptr, 0u),
        SlotPmrStorage(),
        AtomicStats(options.telemetry),
        buf_(nullptr),
        notify_(options.notify_hooks),
        granule_size_(lay.granule_size),
        slot_shift_(lay.slot_shift),
        align_shift_(lay.align_shift),
        flags_(static_cast<uint8_t>((lay.var_len ? kFlagVarLen : 0u) |
                                    ((options.telemetry != TelemetryLevel::kOff) ? kFlagStatsEnabled : 0u))),
        closed_(0u),
        write_seq_(lay.slot_count) {
    const size_t eff_align = lay.data_align;
    if (options.external_buffer != nullptr) {
      void* p = options.external_buffer;
      size_t space = options.external_bytes;
      if (std::align(eff_align, lay.total_bytes, p, space) == nullptr) {
        ZERORING_THROW(std::invalid_argument, "zeroring::SlotPubSubRing external buffer too small or misaligned");
      }
      buf_ = static_cast<std::byte*>(p);
    } else {
      set_mr(options.memory != nullptr ? options.memory : DefaultMemoryResource());
      flags_ |= kFlagOwnsMemory;
      buf_ = static_cast<std::byte*>(AllocateAligned(mr(), lay.total_bytes, eff_align));
    }
#ifdef ZERORING_RELACY_MODE
    InlineHeaderTable<4u>::~InlineHeaderTable();
    ::new (static_cast<InlineHeaderTable<4u>*>(this)) InlineHeaderTable<4u>(buf_, lay.total_bytes);
#else
    if (buf_ != nullptr && lay.total_bytes > 0u) {
      std::memset(buf_, 0, lay.total_bytes);
    }
#endif
    std::atomic<uint32_t>* vw = ver_words();
    for (uint32_t i = 0u; i < lay.slot_count; ++i) {
      ::new (static_cast<void*>(vw + i)) std::atomic<uint32_t>(0u);
    }
  }

  std::atomic<uint32_t>* ver_words() noexcept { return reinterpret_cast<std::atomic<uint32_t>*>(buf_); }
  const std::atomic<uint32_t>* ver_words() const noexcept {
    return reinterpret_cast<const std::atomic<uint32_t>*>(buf_);
  }

  uint32_t load_u32_relaxed(uint32_t byte_off) const noexcept {
    return InlineHeaderTable<4u>::load(buf_, byte_off, std::memory_order_relaxed);
  }

  void copy_from_arena_relaxed(void* dst, const std::byte* base, uint32_t byte_off, size_t bytes) const noexcept {
    InlineHeaderTable<4u>::copy_from_arena_relaxed(dst, base, byte_off, bytes);
  }

  uint32_t var_slots_for_bytes(uint32_t len) const noexcept {
    const uint32_t g = granule_size_;
    return (len + static_cast<uint32_t>(sizeof(uint32_t)) + g - 1u) / g;
  }

  bool try_acquire_slot(uint32_t seq) noexcept {
    std::atomic<uint32_t>& slot = ver_words()[seq & slot_mask()];
    uint32_t cur = slot.load(std::memory_order_acquire);
    for (;;) {
      if (ZERORING_UNLIKELY(SeqDiff(VerSeq(cur), seq) >= 0)) {
        return false;
      }
      if (ZERORING_UNLIKELY(IsWriteLocked(cur))) {
        const uint32_t desired = MakeVer(seq, kStateWritingSuperseded);
        if (slot.compare_exchange_weak(cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
          return false;
        }
        continue;
      }
      const uint32_t desired = MakeVer(seq, kStateWriting);
      if (ZERORING_LIKELY(slot.compare_exchange_weak(cur, desired, std::memory_order_acq_rel, std::memory_order_acquire))) {
        return true;
      }
    }
  }

  void mark_slot_skipped(uint32_t seq) noexcept {
    std::atomic<uint32_t>& slot = ver_words()[seq & slot_mask()];
    uint32_t cur = slot.load(std::memory_order_acquire);
    for (;;) {
      if (ZERORING_UNLIKELY(SeqDiff(VerSeq(cur), seq) >= 0)) {
        return;
      }
      const uint32_t target_state = IsWriteLocked(cur) ? kStateWritingSuperseded : kStateFree;
      const uint32_t desired = MakeVer(seq, target_state);
      if (slot.compare_exchange_weak(cur, desired, std::memory_order_release, std::memory_order_acquire)) {
        return;
      }
    }
  }

  void release_owned_as_skipped(uint32_t idx) noexcept {
    ver_words()[idx].fetch_and(~kStateMask, std::memory_order_release);
  }

  bool try_commit_owned_slot(uint32_t seq, uint32_t target_state) noexcept {
    const uint32_t idx = seq & slot_mask();
    uint32_t expected = MakeVer(seq, kStateWriting);
    const uint32_t desired = MakeVer(seq, target_state);
    if (ZERORING_LIKELY(
            ver_words()[idx].compare_exchange_strong(expected, desired, std::memory_order_release,
                                                     std::memory_order_relaxed))) {
      return true;
    }
    release_owned_as_skipped(idx);
    return false;
  }

  std::byte* buf_{nullptr};
  NotifyHookHelper notify_{};
  uint32_t granule_size_{0};
  uint8_t slot_shift_{0};
  uint8_t align_shift_{0};
  uint8_t flags_{0};
  std::atomic<uint8_t> closed_{0};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> write_seq_{0};
};

class SlotPubSubSubscriberCore {
 public:
  SlotPubSubSubscriberCore() noexcept = default;
  SlotPubSubSubscriberCore(SlotPubSubRingCore* core, SubscribeStart start) noexcept : core_(core) { init_cursor(start); }

  ~SlotPubSubSubscriberCore() = default;
  SlotPubSubSubscriberCore(const SlotPubSubSubscriberCore&) = delete;
  SlotPubSubSubscriberCore& operator=(const SlotPubSubSubscriberCore&) = delete;

  SlotPubSubSubscriberCore(SlotPubSubSubscriberCore&& other) noexcept
      : core_(other.core_), next_seq_(other.next_seq_), dropped_(other.dropped_) {
    other.core_ = nullptr;
    other.next_seq_ = 0u;
    other.dropped_ = 0u;
  }

  SlotPubSubSubscriberCore& operator=(SlotPubSubSubscriberCore&& other) noexcept {
    if (this != &other) {
      core_ = other.core_;
      next_seq_ = other.next_seq_;
      dropped_ = other.dropped_;
      other.core_ = nullptr;
      other.next_seq_ = 0u;
      other.dropped_ = 0u;
    }
    return *this;
  }

  bool valid() const noexcept { return core_ != nullptr; }
  uint32_t dropped() const noexcept { return dropped_; }

  ZERORING_NOINLINE bool has_data() const noexcept {
    if (ZERORING_UNLIKELY(core_ == nullptr)) return false;
    const auto& r = *core_;
    const uint32_t n = r.slot_count();
    const uint32_t mask = n - 1u;
    uint32_t cur = next_seq_;

    for (uint32_t hop = 0u; hop <= n; ++hop) {
      const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
      const int32_t dist_w = SlotPubSubRingCore::SeqDiff(w, cur);
      if (dist_w <= 0) return false;
      if (dist_w > static_cast<int32_t>(n)) {
        cur = (w - n) & SlotPubSubRingCore::kSeqMask;
      }

      const uint32_t idx = cur & mask;
      const uint32_t v = r.ver_words()[idx].load(std::memory_order_acquire);
      const int32_t d = SlotPubSubRingCore::SeqDiff(SlotPubSubRingCore::VerSeq(v), cur);
      if (d == 0) {
        const uint32_t st = SlotPubSubRingCore::VerState(v);
        if (st == SlotPubSubRingCore::kStateCommittedHead) {
          return true;
        }
        if (st == SlotPubSubRingCore::kStateWriting) {
          return false;
        }
        cur = (cur + 1u) & SlotPubSubRingCore::kSeqMask;
        continue;
      }
      if (d > 0) {
        cur = (w - n) & SlotPubSubRingCore::kSeqMask;
        continue;
      }
      return false;
    }
    return false;
  }

  ZERORING_NOINLINE bool try_pop_fixed_raw(void* dst, uint32_t elem_size,
                                           uint32_t* out_dropped = nullptr) noexcept {
    if (ZERORING_UNLIKELY(core_ == nullptr || dst == nullptr)) return false;
    auto& r = *core_;
    const uint32_t n = r.slot_count();
    const uint32_t mask = n - 1u;
    const uint32_t d_off = r.data_offset();
    const uint32_t g = r.granule_size();
    const uint32_t max_loops = n * 4u + 16u;
    const uint32_t prev_dropped = dropped_;

    uint32_t cur = next_seq_;
    uint32_t local_drop = 0u;

    for (uint32_t loop = 0u; loop < max_loops; ++loop) {
      const uint32_t idx = cur & mask;
      const uint32_t v1 = r.ver_words()[idx].load(std::memory_order_acquire);
      const int32_t d = SlotPubSubRingCore::SeqDiff(SlotPubSubRingCore::VerSeq(v1), cur);

      if (ZERORING_LIKELY(d == 0)) {
        const uint32_t st = SlotPubSubRingCore::VerState(v1);
        if (ZERORING_LIKELY(st == SlotPubSubRingCore::kStateCommittedHead)) {
          const uint32_t byte_off = d_off + idx * g;
          r.copy_from_arena_relaxed(dst, r.buf_, byte_off, elem_size);
          std::atomic_thread_fence(std::memory_order_acquire);
          const uint32_t v2 = r.ver_words()[idx].load(std::memory_order_acquire);
          if (ZERORING_UNLIKELY(v2 != v1)) {
            continue;
          }
          next_seq_ = (cur + 1u) & SlotPubSubRingCore::kSeqMask;
          dropped_ += local_drop;
          if (out_dropped != nullptr) {
            *out_dropped = dropped_ - prev_dropped;
          }
          if (ZERORING_UNLIKELY(r.stats_enabled())) {
            r.stats_ref().on_read_ok(1u);
            r.stats_ref().on_release();
          }
          return true;
        }
        if (st == SlotPubSubRingCore::kStateWriting) {
          const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
          const int32_t dist = SlotPubSubRingCore::SeqDiff(w, cur);
          if (dist > static_cast<int32_t>(n)) {
            const uint32_t jump_to = (w - n) & SlotPubSubRingCore::kSeqMask;
            const int32_t adv = SlotPubSubRingCore::SeqDiff(jump_to, cur);
            if (adv > 0) {
              local_drop += static_cast<uint32_t>(adv);
              cur = jump_to;
              continue;
            }
          }
          next_seq_ = cur;
          dropped_ += local_drop;
          if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
          return false;
        }
        const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
        if (ZERORING_UNLIKELY(SlotPubSubRingCore::SeqDiff(w, cur) <= 0)) {
          next_seq_ = cur;
          dropped_ += local_drop;
          if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
          return false;
        }
        if (st == SlotPubSubRingCore::kStateWritingSuperseded) {
          ++local_drop;
        }
        cur = (cur + 1u) & SlotPubSubRingCore::kSeqMask;
        continue;
      }

      if (d > 0) {
        const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
        const uint32_t jump_to = (w - n) & SlotPubSubRingCore::kSeqMask;
        const int32_t adv = SlotPubSubRingCore::SeqDiff(jump_to, cur);
        if (adv > 0) {
          local_drop += static_cast<uint32_t>(adv);
          cur = jump_to;
        } else {
          ++local_drop;
          cur = (cur + 1u) & SlotPubSubRingCore::kSeqMask;
        }
        continue;
      }

      const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
      const int32_t dist = SlotPubSubRingCore::SeqDiff(w, cur);
      if (dist <= 0) {
        next_seq_ = cur;
        dropped_ += local_drop;
        if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
        return false;
      }
      if (dist > static_cast<int32_t>(n)) {
        const uint32_t jump_to = (w - n) & SlotPubSubRingCore::kSeqMask;
        const int32_t adv = SlotPubSubRingCore::SeqDiff(jump_to, cur);
        if (adv > 0) {
          local_drop += static_cast<uint32_t>(adv);
          cur = jump_to;
          continue;
        }
      }
      next_seq_ = cur;
      dropped_ += local_drop;
      if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
      return false;
    }

    next_seq_ = cur;
    dropped_ += local_drop;
    if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
    return false;
  }

  ZERORING_NOINLINE bool try_pop_latest_fixed_raw(void* dst, uint32_t elem_size,
                                                  uint32_t* out_dropped = nullptr) noexcept {
    if (ZERORING_UNLIKELY(core_ == nullptr || dst == nullptr)) return false;
    auto& r = *core_;
    const uint32_t n = r.slot_count();
    const uint32_t mask = n - 1u;
    const uint32_t d_off = r.data_offset();
    const uint32_t g = r.granule_size();
    const uint32_t max_loops = n * 2u + 16u;
    const uint32_t prev_dropped = dropped_;

    for (uint32_t loop = 0u; loop < max_loops; ++loop) {
      const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
      const int32_t dist_w = SlotPubSubRingCore::SeqDiff(w, next_seq_);
      if (dist_w <= 0) {
        if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
        return false;
      }

      const uint32_t span = (static_cast<uint32_t>(dist_w) > n) ? n : static_cast<uint32_t>(dist_w);
      uint32_t cand_seq = 0u;
      uint32_t cand_v1 = 0u;
      bool found = false;
      for (uint32_t off = 1u; off <= span; ++off) {
        const uint32_t s = (w - off) & SlotPubSubRingCore::kSeqMask;
        const uint32_t idx = s & mask;
        const uint32_t v1 = r.ver_words()[idx].load(std::memory_order_acquire);
        if (SlotPubSubRingCore::SeqDiff(SlotPubSubRingCore::VerSeq(v1), s) == 0 &&
            SlotPubSubRingCore::VerState(v1) == SlotPubSubRingCore::kStateCommittedHead) {
          cand_seq = s;
          cand_v1 = v1;
          found = true;
          break;
        }
      }

      if (!found) {
        if (static_cast<uint32_t>(dist_w) > n) {
          dropped_ += static_cast<uint32_t>(dist_w) - n;
          next_seq_ = (w - n) & SlotPubSubRingCore::kSeqMask;
        }
        if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
        return false;
      }

      const uint32_t idx = cand_seq & mask;
      r.copy_from_arena_relaxed(dst, r.buf_, d_off + idx * g, elem_size);
      std::atomic_thread_fence(std::memory_order_acquire);
      const uint32_t v2 = r.ver_words()[idx].load(std::memory_order_acquire);
      if (ZERORING_UNLIKELY(v2 != cand_v1)) {
        continue;
      }

      const int32_t skipped = SlotPubSubRingCore::SeqDiff(cand_seq, next_seq_);
      if (skipped > 0) {
        dropped_ += static_cast<uint32_t>(skipped);
      }
      next_seq_ = (cand_seq + 1u) & SlotPubSubRingCore::kSeqMask;
      if (out_dropped != nullptr) {
        *out_dropped = dropped_ - prev_dropped;
      }
      if (ZERORING_UNLIKELY(r.stats_enabled())) {
        r.stats_ref().on_read_ok(1u);
        r.stats_ref().on_release();
      }
      return true;
    }

    if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
    return false;
  }

  ZERORING_NOINLINE bool pop_for_fixed_raw(void* dst, uint32_t elem_size, std::chrono::nanoseconds timeout,
                                           uint32_t* out_dropped = nullptr) noexcept {
    if (core_ == nullptr) return false;
    return core_->notify_.template wait_data_for<bool>(
        timeout, [&]() noexcept { return try_pop_fixed_raw(dst, elem_size, out_dropped); },
        [&]() noexcept { return is_drained_and_closed(); }, &core_->stats_ref());
  }

  ZERORING_NOINLINE bool pop_until_fixed_raw(void* dst, uint32_t elem_size,
                                             std::chrono::steady_clock::time_point deadline,
                                             uint32_t* out_dropped = nullptr) noexcept {
    if (core_ == nullptr) return false;
    return core_->notify_.template wait_data_until<bool>(
        deadline, [&]() noexcept { return try_pop_fixed_raw(dst, elem_size, out_dropped); },
        [&]() noexcept { return is_drained_and_closed(); }, &core_->stats_ref());
  }

  ZERORING_NOINLINE bool pop_fixed_raw(void* dst, uint32_t elem_size, uint32_t* out_dropped = nullptr) noexcept {
    if (core_ == nullptr) return false;
    return core_->notify_.template wait_data_forever<bool>(
        [&]() noexcept { return try_pop_fixed_raw(dst, elem_size, out_dropped); },
        [&]() noexcept { return is_drained_and_closed(); }, &core_->stats_ref());
  }

  ZERORING_NOINLINE PubSubReadResult try_read_var_raw(void* dst, size_t dst_cap) noexcept {
    if (ZERORING_UNLIKELY(core_ == nullptr || (dst == nullptr && dst_cap > 0u))) return {};
    auto& r = *core_;
    const uint32_t n = r.slot_count();
    const uint32_t mask = n - 1u;
    const uint32_t d_off = r.data_offset();
    const uint32_t g = r.granule_size();
    const size_t max_payload = r.max_var_payload_bytes();
    const uint32_t max_loops = n * 4u + 16u;
    const uint32_t prev_dropped = dropped_;

    uint32_t cur = next_seq_;
    uint32_t local_drop = 0u;

    for (uint32_t loop = 0u; loop < max_loops; ++loop) {
      const uint32_t idx = cur & mask;
      const uint32_t v1 = r.ver_words()[idx].load(std::memory_order_acquire);
      const int32_t d = SlotPubSubRingCore::SeqDiff(SlotPubSubRingCore::VerSeq(v1), cur);

      if (ZERORING_LIKELY(d == 0)) {
        const uint32_t st = SlotPubSubRingCore::VerState(v1);
        if (ZERORING_LIKELY(st == SlotPubSubRingCore::kStateCommittedHead)) {
          const uint32_t head_off = d_off + idx * g;
          const uint32_t len = r.load_u32_relaxed(head_off);
          if (ZERORING_UNLIKELY(len == 0u || static_cast<size_t>(len) > max_payload)) {
            if (r.ver_words()[idx].load(std::memory_order_acquire) != v1) {
              continue;
            }
            cur = (cur + 1u) & SlotPubSubRingCore::kSeqMask;
            continue;
          }

          const uint32_t k = r.var_slots_for_bytes(len);
          if (ZERORING_UNLIKELY(k == 0u || k > (n >> 1u) || k > (n - idx))) {
            continue;
          }

          if (ZERORING_UNLIKELY(dst == nullptr || dst_cap < len)) {
            std::atomic_thread_fence(std::memory_order_acquire);
            if (!verify_var_span(idx, cur, v1, k)) {
              continue;
            }
            next_seq_ = cur;
            dropped_ += local_drop;
            const uint64_t drop_bytes = static_cast<uint64_t>(dropped_ - prev_dropped) * g;
            return PubSubReadResult{0u, len, drop_bytes, true};
          }

          r.copy_from_arena_relaxed(dst, r.buf_, head_off + static_cast<uint32_t>(sizeof(uint32_t)), len);
          std::atomic_thread_fence(std::memory_order_acquire);
          if (ZERORING_UNLIKELY(!verify_var_span(idx, cur, v1, k))) {
            continue;
          }

          next_seq_ = (cur + k) & SlotPubSubRingCore::kSeqMask;
          dropped_ += local_drop;
          const uint64_t drop_bytes = static_cast<uint64_t>(dropped_ - prev_dropped) * g;
          if (ZERORING_UNLIKELY(r.stats_enabled())) {
            r.stats_ref().on_read_ok(len);
            r.stats_ref().on_release();
          }
          return PubSubReadResult{len, len, drop_bytes, false};
        }

        if (st == SlotPubSubRingCore::kStateWriting) {
          const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
          const int32_t dist = SlotPubSubRingCore::SeqDiff(w, cur);
          if (dist > static_cast<int32_t>(n)) {
            const uint32_t jump_to = (w - n) & SlotPubSubRingCore::kSeqMask;
            const int32_t adv = SlotPubSubRingCore::SeqDiff(jump_to, cur);
            if (adv > 0) {
              local_drop += static_cast<uint32_t>(adv);
              cur = jump_to;
              continue;
            }
          }
          next_seq_ = cur;
          dropped_ += local_drop;
          if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
          return {};
        }

        const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
        if (ZERORING_UNLIKELY(SlotPubSubRingCore::SeqDiff(w, cur) <= 0)) {
          next_seq_ = cur;
          dropped_ += local_drop;
          if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
          return {};
        }
        if (st == SlotPubSubRingCore::kStateWritingSuperseded || st == SlotPubSubRingCore::kStateCommittedCont) {
          ++local_drop;
        }
        cur = (cur + 1u) & SlotPubSubRingCore::kSeqMask;
        continue;
      }

      if (d > 0) {
        const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
        const uint32_t jump_to = (w - n) & SlotPubSubRingCore::kSeqMask;
        const int32_t adv = SlotPubSubRingCore::SeqDiff(jump_to, cur);
        if (adv > 0) {
          local_drop += static_cast<uint32_t>(adv);
          cur = jump_to;
        } else {
          ++local_drop;
          cur = (cur + 1u) & SlotPubSubRingCore::kSeqMask;
        }
        continue;
      }

      const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
      const int32_t dist = SlotPubSubRingCore::SeqDiff(w, cur);
      if (dist <= 0) {
        next_seq_ = cur;
        dropped_ += local_drop;
        if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
        return {};
      }
      if (dist > static_cast<int32_t>(n)) {
        const uint32_t jump_to = (w - n) & SlotPubSubRingCore::kSeqMask;
        const int32_t adv = SlotPubSubRingCore::SeqDiff(jump_to, cur);
        if (adv > 0) {
          local_drop += static_cast<uint32_t>(adv);
          cur = jump_to;
          continue;
        }
      }
      next_seq_ = cur;
      dropped_ += local_drop;
      if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
      return {};
    }

    next_seq_ = cur;
    dropped_ += local_drop;
    if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
    return {};
  }

  ZERORING_NOINLINE PubSubReadResult try_read_latest_var_raw(void* dst, size_t dst_cap) noexcept {
    if (ZERORING_UNLIKELY(core_ == nullptr || (dst == nullptr && dst_cap > 0u))) return {};
    auto& r = *core_;
    const uint32_t n = r.slot_count();
    const uint32_t mask = n - 1u;
    const uint32_t d_off = r.data_offset();
    const uint32_t g = r.granule_size();
    const size_t max_payload = r.max_var_payload_bytes();
    const uint32_t max_loops = n * 2u + 16u;
    const uint32_t prev_dropped = dropped_;

    for (uint32_t loop = 0u; loop < max_loops; ++loop) {
      const uint32_t w = r.write_seq_.load(std::memory_order_acquire);
      const int32_t dist_w = SlotPubSubRingCore::SeqDiff(w, next_seq_);
      if (dist_w <= 0) {
        if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
        return {};
      }

      const uint32_t span = (static_cast<uint32_t>(dist_w) > n) ? n : static_cast<uint32_t>(dist_w);
      uint32_t cand_seq = 0u;
      uint32_t cand_v1 = 0u;
      bool found = false;
      for (uint32_t off = 1u; off <= span; ++off) {
        const uint32_t s = (w - off) & SlotPubSubRingCore::kSeqMask;
        const uint32_t idx = s & mask;
        const uint32_t v1 = r.ver_words()[idx].load(std::memory_order_acquire);
        if (SlotPubSubRingCore::SeqDiff(SlotPubSubRingCore::VerSeq(v1), s) == 0 &&
            SlotPubSubRingCore::VerState(v1) == SlotPubSubRingCore::kStateCommittedHead) {
          cand_seq = s;
          cand_v1 = v1;
          found = true;
          break;
        }
      }

      if (!found) {
        if (static_cast<uint32_t>(dist_w) > n) {
          dropped_ += static_cast<uint32_t>(dist_w) - n;
          next_seq_ = (w - n) & SlotPubSubRingCore::kSeqMask;
        }
        if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
        return {};
      }

      const uint32_t idx = cand_seq & mask;
      const uint32_t head_off = d_off + idx * g;
      const uint32_t len = r.load_u32_relaxed(head_off);
      if (ZERORING_UNLIKELY(len == 0u || static_cast<size_t>(len) > max_payload)) {
        continue;
      }
      const uint32_t k = r.var_slots_for_bytes(len);
      if (ZERORING_UNLIKELY(k == 0u || k > (n >> 1u) || k > (n - idx))) {
        continue;
      }

      if (ZERORING_UNLIKELY(dst == nullptr || dst_cap < len)) {
        std::atomic_thread_fence(std::memory_order_acquire);
        if (!verify_var_span(idx, cand_seq, cand_v1, k)) {
          continue;
        }
        const int32_t skipped = SlotPubSubRingCore::SeqDiff(cand_seq, next_seq_);
        if (skipped > 0) {
          dropped_ += static_cast<uint32_t>(skipped);
        }
        next_seq_ = cand_seq;
        const uint64_t drop_bytes = static_cast<uint64_t>(dropped_ - prev_dropped) * g;
        return PubSubReadResult{0u, len, drop_bytes, true};
      }

      r.copy_from_arena_relaxed(dst, r.buf_, head_off + static_cast<uint32_t>(sizeof(uint32_t)), len);
      std::atomic_thread_fence(std::memory_order_acquire);
      if (ZERORING_UNLIKELY(!verify_var_span(idx, cand_seq, cand_v1, k))) {
        continue;
      }

      const int32_t skipped = SlotPubSubRingCore::SeqDiff(cand_seq, next_seq_);
      if (skipped > 0) {
        dropped_ += static_cast<uint32_t>(skipped);
      }
      next_seq_ = (cand_seq + k) & SlotPubSubRingCore::kSeqMask;
      const uint64_t drop_bytes = static_cast<uint64_t>(dropped_ - prev_dropped) * g;
      if (ZERORING_UNLIKELY(r.stats_enabled())) {
        r.stats_ref().on_read_ok(len);
        r.stats_ref().on_release();
      }
      return PubSubReadResult{len, len, drop_bytes, false};
    }

    if (ZERORING_UNLIKELY(r.stats_enabled())) r.stats_ref().on_read_empty();
    return {};
  }

  ZERORING_NOINLINE PubSubReadResult read_var_raw(void* dst, size_t dst_cap) noexcept {
    if (core_ == nullptr) return {};
    bool truncated_flag = false;
    PubSubReadResult last_truncated{};
    auto out = core_->notify_.template wait_data_forever<PubSubReadResult>(
        [&]() noexcept -> PubSubReadResult {
          auto res = try_read_var_raw(dst, dst_cap);
          if (res.truncated) {
            truncated_flag = true;
            last_truncated = res;
          }
          return res;
        },
        [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &core_->stats_ref());
    return truncated_flag ? last_truncated : out;
  }

  ZERORING_NOINLINE PubSubReadResult read_var_for_raw(void* dst, size_t dst_cap,
                                                      std::chrono::nanoseconds timeout) noexcept {
    if (core_ == nullptr) return {};
    bool truncated_flag = false;
    PubSubReadResult last_truncated{};
    auto out = core_->notify_.template wait_data_for<PubSubReadResult>(
        timeout,
        [&]() noexcept -> PubSubReadResult {
          auto res = try_read_var_raw(dst, dst_cap);
          if (res.truncated) {
            truncated_flag = true;
            last_truncated = res;
          }
          return res;
        },
        [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &core_->stats_ref());
    return truncated_flag ? last_truncated : out;
  }

  ZERORING_NOINLINE PubSubReadResult read_var_until_raw(void* dst, size_t dst_cap,
                                                        std::chrono::steady_clock::time_point deadline) noexcept {
    if (core_ == nullptr) return {};
    bool truncated_flag = false;
    PubSubReadResult last_truncated{};
    auto out = core_->notify_.template wait_data_until<PubSubReadResult>(
        deadline,
        [&]() noexcept -> PubSubReadResult {
          auto res = try_read_var_raw(dst, dst_cap);
          if (res.truncated) {
            truncated_flag = true;
            last_truncated = res;
          }
          return res;
        },
        [&]() noexcept { return truncated_flag || is_drained_and_closed(); }, &core_->stats_ref());
    return truncated_flag ? last_truncated : out;
  }

 private:
  ZERORING_NOINLINE void init_cursor(SubscribeStart start) noexcept {
    if (core_ == nullptr) return;
    const auto& r = *core_;
    const uint32_t n = r.slot_count();
    const uint32_t mask = n - 1u;
    const uint32_t w = r.write_seq_.load(std::memory_order_acquire);

    if (start == SubscribeStart::kTail) {
      next_seq_ = w & SlotPubSubRingCore::kSeqMask;
      return;
    }

    if (start == SubscribeStart::kOldestAvailable) {
      for (uint32_t off = n; off >= 1u; --off) {
        const uint32_t s = (w - off) & SlotPubSubRingCore::kSeqMask;
        const uint32_t v = r.ver_words()[s & mask].load(std::memory_order_acquire);
        if (SlotPubSubRingCore::SeqDiff(SlotPubSubRingCore::VerSeq(v), s) == 0 &&
            SlotPubSubRingCore::VerState(v) == SlotPubSubRingCore::kStateCommittedHead) {
          next_seq_ = s;
          return;
        }
      }
      next_seq_ = w & SlotPubSubRingCore::kSeqMask;
      return;
    }

    // SubscribeStart::kLatestSample: start at newest committed head frame (if any).
    for (uint32_t off = 1u; off <= n; ++off) {
      const uint32_t s = (w - off) & SlotPubSubRingCore::kSeqMask;
      const uint32_t v = r.ver_words()[s & mask].load(std::memory_order_acquire);
      if (SlotPubSubRingCore::SeqDiff(SlotPubSubRingCore::VerSeq(v), s) == 0 &&
          SlotPubSubRingCore::VerState(v) == SlotPubSubRingCore::kStateCommittedHead) {
        next_seq_ = s;
        return;
      }
    }
    next_seq_ = w & SlotPubSubRingCore::kSeqMask;
  }

  bool verify_var_span(uint32_t head_idx, uint32_t head_seq, uint32_t expected_v1, uint32_t k) const noexcept {
    const auto* vw = core_->ver_words();
    if (ZERORING_UNLIKELY(vw[head_idx].load(std::memory_order_acquire) != expected_v1)) {
      return false;
    }
    for (uint32_t i = 1u; i < k; ++i) {
      const uint32_t expected_cont =
          SlotPubSubRingCore::MakeVer(head_seq + i, SlotPubSubRingCore::kStateCommittedCont);
      if (ZERORING_UNLIKELY(vw[head_idx + i].load(std::memory_order_acquire) != expected_cont)) {
        return false;
      }
    }
    return true;
  }

  bool is_drained_and_closed() const noexcept { return core_->is_closed() && !has_data(); }

  SlotPubSubRingCore* core_{nullptr};
  uint32_t next_seq_{0};
  uint32_t dropped_{0};
};

}  // namespace detail

/**
 * @brief Zero-lock, zero-spin, unlimited multi-producer & zero-registration
 *        multi-subscriber separated `ver[N] + data[N * G]` Seqlock broadcast ring.
 *
 * - Fixed-size POD (`VarLen == false`, default): lock-free `fetch_add(1)` slot claims,
 *   exact `alignof(T)` alignment with 0 internal slot padding, `try_pop` / `try_pop_latest`.
 * - Multi-slot variable-length (`VarLen == true`, alias `ByteSlotPubSubRing`): small
 *   messages occupy 1 granule slot while large frames (up to `(N / 2) * G - 4` bytes)
 *   seamlessly span `K` contiguous slots with 0 locks and 0 spinlocks.
 */
template <typename T = std::byte, bool VarLen = false>
class SlotPubSubRing {
 public:
  static_assert(std::is_trivially_copyable_v<T>,
                "zeroring::SlotPubSubRing<T, VarLen> requires trivially copyable T");
  static_assert(!VarLen || sizeof(T) == 1u,
                "zeroring::SlotPubSubRing<T, true> variable-length mode requires byte-like element type");

  using value_type = T;
  using Options = SlotPubSubOptions;
  using ReadResult = PubSubReadResult;

  static constexpr bool kVarLen = VarLen;
  static constexpr OverflowPolicy kPolicy = OverflowPolicy::kDropOldest;
  static constexpr uint32_t kMaxSlots = detail::SlotPubSubRingCore::kMaxSlots;

  // ---------------------------------------------------------------------------
  // Publisher (Zero-lock, zero-spin, unlimited concurrent writers, 8B/4B handle)
  // ---------------------------------------------------------------------------
  class Publisher {
   public:
    explicit Publisher(const std::shared_ptr<SlotPubSubRing>& ring) noexcept
        : core_(ring ? &ring->core_ : nullptr) {}

    explicit Publisher(SlotPubSubRing& ring) noexcept : core_(&ring.core_) {}

    ~Publisher() noexcept = default;
    Publisher(const Publisher&) = delete;
    Publisher& operator=(const Publisher&) = delete;
    Publisher(Publisher&&) = delete;
    Publisher& operator=(Publisher&&) = delete;

    bool valid() const noexcept { return core_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    ZERORING_NODISCARD bool try_publish(const T& value) noexcept {
      static_assert(!VarLen, "try_publish(T) is for fixed-size SlotPubSubRing; use try_write_bytes on ByteSlotPubSubRing");
      return core_ != nullptr && core_->try_publish_fixed_raw(&value, static_cast<uint32_t>(sizeof(T)));
    }
    bool publish(const T& value) noexcept { return try_publish(value); }
    ZERORING_NODISCARD bool try_push(const T& value) noexcept { return try_publish(value); }
    void push(const T& value) noexcept { (void)try_publish(value); }

    ZERORING_NODISCARD bool try_write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(VarLen && sizeof(T) == 1u, "try_write_bytes requires SlotPubSubRing<Byte, true>");
      return core_ != nullptr && core_->try_publish_var_raw(src, bytes);
    }
    bool write_bytes(const void* src, size_t bytes) noexcept { return try_write_bytes(src, bytes); }

    template <typename Pod>
    ZERORING_NODISCARD bool try_write_pod(const Pod& pod) noexcept {
      static_assert(std::is_trivially_copyable_v<Pod>, "try_write_pod requires trivially copyable Pod");
      return try_write_bytes(&pod, sizeof(Pod));
    }

    bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept { return flush_for(timeout); }

    bool flush_for(std::chrono::nanoseconds timeout) noexcept {
      return core_ != nullptr && core_->flush_for_raw(timeout);
    }

   private:
    detail::SlotPubSubRingCore* core_{nullptr};
  };

  // ---------------------------------------------------------------------------
  // Subscriber (Wait-free read, zero registration, 16B / 12B handle)
  // ---------------------------------------------------------------------------
  class Subscriber {
   public:
    explicit Subscriber(const std::shared_ptr<SlotPubSubRing>& ring, SubscribeStart start = SubscribeStart::kTail) noexcept
        : sub_(ring ? &ring->core_ : nullptr, start) {}

    explicit Subscriber(SlotPubSubRing& ring, SubscribeStart start = SubscribeStart::kTail) noexcept
        : sub_(&ring.core_, start) {}

    ~Subscriber() = default;
    Subscriber(const Subscriber&) = delete;
    Subscriber& operator=(const Subscriber&) = delete;
    Subscriber(Subscriber&&) noexcept = default;
    Subscriber& operator=(Subscriber&&) noexcept = default;

    bool valid() const noexcept { return sub_.valid(); }
    explicit operator bool() const noexcept { return valid(); }
    bool has_data() const noexcept { return sub_.has_data(); }
    uint32_t dropped() const noexcept { return sub_.dropped(); }

    ZERORING_NODISCARD bool try_pop(T& out, uint32_t* out_dropped = nullptr) noexcept {
      static_assert(!VarLen, "try_pop(T&) is for fixed-size SlotPubSubRing; use try_read_bytes on ByteSlotPubSubRing");
      return sub_.try_pop_fixed_raw(&out, static_cast<uint32_t>(sizeof(T)), out_dropped);
    }

    ZERORING_NODISCARD bool try_pop_latest(T& out, uint32_t* out_dropped = nullptr) noexcept {
      static_assert(!VarLen, "try_pop_latest(T&) is for fixed-size SlotPubSubRing; use try_read_latest_bytes");
      return sub_.try_pop_latest_fixed_raw(&out, static_cast<uint32_t>(sizeof(T)), out_dropped);
    }

    bool pop(T& out, uint32_t* out_dropped = nullptr) noexcept {
      static_assert(!VarLen, "pop(T&) is for fixed-size SlotPubSubRing; use read_bytes on ByteSlotPubSubRing");
      return sub_.pop_fixed_raw(&out, static_cast<uint32_t>(sizeof(T)), out_dropped);
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout, uint32_t* out_dropped = nullptr) noexcept {
      static_assert(!VarLen, "pop_for(T&) is for fixed-size SlotPubSubRing; use read_bytes_for");
      return sub_.pop_for_fixed_raw(&out, static_cast<uint32_t>(sizeof(T)), timeout, out_dropped);
    }

    bool pop_until(T& out, std::chrono::steady_clock::time_point deadline, uint32_t* out_dropped = nullptr) noexcept {
      static_assert(!VarLen, "pop_until(T&) is for fixed-size SlotPubSubRing; use read_bytes_until");
      return sub_.pop_until_fixed_raw(&out, static_cast<uint32_t>(sizeof(T)), deadline, out_dropped);
    }

    ReadResult try_read_bytes(void* dst, size_t max_bytes) noexcept {
      static_assert(VarLen && sizeof(T) == 1u, "try_read_bytes requires SlotPubSubRing<Byte, true>");
      return sub_.try_read_var_raw(dst, max_bytes);
    }

    ReadResult try_read_latest_bytes(void* dst, size_t max_bytes) noexcept {
      static_assert(VarLen && sizeof(T) == 1u, "try_read_latest_bytes requires SlotPubSubRing<Byte, true>");
      return sub_.try_read_latest_var_raw(dst, max_bytes);
    }

    ReadResult read_bytes(void* dst, size_t max_bytes) noexcept {
      static_assert(VarLen && sizeof(T) == 1u, "read_bytes requires SlotPubSubRing<Byte, true>");
      return sub_.read_var_raw(dst, max_bytes);
    }

    ReadResult read_bytes_for(void* dst, size_t max_bytes, std::chrono::nanoseconds timeout) noexcept {
      static_assert(VarLen && sizeof(T) == 1u, "read_bytes_for requires SlotPubSubRing<Byte, true>");
      return sub_.read_var_for_raw(dst, max_bytes, timeout);
    }

    ReadResult read_bytes_until(void* dst, size_t max_bytes,
                                std::chrono::steady_clock::time_point deadline) noexcept {
      static_assert(VarLen && sizeof(T) == 1u, "read_bytes_until requires SlotPubSubRing<Byte, true>");
      return sub_.read_var_until_raw(dst, max_bytes, deadline);
    }

   private:
    detail::SlotPubSubSubscriberCore sub_;
  };

  // ---------------------------------------------------------------------------
  // Factory & Lifecycle
  // ---------------------------------------------------------------------------
  static constexpr size_t StaticRequiredBytes(size_t capacity, size_t granule_bytes = 32u) noexcept {
    const size_t min_slots = capacity < 2u ? size_t{2} : capacity;
    const uint32_t slot_count = core::RoundUpPowOfTwo(static_cast<uint32_t>(min_slots));
    const size_t eff_align =
        (alignof(T) > sizeof(std::atomic<uint32_t>)) ? alignof(T) : sizeof(std::atomic<uint32_t>);
    const size_t raw_granule = VarLen ? (granule_bytes < 8u ? size_t{8} : granule_bytes)
                                      : (sizeof(T) < 4u ? size_t{4} : sizeof(T));
    const size_t eff_granule = (raw_granule + (eff_align - 1u)) & ~(eff_align - 1u);
    const size_t ver_bytes = static_cast<size_t>(slot_count) * sizeof(std::atomic<uint32_t>);
    const size_t data_off = (ver_bytes + (eff_align - 1u)) & ~(eff_align - 1u);
    return data_off + static_cast<size_t>(slot_count) * eff_granule;
  }

  static size_t RequiredBufferBytes(const SlotPubSubOptions& options = SlotPubSubOptions{}) {
    return detail::SlotPubSubRingCore::ComputeLayout(options, static_cast<uint32_t>(sizeof(T)),
                                                     static_cast<uint32_t>(alignof(T)), VarLen)
        .total_bytes;
  }

  using SharedPublisher = SharedHandle<SlotPubSubRing, Publisher>;
  using SharedSubscriber = SharedHandle<SlotPubSubRing, Subscriber>;

  static std::shared_ptr<SlotPubSubRing> Create(const SlotPubSubOptions& options = SlotPubSubOptions{}) {
    return std::shared_ptr<SlotPubSubRing>(new SlotPubSubRing(options));
  }

  explicit SlotPubSubRing(const SlotPubSubOptions& options = SlotPubSubOptions{})
      : core_(options, static_cast<uint32_t>(sizeof(T)), static_cast<uint32_t>(alignof(T)), VarLen) {}

  ~SlotPubSubRing() noexcept = default;
  SlotPubSubRing(const SlotPubSubRing&) = delete;
  SlotPubSubRing& operator=(const SlotPubSubRing&) = delete;

  void close() noexcept { core_.close(); }
  bool is_closed() const noexcept { return core_.is_closed(); }
  size_t capacity() const noexcept { return core_.slot_count(); }
  size_t granule_bytes() const noexcept { return core_.granule_size(); }
  size_t max_frame_bytes() const noexcept { return core_.max_var_payload_bytes(); }
  QueueStats stats() const noexcept { return core_.stats(); }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { core_.set_notify_hooks(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return core_.notify_hooks(); }
  void notify_subscribers() noexcept { core_.notify_subscribers(); }
  void notify_consumers() noexcept { core_.notify_subscribers(); }
  void notify() noexcept { core_.notify_subscribers(); }

 private:
  ZERORING_TEST_HOOK_FRIEND

  detail::SlotPubSubRingCore core_;
};

using ByteSlotPubSubRing = SlotPubSubRing<std::byte, true>;

}  // namespace zeroring

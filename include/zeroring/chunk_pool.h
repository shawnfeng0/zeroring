#pragma once

#include <stddef.h>

#include <algorithm>
#include <atomic>
#include <cassert>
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

#include "core/math.h"
#include "core/notify_hooks.h"
#include "core/shared_handle.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"

namespace zeroring {

/**
 * @brief Trivially-copyable 8-byte weak descriptor for a pooled chunk.
 *
 * Safe to transmit through Seqlock / overwrite rings (`PubSubRing<ChunkToken>`).
 * Readers upgrade a `ChunkToken` into a pinned RAII `SharedChunk<T>` via
 * `ChunkPool<T>::try_acquire_shared(token)`, which validates `generation` and
 * atomically increments `refcount` only if non-zero (`inc_not_zero`).
 */
struct ChunkToken {
  static constexpr uint32_t kInvalidIndex = 0xFFFFu;

  uint32_t index{kInvalidIndex};
  uint32_t generation{0};

  constexpr bool valid() const noexcept { return index != kInvalidIndex; }
  explicit constexpr operator bool() const noexcept { return valid(); }
};
static_assert(sizeof(ChunkToken) == 8 && std::is_trivially_copyable_v<ChunkToken>,
              "ChunkToken must be an 8-byte trivially copyable POD");

struct ChunkPoolOptions {
  size_t chunk_count{64};       // Number of chunks in pool (1 .. 65534)
  size_t chunk_elements{1};     // Elements of T per chunk (e.g. 65536 for 64 KiB byte chunks, or 1 for LargeStruct)
  size_t payload_alignment{0};  // 0 uses max(kCacheLineSize, alignof(T))
  MemoryResource* memory{DefaultMemoryResource()};
  void* external_buffer{nullptr};
  size_t external_bytes{0};
};

// Options for zeroring::ZeroCopyBroadcast<T>.
struct ZeroCopyBroadcastOptions {
  size_t ring_capacity{16};     // History depth retained in the ring (power of 2)
  size_t extra_chunks{16};      // Headroom chunks for active writers + slow pinned readers
  size_t chunk_elements{4096};  // Elements of T per chunk
  size_t payload_alignment{0};
  WaitStrategy wait_strategy{WaitStrategy::kPark};
#if ZERORING_SINGLE_CORE
  size_t spin_limit{0};
#else
  size_t spin_limit{16};
#endif
  std::chrono::nanoseconds park_duration{std::chrono::microseconds(50)};
  bool enable_notify{true};
  const NotifyHooks* notify_hooks{nullptr};
  MemoryResource* memory{DefaultMemoryResource()};
  void* external_buffer{nullptr};
  size_t external_bytes{0};
};

namespace detail {

using ChunkDestroyRangeFn = void (*)(void* ptr, size_t n) noexcept;

template <typename T>
inline void ChunkDestroyRangeVoid(void* ptr, size_t n) noexcept {
  DestroyRange(static_cast<T*>(ptr), n);
}

struct ZERORING_CACHELINE_ALIGN ChunkHeader {
  static constexpr uint16_t kInvalidIdx16 = 0xFFFFu;

  std::atomic<uint32_t> refcount{0};
  std::atomic<uint32_t> generation{0};
  std::atomic<uint32_t> next_free{kInvalidIdx16};
  std::atomic<uint32_t> used_elements{0};
};

/**
 * @brief Non-template type-erased lock-free reference-counted chunk pool core.
 */
class ChunkPoolCore {
 public:
  static constexpr uint16_t kInvalidIdx16 = ChunkHeader::kInvalidIdx16;
  static constexpr size_t kMaxChunks = 65534u;

  struct Layout {
    uint32_t chunk_count;
    size_t chunk_elements;
    size_t payload_align;
    size_t headers_bytes;
    size_t payload_offset;
    size_t chunk_stride;
    size_t total_bytes;
  };

  ZERORING_NOINLINE static Layout ComputeLayout(const ChunkPoolOptions& opt, size_t elem_size, size_t elem_align) {
    if (opt.chunk_count == 0u || opt.chunk_count > kMaxChunks) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ChunkPool chunk_count must be in [1, 65534]");
    }
    const size_t elems = opt.chunk_elements == 0u ? size_t{1} : opt.chunk_elements;
    if (elems > static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ChunkPool chunk_elements exceeds uint32_t max");
    }
    const size_t min_align = elem_align > kCacheLineSize ? elem_align : kCacheLineSize;
    size_t palign = opt.payload_alignment == 0u ? min_align : opt.payload_alignment;
    if (!core::IsPowerOfTwo(palign)) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ChunkPool payload_alignment must be power of two");
    }
    if (palign < elem_align) palign = elem_align;

    const uint32_t count = static_cast<uint32_t>(opt.chunk_count);
    const size_t hdr_bytes = core::CheckedSizeMul(sizeof(ChunkHeader), count, "zeroring::ChunkPool headers overflow");
    const size_t pay_off = core::CheckedAlignUp(hdr_bytes, palign, "zeroring::ChunkPool payload offset overflow");
    if (pay_off > static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ChunkPool payload_offset exceeds uint32_t max");
    }
    const size_t raw_chunk = core::CheckedSizeMul(elem_size, elems, "zeroring::ChunkPool chunk size overflow");
    const size_t stride = core::CheckedAlignUp(raw_chunk, palign, "zeroring::ChunkPool chunk stride overflow");
    const size_t all_payloads = core::CheckedSizeMul(stride, count, "zeroring::ChunkPool total payload overflow");
    const size_t arena_align = std::max<size_t>(alignof(ChunkHeader), palign);
    const size_t align_slack = arena_align > alignof(max_align_t) ? (arena_align - alignof(max_align_t)) : 0u;
    const size_t raw_total = core::CheckedSizeAdd(pay_off, all_payloads, "zeroring::ChunkPool total arena overflow");
    const size_t total = core::CheckedSizeAdd(raw_total, align_slack, "zeroring::ChunkPool aligned total overflow");
    return Layout{count, elems, arena_align, hdr_bytes, pay_off, stride, total};
  }

  ZERORING_NOINLINE ChunkPoolCore(const ChunkPoolOptions& options, size_t elem_size, size_t elem_align,
                                  ChunkDestroyRangeFn destroy_fn)
      : ChunkPoolCore(options, ComputeLayout(options, elem_size, elem_align), destroy_fn) {}

  ZERORING_NOINLINE ~ChunkPoolCore() noexcept {
    for (uint32_t i = 0u; i < chunk_count_; ++i) {
      ChunkHeader& hdr = headers_[i];
      if (destroy_fn_ != nullptr && hdr.refcount.load(std::memory_order_relaxed) > 0u) {
        const uint32_t used = hdr.used_elements.load(std::memory_order_relaxed);
        destroy_fn_(chunk_payload_raw(static_cast<uint16_t>(i)), used);
      }
      hdr.~ChunkHeader();
    }
  }

  ChunkPoolCore(const ChunkPoolCore&) = delete;
  ChunkPoolCore& operator=(const ChunkPoolCore&) = delete;

  size_t chunk_count() const noexcept { return chunk_count_; }
  size_t chunk_elements() const noexcept { return chunk_elements_; }
  size_t chunk_bytes() const noexcept { return chunk_stride_; }
  size_t available_chunks() const noexcept { return free_count_.load(std::memory_order_acquire); }

  ChunkHeader& header_at(uint16_t idx) noexcept { return headers_[idx]; }
  const ChunkHeader& header_at(uint16_t idx) const noexcept { return headers_[idx]; }

  void* chunk_payload_raw(uint16_t idx) noexcept {
    return reinterpret_cast<std::byte*>(headers_) + payload_offset_ + static_cast<size_t>(idx) * chunk_stride_;
  }
  const void* chunk_payload_raw(uint16_t idx) const noexcept {
    return reinterpret_cast<const std::byte*>(headers_) + payload_offset_ + static_cast<size_t>(idx) * chunk_stride_;
  }

  ZERORING_NOINLINE uint16_t allocate_raw() noexcept {
    uint32_t head = free_head_.load(std::memory_order_acquire);
    while (true) {
      const uint16_t idx = static_cast<uint16_t>(head & 0xFFFFu);
      if (ZERORING_UNLIKELY(idx == kInvalidIdx16)) {
        return kInvalidIdx16;
      }
      const uint16_t tag = static_cast<uint16_t>(head >> 16u);
      const uint16_t next = static_cast<uint16_t>(headers_[idx].next_free.load(std::memory_order_relaxed));
      const uint32_t desired = (static_cast<uint32_t>(static_cast<uint16_t>(tag + 1u)) << 16u) | next;

      if (ZERORING_LIKELY(
              free_head_.compare_exchange_weak(head, desired, std::memory_order_acq_rel, std::memory_order_acquire))) {
        ChunkHeader& hdr = headers_[idx];
        hdr.used_elements.store(0u, std::memory_order_relaxed);
        (void)hdr.generation.fetch_add(1u, std::memory_order_relaxed);
        hdr.refcount.store(1u, std::memory_order_release);
        free_count_.fetch_sub(1u, std::memory_order_relaxed);
        return idx;
      }
    }
  }

  ZERORING_NOINLINE bool try_acquire_shared_raw(ChunkToken tok, uint16_t& out_idx) noexcept {
    if (ZERORING_UNLIKELY(!tok.valid() || tok.index >= chunk_count_)) {
      return false;
    }
    const uint16_t idx = static_cast<uint16_t>(tok.index);
    ChunkHeader& hdr = headers_[idx];

    if (hdr.generation.load(std::memory_order_acquire) != tok.generation) {
      return false;
    }
    if (!AtomicIncIfPositive(hdr.refcount)) {
      return false;
    }
    if (ZERORING_LIKELY(hdr.generation.load(std::memory_order_acquire) == tok.generation)) {
      out_idx = idx;
      return true;
    }
    release_ref(idx);
    return false;
  }

  ZERORING_NOINLINE uint32_t freeze_lease_raw(uint16_t idx, uint32_t used) noexcept {
    ChunkHeader& hdr = headers_[idx];
    hdr.used_elements.store(used, std::memory_order_release);
    return hdr.generation.load(std::memory_order_relaxed);
  }

  ZERORING_NOINLINE void cancel_lease_raw(uint16_t idx, uint32_t used) noexcept {
    headers_[idx].used_elements.store(used, std::memory_order_relaxed);
    release_ref(idx);
  }

  void add_ref(uint16_t idx) noexcept { headers_[idx].refcount.fetch_add(1u, std::memory_order_relaxed); }

  ZERORING_NOINLINE void release_ref(uint16_t idx) noexcept {
    ChunkHeader& hdr = headers_[idx];
    if (hdr.refcount.fetch_sub(1u, std::memory_order_acq_rel) != 1u) {
      return;
    }
    if (destroy_fn_ != nullptr) {
      const uint32_t used = hdr.used_elements.load(std::memory_order_relaxed);
      destroy_fn_(chunk_payload_raw(idx), used);
    }
    hdr.used_elements.store(0u, std::memory_order_relaxed);
    hdr.generation.fetch_add(1u, std::memory_order_release);

    uint32_t head = free_head_.load(std::memory_order_acquire);
    while (true) {
      const uint16_t old_idx = static_cast<uint16_t>(head & 0xFFFFu);
      const uint16_t tag = static_cast<uint16_t>(head >> 16u);
      hdr.next_free.store(old_idx, std::memory_order_relaxed);
      const uint32_t desired = (static_cast<uint32_t>(static_cast<uint16_t>(tag + 1u)) << 16u) | idx;
      if (ZERORING_LIKELY(
              free_head_.compare_exchange_weak(head, desired, std::memory_order_acq_rel, std::memory_order_acquire))) {
        free_count_.fetch_add(1u, std::memory_order_relaxed);
        return;
      }
    }
  }

 private:
  ZERORING_TEST_HOOK_FRIEND

  ChunkPoolCore(const ChunkPoolOptions& options, const Layout& lay, ChunkDestroyRangeFn destroy_fn)
      : chunk_count_(lay.chunk_count),
        chunk_elements_(static_cast<uint32_t>(lay.chunk_elements)),
        payload_offset_(static_cast<uint32_t>(lay.payload_offset)),
        chunk_stride_(lay.chunk_stride),
        destroy_fn_(destroy_fn),
        arena_(options.memory, lay.total_bytes, alignof(max_align_t), options.external_buffer, options.external_bytes),
        headers_(reinterpret_cast<ChunkHeader*>(core::AlignUpPtr(arena_.data(), lay.payload_align))),
        free_count_(lay.chunk_count) {
    for (uint32_t i = 0u; i < chunk_count_; ++i) {
      auto* h = ::new (static_cast<void*>(headers_ + i)) ChunkHeader();
      const uint32_t next = (i + 1u < chunk_count_) ? (i + 1u) : static_cast<uint32_t>(kInvalidIdx16);
      h->next_free.store(next, std::memory_order_relaxed);
    }
    free_head_.store(0u, std::memory_order_release);
  }

  const uint32_t chunk_count_;
  const uint32_t chunk_elements_;
  const uint32_t payload_offset_;
  const size_t chunk_stride_;
  const ChunkDestroyRangeFn destroy_fn_;

  ArenaBuffer arena_;
  ChunkHeader* const headers_;

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> free_head_{kInvalidIdx16};
  std::atomic<uint32_t> free_count_{0};
};

class RawSharedChunk {
 public:
  static constexpr uint16_t kInvalidIdx16 = ChunkPoolCore::kInvalidIdx16;

  RawSharedChunk() noexcept = default;
  RawSharedChunk(ChunkPoolCore* pool, uint16_t idx, uint32_t gen) noexcept
      : pool_(pool), index_(idx), generation_(gen) {}

  RawSharedChunk(const RawSharedChunk& other) noexcept
      : pool_(other.pool_), index_(other.index_), generation_(other.generation_) {
    if (pool_ != nullptr) {
      pool_->add_ref(index_);
    }
  }

  RawSharedChunk& operator=(const RawSharedChunk& other) noexcept {
    if (this != &other) {
      reset();
      pool_ = other.pool_;
      index_ = other.index_;
      generation_ = other.generation_;
      if (pool_ != nullptr) {
        pool_->add_ref(index_);
      }
    }
    return *this;
  }

  RawSharedChunk(RawSharedChunk&& other) noexcept
      : pool_(other.pool_), index_(other.index_), generation_(other.generation_) {
    other.pool_ = nullptr;
    other.index_ = kInvalidIdx16;
    other.generation_ = 0u;
  }

  RawSharedChunk& operator=(RawSharedChunk&& other) noexcept {
    if (this != &other) {
      reset();
      pool_ = other.pool_;
      index_ = other.index_;
      generation_ = other.generation_;
      other.pool_ = nullptr;
      other.index_ = kInvalidIdx16;
      other.generation_ = 0u;
    }
    return *this;
  }

  ~RawSharedChunk() noexcept { reset(); }

  explicit operator bool() const noexcept { return pool_ != nullptr; }
  ChunkPoolCore* pool() const noexcept { return pool_; }
  uint16_t index() const noexcept { return index_; }
  uint32_t generation() const noexcept { return generation_; }

  const void* data_raw() const noexcept { return pool_ != nullptr ? pool_->chunk_payload_raw(index_) : nullptr; }
  size_t size() const noexcept {
    return pool_ != nullptr ? pool_->header_at(index_).used_elements.load(std::memory_order_acquire) : 0u;
  }
  uint32_t use_count() const noexcept {
    return pool_ != nullptr ? pool_->header_at(index_).refcount.load(std::memory_order_acquire) : 0u;
  }
  ChunkToken token() const noexcept {
    return pool_ != nullptr ? ChunkToken{index_, generation_} : ChunkToken{};
  }
  bool belongs_to(const ChunkPoolCore& pool) const noexcept { return pool_ == &pool; }

  void reset() noexcept {
    if (pool_ == nullptr) return;
    ChunkPoolCore* p = pool_;
    const uint16_t idx = index_;
    pool_ = nullptr;
    index_ = kInvalidIdx16;
    generation_ = 0u;
    p->release_ref(idx);
  }

 private:
  ChunkPoolCore* pool_{nullptr};
  uint16_t index_{kInvalidIdx16};
  uint32_t generation_{0};
};

struct ZERORING_CACHELINE_ALIGN ZeroCopyBroadcastSlot {
  std::atomic<uint32_t> busy{0};
  std::atomic<uint32_t> seq{0xFFFFFFFFu};
  std::atomic<uint32_t> tok_idx{ChunkToken::kInvalidIndex};
  std::atomic<uint32_t> tok_gen{0};
  RawSharedChunk retained{};
  bool published{false};
};

/**
 * @brief Non-template type-erased ZeroCopyBroadcast engine.
 */
class ZeroCopyBroadcastCore {
 public:
  using Slot = ZeroCopyBroadcastSlot;

  struct Layout {
    uint32_t ring_cap;
    size_t slots_bytes;
    size_t pool_offset;
    size_t pool_bytes;
    size_t arena_align;
    size_t total_bytes;
  };

  struct ExternalSlices {
    void* slots_ptr{nullptr};
    size_t slots_bytes{0};
    void* pool_ptr{nullptr};
    size_t pool_bytes{0};
  };

  static ChunkPoolOptions MakePoolOptions(const ZeroCopyBroadcastOptions& opt, uint32_t rcap, void* ext_buf,
                                          size_t ext_bytes) {
    ChunkPoolOptions po;
    po.chunk_count = static_cast<size_t>(rcap) + std::max<size_t>(2, opt.extra_chunks);
    po.chunk_elements = opt.chunk_elements;
    po.payload_alignment = opt.payload_alignment;
    po.memory = opt.memory;
    po.external_buffer = ext_buf;
    po.external_bytes = ext_bytes;
    return po;
  }

  ZERORING_NOINLINE static Layout ComputeLayout(const ZeroCopyBroadcastOptions& opt, size_t elem_size,
                                                size_t elem_align) {
    const uint32_t rcap = core::CheckedRoundUpPowOfTwo(std::max<size_t>(2, opt.ring_capacity), uint32_t{1} << 15,
                                                       "ZeroCopyBroadcast ring_capacity too large");
    const size_t slots_bytes = core::CheckedSizeMul(sizeof(Slot), rcap, "ZeroCopyBroadcast slots overflow");
    const size_t pool_offset =
        core::CheckedAlignUp(slots_bytes, alignof(max_align_t), "ZeroCopyBroadcast pool offset overflow");
    const size_t pool_bytes =
        ChunkPoolCore::ComputeLayout(MakePoolOptions(opt, rcap, nullptr, 0u), elem_size, elem_align).total_bytes;
    const size_t arena_align = alignof(Slot) > alignof(max_align_t) ? alignof(Slot) : alignof(max_align_t);
    const size_t align_slack = arena_align > alignof(max_align_t) ? (arena_align - alignof(max_align_t)) : 0u;
    const size_t raw_total = core::CheckedSizeAdd(pool_offset, pool_bytes, "ZeroCopyBroadcast total bytes overflow");
    const size_t total = core::CheckedSizeAdd(raw_total, align_slack, "ZeroCopyBroadcast aligned total overflow");
    return Layout{rcap, slots_bytes, pool_offset, pool_bytes, arena_align, total};
  }

  ZERORING_NOINLINE static ExternalSlices SliceExternal(const ZeroCopyBroadcastOptions& opt, const Layout& lay) {
    if (opt.external_buffer == nullptr) {
      return {};
    }
    void* p = opt.external_buffer;
    size_t space = opt.external_bytes;
    const size_t need = lay.pool_offset + lay.pool_bytes;
    if (std::align(lay.arena_align, need, p, space) == nullptr) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ZeroCopyBroadcast external buffer too small or misaligned");
    }
    auto* base = static_cast<std::byte*>(p);
    return ExternalSlices{base, lay.slots_bytes, base + lay.pool_offset, lay.pool_bytes};
  }

  ZERORING_NOINLINE ZeroCopyBroadcastCore(const ZeroCopyBroadcastOptions& opt, const Layout& lay,
                                          const ExternalSlices& ext, ChunkPoolCore* pool)
      : ring_cap_(lay.ring_cap),
        pool_(pool),
        slots_arena_(opt.memory, lay.slots_bytes, alignof(Slot), ext.slots_ptr, ext.slots_bytes),
        notify_(opt.notify_hooks) {
    Slot* const s = slots();
    for (uint32_t i = 0u; i < ring_cap_; ++i) {
      ::new (static_cast<void*>(s + i)) Slot();
    }
  }

  ZERORING_NOINLINE ~ZeroCopyBroadcastCore() noexcept {
    Slot* const s = slots();
    for (uint32_t i = 0u; i < ring_cap_; ++i) {
      s[i].~Slot();
    }
  }

  ZeroCopyBroadcastCore(const ZeroCopyBroadcastCore&) = delete;
  ZeroCopyBroadcastCore& operator=(const ZeroCopyBroadcastCore&) = delete;

  ZERORING_NOINLINE bool publish_shared_raw(RawSharedChunk sc) noexcept {
    if (!sc || !sc.belongs_to(*pool_) || ZERORING_UNLIKELY(closed_.load(std::memory_order_acquire))) {
      return false;
    }

    const uint32_t seq = claim_seq_.fetch_add(1u, std::memory_order_acq_rel);
    Slot& slot = slots()[seq & ring_mask()];

    uint32_t busy_spins = 0u;
    while (slot.busy.exchange(1u, std::memory_order_acquire) != 0u) {
      SpinBackoffStep(busy_spins);
    }

    const uint32_t cur_seq = slot.seq.load(std::memory_order_relaxed);
    if (ZERORING_UNLIKELY(slot.published && (cur_seq == seq || core::IsPosBehind(seq, cur_seq)))) {
      slot.busy.store(0u, std::memory_order_release);
    } else {
      slot.seq.store(seq ^ 0x80000000u, std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_release);
      const ChunkToken tok = sc.token();
      slot.retained = std::move(sc);
      slot.tok_idx.store(tok.index, std::memory_order_relaxed);
      slot.tok_gen.store(tok.generation, std::memory_order_release);
      slot.published = true;
      slot.seq.store(seq, std::memory_order_release);
      slot.busy.store(0u, std::memory_order_release);
    }

    const uint32_t next_pub = seq + 1u;
    uint32_t expected = seq;
    uint32_t pub_spins = 0u;
    while (!pub_seq_.compare_exchange_weak(expected, next_pub, std::memory_order_release, std::memory_order_relaxed)) {
      if (core::IsPassed(next_pub, expected)) break;
      expected = seq;
      SpinBackoffStep(pub_spins);
    }
    if (ZERORING_UNLIKELY(expected == seq && ((seq ^ next_pub) & 0x80000000u) != 0u)) {
      pub_half_epochs_.fetch_add(1u, std::memory_order_acq_rel);
    }
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_data();
    }
    return true;
  }

  ZERORING_NOINLINE void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed) {
      notify_.notify_data();
    }
  }

  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }
  void set_notify_hooks(const NotifyHooks* hooks) noexcept { notify_.set(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return notify_.get(); }
  void notify_subscribers() noexcept { notify_.notify_data(); }

  ZERORING_NOINLINE uint64_t load_pub_seq_64() const noexcept {
    for (;;) {
      const uint32_t h1 = pub_half_epochs_.load(std::memory_order_acquire);
      const uint32_t u = pub_seq_.load(std::memory_order_acquire);
      const uint32_t h2 = pub_half_epochs_.load(std::memory_order_acquire);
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

  ZERORING_NOINLINE uint64_t init_subscriber_cursor(SubscribeStart start) const noexcept {
    const uint64_t head = load_pub_seq_64();
    if (start == SubscribeStart::kTail) return head;
    if (start == SubscribeStart::kLatestSample) return (head > 0u) ? (head - 1u) : 0u;
    return (head > ring_cap_) ? (head - ring_cap_) : 0u;
  }

  ZERORING_NOINLINE RawSharedChunk try_read_raw(uint64_t& next_seq, uint64_t& dropped,
                                                uint64_t* out_dropped) noexcept {
    uint64_t local_dropped = 0u;
    while (true) {
      const uint64_t head = load_pub_seq_64();
      if (next_seq >= head) {
        dropped += local_dropped;
        if (out_dropped != nullptr) *out_dropped = local_dropped;
        return RawSharedChunk{};
      }
      const uint64_t behind = head - next_seq;
      if (behind > ring_cap_) {
        const uint64_t jump = behind - ring_cap_;
        local_dropped += jump;
        next_seq += jump;
      }
      const uint32_t seq32 = static_cast<uint32_t>(next_seq);
      const Slot& slot = slots()[seq32 & ring_mask()];
      const uint32_t s_seq = slot.seq.load(std::memory_order_acquire);
      if (s_seq != seq32) {
        ++local_dropped;
        ++next_seq;
        continue;
      }
      const uint32_t g = slot.tok_gen.load(std::memory_order_acquire);
      const uint32_t i = slot.tok_idx.load(std::memory_order_relaxed);
      const ChunkToken tok{i, g};
      uint16_t idx = ChunkPoolCore::kInvalidIdx16;
      if (!pool_->try_acquire_shared_raw(tok, idx)) {
        ++local_dropped;
        ++next_seq;
        continue;
      }
      RawSharedChunk shared(pool_, idx, tok.generation);
      std::atomic_thread_fence(std::memory_order_acquire);
      if (slot.seq.load(std::memory_order_acquire) != seq32) {
        shared.reset();
        ++local_dropped;
        ++next_seq;
        continue;
      }
      ++next_seq;
      dropped += local_dropped;
      if (out_dropped != nullptr) *out_dropped = local_dropped;
      return shared;
    }
  }

  ZERORING_NOINLINE RawSharedChunk read_for_raw(uint64_t& next_seq, uint64_t& dropped,
                                                std::chrono::nanoseconds timeout, uint64_t* out_dropped) noexcept {
    uint64_t total_dropped = 0u;
    auto res = notify_.template wait_data_for<RawSharedChunk>(
        timeout,
        [&]() noexcept {
          uint64_t d = 0u;
          auto sc = try_read_raw(next_seq, dropped, &d);
          total_dropped += d;
          return sc;
        },
        [&]() noexcept { return is_closed() && !(next_seq < load_pub_seq_64()); });
    if (out_dropped != nullptr) *out_dropped = total_dropped;
    return res;
  }

  ZERORING_NOINLINE RawSharedChunk read_until_raw(uint64_t& next_seq, uint64_t& dropped,
                                                  std::chrono::steady_clock::time_point deadline,
                                                  uint64_t* out_dropped) noexcept {
    uint64_t total_dropped = 0u;
    auto res = notify_.template wait_data_until<RawSharedChunk>(
        deadline,
        [&]() noexcept {
          uint64_t d = 0u;
          auto sc = try_read_raw(next_seq, dropped, &d);
          total_dropped += d;
          return sc;
        },
        [&]() noexcept { return is_closed() && !(next_seq < load_pub_seq_64()); });
    if (out_dropped != nullptr) *out_dropped = total_dropped;
    return res;
  }

  ZERORING_NOINLINE RawSharedChunk read_raw(uint64_t& next_seq, uint64_t& dropped, uint64_t* out_dropped) noexcept {
    uint64_t total_dropped = 0u;
    auto res = notify_.template wait_data_forever<RawSharedChunk>(
        [&]() noexcept {
          uint64_t d = 0u;
          auto sc = try_read_raw(next_seq, dropped, &d);
          total_dropped += d;
          return sc;
        },
        [&]() noexcept { return is_closed() && !(next_seq < load_pub_seq_64()); });
    if (out_dropped != nullptr) *out_dropped = total_dropped;
    return res;
  }

 private:
  ZERORING_TEST_HOOK_FRIEND

  uint32_t ring_mask() const noexcept { return ring_cap_ - 1u; }
  Slot* slots() noexcept { return reinterpret_cast<Slot*>(slots_arena_.data()); }
  const Slot* slots() const noexcept { return reinterpret_cast<const Slot*>(slots_arena_.data()); }

  const uint32_t ring_cap_;
  std::atomic<bool> closed_{false};
  ChunkPoolCore* const pool_;
  ArenaBuffer slots_arena_;
  NotifyHookHelper notify_{};

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> claim_seq_{0};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> pub_seq_{0};
  std::atomic<uint32_t> pub_half_epochs_{0};
};

}  // namespace detail

/**
 * @brief Lock-free reference-counted zero-copy chunk pool (thin typed shell over `detail::ChunkPoolCore`).
 */
template <typename T = std::byte>
class ChunkPool {
 public:
  static_assert(std::is_destructible_v<T>, "zeroring::ChunkPool<T> requires destructible T");

  using value_type = T;
  using Options = ChunkPoolOptions;

  static constexpr uint16_t kInvalidIdx16 = detail::ChunkPoolCore::kInvalidIdx16;
  static constexpr size_t kMaxChunks = detail::ChunkPoolCore::kMaxChunks;

 private:
  static constexpr detail::ChunkDestroyRangeFn DestroyFn() noexcept {
    if constexpr (std::is_trivially_destructible_v<T>) {
      return nullptr;
    } else {
      return &detail::ChunkDestroyRangeVoid<T>;
    }
  }

 public:
  class SharedChunk;

  class ZERORING_NODISCARD ChunkLease {
   public:
    ChunkLease() noexcept = default;
    ChunkLease(const ChunkLease&) = delete;
    ChunkLease& operator=(const ChunkLease&) = delete;

    ChunkLease(ChunkLease&& other) noexcept
        : pool_(other.pool_), index_(other.index_), constructed_(other.constructed_) {
      other.pool_ = nullptr;
      other.index_ = kInvalidIdx16;
      other.constructed_ = 0u;
    }

    ChunkLease& operator=(ChunkLease&& other) noexcept {
      if (this != &other) {
        reset();
        pool_ = other.pool_;
        index_ = other.index_;
        constructed_ = other.constructed_;
        other.pool_ = nullptr;
        other.index_ = kInvalidIdx16;
        other.constructed_ = 0u;
      }
      return *this;
    }

    ~ChunkLease() noexcept { reset(); }

    explicit operator bool() const noexcept { return pool_ != nullptr; }
    size_t capacity() const noexcept { return pool_ != nullptr ? pool_->chunk_elements() : 0u; }
    size_t size() const noexcept { return constructed_; }

    T* data() noexcept { return pool_ != nullptr ? static_cast<T*>(pool_->chunk_payload_raw(index_)) : nullptr; }
    const T* data() const noexcept {
      return pool_ != nullptr ? static_cast<const T*>(pool_->chunk_payload_raw(index_)) : nullptr;
    }

    RawBytes raw_bytes() noexcept {
      if (pool_ == nullptr) return {};
      return RawBytes{static_cast<std::byte*>(pool_->chunk_payload_raw(index_)), pool_->chunk_elements() * sizeof(T)};
    }

    T* begin() noexcept { return data(); }
    T* end() noexcept { return pool_ != nullptr ? (data() + constructed_) : nullptr; }
    const T* begin() const noexcept { return data(); }
    const T* end() const noexcept { return pool_ != nullptr ? (data() + constructed_) : nullptr; }
#if ZERORING_HAS_SPAN
    std::span<T> span() noexcept { return {begin(), constructed_}; }
    std::span<const T> span() const noexcept { return {begin(), constructed_}; }
#endif

    void set_size(size_t count) noexcept {
      static_assert(std::is_trivially_copyable_v<T>,
                    "ChunkLease::set_size requires trivially copyable T (use emplace_back for non-trivial T)");
      if (pool_ == nullptr) return;
      constructed_ = std::min<size_t>(count, pool_->chunk_elements());
    }

    template <typename... Args>
    T& emplace_back(Args&&... args) {
      if (ZERORING_UNLIKELY(pool_ == nullptr)) {
        ZERORING_THROW(std::runtime_error, "zeroring::ChunkPool::ChunkLease is empty");
      }
      if (ZERORING_UNLIKELY(constructed_ >= pool_->chunk_elements())) {
        ZERORING_THROW(std::out_of_range, "zeroring::ChunkPool::ChunkLease capacity exceeded");
      }
      T* ptr = data() + constructed_;
      T& ref = detail::ConstructAt(ptr, std::forward<Args>(args)...);
      ++constructed_;
      return ref;
    }

    SharedChunk share() && noexcept {
      if (pool_ == nullptr) return SharedChunk{};
      detail::ChunkPoolCore* p = pool_;
      const uint16_t idx = index_;
      const uint32_t used = static_cast<uint32_t>(constructed_);
      pool_ = nullptr;
      index_ = kInvalidIdx16;
      constructed_ = 0u;
      const uint32_t gen = p->freeze_lease_raw(idx, used);
      return SharedChunk(detail::RawSharedChunk(p, idx, gen));
    }

    bool belongs_to(const ChunkPool& pool) const noexcept { return pool_ == &pool.core_; }

    void reset() noexcept {
      if (pool_ == nullptr) return;
      detail::ChunkPoolCore* p = pool_;
      const uint16_t idx = index_;
      const uint32_t n = static_cast<uint32_t>(constructed_);
      pool_ = nullptr;
      index_ = kInvalidIdx16;
      constructed_ = 0u;
      p->cancel_lease_raw(idx, n);
    }

   private:
    friend class ChunkPool;

    ChunkLease(detail::ChunkPoolCore* pool, uint16_t index) noexcept : pool_(pool), index_(index), constructed_(0u) {}

    detail::ChunkPoolCore* pool_{nullptr};
    uint16_t index_{kInvalidIdx16};
    size_t constructed_{0};
  };

  class ZERORING_NODISCARD SharedChunk {
   public:
    SharedChunk() noexcept = default;
    SharedChunk(const SharedChunk&) noexcept = default;
    SharedChunk& operator=(const SharedChunk&) noexcept = default;
    SharedChunk(SharedChunk&&) noexcept = default;
    SharedChunk& operator=(SharedChunk&&) noexcept = default;
    ~SharedChunk() noexcept = default;

    explicit operator bool() const noexcept { return static_cast<bool>(raw_); }
    const T* data() const noexcept { return static_cast<const T*>(raw_.data_raw()); }
    size_t size() const noexcept { return raw_.size(); }
    bool empty() const noexcept { return raw_.size() == 0u; }
    const T* begin() const noexcept { return data(); }
    const T* end() const noexcept {
      const T* p = data();
      return p != nullptr ? (p + size()) : nullptr;
    }
    const T* cbegin() const noexcept { return begin(); }
    const T* cend() const noexcept { return end(); }
#if ZERORING_HAS_SPAN
    std::span<const T> span() const noexcept { return {data(), size()}; }
#endif
    const T& operator*() const noexcept { return *data(); }
    const T* operator->() const noexcept { return data(); }
    uint32_t use_count() const noexcept { return raw_.use_count(); }
    ChunkToken token() const noexcept { return raw_.token(); }
    bool belongs_to(const ChunkPool& pool) const noexcept { return raw_.belongs_to(pool.core_); }
    void reset() noexcept { raw_.reset(); }

   private:
    friend class ChunkPool;
    friend class ChunkLease;
    template <typename U>
    friend class ZeroCopyBroadcast;

    explicit SharedChunk(detail::RawSharedChunk raw) noexcept : raw_(std::move(raw)) {}
    detail::RawSharedChunk release_raw() && noexcept { return std::move(raw_); }

    detail::RawSharedChunk raw_;
  };

  static constexpr size_t StaticRequiredBytes(size_t chunk_count, size_t chunk_elements = 1,
                                              size_t payload_alignment = 0) noexcept {
    const size_t elems = chunk_elements == 0 ? size_t{1} : chunk_elements;
    const size_t min_align = alignof(T) > kCacheLineSize ? alignof(T) : kCacheLineSize;
    size_t palign = payload_alignment == 0 ? min_align : payload_alignment;
    if (palign < alignof(T)) palign = alignof(T);
    const size_t hdr_bytes = sizeof(detail::ChunkHeader) * chunk_count;
    const size_t pay_off = (hdr_bytes + (palign - 1u)) & ~(palign - 1u);
    const size_t raw_chunk = sizeof(T) * elems;
    const size_t stride = (raw_chunk + (palign - 1u)) & ~(palign - 1u);
    const size_t all_payloads = stride * chunk_count;
    const size_t arena_align = alignof(detail::ChunkHeader) > palign ? alignof(detail::ChunkHeader) : palign;
    const size_t align_slack = arena_align > alignof(max_align_t) ? (arena_align - alignof(max_align_t)) : 0u;
    return pay_off + all_payloads + align_slack;
  }

  static size_t RequiredBufferBytes(const ChunkPoolOptions& options = ChunkPoolOptions{}) {
    return detail::ChunkPoolCore::ComputeLayout(options, sizeof(T), alignof(T)).total_bytes;
  }

  static std::shared_ptr<ChunkPool> Create(const ChunkPoolOptions& options = ChunkPoolOptions{}) {
    return std::shared_ptr<ChunkPool>(new ChunkPool(options));
  }

  explicit ChunkPool(const ChunkPoolOptions& options = ChunkPoolOptions{})
      : core_(options, sizeof(T), alignof(T), DestroyFn()) {}

  ~ChunkPool() noexcept = default;
  ChunkPool(const ChunkPool&) = delete;
  ChunkPool& operator=(const ChunkPool&) = delete;

  ChunkLease allocate() noexcept {
    const uint16_t idx = core_.allocate_raw();
    return idx == kInvalidIdx16 ? ChunkLease{} : ChunkLease(&core_, idx);
  }

  SharedChunk try_acquire_shared(ChunkToken tok) noexcept {
    uint16_t idx = kInvalidIdx16;
    if (!core_.try_acquire_shared_raw(tok, idx)) return SharedChunk{};
    return SharedChunk(detail::RawSharedChunk(&core_, idx, tok.generation));
  }

  size_t chunk_count() const noexcept { return core_.chunk_count(); }
  size_t chunk_elements() const noexcept { return core_.chunk_elements(); }
  size_t chunk_bytes() const noexcept { return core_.chunk_bytes(); }
  size_t available_chunks() const noexcept { return core_.available_chunks(); }

 private:
  ZERORING_TEST_HOOK_FRIEND
  template <typename U>
  friend class ZeroCopyBroadcast;

  detail::ChunkPoolCore core_;
};

/**
 * @brief Zero-copy large-payload DropOldest broadcast ring (thin typed shell over `detail::ZeroCopyBroadcastCore`).
 */
template <typename T = std::byte>
class ZeroCopyBroadcast {
 public:
  using value_type = T;
  using Pool = ChunkPool<T>;
  using ChunkLease = typename Pool::ChunkLease;
  using SharedChunk = typename Pool::SharedChunk;
  using Options = ZeroCopyBroadcastOptions;

  class Subscriber {
   public:
    explicit Subscriber(ZeroCopyBroadcast& topic, SubscribeStart start = SubscribeStart::kTail) noexcept
        : topic_(&topic.zcb_), next_seq_(topic.zcb_.init_subscriber_cursor(start)) {}

    explicit Subscriber(const std::shared_ptr<ZeroCopyBroadcast>& topic,
                        SubscribeStart start = SubscribeStart::kTail) noexcept
        : topic_(topic ? &topic->zcb_ : nullptr),
          next_seq_(topic ? topic->zcb_.init_subscriber_cursor(start) : 0u) {}

    ~Subscriber() = default;
    Subscriber(const Subscriber&) = delete;
    Subscriber& operator=(const Subscriber&) = delete;

    Subscriber(Subscriber&& other) noexcept
        : topic_(other.topic_), next_seq_(other.next_seq_), dropped_(other.dropped_) {
      other.topic_ = nullptr;
      other.next_seq_ = 0u;
      other.dropped_ = 0u;
    }

    Subscriber& operator=(Subscriber&& other) noexcept {
      if (this != &other) {
        topic_ = other.topic_;
        next_seq_ = other.next_seq_;
        dropped_ = other.dropped_;
        other.topic_ = nullptr;
        other.next_seq_ = 0u;
        other.dropped_ = 0u;
      }
      return *this;
    }

    bool valid() const noexcept { return topic_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }
    uint64_t dropped_frames() const noexcept { return dropped_; }

    SharedChunk try_read(uint64_t* out_dropped = nullptr) noexcept {
      if (topic_ == nullptr) {
        if (out_dropped != nullptr) *out_dropped = 0u;
        return SharedChunk{};
      }
      return SharedChunk(topic_->try_read_raw(next_seq_, dropped_, out_dropped));
    }

    bool has_data() const noexcept { return topic_ != nullptr && next_seq_ < topic_->load_pub_seq_64(); }

    SharedChunk read_for(std::chrono::nanoseconds timeout, uint64_t* out_dropped = nullptr) noexcept {
      if (topic_ == nullptr) {
        if (out_dropped != nullptr) *out_dropped = 0u;
        return SharedChunk{};
      }
      return SharedChunk(topic_->read_for_raw(next_seq_, dropped_, timeout, out_dropped));
    }

    SharedChunk read_until(std::chrono::steady_clock::time_point deadline, uint64_t* out_dropped = nullptr) noexcept {
      if (topic_ == nullptr) {
        if (out_dropped != nullptr) *out_dropped = 0u;
        return SharedChunk{};
      }
      return SharedChunk(topic_->read_until_raw(next_seq_, dropped_, deadline, out_dropped));
    }

    SharedChunk read(uint64_t* out_dropped = nullptr) noexcept {
      if (topic_ == nullptr) {
        if (out_dropped != nullptr) *out_dropped = 0u;
        return SharedChunk{};
      }
      return SharedChunk(topic_->read_raw(next_seq_, dropped_, out_dropped));
    }

   private:
    detail::ZeroCopyBroadcastCore* topic_{nullptr};
    uint64_t next_seq_{0};
    uint64_t dropped_{0};
  };

  static constexpr size_t StaticRequiredBytes(size_t ring_capacity, size_t extra_chunks = 16,
                                              size_t chunk_elements = 4096, size_t payload_alignment = 0) noexcept {
    const uint32_t rcap = core::RoundUpPowOfTwo(static_cast<uint32_t>(ring_capacity < 2u ? 2u : ring_capacity));
    const size_t slots_bytes = sizeof(detail::ZeroCopyBroadcastSlot) * rcap;
    const size_t pool_offset = (slots_bytes + (alignof(max_align_t) - 1u)) & ~(alignof(max_align_t) - 1u);
    const size_t total_chunks = static_cast<size_t>(rcap) + (extra_chunks < 2u ? 2u : extra_chunks);
    const size_t pool_bytes = Pool::StaticRequiredBytes(total_chunks, chunk_elements, payload_alignment);
    const size_t arena_align =
        alignof(detail::ZeroCopyBroadcastSlot) > alignof(max_align_t) ? alignof(detail::ZeroCopyBroadcastSlot) : alignof(max_align_t);
    const size_t align_slack = arena_align > alignof(max_align_t) ? (arena_align - alignof(max_align_t)) : 0u;
    return pool_offset + pool_bytes + align_slack;
  }

  static size_t RequiredBufferBytes(const Options& opt = Options{}) {
    return detail::ZeroCopyBroadcastCore::ComputeLayout(opt, sizeof(T), alignof(T)).total_bytes;
  }

  using SharedSubscriber = SharedHandle<ZeroCopyBroadcast, Subscriber>;

  static std::shared_ptr<ZeroCopyBroadcast> Create(const Options& opt = Options{}) {
    return std::shared_ptr<ZeroCopyBroadcast>(new ZeroCopyBroadcast(opt));
  }

  explicit ZeroCopyBroadcast(const Options& opt = Options{})
      : ZeroCopyBroadcast(opt, detail::ZeroCopyBroadcastCore::ComputeLayout(opt, sizeof(T), alignof(T))) {}

  ~ZeroCopyBroadcast() noexcept = default;
  ZeroCopyBroadcast(const ZeroCopyBroadcast&) = delete;
  ZeroCopyBroadcast& operator=(const ZeroCopyBroadcast&) = delete;

  ChunkLease allocate() noexcept { return pool_.allocate(); }

  bool publish(ChunkLease&& lease) noexcept {
    if (!lease) return false;
    return publish_shared(std::move(lease).share());
  }

  bool publish_shared(SharedChunk sc) noexcept { return zcb_.publish_shared_raw(std::move(sc).release_raw()); }

  void close() noexcept { zcb_.close(); }
  bool is_closed() const noexcept { return zcb_.is_closed(); }
  void set_notify_hooks(const NotifyHooks* hooks) noexcept { zcb_.set_notify_hooks(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return zcb_.notify_hooks(); }
  void notify_subscribers() noexcept { zcb_.notify_subscribers(); }
  size_t available_chunks() const noexcept { return pool_.available_chunks(); }
  Pool& pool() noexcept { return pool_; }

 private:
  ZERORING_TEST_HOOK_FRIEND

  ZeroCopyBroadcast(const Options& opt, const detail::ZeroCopyBroadcastCore::Layout& lay)
      : ZeroCopyBroadcast(opt, lay, detail::ZeroCopyBroadcastCore::SliceExternal(opt, lay)) {}

  ZeroCopyBroadcast(const Options& opt, const detail::ZeroCopyBroadcastCore::Layout& lay,
                    const detail::ZeroCopyBroadcastCore::ExternalSlices& ext)
      : pool_(detail::ZeroCopyBroadcastCore::MakePoolOptions(opt, lay.ring_cap, ext.pool_ptr, ext.pool_bytes)),
        zcb_(opt, lay, ext, &pool_.core_) {}

  Pool pool_;
  detail::ZeroCopyBroadcastCore zcb_;
};

}  // namespace zeroring

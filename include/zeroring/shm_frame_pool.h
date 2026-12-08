#pragma once

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>
#include <type_traits>
#include <utility>

#include "core/config.h"
#include "core/math.h"
#include "core/sync.h"
#include "core/types.h"
#include "detail/shm_common.h"

namespace zeroring {

// Configuration for `ShmFramePool`.
struct ShmFramePoolOptions {
  uint32_t frame_bytes{0u};     // Fixed max payload byte size per slot (required in [1, 256 MiB])
  uint32_t slot_count{4u};      // Number of frame slots in [2, 256]; recommend >= MaxPinned + 2
  uint32_t payload_align{64u};  // Power of 2 in [8, 128]; default 64 B for SIMD/DMA
  uint32_t max_readers{8u};     // HeldTable endpoint slots in [1, 32]
};

/**
 * @brief Pointer-free, 32-bit lock-free single-block shared-memory large-frame zero-copy pool.
 *
 * Designed for multi-megabyte raw image/audio/sensor frames across POSIX multi-process `mmap`
 * or heterogeneous multi-core shared SRAM:
 *  - **Pigeonhole pinned-slot skipping**: Writers skip every slot pinned by active reader
 *    `View`s (`readers > 0`) and recycle the oldest unpinned slot (preferring not to overwrite
 *    the latest committed frame). With `slot_count >= MaxPinned + 2`, slow readers never stall
 *    publishers or fast readers.
 *  - **Zero pointers, 32-bit atomics only**: Strictly 4-byte `std::atomic<uint32_t>` (0
 *    `__atomic_*_8`, Cortex-M3/M4/M7/M55 & 32/64-bit AMP ABI identical).
 *  - **OS-agnostic crash recovery (`reclaim_owner` / `reclaim_stale_owners`)**: Per-reader
 *    `HeldTable` and per-slot `writer_owner` allow deterministic reclamation after `SIGKILL`
 *    or remote-core reset without coupling to OS PIDs or POSIX headers.
 *  - **Optional generic `MetaT`**: Attach any trivially-copyable per-frame metadata struct
 *    inline inside each cache-line-aligned slot descriptor (zero overhead with `EmptyShmMeta`).
 *  - **Zero-trust `AttachExisting()` & `epoch` reconnect**: Validates checksums, geometry,
 *    alignment, and bounds before dereferencing shared memory; readers transparently rebind
 *    when the pool is reinitialized with a bumped `epoch`.
 */
template <typename MetaT = EmptyShmMeta, size_t LineBytes = kDefaultShmLineSize>
class ZERORING_NODISCARD ShmFramePool {
  static_assert(std::is_trivially_copyable_v<MetaT>, "zeroring::ShmFramePool<MetaT> requires trivially copyable MetaT");
  static_assert(core::IsPowerOfTwo(LineBytes) && LineBytes >= 32u,
                "zeroring::ShmFramePool LineBytes must be power of two >= 32");

 public:
  using meta_type = MetaT;
  using Options = ShmFramePoolOptions;
  using TakeStatus = ShmTakeStatus;

  static constexpr size_t kLineBytes = LineBytes;
  static constexpr uint32_t kMinSlots = 2u;
  static constexpr uint32_t kMaxSlots = 256u;
  static constexpr uint32_t kMaxReaders = 32u;
  static constexpr uint32_t kMaxHeldPerReader = 8u;
  static constexpr uint32_t kMaxSeqRingSize = 1024u;
  static constexpr uint32_t kMaxFrameBytes = 256u * 1024u * 1024u;

 private:
  static constexpr bool kHasMeta = !std::is_same_v<MetaT, EmptyShmMeta>;
  static constexpr uint32_t kMetaSize = kHasMeta ? static_cast<uint32_t>(sizeof(MetaT)) : 0u;
  static constexpr uint32_t kMetaAlign = kHasMeta ? static_cast<uint32_t>(alignof(MetaT)) : 1u;

  // 30-bit modular sequence arithmetic (bit 0 of SeqEntry::seq_tag is committed valid bit).
  static constexpr uint32_t kSeqMask = 0x3FFFFFFFu;
  static constexpr uint32_t kSeqHalf = 0x20000000u;
  static constexpr uint32_t kInvalidSeq = 0xFFFFFFFFu;

  // SlotDesc::lease_state bit layout (32-bit atomic):
  //   bits 16..31 : gen16 (1..65535, wraps skipping 0)
  //   bits 14..15 : state2 (0=Free, 1=Writing, 2=Published, 3=Reclaiming)
  //   bits  0..13 : active_readers (0..16383)
  static constexpr uint32_t kReadersMask = 0x3FFFu;
  static constexpr uint32_t kStateShift = 14u;
  static constexpr uint32_t kStateMask = 0x3u;
  static constexpr uint32_t kFrameFree = 0u;
  static constexpr uint32_t kFrameWriting = 1u;
  static constexpr uint32_t kFramePublished = 2u;
  static constexpr uint32_t kFrameReclaiming = 3u;

  // HeldEndpoint::state values.
  static constexpr uint32_t kEpFree = 0u;
  static constexpr uint32_t kEpBound = 1u;
  static constexpr uint32_t kEpDetachedWithViews = 2u;
  static constexpr uint32_t kEpBusy = 3u;
  static constexpr uint32_t kEpReclaiming = 4u;

  // Immutable 64-byte geometry header (read-only after CreateInPlace).
  struct PoolConfigBlock {
    uint32_t frame_bytes;
    uint32_t frame_stride;
    uint32_t payload_align;
    uint32_t slot_count;
    uint32_t seq_ring_size;
    uint32_t seq_ring_mask;
    uint32_t desc_offset;
    uint32_t desc_stride;
    uint32_t seq_ring_offset;
    uint32_t held_offset;
    uint32_t held_slots;
    uint32_t data_offset;
    uint32_t meta_size;
    uint32_t meta_align;
    uint32_t pool_checksum;
    uint32_t reserved;

    static constexpr uint32_t ComputeChecksum(uint32_t fb, uint32_t fs, uint32_t pa, uint32_t sc, uint32_t srs,
                                              uint32_t srm, uint32_t doff, uint32_t dstr, uint32_t sroff, uint32_t hoff,
                                              uint32_t hslots, uint32_t dataoff, uint32_t msz, uint32_t mal) noexcept {
      uint32_t h = 2166136261u;
      h = detail::ShmHashStep(h, fb);
      h = detail::ShmHashStep(h, fs);
      h = detail::ShmHashStep(h, pa);
      h = detail::ShmHashStep(h, sc);
      h = detail::ShmHashStep(h, srs);
      h = detail::ShmHashStep(h, srm);
      h = detail::ShmHashStep(h, doff);
      h = detail::ShmHashStep(h, dstr);
      h = detail::ShmHashStep(h, sroff);
      h = detail::ShmHashStep(h, hoff);
      h = detail::ShmHashStep(h, hslots);
      h = detail::ShmHashStep(h, dataoff);
      h = detail::ShmHashStep(h, msz);
      h = detail::ShmHashStep(h, mal);
      return h;
    }

    uint32_t expected_checksum() const noexcept {
      return ComputeChecksum(frame_bytes, frame_stride, payload_align, slot_count, seq_ring_size, seq_ring_mask,
                             desc_offset, desc_stride, seq_ring_offset, held_offset, held_slots, data_offset, meta_size,
                             meta_align);
    }
  };

  // Hot atomic control block (isolated on its own LineBytes cache line).
  struct PoolHotBlock {
    std::atomic<uint32_t> epoch;
    std::atomic<uint32_t> write_seq;
    std::atomic<uint32_t> latest_seq;
    std::atomic<uint32_t> published_count;
    std::atomic<uint32_t> active_writers;
    std::atomic<uint32_t> active_readers;
    std::atomic<uint32_t> closed;
    std::atomic<uint32_t> wake_bell;
    std::atomic<uint32_t> wake_waiters;
  };

  // Fixed 32-byte per-slot control descriptor; optional `MetaT` follows at `kMetaOffsetInDesc`.
  struct SlotDesc {
    std::atomic<uint32_t> lease_state;
    std::atomic<uint32_t> seq;
    std::atomic<uint32_t> epoch;
    std::atomic<uint32_t> actual_len;
    std::atomic<uint32_t> writer_owner;
    uint32_t reserved[3];
  };

  // 8-byte seq -> (gen16, slot_idx) ring entry.
  struct SeqEntry {
    std::atomic<uint32_t> seq_tag;
    std::atomic<uint32_t> slot_packed;
  };

  // 48-byte per-reader lease table entry (strided to LineBytes >= 64B).
  struct HeldEndpoint {
    std::atomic<uint32_t> state;
    std::atomic<uint32_t> owner_id;
    uint32_t reserved[2];
    std::atomic<uint32_t> held[kMaxHeldPerReader];
  };

#ifndef ZERORING_RELACY_MODE
  static_assert(sizeof(PoolConfigBlock) == 64u, "PoolConfigBlock must be fixed 64B ABI");
  static_assert(sizeof(PoolHotBlock) == 36u, "PoolHotBlock must be fixed 36B ABI");
  static_assert(sizeof(SlotDesc) == 32u, "SlotDesc must be fixed 32B ABI");
  static_assert(sizeof(SeqEntry) == 8u, "SeqEntry must be fixed 8B ABI");
  static_assert(sizeof(HeldEndpoint) == 48u, "HeldEndpoint must be fixed 48B ABI");
#endif

  static constexpr size_t kConfigOffset = detail::ShmAlignUp(sizeof(detail::ShmHeader), LineBytes);
  static constexpr size_t kHotOffset = kConfigOffset + detail::ShmAlignUp(sizeof(PoolConfigBlock), LineBytes);
  static constexpr size_t kDescAlign = detail::ShmMax(LineBytes, static_cast<size_t>(kMetaAlign));
  static constexpr size_t kMetaOffsetInDesc =
      kHasMeta ? detail::ShmAlignUp(sizeof(SlotDesc), static_cast<size_t>(kMetaAlign)) : sizeof(SlotDesc);
  static constexpr size_t kDescStride =
      detail::ShmAlignUp(kHasMeta ? (kMetaOffsetInDesc + sizeof(MetaT)) : sizeof(SlotDesc), kDescAlign);
  static constexpr size_t kHeldStride = detail::ShmAlignUp(sizeof(HeldEndpoint), detail::ShmMax(LineBytes, size_t{64}));

  struct Layout {
    uint32_t frame_bytes{0u};
    uint32_t frame_stride{0u};
    uint32_t payload_align{0u};
    uint32_t slot_count{0u};
    uint32_t seq_ring_size{0u};
    uint32_t desc_offset{0u};
    uint32_t desc_stride{0u};
    uint32_t seq_ring_offset{0u};
    uint32_t held_offset{0u};
    uint32_t held_slots{0u};
    uint32_t data_offset{0u};
    uint32_t total_bytes{0u};
  };

  static constexpr bool ComputeLayout(const ShmFramePoolOptions& opt, Layout& out) noexcept {
    if (opt.frame_bytes == 0u || opt.frame_bytes > kMaxFrameBytes) return false;
    if (opt.slot_count < kMinSlots || opt.slot_count > kMaxSlots) return false;
    if (!core::IsPowerOfTwo(opt.payload_align) || opt.payload_align < 8u || opt.payload_align > 128u) {
      return false;
    }
    if (opt.max_readers == 0u || opt.max_readers > kMaxReaders) return false;

    uint32_t seq_ring = core::RoundUpPowOfTwo(opt.slot_count * 2u);
    if (seq_ring < 4u) seq_ring = 4u;
    if (seq_ring > kMaxSeqRingSize) seq_ring = kMaxSeqRingSize;

    const size_t stride_sz = detail::ShmAlignUp(opt.frame_bytes, opt.payload_align);
    if (stride_sz > static_cast<size_t>(std::numeric_limits<uint32_t>::max())) return false;

    const size_t desc_off = detail::ShmAlignUp(kHotOffset + sizeof(PoolHotBlock), kDescAlign);
    const size_t desc_bytes = static_cast<size_t>(opt.slot_count) * kDescStride;
    const size_t seq_off = detail::ShmAlignUp(desc_off + desc_bytes, LineBytes);
    const size_t seq_bytes = static_cast<size_t>(seq_ring) * sizeof(SeqEntry);
    const size_t held_off = detail::ShmAlignUp(seq_off + seq_bytes, detail::ShmMax(LineBytes, size_t{64}));
    const size_t held_bytes = static_cast<size_t>(opt.max_readers) * kHeldStride;
    const size_t data_align = detail::ShmMax(LineBytes, static_cast<size_t>(opt.payload_align));
    const size_t data_off = detail::ShmAlignUp(held_off + held_bytes, data_align);

    if (static_cast<size_t>(opt.slot_count) > (std::numeric_limits<size_t>::max() - data_off) / stride_sz) {
      return false;
    }
    const size_t raw_total = data_off + static_cast<size_t>(opt.slot_count) * stride_sz;
    const size_t total = detail::ShmAlignUp(raw_total, LineBytes);
    if (total < raw_total || total > static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
      return false;
    }

    out.frame_bytes = opt.frame_bytes;
    out.frame_stride = static_cast<uint32_t>(stride_sz);
    out.payload_align = opt.payload_align;
    out.slot_count = opt.slot_count;
    out.seq_ring_size = seq_ring;
    out.desc_offset = static_cast<uint32_t>(desc_off);
    out.desc_stride = static_cast<uint32_t>(kDescStride);
    out.seq_ring_offset = static_cast<uint32_t>(seq_off);
    out.held_offset = static_cast<uint32_t>(held_off);
    out.held_slots = opt.max_readers;
    out.data_offset = static_cast<uint32_t>(data_off);
    out.total_bytes = static_cast<uint32_t>(total);
    return true;
  }

  static constexpr uint32_t SeqDiff30(uint32_t a, uint32_t b) noexcept { return (a - b) & kSeqMask; }
  static constexpr bool SeqAfter30(uint32_t a, uint32_t b) noexcept {
    const uint32_t d = SeqDiff30(a, b);
    return d != 0u && d < kSeqHalf;
  }
  static constexpr uint32_t MakeSeqTag(uint32_t seq30) noexcept { return ((seq30 & kSeqMask) << 1u) | 1u; }
  static constexpr uint32_t LeaseGen(uint32_t ls) noexcept { return (ls >> 16u) & 0xFFFFu; }
  static constexpr uint32_t LeaseState(uint32_t ls) noexcept { return (ls >> kStateShift) & kStateMask; }
  static constexpr uint32_t LeaseReaders(uint32_t ls) noexcept { return ls & kReadersMask; }
  static constexpr uint32_t PackLease(uint32_t gen16, uint32_t st2, uint32_t readers14) noexcept {
    return ((gen16 & 0xFFFFu) << 16u) | ((st2 & kStateMask) << kStateShift) | (readers14 & kReadersMask);
  }
  static constexpr uint32_t NextGen16(uint32_t ls) noexcept {
    const uint32_t n = (LeaseGen(ls) + 1u) & 0xFFFFu;
    return n == 0u ? 1u : n;
  }
  static constexpr uint32_t MakeHeldToken(uint32_t gen16, uint32_t slot_idx) noexcept {
    return ((gen16 & 0xFFFFu) << 16u) | 0x8000u | (slot_idx & 0x7FFFu);
  }

  static void SubClampedAtomic(std::atomic<uint32_t>& counter, uint32_t delta) noexcept {
    uint32_t cur = counter.load(std::memory_order_acquire);
    while (cur > 0u) {
      const uint32_t next = (cur > delta) ? (cur - delta) : 0u;
      if (counter.compare_exchange_weak(cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
        return;
      }
    }
  }

  static void DecrementReaderForGen(SlotDesc* desc, uint32_t expected_gen16) noexcept {
    uint32_t ls = desc->lease_state.load(std::memory_order_acquire);
    for (;;) {
      if (LeaseGen(ls) != expected_gen16 || LeaseReaders(ls) == 0u) {
        return;
      }
      if (desc->lease_state.compare_exchange_weak(ls, ls - 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
        return;
      }
    }
  }

  static bool EndpointHasHeldFrames(const HeldEndpoint* ep) noexcept {
    for (uint32_t k = 0u; k < kMaxHeldPerReader; ++k) {
      if (ep->held[k].load(std::memory_order_acquire) != 0u) {
        return true;
      }
    }
    return false;
  }

  // Lightweight value-copied view into SHM geometry so Reservation/View remain safe even if the
  // parent `ShmFramePool` handle or `Reader` is moved or destroyed while SHM stays mapped.
  struct PoolView {
    std::byte* base{nullptr};
    uint32_t frame_bytes{0u};
    uint32_t frame_stride{0u};
    uint32_t slot_count{0u};
    uint32_t seq_ring_size{0u};
    uint32_t seq_ring_mask{0u};
    uint32_t desc_offset{0u};
    uint32_t desc_stride{0u};
    uint32_t seq_ring_offset{0u};
    uint32_t held_offset{0u};
    uint32_t held_slots{0u};
    uint32_t data_offset{0u};

    bool valid() const noexcept { return base != nullptr; }
    PoolHotBlock* hot() const noexcept { return reinterpret_cast<PoolHotBlock*>(base + kHotOffset); }
    SlotDesc* desc_at(uint32_t slot_idx) const noexcept {
      return reinterpret_cast<SlotDesc*>(base + desc_offset + static_cast<size_t>(slot_idx) * desc_stride);
    }
    void* meta_ptr_at(uint32_t slot_idx) const noexcept {
      return base + desc_offset + static_cast<size_t>(slot_idx) * desc_stride + kMetaOffsetInDesc;
    }
    SeqEntry* seq_at(uint32_t ring_idx) const noexcept {
      return reinterpret_cast<SeqEntry*>(base + seq_ring_offset + static_cast<size_t>(ring_idx) * sizeof(SeqEntry));
    }
    HeldEndpoint* held_at(uint32_t ep_idx) const noexcept {
      return reinterpret_cast<HeldEndpoint*>(base + held_offset + static_cast<size_t>(ep_idx) * kHeldStride);
    }
    std::byte* frame_data_at(uint32_t slot_idx) const noexcept {
      return base + data_offset + static_cast<size_t>(slot_idx) * frame_stride;
    }
  };

  static void PublishLatestSeq(PoolHotBlock* hot, uint32_t seq) noexcept {
    uint32_t cur = hot->latest_seq.load(std::memory_order_acquire);
    while (cur == kInvalidSeq || SeqAfter30(seq, cur)) {
      if (hot->latest_seq.compare_exchange_weak(cur, seq, std::memory_order_acq_rel, std::memory_order_acquire)) {
        break;
      }
    }
    hot->published_count.fetch_add(1u, std::memory_order_release);
  }

 public:
  static constexpr size_t RequiredBufferBytes(const ShmFramePoolOptions& opt) noexcept {
    Layout lay{};
    return ComputeLayout(opt, lay) ? static_cast<size_t>(lay.total_bytes) : 0u;
  }

  ShmFramePool() noexcept = default;
  ShmFramePool(const ShmFramePool&) = delete;
  ShmFramePool& operator=(const ShmFramePool&) = delete;

  ShmFramePool(ShmFramePool&& other) noexcept : view_(other.view_), total_bytes_(other.total_bytes_) {
    other.reset_local();
  }

  ShmFramePool& operator=(ShmFramePool&& other) noexcept {
    if (this != &other) {
      view_ = other.view_;
      total_bytes_ = other.total_bytes_;
      other.reset_local();
    }
    return *this;
  }

  ~ShmFramePool() noexcept = default;

  static ShmFramePool CreateInPlace(void* mem, size_t bytes, const ShmFramePoolOptions& opt,
                                    bool bump_epoch_if_existing = false) noexcept {
    Layout lay{};
    if (mem == nullptr || !ComputeLayout(opt, lay)) {
      return {};
    }
    const size_t req_align = detail::ShmMax(kDescAlign, static_cast<size_t>(opt.payload_align));
    if ((reinterpret_cast<uintptr_t>(mem) & (req_align - 1u)) != 0u || bytes < lay.total_bytes) {
      return {};
    }

    auto* base = static_cast<std::byte*>(mem);

    uint32_t next_epoch = 1u;
    uint32_t init_wake_bell = 0u;
    if (bump_epoch_if_existing) {
      auto* prev_hdr = reinterpret_cast<detail::ShmHeader*>(base);
      if (prev_hdr->magic == detail::kShmMagic && prev_hdr->version == detail::kShmVersion &&
          prev_hdr->kind == static_cast<uint32_t>(ShmEngineKind::kFramePool) &&
          prev_hdr->line_bytes == static_cast<uint32_t>(LineBytes) &&
          prev_hdr->ready.load(std::memory_order_acquire) == detail::kShmStateReady) {
        auto* prev_hot = reinterpret_cast<PoolHotBlock*>(base + kHotOffset);
        const uint32_t prev_ep = prev_hot->epoch.load(std::memory_order_acquire);
        next_epoch = (prev_ep == 0u || prev_ep == std::numeric_limits<uint32_t>::max()) ? 1u : (prev_ep + 1u);
        init_wake_bell = prev_hot->wake_bell.load(std::memory_order_acquire) + 1u;
        prev_hot->epoch.store(0u, std::memory_order_release);
      }
      prev_hdr->ready.store(detail::kShmStateInit, std::memory_order_seq_cst);
    }

    std::memset(base, 0, lay.data_offset);
    auto* hdr = ::new (static_cast<void*>(base)) detail::ShmHeader();
    hdr->ready.store(detail::kShmStateInit, std::memory_order_relaxed);

    hdr->magic = detail::kShmMagic;
    hdr->version = detail::kShmVersion;
    hdr->kind = static_cast<uint32_t>(ShmEngineKind::kFramePool);
    hdr->line_bytes = static_cast<uint32_t>(LineBytes);
    hdr->elem_size = kMetaSize;
    hdr->elem_align = kMetaAlign;
    hdr->capacity = lay.slot_count;
    hdr->data_offset = lay.data_offset;
    hdr->aux_offset = lay.seq_ring_offset;
    hdr->aux_count = lay.seq_ring_size;
    hdr->total_bytes = lay.total_bytes;
    hdr->checksum = hdr->expected_checksum();

    auto* cfg = reinterpret_cast<PoolConfigBlock*>(base + kConfigOffset);
    cfg->frame_bytes = lay.frame_bytes;
    cfg->frame_stride = lay.frame_stride;
    cfg->payload_align = lay.payload_align;
    cfg->slot_count = lay.slot_count;
    cfg->seq_ring_size = lay.seq_ring_size;
    cfg->seq_ring_mask = lay.seq_ring_size - 1u;
    cfg->desc_offset = lay.desc_offset;
    cfg->desc_stride = lay.desc_stride;
    cfg->seq_ring_offset = lay.seq_ring_offset;
    cfg->held_offset = lay.held_offset;
    cfg->held_slots = lay.held_slots;
    cfg->data_offset = lay.data_offset;
    cfg->meta_size = kMetaSize;
    cfg->meta_align = kMetaAlign;
    cfg->pool_checksum = cfg->expected_checksum();
    cfg->reserved = 0u;

    auto* hot = ::new (static_cast<void*>(base + kHotOffset)) PoolHotBlock();
    hot->epoch.store(0u, std::memory_order_relaxed);
    hot->write_seq.store(0u, std::memory_order_relaxed);
    hot->latest_seq.store(kInvalidSeq, std::memory_order_relaxed);
    hot->published_count.store(0u, std::memory_order_relaxed);
    hot->active_writers.store(0u, std::memory_order_relaxed);
    hot->active_readers.store(0u, std::memory_order_relaxed);
    hot->closed.store(0u, std::memory_order_relaxed);
    hot->wake_bell.store(init_wake_bell, std::memory_order_relaxed);
    hot->wake_waiters.store(0u, std::memory_order_relaxed);

    const uint32_t init_gen16 = (((next_epoch - 1u) * 257u) & 0xFFFEu) | 1u;
    for (uint32_t i = 0u; i < lay.slot_count; ++i) {
      auto* d =
          ::new (static_cast<void*>(base + lay.desc_offset + static_cast<size_t>(i) * lay.desc_stride)) SlotDesc();
      d->lease_state.store(PackLease(init_gen16, kFrameFree, 0u), std::memory_order_relaxed);
      d->seq.store(0u, std::memory_order_relaxed);
      d->epoch.store(0u, std::memory_order_relaxed);
      d->actual_len.store(0u, std::memory_order_relaxed);
      d->writer_owner.store(0u, std::memory_order_relaxed);
    }

    for (uint32_t i = 0u; i < lay.seq_ring_size; ++i) {
      auto* e =
          ::new (static_cast<void*>(base + lay.seq_ring_offset + static_cast<size_t>(i) * sizeof(SeqEntry))) SeqEntry();
      e->seq_tag.store(0u, std::memory_order_relaxed);
      e->slot_packed.store(0u, std::memory_order_relaxed);
    }

    for (uint32_t e = 0u; e < lay.held_slots; ++e) {
      auto* ep =
          ::new (static_cast<void*>(base + lay.held_offset + static_cast<size_t>(e) * kHeldStride)) HeldEndpoint();
      ep->state.store(kEpFree, std::memory_order_relaxed);
      ep->owner_id.store(0u, std::memory_order_relaxed);
      for (uint32_t k = 0u; k < kMaxHeldPerReader; ++k) {
        ep->held[k].store(0u, std::memory_order_relaxed);
      }
    }

    // Publish new epoch and ready state strictly AFTER all tables are initialized.
    hot->epoch.store(next_epoch, std::memory_order_release);
    hdr->ready.store(detail::kShmStateReady, std::memory_order_release);
    if (init_wake_bell != 0u) {
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
    }
    return ShmFramePool(make_view(base, lay), lay.total_bytes);
  }

  static ShmFramePool AttachExisting(void* mem, size_t bytes,
                                     const ShmFramePoolOptions* expected_opt = nullptr) noexcept {
    if (mem == nullptr || bytes < kHotOffset + sizeof(PoolHotBlock)) {
      return {};
    }
    if ((reinterpret_cast<uintptr_t>(mem) & (kDescAlign - 1u)) != 0u) {
      return {};
    }
    auto* base = static_cast<std::byte*>(mem);
    detail::ShmHeaderSnapshot hs{};
    if (!detail::ShmReadReadyHeaderSnapshot(base, hs)) {
      return {};
    }
    if (hs.magic != detail::kShmMagic || hs.version != detail::kShmVersion ||
        hs.kind != static_cast<uint32_t>(ShmEngineKind::kFramePool) ||
        hs.line_bytes != static_cast<uint32_t>(LineBytes) || hs.elem_size != kMetaSize || hs.elem_align != kMetaAlign ||
        hs.total_bytes > bytes) {
      return {};
    }

    // Stack-snapshot immutable config block once to eliminate TOCTOU double-reads.
    const PoolConfigBlock cfg = *reinterpret_cast<const PoolConfigBlock*>(base + kConfigOffset);
    if (reinterpret_cast<const detail::ShmHeader*>(base)->ready.load(std::memory_order_seq_cst) !=
        detail::kShmStateReady) {
      return {};
    }
    if (cfg.pool_checksum != cfg.expected_checksum() || cfg.meta_size != kMetaSize || cfg.meta_align != kMetaAlign) {
      return {};
    }

    ShmFramePoolOptions parsed{};
    parsed.frame_bytes = cfg.frame_bytes;
    parsed.slot_count = cfg.slot_count;
    parsed.payload_align = cfg.payload_align;
    parsed.max_readers = cfg.held_slots;

    Layout expected_lay{};
    if (!ComputeLayout(parsed, expected_lay)) {
      return {};
    }
    const size_t req_align = detail::ShmMax(kDescAlign, static_cast<size_t>(parsed.payload_align));
    if ((reinterpret_cast<uintptr_t>(mem) & (req_align - 1u)) != 0u) {
      return {};
    }

    // Full layout & offset verification strictly against stack-local snapshots.
    if (cfg.frame_stride != expected_lay.frame_stride || cfg.seq_ring_size != expected_lay.seq_ring_size ||
        cfg.seq_ring_mask != expected_lay.seq_ring_size - 1u || cfg.desc_offset != expected_lay.desc_offset ||
        cfg.desc_stride != expected_lay.desc_stride || cfg.seq_ring_offset != expected_lay.seq_ring_offset ||
        cfg.held_offset != expected_lay.held_offset || cfg.data_offset != expected_lay.data_offset ||
        hs.capacity != expected_lay.slot_count || hs.data_offset != expected_lay.data_offset ||
        hs.aux_offset != expected_lay.seq_ring_offset || hs.aux_count != expected_lay.seq_ring_size ||
        hs.total_bytes != expected_lay.total_bytes || bytes < expected_lay.total_bytes) {
      return {};
    }

    if (expected_opt != nullptr) {
      if ((expected_opt->frame_bytes != 0u && cfg.frame_bytes != expected_opt->frame_bytes) ||
          (expected_opt->slot_count != 0u && cfg.slot_count != expected_opt->slot_count) ||
          (expected_opt->payload_align != 0u && cfg.payload_align < expected_opt->payload_align) ||
          (expected_opt->max_readers != 0u && cfg.held_slots != expected_opt->max_readers)) {
        return {};
      }
    }

    return ShmFramePool(make_view(base, expected_lay), expected_lay.total_bytes);
  }

  explicit operator bool() const noexcept { return view_.valid(); }
  bool valid() const noexcept { return view_.valid(); }
  uint32_t frame_bytes() const noexcept { return view_.frame_bytes; }
  uint32_t frame_stride() const noexcept { return view_.frame_stride; }
  uint32_t slot_count() const noexcept { return view_.slot_count; }
  uint32_t max_readers() const noexcept { return view_.held_slots; }
  size_t total_bytes() const noexcept { return total_bytes_; }

  uint32_t epoch() const noexcept { return view_.valid() ? view_.hot()->epoch.load(std::memory_order_acquire) : 0u; }
  uint32_t active_writers() const noexcept {
    return view_.valid() ? view_.hot()->active_writers.load(std::memory_order_acquire) : 0u;
  }
  uint32_t active_readers() const noexcept {
    return view_.valid() ? view_.hot()->active_readers.load(std::memory_order_acquire) : 0u;
  }
  uint32_t published_count() const noexcept {
    return view_.valid() ? view_.hot()->published_count.load(std::memory_order_acquire) : 0u;
  }

  void close() noexcept {
    if (view_.valid()) {
      auto* hot = view_.hot();
      hot->closed.store(1u, std::memory_order_release);
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
    }
  }

  std::atomic<uint32_t>* wake_bell() noexcept { return view_.valid() ? &view_.hot()->wake_bell : nullptr; }
  const std::atomic<uint32_t>* wake_bell() const noexcept { return view_.valid() ? &view_.hot()->wake_bell : nullptr; }
  std::atomic<uint32_t>* wake_waiters() noexcept { return view_.valid() ? &view_.hot()->wake_waiters : nullptr; }
  const std::atomic<uint32_t>* wake_waiters() const noexcept {
    return view_.valid() ? &view_.hot()->wake_waiters : nullptr;
  }

#ifdef ZERORING_RELACY_MODE
  // Destroys in-place `rl::atomic` instrumentation inside a Relacy test buffer after all threads join.
  void destroy_relacy_atomics() noexcept {
    if (!view_.valid()) return;
    for (uint32_t e = 0u; e < view_.held_slots; ++e) {
      view_.held_at(e)->~HeldEndpoint();
    }
    for (uint32_t i = 0u; i < view_.seq_ring_size; ++i) {
      view_.seq_at(i)->~SeqEntry();
    }
    for (uint32_t i = 0u; i < view_.slot_count; ++i) {
      view_.desc_at(i)->~SlotDesc();
    }
    view_.hot()->~PoolHotBlock();
    reinterpret_cast<detail::ShmHeader*>(view_.base)->~ShmHeader();
    reset_local();
  }
#endif

  bool is_closed() const noexcept { return view_.valid() && view_.hot()->closed.load(std::memory_order_acquire) != 0u; }

  struct Snapshot {
    bool valid{false};
    bool closed{false};
    uint32_t epoch{0u};
    uint32_t frame_bytes{0u};
    uint32_t slot_count{0u};
    uint32_t max_readers{0u};
    uint32_t write_seq{0u};
    uint32_t latest_seq{kInvalidSeq};
    uint32_t published_count{0u};
    uint32_t active_writers{0u};
    uint32_t active_readers{0u};
    uint32_t pinned_slots{0u};
    uint32_t writing_slots{0u};
    uint32_t wake_bell{0u};
    uint32_t wake_waiters{0u};
  };

  ZERORING_NODISCARD Snapshot inspect() const noexcept {
    Snapshot s{};
    if (!view_.valid()) return s;
    const PoolHotBlock* hot = view_.hot();
    s.valid = true;
    s.closed = hot->closed.load(std::memory_order_acquire) != 0u;
    s.epoch = hot->epoch.load(std::memory_order_acquire);
    s.frame_bytes = view_.frame_bytes;
    s.slot_count = view_.slot_count;
    s.max_readers = view_.held_slots;
    s.write_seq = hot->write_seq.load(std::memory_order_acquire) & kSeqMask;
    s.latest_seq = hot->latest_seq.load(std::memory_order_acquire);
    s.published_count = hot->published_count.load(std::memory_order_acquire);
    s.active_writers = hot->active_writers.load(std::memory_order_acquire);
    s.active_readers = hot->active_readers.load(std::memory_order_acquire);
    for (uint32_t i = 0u; i < view_.slot_count; ++i) {
      const uint32_t ls = view_.desc_at(i)->lease_state.load(std::memory_order_acquire);
      if ((ls & kReadersMask) != 0u) ++s.pinned_slots;
      if (((ls >> kStateShift) & kStateMask) == kFrameWriting) ++s.writing_slots;
    }
    s.wake_bell = hot->wake_bell.load(std::memory_order_acquire);
    s.wake_waiters = hot->wake_waiters.load(std::memory_order_acquire);
    return s;
  }

  // OS-agnostic deterministic lease reclamation: frees all HeldEndpoints + pinned reader counts
  // AND any in-flight `kFrameWriting` slots owned by `dead_owner_id`.
  uint32_t reclaim_owner(uint32_t dead_owner_id) noexcept {
    if (!view_.valid() || dead_owner_id == 0u) return 0u;

    uint32_t reclaimed = 0u;
    for (uint32_t e = 0u; e < view_.held_slots; ++e) {
      HeldEndpoint* ep = view_.held_at(e);
      uint32_t st = ep->state.load(std::memory_order_acquire);
      if (st != kEpBound && st != kEpDetachedWithViews && st != kEpBusy) {
        continue;
      }
      if (ep->owner_id.load(std::memory_order_acquire) != dead_owner_id) {
        continue;
      }
      if (!ep->state.compare_exchange_strong(st, kEpReclaiming, std::memory_order_acq_rel, std::memory_order_acquire)) {
        continue;
      }
      if (ep->owner_id.load(std::memory_order_relaxed) != dead_owner_id) {
        ep->state.store(st, std::memory_order_release);
        continue;
      }

      for (uint32_t k = 0u; k < kMaxHeldPerReader; ++k) {
        const uint32_t tok = ep->held[k].exchange(0u, std::memory_order_acq_rel);
        if (tok != 0u) {
          const uint32_t gen16 = (tok >> 16u) & 0xFFFFu;
          const uint32_t slot_idx = tok & 0x7FFFu;
          if (slot_idx < view_.slot_count) {
            DecrementReaderForGen(view_.desc_at(slot_idx), gen16);
          }
        }
      }

      if (st == kEpBound) {
        SubClampedAtomic(view_.hot()->active_readers, 1u);
      }
      ep->owner_id.store(0u, std::memory_order_relaxed);
      ep->state.store(kEpFree, std::memory_order_release);
      ++reclaimed;
    }

    // Reclaim any slot left in `kFrameWriting` by this dead writer owner using exclusive
    // `kFrameReclaiming` state so `writer_owner` is cleared cleanly before releasing to Free.
    uint32_t reclaimed_writers = 0u;
    for (uint32_t i = 0u; i < view_.slot_count; ++i) {
      SlotDesc* desc = view_.desc_at(i);
      uint32_t ls = desc->lease_state.load(std::memory_order_acquire);
      if (LeaseState(ls) == kFrameWriting && desc->writer_owner.load(std::memory_order_acquire) == dead_owner_id) {
        const uint32_t next_gen = NextGen16(ls);
        if (desc->lease_state.compare_exchange_strong(ls, PackLease(next_gen, kFrameReclaiming, 0u),
                                                      std::memory_order_acq_rel, std::memory_order_acquire)) {
          desc->writer_owner.store(0u, std::memory_order_relaxed);
          desc->lease_state.store(PackLease(next_gen, kFrameFree, 0u), std::memory_order_release);
          ++reclaimed;
          ++reclaimed_writers;
        }
      }
    }
    if (reclaimed_writers > 0u) {
      SubClampedAtomic(view_.hot()->active_writers, 1u);
    }

    return reclaimed;
  }

  // Generic stale-owner sweep: calls `is_dead_owner(uint32_t owner_id)` for every active owner_id
  // in HeldTable and Writing slots, reclaiming any owner for which the predicate returns true.
  template <typename IsDeadPred>
  uint32_t reclaim_stale_owners(IsDeadPred&& is_dead_owner) noexcept {
    if (!view_.valid()) return 0u;
    uint32_t total = 0u;
    for (uint32_t e = 0u; e < view_.held_slots; ++e) {
      const HeldEndpoint* ep = view_.held_at(e);
      const uint32_t st = ep->state.load(std::memory_order_acquire);
      if (st != kEpBound && st != kEpDetachedWithViews && st != kEpBusy) continue;
      const uint32_t owner = ep->owner_id.load(std::memory_order_acquire);
      if (owner != 0u && static_cast<bool>(is_dead_owner(owner))) {
        total += reclaim_owner(owner);
      }
    }
    for (uint32_t i = 0u; i < view_.slot_count; ++i) {
      const SlotDesc* desc = view_.desc_at(i);
      const uint32_t ls = desc->lease_state.load(std::memory_order_acquire);
      if (LeaseState(ls) == kFrameWriting) {
        const uint32_t owner = desc->writer_owner.load(std::memory_order_acquire);
        if (owner != 0u && static_cast<bool>(is_dead_owner(owner))) {
          total += reclaim_owner(owner);
        }
      }
    }
    return total;
  }

  class Writer;
  class Reader;

  // ---------------------------------------------------------------------------
  // Reservation (move-only zero-copy RAII writer lease into an aligned frame slot)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD Reservation {
   public:
    Reservation() noexcept = default;
    Reservation(const Reservation&) = delete;
    Reservation& operator=(const Reservation&) = delete;

    Reservation(Reservation&& other) noexcept
        : view_(other.view_),
          payload_(other.payload_),
          capacity_(other.capacity_),
          slot_idx_(other.slot_idx_),
          gen16_(other.gen16_),
          epoch_(other.epoch_),
          doorbell_(other.doorbell_),
          doorbell_mode_(other.doorbell_mode_) {
      other.reset_local();
    }

    Reservation& operator=(Reservation&& other) noexcept {
      if (this != &other) {
        cancel();
        view_ = other.view_;
        payload_ = other.payload_;
        capacity_ = other.capacity_;
        slot_idx_ = other.slot_idx_;
        gen16_ = other.gen16_;
        epoch_ = other.epoch_;
        doorbell_ = other.doorbell_;
        doorbell_mode_ = other.doorbell_mode_;
        other.reset_local();
      }
      return *this;
    }

    ~Reservation() noexcept { cancel(); }

    explicit operator bool() const noexcept { return payload_ != nullptr; }
    bool valid() const noexcept { return payload_ != nullptr; }
    void* data() noexcept { return payload_; }
    const void* data() const noexcept { return payload_; }
    std::byte* bytes() noexcept { return payload_; }
    const std::byte* bytes() const noexcept { return payload_; }
#if ZERORING_HAS_SPAN
    std::span<std::byte> byte_span() noexcept { return {payload_, payload_ != nullptr ? capacity_ : 0u}; }
    std::span<const std::byte> byte_span() const noexcept { return {payload_, payload_ != nullptr ? capacity_ : 0u}; }
#endif
    uint32_t capacity() const noexcept { return capacity_; }
    uint32_t slot_index() const noexcept { return slot_idx_; }
    uint32_t generation() const noexcept { return gen16_; }

    bool write_bytes(const void* src, uint32_t len) noexcept {
      if (!valid() || (len > 0u && src == nullptr) || len > capacity_) return false;
      if (len > 0u) std::memcpy(payload_, src, len);
      return true;
    }

    ZERORING_NODISCARD bool commit(uint32_t actual_len, const MetaT& meta = MetaT{}) noexcept {
      if (!valid() || actual_len > capacity_) {
        return false;
      }
      PoolHotBlock* hot = view_.hot();
      if (ZERORING_UNLIKELY(hot->epoch.load(std::memory_order_acquire) != epoch_)) {
        reset_local();
        return false;
      }

      SlotDesc* desc = view_.desc_at(slot_idx_);
      // Transition Writing -> exclusive Reclaiming BEFORE touching metadata or incrementing
      // `write_seq`, so an externally reclaimed slot can NEVER leave a permanent hole in `SeqEntry`
      // or clobber a recycled owner's metadata.
      uint32_t cur_ls = PackLease(gen16_, kFrameWriting, 0u);
      if (ZERORING_UNLIKELY(!desc->lease_state.compare_exchange_strong(
              cur_ls, PackLease(gen16_, kFrameReclaiming, 0u), std::memory_order_acq_rel, std::memory_order_acquire))) {
        reset_local();
        return false;
      }

      // Prepare slot metadata BEFORE claiming `write_seq` to minimize the commit window.
      desc->epoch.store(epoch_, std::memory_order_relaxed);
      desc->actual_len.store(actual_len, std::memory_order_relaxed);
      if constexpr (kHasMeta) {
        std::memcpy(view_.meta_ptr_at(slot_idx_), &meta, sizeof(MetaT));
      } else {
        (void)meta;
      }
      desc->writer_owner.store(0u, std::memory_order_relaxed);

      const uint32_t seq = hot->write_seq.fetch_add(1u, std::memory_order_acq_rel) & kSeqMask;
      desc->seq.store(seq, std::memory_order_relaxed);

      // Publish slot from exclusive Reclaiming -> Published with release semantics.
      desc->lease_state.store(PackLease(gen16_, kFramePublished, 0u), std::memory_order_release);

      SeqEntry* seq_entry = view_.seq_at(seq & view_.seq_ring_mask);
      seq_entry->slot_packed.store((gen16_ << 16u) | (slot_idx_ & 0xFFFFu), std::memory_order_relaxed);
      seq_entry->seq_tag.store(MakeSeqTag(seq), std::memory_order_release);

      PublishLatestSeq(hot, seq);
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      const ShmDoorbell db = doorbell_;
      const ShmDoorbellMode mode = doorbell_mode_;
      reset_local();
      detail::ShmSignalDoorbell(db, mode, hot->wake_waiters);
      return true;
    }

    bool commit_full(const MetaT& meta = MetaT{}) noexcept { return commit(capacity_, meta); }

    void cancel() noexcept {
      if (!valid()) return;
      PoolHotBlock* hot = view_.hot();
      if (ZERORING_LIKELY(hot->epoch.load(std::memory_order_acquire) == epoch_)) {
        SlotDesc* desc = view_.desc_at(slot_idx_);
        uint32_t cur_ls = PackLease(gen16_, kFrameWriting, 0u);
        const uint32_t next_gen = NextGen16(cur_ls);
        if (desc->lease_state.compare_exchange_strong(cur_ls, PackLease(next_gen, kFrameReclaiming, 0u),
                                                      std::memory_order_acq_rel, std::memory_order_relaxed)) {
          desc->writer_owner.store(0u, std::memory_order_relaxed);
          desc->lease_state.store(PackLease(next_gen, kFrameFree, 0u), std::memory_order_release);
        }
      }
      reset_local();
    }

   private:
    friend class Writer;

    Reservation(const PoolView& view, std::byte* payload, uint32_t cap, uint32_t slot_idx, uint32_t gen16,
                uint32_t epoch, ShmDoorbell db, ShmDoorbellMode mode) noexcept
        : view_(view),
          payload_(payload),
          capacity_(cap),
          slot_idx_(slot_idx),
          gen16_(gen16),
          epoch_(epoch),
          doorbell_(db),
          doorbell_mode_(mode) {}

    void reset_local() noexcept {
      view_ = PoolView{};
      payload_ = nullptr;
      capacity_ = 0u;
      slot_idx_ = 0u;
      gen16_ = 0u;
      epoch_ = 0u;
      doorbell_ = ShmDoorbell{};
      doorbell_mode_ = ShmDoorbellMode::kOnWaiter;
    }

    PoolView view_{};
    std::byte* payload_{nullptr};
    uint32_t capacity_{0u};
    uint32_t slot_idx_{0u};
    uint32_t gen16_{0u};
    uint32_t epoch_{0u};
    ShmDoorbell doorbell_{};
    ShmDoorbellMode doorbell_mode_{ShmDoorbellMode::kOnWaiter};
  };

  // ---------------------------------------------------------------------------
  // View (move-only zero-copy RAII reader lease; safe to outlive `Reader`!)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD View {
   public:
    View() noexcept = default;
    View(const View&) = delete;
    View& operator=(const View&) = delete;

    View(View&& other) noexcept
        : view_(other.view_),
          data_(other.data_),
          size_(other.size_),
          seq_(other.seq_),
          epoch_(other.epoch_),
          slot_idx_(other.slot_idx_),
          held_token_(other.held_token_),
          ep_slot_(other.ep_slot_),
          held_idx_(other.held_idx_),
          meta_(other.meta_) {
      other.reset_local();
    }

    View& operator=(View&& other) noexcept {
      if (this != &other) {
        release();
        view_ = other.view_;
        data_ = other.data_;
        size_ = other.size_;
        seq_ = other.seq_;
        epoch_ = other.epoch_;
        slot_idx_ = other.slot_idx_;
        held_token_ = other.held_token_;
        ep_slot_ = other.ep_slot_;
        held_idx_ = other.held_idx_;
        meta_ = other.meta_;
        other.reset_local();
      }
      return *this;
    }

    ~View() noexcept { release(); }

    explicit operator bool() const noexcept { return data_ != nullptr; }
    bool valid() const noexcept { return data_ != nullptr; }
    const void* data() const noexcept { return data_; }
    const std::byte* bytes() const noexcept { return data_; }
#if ZERORING_HAS_SPAN
    std::span<const std::byte> byte_span() const noexcept { return {data_, data_ != nullptr ? size_ : 0u}; }
#endif
    uint32_t size() const noexcept { return size_; }
    uint32_t seq() const noexcept { return seq_; }
    uint32_t epoch() const noexcept { return epoch_; }
    uint32_t slot_index() const noexcept { return slot_idx_; }
    uint32_t generation() const noexcept { return (held_token_ >> 16u) & 0xFFFFu; }
    const MetaT& meta() const noexcept { return meta_; }

    void release() noexcept {
      if (!valid()) return;

      if (ZERORING_LIKELY(view_.hot()->epoch.load(std::memory_order_acquire) == epoch_)) {
        bool should_dec = true;
        HeldEndpoint* ep = nullptr;
        if (ep_slot_ >= 0 && held_idx_ >= 0 && held_token_ != 0u) {
          ep = view_.held_at(static_cast<uint32_t>(ep_slot_));
          uint32_t expected = held_token_;
          if (!ep->held[held_idx_].compare_exchange_strong(expected, 0u, std::memory_order_acq_rel,
                                                           std::memory_order_acquire)) {
            should_dec = false;
          }
        }

        if (should_dec) {
          DecrementReaderForGen(view_.desc_at(slot_idx_), (held_token_ >> 16u) & 0xFFFFu);
        }

        if (should_dec && ep != nullptr) {
          std::atomic_thread_fence(std::memory_order_seq_cst);
          if (ep->state.load(std::memory_order_acquire) == kEpDetachedWithViews && !EndpointHasHeldFrames(ep)) {
            uint32_t exp_st = kEpDetachedWithViews;
            if (ep->state.compare_exchange_strong(exp_st, kEpBusy, std::memory_order_acq_rel,
                                                  std::memory_order_acquire)) {
              if (!EndpointHasHeldFrames(ep)) {
                ep->owner_id.store(0u, std::memory_order_relaxed);
                ep->state.store(kEpFree, std::memory_order_release);
              } else {
                ep->state.store(kEpDetachedWithViews, std::memory_order_release);
              }
            }
          }
        }
      }

      reset_local();
    }

   private:
    friend class Reader;

    View(const PoolView& view, const std::byte* data, uint32_t size, uint32_t seq, uint32_t epoch, uint32_t slot_idx,
         uint32_t held_token, int32_t ep_slot, int32_t held_idx, const MetaT& meta) noexcept
        : view_(view),
          data_(data),
          size_(size),
          seq_(seq),
          epoch_(epoch),
          slot_idx_(slot_idx),
          held_token_(held_token),
          ep_slot_(ep_slot),
          held_idx_(held_idx),
          meta_(meta) {}

    void reset_local() noexcept {
      view_ = PoolView{};
      data_ = nullptr;
      size_ = 0u;
      seq_ = 0u;
      epoch_ = 0u;
      slot_idx_ = 0u;
      held_token_ = 0u;
      ep_slot_ = -1;
      held_idx_ = -1;
    }

    PoolView view_{};
    const std::byte* data_{nullptr};
    uint32_t size_{0u};
    uint32_t seq_{0u};
    uint32_t epoch_{0u};
    uint32_t slot_idx_{0u};
    uint32_t held_token_{0u};
    int32_t ep_slot_{-1};
    int32_t held_idx_{-1};
    MetaT meta_{};
  };

  // ---------------------------------------------------------------------------
  // Writer (Multi-Writer Lock-Free Producer with Pigeonhole Pinned-Slot Skip)
  // ---------------------------------------------------------------------------
  class Writer {
   public:
    Writer() noexcept = default;

    explicit Writer(ShmFramePool& pool, uint32_t owner_id = 0u, ShmDoorbell doorbell = {},
                    ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      (void)bind(pool, owner_id, doorbell, mode);
    }

    Writer(const Writer&) = delete;
    Writer& operator=(const Writer&) = delete;

    Writer(Writer&& other) noexcept
        : view_(other.view_),
          owner_id_(other.owner_id_),
          doorbell_(other.doorbell_),
          doorbell_mode_(other.doorbell_mode_),
          registered_(other.registered_) {
      other.view_ = PoolView{};
      other.registered_ = false;
    }

    Writer& operator=(Writer&& other) noexcept {
      if (this != &other) {
        close();
        view_ = other.view_;
        owner_id_ = other.owner_id_;
        doorbell_ = other.doorbell_;
        doorbell_mode_ = other.doorbell_mode_;
        registered_ = other.registered_;
        other.view_ = PoolView{};
        other.registered_ = false;
      }
      return *this;
    }

    ~Writer() noexcept { close(); }

    bool bind(ShmFramePool& pool, uint32_t owner_id = 0u, ShmDoorbell doorbell = {},
              ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      close();
      if (!pool.valid()) return false;
      view_ = pool.view_;
      owner_id_ = owner_id;
      doorbell_ = doorbell;
      doorbell_mode_ = mode;
      view_.hot()->active_writers.fetch_add(1u, std::memory_order_acq_rel);
      registered_ = true;
      return true;
    }

    void close() noexcept {
      if (registered_ && view_.valid()) {
        SubClampedAtomic(view_.hot()->active_writers, 1u);
      }
      registered_ = false;
      view_ = PoolView{};
    }

    explicit operator bool() const noexcept { return registered_ && view_.valid(); }
    bool valid() const noexcept { return registered_ && view_.valid(); }
    uint32_t owner_id() const noexcept { return owner_id_; }
    void set_doorbell(ShmDoorbell db, ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      doorbell_ = db;
      doorbell_mode_ = mode;
    }

    void notify_close() noexcept {
      if (!valid()) return;
      auto* hot = view_.hot();
      hot->closed.store(1u, std::memory_order_release);
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      detail::ShmSignalDoorbell(doorbell_, doorbell_mode_, hot->wake_waiters);
    }

    // Non-blocking: claims an unpinned frame buffer for zero-copy in-place writing (skips all
    // reader-pinned slots and prefers recycling the oldest non-latest Published slot). Returns empty
    // Reservation only if closed or every slot is simultaneously pinned / being written.
    Reservation try_reserve() noexcept {
      if (ZERORING_UNLIKELY(!valid())) return {};
      PoolHotBlock* hot = view_.hot();
      if (ZERORING_UNLIKELY(hot->closed.load(std::memory_order_acquire) != 0u)) {
        return {};
      }
      const uint32_t cur_epoch = hot->epoch.load(std::memory_order_acquire);
      const uint32_t nslots = view_.slot_count;

      for (uint32_t attempt = 0u; attempt < 6u; ++attempt) {
        // Pass 1: claim any Free slot with 0 readers.
        for (uint32_t i = 0u; i < nslots; ++i) {
          SlotDesc* desc = view_.desc_at(i);
          uint32_t ls = desc->lease_state.load(std::memory_order_acquire);
          if (LeaseState(ls) == kFrameFree && LeaseReaders(ls) == 0u) {
            const uint32_t next_gen = NextGen16(ls);
            if (desc->lease_state.compare_exchange_strong(ls, PackLease(next_gen, kFrameWriting, 0u),
                                                          std::memory_order_acq_rel, std::memory_order_acquire)) {
              desc->writer_owner.store(owner_id_, std::memory_order_release);
              return Reservation(view_, view_.frame_data_at(i), view_.frame_bytes, i, next_gen, cur_epoch, doorbell_,
                                 doorbell_mode_);
            }
          }
        }

        // Pass 2: recycle oldest unpinned Published slot (preferring non-latest).
        const uint32_t latest_seq = hot->latest_seq.load(std::memory_order_acquire);
        const bool has_pub = (latest_seq != kInvalidSeq);
        const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & kSeqMask;

        int32_t best_non_latest = -1;
        uint32_t best_non_latest_lag = 0u;
        uint32_t best_non_latest_ls = 0u;

        int32_t best_any = -1;
        uint32_t best_any_lag = 0u;
        uint32_t best_any_ls = 0u;

        for (uint32_t i = 0u; i < nslots; ++i) {
          const SlotDesc* desc = view_.desc_at(i);
          const uint32_t ls = desc->lease_state.load(std::memory_order_acquire);
          if (LeaseState(ls) != kFramePublished || LeaseReaders(ls) != 0u) {
            continue;
          }
          const uint32_t s = desc->seq.load(std::memory_order_acquire) & kSeqMask;
          const uint32_t raw_lag = SeqDiff30(cur_write, s);
          const uint32_t lag = (raw_lag < kSeqHalf) ? raw_lag : 0u;
          if (best_any < 0 || lag > best_any_lag) {
            best_any = static_cast<int32_t>(i);
            best_any_lag = lag;
            best_any_ls = ls;
          }
          if (!has_pub || s != latest_seq) {
            if (best_non_latest < 0 || lag > best_non_latest_lag) {
              best_non_latest = static_cast<int32_t>(i);
              best_non_latest_lag = lag;
              best_non_latest_ls = ls;
            }
          }
        }

        const int32_t chosen = (best_non_latest >= 0) ? best_non_latest : best_any;
        if (chosen < 0) {
          break;
        }
        uint32_t expected_ls = (best_non_latest >= 0) ? best_non_latest_ls : best_any_ls;
        const uint32_t next_gen = NextGen16(expected_ls);
        SlotDesc* desc = view_.desc_at(static_cast<uint32_t>(chosen));
        if (desc->lease_state.compare_exchange_strong(expected_ls, PackLease(next_gen, kFrameWriting, 0u),
                                                      std::memory_order_acq_rel, std::memory_order_acquire)) {
          desc->writer_owner.store(owner_id_, std::memory_order_release);
          return Reservation(view_, view_.frame_data_at(static_cast<uint32_t>(chosen)), view_.frame_bytes,
                             static_cast<uint32_t>(chosen), next_gen, cur_epoch, doorbell_, doorbell_mode_);
        }
      }
      return {};
    }

    ZERORING_NODISCARD bool try_publish(const void* data, uint32_t len, const MetaT& meta = MetaT{}) noexcept {
      if (!valid() || (len > 0u && data == nullptr) || len > view_.frame_bytes) {
        return false;
      }
      Reservation res = try_reserve();
      if (!res) return false;
      if (len > 0u) {
        std::memcpy(res.data(), data, len);
      }
      return res.commit(len, meta);
    }

   private:
    PoolView view_{};
    uint32_t owner_id_{0u};
    ShmDoorbell doorbell_{};
    ShmDoorbellMode doorbell_mode_{ShmDoorbellMode::kOnWaiter};
    bool registered_{false};
  };

  // ---------------------------------------------------------------------------
  // Reader (Multi-Reader Zero-Copy Subscriber with HeldTable Lease Tracking)
  // ---------------------------------------------------------------------------
  class Reader {
   public:
    Reader() noexcept = default;

    explicit Reader(ShmFramePool& pool, SubscribeStart start = SubscribeStart::kTail,
                    ConsumePolicy policy = ConsumePolicy::kSequential, uint32_t owner_id = 0u) noexcept {
      (void)bind(pool, start, policy, owner_id);
    }

    bool bind(ShmFramePool& pool, SubscribeStart start = SubscribeStart::kTail,
              ConsumePolicy policy = ConsumePolicy::kSequential, uint32_t owner_id = 0u) noexcept {
      close();
      start_ = start;
      policy_ = policy;
      owner_id_ = owner_id;
      if (!pool.valid()) return false;
      return bind_internal(pool.view_);
    }

    Reader(const Reader&) = delete;
    Reader& operator=(const Reader&) = delete;

    Reader(Reader&& other) noexcept
        : view_(other.view_),
          start_(other.start_),
          policy_(other.policy_),
          epoch_(other.epoch_),
          next_seq_(other.next_seq_),
          dropped_frames_(other.dropped_frames_),
          owner_id_(other.owner_id_),
          ep_slot_(other.ep_slot_),
          registered_(other.registered_) {
      other.view_ = PoolView{};
      other.ep_slot_ = -1;
      other.registered_ = false;
    }

    Reader& operator=(Reader&& other) noexcept {
      if (this != &other) {
        close();
        view_ = other.view_;
        start_ = other.start_;
        policy_ = other.policy_;
        epoch_ = other.epoch_;
        next_seq_ = other.next_seq_;
        dropped_frames_ = other.dropped_frames_;
        owner_id_ = other.owner_id_;
        ep_slot_ = other.ep_slot_;
        registered_ = other.registered_;
        other.view_ = PoolView{};
        other.ep_slot_ = -1;
        other.registered_ = false;
      }
      return *this;
    }

    ~Reader() noexcept { close(); }

    void close() noexcept {
      if (registered_ && view_.valid() && ep_slot_ >= 0) {
        if (view_.hot()->epoch.load(std::memory_order_acquire) == epoch_) {
          HeldEndpoint* ep = view_.held_at(static_cast<uint32_t>(ep_slot_));
          uint32_t exp = kEpBound;
          if (ep->state.compare_exchange_strong(exp, kEpBusy, std::memory_order_acq_rel, std::memory_order_acquire)) {
            SubClampedAtomic(view_.hot()->active_readers, 1u);
            if (EndpointHasHeldFrames(ep)) {
              ep->state.store(kEpDetachedWithViews, std::memory_order_release);
              std::atomic_thread_fence(std::memory_order_seq_cst);
              if (!EndpointHasHeldFrames(ep)) {
                uint32_t exp_det = kEpDetachedWithViews;
                if (ep->state.compare_exchange_strong(exp_det, kEpBusy, std::memory_order_acq_rel,
                                                      std::memory_order_acquire)) {
                  if (!EndpointHasHeldFrames(ep)) {
                    ep->owner_id.store(0u, std::memory_order_relaxed);
                    ep->state.store(kEpFree, std::memory_order_release);
                  } else {
                    ep->state.store(kEpDetachedWithViews, std::memory_order_release);
                  }
                }
              }
            } else {
              ep->owner_id.store(0u, std::memory_order_relaxed);
              ep->state.store(kEpFree, std::memory_order_release);
            }
          }
        }
      }
      ep_slot_ = -1;
      registered_ = false;
      view_ = PoolView{};
    }

    explicit operator bool() const noexcept { return registered_ && view_.valid() && ep_slot_ >= 0; }
    bool valid() const noexcept { return registered_ && view_.valid() && ep_slot_ >= 0; }
    uint64_t dropped_frames() const noexcept { return dropped_frames_; }
    uint32_t epoch() const noexcept { return epoch_; }
    uint32_t owner_id() const noexcept { return owner_id_; }
    int32_t endpoint_slot() const noexcept { return ep_slot_; }
    ConsumePolicy consume_policy() const noexcept { return policy_; }

    bool has_data() const noexcept {
      if (!valid()) return false;
      const PoolHotBlock* hot = view_.hot();
      const uint32_t latest = hot->latest_seq.load(std::memory_order_acquire);
      const uint32_t cur_ep = hot->epoch.load(std::memory_order_acquire);
      if (cur_ep != epoch_) {
        return cur_ep != 0u && latest != kInvalidSeq;
      }
      if (latest == kInvalidSeq) return false;
      const uint32_t after_latest = (latest + 1u) & kSeqMask;
      return SeqAfter30(after_latest, next_seq_);
    }

    // Dekker zero-spin blocking waiter: publishes `wake_waiters`, re-checks `has_data()` / `closed`,
    // and invokes `wait_fn()` or `wait_fn(wake_bell, expected_bell)` (e.g. Linux futex / RTOS sem).
    template <typename WaitFn>
    ZERORING_NODISCARD bool wait_for_data(WaitFn&& wait_fn) noexcept {
      if (!valid()) return false;
      PoolHotBlock* hot = view_.hot();
      return detail::ShmDekkerWait(
          hot->wake_bell, hot->wake_waiters, [this]() noexcept { return has_data(); },
          [hot]() noexcept { return hot->closed.load(std::memory_order_acquire) != 0u; },
          static_cast<WaitFn&&>(wait_fn));
    }

    View try_take(TakeStatus* out_status = nullptr) noexcept {
      auto set_status = [&](TakeStatus s) noexcept {
        if (out_status != nullptr) *out_status = s;
      };
      if (ZERORING_UNLIKELY(!view_.valid())) {
        set_status(TakeStatus::kInvalid);
        return {};
      }

      const PoolHotBlock* hot = view_.hot();
      const uint32_t cur_ep = hot->epoch.load(std::memory_order_acquire);
      if (ZERORING_UNLIKELY(!registered_ || ep_slot_ < 0 || cur_ep != epoch_)) {
        if (cur_ep == 0u) {
          set_status(TakeStatus::kBusy);
          return {};
        }
        const PoolView saved_view = view_;
        ep_slot_ = -1;
        registered_ = false;
        if (!bind_internal(saved_view, /*is_epoch_rebind=*/true)) {
          view_ = saved_view;  // Preserve view_ so subsequent try_take() can retry rebind.
          set_status(TakeStatus::kBusy);
          return {};
        }
      }

      if (hot->latest_seq.load(std::memory_order_acquire) == kInvalidSeq) {
        set_status(TakeStatus::kEmpty);
        return {};
      }

      HeldEndpoint* ep = view_.held_at(static_cast<uint32_t>(ep_slot_));
      int32_t free_held_idx = -1;
      for (uint32_t k = 0u; k < kMaxHeldPerReader; ++k) {
        if (ep->held[k].load(std::memory_order_relaxed) == 0u) {
          free_held_idx = static_cast<int32_t>(k);
          break;
        }
      }
      if (free_held_idx < 0) {
        set_status(TakeStatus::kBusy);
        return {};
      }

      enum class PinResult : uint8_t { kPinned, kNotReady, kRecycled, kHardErr };
      auto try_pin_seq = [&](uint32_t target_seq, uint32_t& out_slot, uint32_t& out_gen16, uint32_t& out_len,
                             uint32_t& out_epoch, TakeStatus& hard_err) noexcept -> PinResult {
        hard_err = TakeStatus::kOk;
        const SeqEntry* seq_entry = view_.seq_at(target_seq & view_.seq_ring_mask);
        const uint32_t expected_tag = MakeSeqTag(target_seq);
        const uint32_t tag1 = seq_entry->seq_tag.load(std::memory_order_acquire);
        if (tag1 != expected_tag) {
          if (tag1 != 0u && SeqAfter30((tag1 >> 1u) & kSeqMask, target_seq)) {
            return PinResult::kRecycled;
          }
          return PinResult::kNotReady;
        }
        const uint32_t packed = seq_entry->slot_packed.load(std::memory_order_acquire);
        const uint32_t tag2 = seq_entry->seq_tag.load(std::memory_order_acquire);
        if (tag2 != expected_tag) {
          return PinResult::kRecycled;
        }
        const uint32_t gen16 = (packed >> 16u) & 0xFFFFu;
        const uint32_t slot_idx = packed & 0xFFFFu;
        if (ZERORING_UNLIKELY(slot_idx >= view_.slot_count || gen16 == 0u)) {
          hard_err = TakeStatus::kCorrupted;
          return PinResult::kHardErr;
        }

        SlotDesc* desc = view_.desc_at(slot_idx);
        uint32_t ls = desc->lease_state.load(std::memory_order_acquire);
        for (;;) {
          if (LeaseGen(ls) != gen16 || LeaseState(ls) != kFramePublished) {
            // Writer published `kFramePublished` before `seq_tag`, so mismatch proves recycling.
            return PinResult::kRecycled;
          }
          if (ZERORING_UNLIKELY(LeaseReaders(ls) == kReadersMask)) {
            hard_err = TakeStatus::kBusy;
            return PinResult::kHardErr;
          }
          if (desc->lease_state.compare_exchange_weak(ls, ls + 1u, std::memory_order_acq_rel,
                                                      std::memory_order_acquire)) {
            break;
          }
        }

        const uint32_t desc_seq = desc->seq.load(std::memory_order_acquire) & kSeqMask;
        const uint32_t actual_len = desc->actual_len.load(std::memory_order_relaxed);
        const uint32_t desc_ep = desc->epoch.load(std::memory_order_relaxed);
        if (ZERORING_UNLIKELY(desc_seq != target_seq)) {
          DecrementReaderForGen(desc, gen16);
          return PinResult::kRecycled;
        }
        if (ZERORING_UNLIKELY(actual_len > view_.frame_bytes)) {
          DecrementReaderForGen(desc, gen16);
          hard_err = TakeStatus::kCorrupted;
          return PinResult::kHardErr;
        }

        out_slot = slot_idx;
        out_gen16 = gen16;
        out_len = actual_len;
        out_epoch = desc_ep;
        return PinResult::kPinned;
      };

      auto build_view = [&](uint32_t target_seq, uint32_t slot_idx, uint32_t gen16, uint32_t actual_len,
                            uint32_t desc_ep) noexcept -> View {
        const uint32_t tok = MakeHeldToken(gen16, slot_idx);
        ep->held[free_held_idx].store(tok, std::memory_order_release);
        MetaT meta{};
        if constexpr (kHasMeta) {
          std::memcpy(&meta, view_.meta_ptr_at(slot_idx), sizeof(MetaT));
        }
        set_status(TakeStatus::kOk);
        return View(view_, view_.frame_data_at(slot_idx), actual_len, target_seq, desc_ep, slot_idx, tok, ep_slot_,
                    free_held_idx, meta);
      };

      if (policy_ == ConsumePolicy::kLatest) {
        uint32_t spins = 0u;
        for (uint32_t retry = 0u; retry < 8u; ++retry) {
          const uint32_t latest = hot->latest_seq.load(std::memory_order_acquire);
          if (latest == kInvalidSeq) {
            set_status(TakeStatus::kEmpty);
            return {};
          }
          const uint32_t after_latest = (latest + 1u) & kSeqMask;
          if (!SeqAfter30(after_latest, next_seq_)) {
            set_status(TakeStatus::kEmpty);
            return {};
          }
          uint32_t slot_idx = 0u, gen16 = 0u, actual_len = 0u, desc_ep = 0u;
          TakeStatus hard_err = TakeStatus::kOk;
          const PinResult pr = try_pin_seq(latest, slot_idx, gen16, actual_len, desc_ep, hard_err);
          if (pr != PinResult::kPinned) {
            if (pr == PinResult::kHardErr) {
              set_status(hard_err);
              return {};
            }
            detail::SpinBackoffStep(spins);
            continue;
          }
          const uint32_t skipped = SeqDiff30(latest, next_seq_);
          if (skipped > 0u && skipped < kSeqHalf) {
            dropped_frames_ += skipped;
          }
          next_seq_ = after_latest;
          return build_view(latest, slot_idx, gen16, actual_len, desc_ep);
        }
        set_status(TakeStatus::kEmpty);
        return {};
      }

      // ConsumePolicy::kSequential
      const uint32_t max_iters = view_.seq_ring_size * 4u + 64u;
      uint32_t not_ready_retries = 0u;
      uint32_t spins = 0u;
      for (uint32_t iter = 0u; iter < max_iters; ++iter) {
        const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & kSeqMask;
        const uint32_t avail = SeqDiff30(cur_write, next_seq_);
        if (avail == 0u || avail >= kSeqHalf) {
          set_status(TakeStatus::kEmpty);
          return {};
        }

        if (avail > view_.seq_ring_size) {
          const uint32_t oldest = (cur_write - view_.seq_ring_size) & kSeqMask;
          dropped_frames_ += SeqDiff30(oldest, next_seq_);
          next_seq_ = oldest;
          not_ready_retries = 0u;
        }

        const uint32_t desired = next_seq_;
        uint32_t slot_idx = 0u, gen16 = 0u, actual_len = 0u, desc_ep = 0u;
        TakeStatus hard_err = TakeStatus::kOk;
        const PinResult pr = try_pin_seq(desired, slot_idx, gen16, actual_len, desc_ep, hard_err);
        if (pr == PinResult::kPinned) {
          next_seq_ = (desired + 1u) & kSeqMask;
          return build_view(desired, slot_idx, gen16, actual_len, desc_ep);
        }
        if (pr == PinResult::kHardErr) {
          set_status(hard_err);
          return {};
        }
        if (pr == PinResult::kRecycled) {
          ++dropped_frames_;
          next_seq_ = (desired + 1u) & kSeqMask;
          not_ready_retries = 0u;
          continue;
        }

        // PinResult::kNotReady: writer incremented `write_seq` and is finishing `seq_tag` store.
        const uint32_t fresh_write = hot->write_seq.load(std::memory_order_acquire) & kSeqMask;
        if (SeqDiff30(fresh_write, desired) > view_.seq_ring_size) {
          not_ready_retries = 0u;
          continue;  // Wrapped; outer loop will jump cleanly.
        }
        if (not_ready_retries < 8u) {
          ++not_ready_retries;
          detail::SpinBackoffStep(spins);
          continue;
        }
        set_status(TakeStatus::kEmpty);
        return {};
      }
      set_status(TakeStatus::kEmpty);
      return {};
    }

   private:
    bool bind_internal(const PoolView& view, bool is_epoch_rebind = false) noexcept {
      view_ = view;
      PoolHotBlock* hot = view_.hot();
      epoch_ = hot->epoch.load(std::memory_order_acquire);

      const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & kSeqMask;
      const uint32_t latest = hot->latest_seq.load(std::memory_order_acquire);
      const SubscribeStart eff_start =
          (is_epoch_rebind && start_ == SubscribeStart::kTail) ? SubscribeStart::kOldestAvailable : start_;

      if (eff_start == SubscribeStart::kLatestSample && latest != kInvalidSeq) {
        next_seq_ = latest;
      } else if (eff_start == SubscribeStart::kOldestAvailable && latest != kInvalidSeq) {
        next_seq_ = cur_write;
        for (uint32_t back = view_.seq_ring_size; back > 0u; --back) {
          const uint32_t s = (cur_write - back) & kSeqMask;
          const SeqEntry* se = view_.seq_at(s & view_.seq_ring_mask);
          const uint32_t expected_tag = MakeSeqTag(s);
          if (se->seq_tag.load(std::memory_order_acquire) != expected_tag) {
            continue;
          }
          const uint32_t packed = se->slot_packed.load(std::memory_order_acquire);
          if (se->seq_tag.load(std::memory_order_acquire) != expected_tag) {
            continue;
          }
          const uint32_t gen16 = (packed >> 16u) & 0xFFFFu;
          const uint32_t slot_idx = packed & 0xFFFFu;
          if (slot_idx >= view_.slot_count || gen16 == 0u) {
            continue;
          }
          const SlotDesc* desc = view_.desc_at(slot_idx);
          const uint32_t ls = desc->lease_state.load(std::memory_order_acquire);
          if (LeaseGen(ls) == gen16 && LeaseState(ls) == kFramePublished &&
              (desc->seq.load(std::memory_order_acquire) & kSeqMask) == s) {
            next_seq_ = s;
            break;
          }
        }
      } else {
        next_seq_ = cur_write;
      }

      int32_t claimed = -1;
      for (uint32_t e = 0u; e < view_.held_slots; ++e) {
        HeldEndpoint* ep = view_.held_at(e);
        uint32_t expected = kEpFree;
        if (ep->state.compare_exchange_strong(expected, kEpBusy, std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
          ep->owner_id.store(owner_id_, std::memory_order_relaxed);
          for (uint32_t k = 0u; k < kMaxHeldPerReader; ++k) {
            ep->held[k].store(0u, std::memory_order_relaxed);
          }
          ep->state.store(kEpBound, std::memory_order_release);
          claimed = static_cast<int32_t>(e);
          break;
        }
      }
      if (claimed < 0) {
        view_ = PoolView{};
        return false;
      }
      ep_slot_ = claimed;
      hot->active_readers.fetch_add(1u, std::memory_order_acq_rel);
      registered_ = true;
      return true;
    }

    PoolView view_{};
    SubscribeStart start_{SubscribeStart::kTail};
    ConsumePolicy policy_{ConsumePolicy::kSequential};
    uint32_t epoch_{0u};
    uint32_t next_seq_{0u};
    uint64_t dropped_frames_{0u};
    uint32_t owner_id_{0u};
    int32_t ep_slot_{-1};
    bool registered_{false};
  };

 private:
  ZERORING_TEST_HOOK_FRIEND

  static PoolView make_view(std::byte* base, const Layout& lay) noexcept {
    PoolView v{};
    v.base = base;
    v.frame_bytes = lay.frame_bytes;
    v.frame_stride = lay.frame_stride;
    v.slot_count = lay.slot_count;
    v.seq_ring_size = lay.seq_ring_size;
    v.seq_ring_mask = lay.seq_ring_size - 1u;
    v.desc_offset = lay.desc_offset;
    v.desc_stride = lay.desc_stride;
    v.seq_ring_offset = lay.seq_ring_offset;
    v.held_offset = lay.held_offset;
    v.held_slots = lay.held_slots;
    v.data_offset = lay.data_offset;
    return v;
  }

  ShmFramePool(const PoolView& view, uint32_t total_bytes) noexcept : view_(view), total_bytes_(total_bytes) {}

  void reset_local() noexcept {
    view_ = PoolView{};
    total_bytes_ = 0u;
  }

  PoolView view_{};
  uint32_t total_bytes_{0u};
};

}  // namespace zeroring

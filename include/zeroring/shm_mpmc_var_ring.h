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
#include "detail/shm_consumer_table.h"

namespace zeroring {

// Configuration for `ShmMpmcVarRing<MetaT, LineBytes>`.
struct ShmMpmcVarOptions {
  uint32_t max_payload_bytes{0u};       // 0 => arena_bytes / 2; else <= arena_bytes / 2
  uint32_t payload_align{64u};          // Power of 2 in [4, 128]; default 64 B for SIMD/DMA
  uint32_t queue_depth{8u};             // Logical descriptor depth (pow2 in [2, 2048]); phys = 2 * depth
  uint32_t arena_bytes{65536u};         // Contiguous circular byte arena (pow2 in [64, 512 MiB])
  uint32_t max_readers{8u};             // HeldTable endpoint slots in [1, 32]
  uint32_t max_tracked_consumers{16u};  // ConsumerTable slots in [1, 32]
  OverflowPolicy overflow_policy{OverflowPolicy::kDropOldest};
  RetentionPolicy retention_policy{RetentionPolicy::kDefault};
  bool drop_when_no_readers{true};  // Under kWaitAllReaders: if false, protect unread frames via floor_seq
};

/**
 * @brief Pointer-free, 32-bit lock-free single-block shared-memory variable-length zero-copy ring.
 *
 * Unifies zero-hole circular byte-arena allocation with multi-writer/multi-reader zero-copy
 * `View` leases across POSIX `mmap` IPC or heterogeneous multi-core shared SRAM:
 *  - **Single 32-bit packed CAS `(head_granule_19b << 13) | prod_seq_13b`**: atomically claims
 *    both a descriptor slot and a contiguous byte span with zero 64-bit atomics (`0 __atomic_*_8`).
 *  - **Uncontended Shrink-on-Commit**: `Reservation::commit(actual_len)` rewinds unused trailing granules
 *    in O(1) via a single 32-bit CAS (zero internal holes).
 *  - **Zero-copy RAII `View` + `HeldTable` + `ConsumerTable`**: supports multi-writer, competing
 *    Kafka-style Consumer Groups (`group_id != 0`), mixed per-reader `kStrict`/`kBestEffort`,
 *    `RetentionPolicy::kAtLeastOneConsumed`, `ConsumePolicy::kLatest`, `SubscribeStart::kLatestSample` /
 *    `kOldestAvailable` / `kLatest`, and `View`s outliving their `Reader`.
 *  - **OS-agnostic crash recovery & wakeup hooks**: `reclaim_owner(owner_id)` /
 *    `reclaim_stale_owners(is_dead)` recover dead readers' pinned `View`s, dead strict consumers,
 *    and dead writers' stuck `kSlotWriting` reservations; `wake_bell()` / `wake_waiters()` + `ShmDoorbell`
 *    integrate cleanly with Linux `futex`/`futex_waitv`, `eventfd`, or MCU Mailbox IRQs.
 */
template <typename MetaT = EmptyShmMeta, size_t LineBytes = kDefaultShmLineSize>
class ZERORING_NODISCARD ShmMpmcVarRing {
  static_assert(std::is_trivially_copyable_v<MetaT>,
                "zeroring::ShmMpmcVarRing<MetaT> requires trivially copyable MetaT");
  static_assert(core::IsPowerOfTwo(LineBytes) && LineBytes >= 32u,
                "zeroring::ShmMpmcVarRing LineBytes must be power of two >= 32");

 public:
  using meta_type = MetaT;
  using Options = ShmMpmcVarOptions;
  using ReaderOptions = ShmMpmcReaderOptions;
  using TakeStatus = ShmTakeStatus;

  static constexpr size_t kLineBytes = LineBytes;
  static constexpr uint32_t kMinQueueDepth = 2u;
  static constexpr uint32_t kMaxQueueDepth = 2048u;
  static constexpr uint32_t kMaxPhysSlots = 4096u;
  static constexpr uint32_t kMinArenaBytes = 64u;
  static constexpr uint32_t kMaxArenaBytes = 512u * 1024u * 1024u;  // 512 MiB
  static constexpr uint32_t kMaxArenaGranules = uint32_t{1u} << 18u;
  static constexpr uint32_t kMaxReaders = 32u;
  static constexpr uint32_t kMaxTrackedConsumers = detail::kShmMaxTrackedConsumers;
  static constexpr size_t kMaxHeldPerReader = 8u;

 private:
  static constexpr bool kHasMeta = !std::is_same_v<MetaT, EmptyShmMeta>;
  static constexpr uint32_t kMetaSize = kHasMeta ? static_cast<uint32_t>(sizeof(MetaT)) : 0u;
  static constexpr uint32_t kMetaAlign = kHasMeta ? static_cast<uint32_t>(alignof(MetaT)) : 1u;

  // Packed 32-bit prod_state: (head_granule_19b << 13) | prod_seq_13b
  static constexpr uint32_t kProdSeqBits = 13u;
  static constexpr uint32_t kProdSeqMask = (uint32_t{1u} << kProdSeqBits) - 1u;  // 0x1FFFu
  static constexpr uint32_t kGranuleBits = 19u;
  static constexpr uint32_t kGranuleMask = (uint32_t{1u} << kGranuleBits) - 1u;  // 0x7FFFFu

  // Descriptor lease_state: (gen16 << 16) | ring_bit15 | active_readers_15b
  static constexpr uint32_t kLeaseReadersMask = 0x7FFFu;
  static constexpr uint32_t kLeaseRingBit = 0x8000u;

  // Policy flag bits stored in VarConfigBlock::policy_flags
  static constexpr uint32_t kFlagWaitAll = 1u << 0u;
  static constexpr uint32_t kFlagAtLeastOne = 1u << 1u;
  static constexpr uint32_t kFlagDropNoReaders = 1u << 2u;

  // HeldEndpoint states
  static constexpr uint32_t kEpFree = 0u;
  static constexpr uint32_t kEpBound = 1u;
  static constexpr uint32_t kEpDetachedWithViews = 2u;
  static constexpr uint32_t kEpBusy = 3u;
  static constexpr uint32_t kEpReclaiming = 4u;
  static constexpr uint32_t kNoConsumerSlot = 0xFFFFFFFFu;

  static constexpr uint32_t PackProdState(uint32_t head_gran, uint32_t seq13) noexcept {
    return ((head_gran & kGranuleMask) << kProdSeqBits) | (seq13 & kProdSeqMask);
  }
  static constexpr uint32_t UnpackHeadGran(uint32_t state) noexcept { return (state >> kProdSeqBits) & kGranuleMask; }
  static constexpr uint32_t UnpackSeq13(uint32_t state) noexcept { return state & kProdSeqMask; }
  static constexpr uint32_t NextGen16(uint32_t prev_lease_state) noexcept {
    const uint32_t next = ((prev_lease_state >> 16u) + 1u) & 0xFFFFu;
    return next == 0u ? 1u : next;
  }
  static constexpr uint32_t MakeHeldToken(uint32_t gen16, uint32_t phys_idx) noexcept {
    return ((gen16 & 0xFFFFu) << 16u) | 0x8000u | (phys_idx & 0x7FFFu);
  }

  // Fixed 96-byte immutable geometry header (read-only after CreateInPlace).
  struct VarConfigBlock {
    uint32_t arena_bytes;
    uint32_t granule_bytes;
    uint32_t granule_shift;
    uint32_t arena_granules;
    uint32_t payload_align;
    uint32_t max_payload_bytes;
    uint32_t queue_depth;
    uint32_t physical_slots;
    uint32_t consumer_table_offset;
    uint32_t consumer_table_slots;
    uint32_t consumer_table_stride;
    uint32_t desc_offset;
    uint32_t desc_stride;
    uint32_t held_offset;
    uint32_t held_slots;
    uint32_t held_stride;
    uint32_t arena_offset;
    uint32_t policy_flags;
    uint32_t meta_size;
    uint32_t meta_align;
    uint32_t config_checksum;
    uint32_t reserved[3];

    static constexpr uint32_t ComputeChecksum(const VarConfigBlock& c) noexcept {
      uint32_t h = 2166136261u;
      h = detail::ShmHashStep(h, c.arena_bytes);
      h = detail::ShmHashStep(h, c.granule_bytes);
      h = detail::ShmHashStep(h, c.granule_shift);
      h = detail::ShmHashStep(h, c.arena_granules);
      h = detail::ShmHashStep(h, c.payload_align);
      h = detail::ShmHashStep(h, c.max_payload_bytes);
      h = detail::ShmHashStep(h, c.queue_depth);
      h = detail::ShmHashStep(h, c.physical_slots);
      h = detail::ShmHashStep(h, c.consumer_table_offset);
      h = detail::ShmHashStep(h, c.consumer_table_slots);
      h = detail::ShmHashStep(h, c.consumer_table_stride);
      h = detail::ShmHashStep(h, c.desc_offset);
      h = detail::ShmHashStep(h, c.desc_stride);
      h = detail::ShmHashStep(h, c.held_offset);
      h = detail::ShmHashStep(h, c.held_slots);
      h = detail::ShmHashStep(h, c.held_stride);
      h = detail::ShmHashStep(h, c.arena_offset);
      h = detail::ShmHashStep(h, c.policy_flags);
      h = detail::ShmHashStep(h, c.meta_size);
      h = detail::ShmHashStep(h, c.meta_align);
      return h;
    }

    uint32_t expected_checksum() const noexcept { return ComputeChecksum(*this); }
  };

  // Fixed 32-byte isolated hot arena control block.
  struct VarArenaHotBlock {
    std::atomic<uint32_t> prod_state;       // (head_granule_19b << 13) | prod_seq_13b
    std::atomic<uint32_t> release_seq13;    // oldest un-reclaimed 13-bit slot index
    std::atomic<uint32_t> tail_granules;    // reclaimed granule counter (mod 2^19)
    std::atomic<uint32_t> oldest_ring_seq;  // oldest 30-bit seq still live in ring
    uint32_t reserved[4];
  };

  // Fixed 48-byte per-slot descriptor; optional `MetaT` follows at `kMetaOffsetInDesc`.
  struct VarSlotDesc {
    std::atomic<uint32_t> slot_tag;          // (seq30 << 2) | state2
    std::atomic<uint32_t> lease_state;       // (gen16 << 16) | ring_bit15 | readers15
    std::atomic<uint32_t> slot_seq;          // 30-bit sequence for current turn
    std::atomic<uint32_t> payload_offset;    // byte offset from arena base
    std::atomic<uint32_t> actual_len;        // committed byte length
    std::atomic<uint32_t> capacity;          // usable reserved byte capacity
    std::atomic<uint32_t> claimed_granules;  // total granules claimed (incl. wrap pad)
    std::atomic<uint32_t> epoch;             // ring epoch
    std::atomic<uint32_t> write_end_gran;    // 19-bit head_granule after claim
    std::atomic<uint32_t> writer_owner;      // caller owner_id for dead-writer recovery
    std::atomic<uint32_t> consumed_mark;     // (seq30 << 1) | 1 once consumed by >= 1 reader
    uint32_t reserved;
  };

  // Fixed 48-byte per-reader held-view table entry (strided to >= max(LineBytes, 64B)).
  struct HeldEndpoint {
    std::atomic<uint32_t> state;
    std::atomic<uint32_t> owner_id;
    std::atomic<uint32_t> consumer_slot;
    uint32_t reserved;
    std::atomic<uint32_t> held[kMaxHeldPerReader];
  };

#ifndef ZERORING_RELACY_MODE
  static_assert(sizeof(VarConfigBlock) == 96u, "VarConfigBlock must be fixed 96B ABI");
  static_assert(sizeof(VarArenaHotBlock) == 32u, "VarArenaHotBlock must be fixed 32B ABI");
  static_assert(sizeof(VarSlotDesc) == 48u, "VarSlotDesc must be fixed 48B ABI");
  static_assert(sizeof(HeldEndpoint) == 48u, "HeldEndpoint must be fixed 48B ABI");
#endif

  static constexpr size_t kConfigOffset = detail::ShmAlignUp(sizeof(detail::ShmHeader), LineBytes);
  static constexpr size_t kHotOffset = kConfigOffset + detail::ShmAlignUp(sizeof(VarConfigBlock), LineBytes);
  static constexpr size_t kArenaHotOffset =
      kHotOffset + detail::ShmAlignUp(sizeof(detail::ShmMpmcHotCommon), LineBytes);
  static constexpr size_t kConsumerTableOffset =
      kArenaHotOffset + detail::ShmAlignUp(sizeof(VarArenaHotBlock), LineBytes);
  static constexpr size_t kConsumerStride = detail::ShmAlignUp(sizeof(detail::ShmConsumerEntry), LineBytes);
  static constexpr size_t kDescAlign = detail::ShmMax(LineBytes, static_cast<size_t>(kMetaAlign));
  static constexpr size_t kMetaOffsetInDesc =
      kHasMeta ? detail::ShmAlignUp(sizeof(VarSlotDesc), static_cast<size_t>(kMetaAlign)) : sizeof(VarSlotDesc);
  static constexpr size_t kDescStride =
      detail::ShmAlignUp(kHasMeta ? (kMetaOffsetInDesc + sizeof(MetaT)) : sizeof(VarSlotDesc), kDescAlign);
  static constexpr size_t kHeldStride = detail::ShmAlignUp(sizeof(HeldEndpoint), detail::ShmMax(LineBytes, size_t{64}));

  struct Layout {
    uint32_t arena_bytes{0u};
    uint32_t granule_bytes{0u};
    uint32_t granule_shift{0u};
    uint32_t arena_granules{0u};
    uint32_t payload_align{0u};
    uint32_t max_payload_bytes{0u};
    uint32_t queue_depth{0u};
    uint32_t physical_slots{0u};
    uint32_t consumer_table_offset{0u};
    uint32_t consumer_table_slots{0u};
    uint32_t consumer_table_stride{0u};
    uint32_t desc_offset{0u};
    uint32_t desc_stride{0u};
    uint32_t held_offset{0u};
    uint32_t held_slots{0u};
    uint32_t held_stride{0u};
    uint32_t arena_offset{0u};
    uint32_t policy_flags{0u};
    size_t total_bytes{0u};
  };

  static uint32_t PackPolicyFlags(const ShmMpmcVarOptions& opt) noexcept {
    uint32_t f = 0u;
    if (opt.overflow_policy == OverflowPolicy::kWaitAllReaders) f |= kFlagWaitAll;
    if (opt.retention_policy == RetentionPolicy::kAtLeastOneConsumed) f |= kFlagAtLeastOne;
    if (opt.drop_when_no_readers) f |= kFlagDropNoReaders;
    return f;
  }

  static bool ComputeLayout(const ShmMpmcVarOptions& opt, Layout& out) noexcept {
    if (!core::IsPowerOfTwo(opt.payload_align) || opt.payload_align < 4u || opt.payload_align > 128u) {
      return false;
    }
    if (opt.queue_depth == 0u || opt.queue_depth > kMaxQueueDepth) return false;
    if (opt.arena_bytes == 0u || opt.arena_bytes > kMaxArenaBytes) return false;
    if (opt.max_readers == 0u || opt.max_readers > kMaxReaders) return false;
    if (opt.max_tracked_consumers == 0u || opt.max_tracked_consumers > kMaxTrackedConsumers) {
      return false;
    }

    uint32_t qdepth = core::RoundUpPowOfTwo(opt.queue_depth);
    if (qdepth < kMinQueueDepth) qdepth = kMinQueueDepth;
    if (qdepth > kMaxQueueDepth) return false;
    const uint32_t phys_slots = qdepth * 2u;
    if (phys_slots > kMaxPhysSlots) return false;

    uint32_t arena_bytes = core::RoundUpPowOfTwo(opt.arena_bytes);
    if (arena_bytes < kMinArenaBytes || arena_bytes > kMaxArenaBytes) return false;

    const uint32_t min_granule = arena_bytes >> 18u;
    uint32_t granule_bytes = opt.payload_align > min_granule ? opt.payload_align : min_granule;
    if (granule_bytes < 8u) granule_bytes = 8u;
    granule_bytes = core::RoundUpPowOfTwo(granule_bytes);
    if (arena_bytes < granule_bytes * 2u) {
      arena_bytes = granule_bytes * 2u;
      if (arena_bytes > kMaxArenaBytes) return false;
    }

    const uint32_t gshift = core::Log2Pow2(granule_bytes);
    const uint32_t arena_granules = arena_bytes >> gshift;
    if (arena_granules < 2u || arena_granules > kMaxArenaGranules) return false;

    const uint32_t max_allowed = arena_bytes >> 1u;
    const uint32_t max_payload = (opt.max_payload_bytes == 0u) ? max_allowed : opt.max_payload_bytes;
    if (max_payload == 0u || max_payload > max_allowed) return false;

    const size_t cons_bytes = static_cast<size_t>(opt.max_tracked_consumers) * kConsumerStride;
    const size_t desc_off = detail::ShmAlignUp(kConsumerTableOffset + cons_bytes, kDescAlign);
    const size_t desc_bytes = static_cast<size_t>(phys_slots) * kDescStride;
    const size_t held_off = detail::ShmAlignUp(desc_off + desc_bytes, detail::ShmMax(LineBytes, size_t{64}));
    const size_t held_bytes = static_cast<size_t>(opt.max_readers) * kHeldStride;
    const size_t arena_align = detail::ShmMax(LineBytes, static_cast<size_t>(opt.payload_align));
    const size_t arena_off = detail::ShmAlignUp(held_off + held_bytes, arena_align);

    if (static_cast<size_t>(arena_bytes) > static_cast<size_t>(std::numeric_limits<uint32_t>::max()) - arena_off) {
      return false;
    }

    out.arena_bytes = arena_bytes;
    out.granule_bytes = granule_bytes;
    out.granule_shift = gshift;
    out.arena_granules = arena_granules;
    out.payload_align = opt.payload_align;
    out.max_payload_bytes = max_payload;
    out.queue_depth = qdepth;
    out.physical_slots = phys_slots;
    out.consumer_table_offset = static_cast<uint32_t>(kConsumerTableOffset);
    out.consumer_table_slots = opt.max_tracked_consumers;
    out.consumer_table_stride = static_cast<uint32_t>(kConsumerStride);
    out.desc_offset = static_cast<uint32_t>(desc_off);
    out.desc_stride = static_cast<uint32_t>(kDescStride);
    out.held_offset = static_cast<uint32_t>(held_off);
    out.held_slots = opt.max_readers;
    out.held_stride = static_cast<uint32_t>(kHeldStride);
    out.arena_offset = static_cast<uint32_t>(arena_off);
    out.policy_flags = PackPolicyFlags(opt);
    out.total_bytes = arena_off + static_cast<size_t>(arena_bytes);
    return true;
  }

  static bool DecrementLeaseReaderForGen(VarSlotDesc* desc, uint32_t expected_gen16) noexcept {
    uint32_t ls = desc->lease_state.load(std::memory_order_acquire);
    for (;;) {
      if ((ls >> 16u) != expected_gen16 || (ls & kLeaseReadersMask) == 0u) return false;
      const uint32_t next_ls = ls - 1u;
      if (desc->lease_state.compare_exchange_weak(ls, next_ls, std::memory_order_acq_rel, std::memory_order_acquire)) {
        return (next_ls & (kLeaseRingBit | kLeaseReadersMask)) == 0u;
      }
    }
  }

  static void ClearLeaseRingBitForGen(VarSlotDesc* desc, uint32_t expected_gen16) noexcept {
    uint32_t ls = desc->lease_state.load(std::memory_order_acquire);
    while ((ls >> 16u) == expected_gen16 && (ls & kLeaseRingBit) != 0u) {
      if (desc->lease_state.compare_exchange_weak(ls, ls & ~kLeaseRingBit, std::memory_order_acq_rel,
                                                  std::memory_order_acquire)) {
        break;
      }
    }
  }

  // ABA-safe ring-bit clear pinned to `expected_seq`: loads `ls` (with its gen16) BEFORE verifying
  // `slot_seq == expected_seq`, then CAS-clears `kLeaseRingBit` preserving `gen16`. A preempted
  // caller can NEVER clear `kLeaseRingBit` on a recycled slot belonging to a newer sequence!
  static bool ClearLeaseRingBitForSeq(VarSlotDesc* desc, uint32_t expected_seq, uint32_t* out_ls = nullptr) noexcept {
    uint32_t ls = desc->lease_state.load(std::memory_order_acquire);
    ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kShmVarBeforeClearRingBit);
    for (;;) {
      const uint32_t cur_seq = desc->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      if (cur_seq != expected_seq) {
        if (out_ls != nullptr) *out_ls = ls;
        return false;
      }
      if ((ls & kLeaseRingBit) == 0u) {
        if (out_ls != nullptr) *out_ls = ls;
        return true;
      }
      const uint32_t next_ls = ls & ~kLeaseRingBit;
      if (desc->lease_state.compare_exchange_weak(ls, next_ls, std::memory_order_seq_cst, std::memory_order_acquire)) {
        if (out_ls != nullptr) *out_ls = next_ls;
        return true;
      }
    }
  }

  static bool EndpointHasAnyHeldViews(const HeldEndpoint* ep) noexcept {
    for (size_t k = 0u; k < kMaxHeldPerReader; ++k) {
      if (ep->held[k].load(std::memory_order_acquire) != 0u) return true;
    }
    return false;
  }

  // Lightweight copyable view stored by value inside Ring, Writer, Reservation, Reader, and View.
  struct RingView {
    std::byte* base{nullptr};
    uint32_t arena_bytes{0u};
    uint32_t granule_bytes{0u};
    uint32_t granule_shift{0u};
    uint32_t arena_granules{0u};
    uint32_t max_payload_bytes{0u};
    uint32_t queue_depth{0u};
    uint32_t physical_slots{0u};
    uint32_t desc_mask{0u};
    uint32_t consumer_table_offset{0u};
    uint32_t consumer_table_slots{0u};
    uint32_t consumer_table_stride{0u};
    uint32_t desc_offset{0u};
    uint32_t desc_stride{0u};
    uint32_t held_offset{0u};
    uint32_t held_slots{0u};
    uint32_t held_stride{0u};
    uint32_t arena_offset{0u};
    uint32_t policy_flags{0u};

    bool valid() const noexcept { return base != nullptr; }

    detail::ShmHeader* header() const noexcept { return reinterpret_cast<detail::ShmHeader*>(base); }
    const VarConfigBlock* config() const noexcept {
      return reinterpret_cast<const VarConfigBlock*>(base + kConfigOffset);
    }
    detail::ShmMpmcHotCommon* hot() const noexcept {
      return reinterpret_cast<detail::ShmMpmcHotCommon*>(base + kHotOffset);
    }
    VarArenaHotBlock* arena_hot() const noexcept { return reinterpret_cast<VarArenaHotBlock*>(base + kArenaHotOffset); }
    std::byte* consumer_table() const noexcept { return base + consumer_table_offset; }
    detail::ShmConsumerEntry* consumer_at(uint32_t idx) const noexcept {
      return detail::ShmConsumerEntryAt(consumer_table(), idx, consumer_table_stride);
    }
    std::byte* desc_raw(uint32_t phys_idx) const noexcept {
      return base + desc_offset + static_cast<size_t>(phys_idx) * desc_stride;
    }
    VarSlotDesc* desc_at(uint32_t phys_idx) const noexcept {
      return reinterpret_cast<VarSlotDesc*>(desc_raw(phys_idx));
    }
    MetaT* desc_meta(uint32_t phys_idx) const noexcept {
      return reinterpret_cast<MetaT*>(desc_raw(phys_idx) + kMetaOffsetInDesc);
    }
    HeldEndpoint* held_at(uint32_t ep_idx) const noexcept {
      return reinterpret_cast<HeldEndpoint*>(base + held_offset + static_cast<size_t>(ep_idx) * held_stride);
    }
    std::byte* arena_base() const noexcept { return base + arena_offset; }

    OverflowPolicy overflow() const noexcept {
      return (policy_flags & kFlagWaitAll) != 0u ? OverflowPolicy::kWaitAllReaders : OverflowPolicy::kDropOldest;
    }
    RetentionPolicy retention() const noexcept {
      return (policy_flags & kFlagAtLeastOne) != 0u ? RetentionPolicy::kAtLeastOneConsumed : RetentionPolicy::kDefault;
    }
    bool drop_when_no_readers() const noexcept { return (policy_flags & kFlagDropNoReaders) != 0u; }

    void advance_consumed_seq() const noexcept {
      auto* h = hot();
      const uint32_t cur = h->consumed_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      const uint32_t cur_write = h->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      const uint32_t span = detail::ShmSeqDiff(cur_write, cur);
      if (span == 0u || span >= detail::kShmSeqHalf) return;
      const uint32_t limit = span > physical_slots ? physical_slots : span;
      uint32_t adv = 0u;
      for (uint32_t i = 0u; i < limit; ++i) {
        const uint32_t s = (cur + i) & detail::kShmSeqMask;
        const VarSlotDesc* d = desc_at(s & desc_mask);
        const uint32_t tag = d->slot_tag.load(std::memory_order_acquire);
        const uint32_t slot_s = d->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
        const bool consumed = (tag == detail::ShmMakeSlotTag(s, detail::kShmSlotCommitted) &&
                               d->consumed_mark.load(std::memory_order_acquire) == detail::ShmMakeConsumedMark(s));
        const bool discarded =
            (tag == detail::ShmMakeSlotTag(s, detail::kShmSlotDiscarded)) || detail::ShmSeqAfter(slot_s, s);
        if (consumed || discarded) {
          ++adv;
        } else {
          break;
        }
      }
      if (adv > 0u) {
        detail::ShmAdvanceSeqMonotonic(h->consumed_seq, (cur + adv) & detail::kShmSeqMask);
      }
    }

    template <typename IsDeadPred>
    bool try_advance_release(IsDeadPred&& is_dead) const noexcept {
      auto* h = hot();
      auto* a = arena_hot();
      const bool is_wait_all = (overflow() == OverflowPolicy::kWaitAllReaders);
      const bool is_at_least_one = (retention() == RetentionPolicy::kAtLeastOneConsumed);

      if (is_at_least_one) {
        advance_consumed_seq();
      }

      bool advanced = false;
      for (;;) {
        uint32_t rel13 = a->release_seq13.load(std::memory_order_acquire) & kProdSeqMask;
        const uint32_t prod13 = UnpackSeq13(a->prod_state.load(std::memory_order_acquire));
        const uint32_t inflight = (prod13 - rel13) & kProdSeqMask;
        if (inflight == 0u || inflight > physical_slots) return advanced;

        const uint32_t cur_write = h->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
        uint32_t min_floor = cur_write;
        const bool has_floor =
            detail::ShmComputeBackpressureFloor(overflow(), retention(), drop_when_no_readers(), h, consumer_table(),
                                                consumer_table_slots, consumer_table_stride, cur_write, &min_floor);

        const uint32_t max_batch = inflight < 32u ? inflight : 32u;
        uint32_t batch = 0u;
        while (batch < max_batch) {
          const uint32_t cand13 = (rel13 + batch) & kProdSeqMask;
          VarSlotDesc* d = desc_at(cand13 & desc_mask);
          const uint32_t s = d->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
          const uint32_t tag = d->slot_tag.load(std::memory_order_acquire);

          if (tag == detail::ShmMakeSlotTag(s, detail::kShmSlotDiscarded)) {
            ++batch;
            continue;
          }
          if (tag == detail::ShmMakeSlotTag(s, detail::kShmSlotCommitted)) {
            uint32_t ls = d->lease_state.load(std::memory_order_acquire);
            if ((ls & kLeaseRingBit) != 0u) {
              const bool beyond_depth = !is_wait_all && detail::ShmSeqDiff(cur_write, s) > queue_depth;
              const bool cleared_by_floor = has_floor && detail::ShmSeqAfter(min_floor, s);
              const bool can_drop =
                  (is_wait_all && cleared_by_floor) || (beyond_depth && (!has_floor || cleared_by_floor));
              if (can_drop) {
                detail::ShmAdvanceSeqMonotonic(a->oldest_ring_seq, (s + 1u) & detail::kShmSeqMask);
                if (!ClearLeaseRingBitForSeq(d, s, &ls)) {
                  break;
                }
              }
            }
            if ((ls & (kLeaseRingBit | kLeaseReadersMask)) == 0u) {
              ++batch;
              continue;
            }
            break;
          }
          if (tag == detail::ShmMakeSlotTag(s, detail::kShmSlotWriting)) {
            const uint32_t wowner = d->writer_owner.load(std::memory_order_acquire);
            if (wowner != 0u && static_cast<bool>(is_dead(wowner))) {
              uint32_t exp_tag = tag;
              if (d->slot_tag.compare_exchange_strong(exp_tag, detail::ShmMakeSlotTag(s, detail::kShmSlotDiscarded),
                                                      std::memory_order_acq_rel, std::memory_order_acquire)) {
                d->writer_owner.store(0u, std::memory_order_release);
                ++batch;
                continue;
              }
            }
          }
          break;
        }

        if (batch == 0u) return advanced;

        const uint32_t next_rel13 = (rel13 + batch) & kProdSeqMask;
        uint32_t exp_rel = rel13;
        if (!a->release_seq13.compare_exchange_strong(exp_rel, next_rel13, std::memory_order_acq_rel,
                                                      std::memory_order_acquire)) {
          continue;
        }

        advanced = true;
        uint32_t total_gran = 0u;
        for (uint32_t i = 0u; i < batch; ++i) {
          const uint32_t phys = ((rel13 + i) & kProdSeqMask) & desc_mask;
          total_gran += desc_at(phys)->claimed_granules.load(std::memory_order_acquire);
        }
        if (total_gran != 0u) {
          a->tail_granules.fetch_add(total_gran, std::memory_order_release);
        }
        for (uint32_t i = 0u; i < batch; ++i) {
          const uint32_t phys = ((rel13 + i) & kProdSeqMask) & desc_mask;
          VarSlotDesc* d = desc_at(phys);
          const uint32_t cur_s = d->slot_seq.load(std::memory_order_relaxed);
          const uint32_t next_s = (cur_s + physical_slots) & detail::kShmSeqMask;
          d->slot_seq.store(next_s, std::memory_order_release);
          d->slot_tag.store(detail::ShmMakeSlotTag(next_s, detail::kShmSlotEmpty), std::memory_order_release);
        }
      }
    }

    uint32_t reclaim_owner_impl(uint32_t dead_owner_id) const noexcept {
      if (dead_owner_id == 0u) return 0u;
      auto* h = hot();
      const uint32_t dead_tag = dead_owner_id & 0x7FFFFFFFu;
      auto match_dead = [dead_owner_id, dead_tag](uint32_t id) noexcept {
        return id == dead_owner_id || (dead_tag != 0u && id == dead_tag);
      };

      uint32_t reclaimed = 0u;

      // 1. Reclaim HeldEndpoints (pinned zero-copy Views + linked ConsumerTable slots).
      for (uint32_t e = 0u; e < held_slots; ++e) {
        HeldEndpoint* ep = held_at(e);
        uint32_t st = ep->state.load(std::memory_order_acquire);
        if (st != kEpBound && st != kEpDetachedWithViews && st != kEpBusy) continue;
        if (ep->owner_id.load(std::memory_order_acquire) != dead_owner_id) continue;
        if (!ep->state.compare_exchange_strong(st, kEpReclaiming, std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
          continue;
        }
        if (ep->owner_id.load(std::memory_order_relaxed) != dead_owner_id) {
          ep->state.store(st, std::memory_order_release);
          continue;
        }

        for (size_t k = 0u; k < kMaxHeldPerReader; ++k) {
          const uint32_t tok = ep->held[k].exchange(0u, std::memory_order_acq_rel);
          if (tok != 0u) {
            const uint32_t gen16 = (tok >> 16u) & 0xFFFFu;
            const uint32_t phys = tok & 0x7FFFu;
            if (phys < physical_slots) {
              DecrementLeaseReaderForGen(desc_at(phys), gen16);
            }
          }
        }
        if (st == kEpBound || st == kEpBusy) {
          const uint32_t cslot = ep->consumer_slot.load(std::memory_order_relaxed);
          if (cslot < consumer_table_slots) {
            // Pass 0u (not dead_owner_id) as lock owner so our own lock cannot be misidentified as dead,
            // while passing dead_owner_id as unbinding_owner_id so multi-member groups clear stale owner_id
            // and never double-decrement in Step 2!
            detail::ShmConsumerTableUnbind(h, consumer_table(), consumer_table_slots, consumer_table_stride,
                                           static_cast<int8_t>(cslot), 0u, match_dead, dead_owner_id);
          }
          if (st == kEpBound) {
            detail::ShmSubClampedAtomic(h->active_readers, 1u);
          }
        }
        ep->owner_id.store(0u, std::memory_order_relaxed);
        ep->consumer_slot.store(kNoConsumerSlot, std::memory_order_relaxed);
        ep->state.store(kEpFree, std::memory_order_release);
        ++reclaimed;
      }

      // 2. Reclaim any orphaned ConsumerTable entries owned by `dead_owner_id`.
      reclaimed += detail::ShmConsumerTableReclaimOwner(h, consumer_table(), consumer_table_slots,
                                                        consumer_table_stride, dead_owner_id,
                                                        /*dec_active_readers=*/false);

      // 3. Reclaim any stuck kSlotWriting descriptors owned by `dead_owner_id`.
      uint32_t reclaimed_writers = 0u;
      for (uint32_t i = 0u; i < physical_slots; ++i) {
        VarSlotDesc* d = desc_at(i);
        uint32_t tag = d->slot_tag.load(std::memory_order_acquire);
        if (detail::ShmSlotTagState(tag) != detail::kShmSlotWriting) continue;
        if (d->writer_owner.load(std::memory_order_acquire) != dead_owner_id) continue;
        const uint32_t s = detail::ShmSlotTagSeq(tag);
        if (d->slot_tag.compare_exchange_strong(tag, detail::ShmMakeSlotTag(s, detail::kShmSlotDiscarded),
                                                std::memory_order_acq_rel, std::memory_order_acquire)) {
          d->writer_owner.store(0u, std::memory_order_release);
          detail::ShmAdvanceSeqMonotonic(h->write_seq, (s + 1u) & detail::kShmSeqMask);
          ++reclaimed;
          ++reclaimed_writers;
        }
      }
      if (reclaimed_writers > 0u) {
        detail::ShmSubClampedAtomic(h->active_writers, 1u);
        h->wake_bell.fetch_add(1u, std::memory_order_release);
      }

      if (reclaimed > 0u) {
        h->space_bell.fetch_add(1u, std::memory_order_release);
        (void)try_advance_release(detail::ShmNeverDeadPred{});
      }
      return reclaimed;
    }

    template <typename IsDeadPred>
    uint32_t reclaim_stale_impl(IsDeadPred&& is_dead) const noexcept {
      if constexpr (std::is_same_v<std::decay_t<IsDeadPred>, detail::ShmNeverDeadPred>) {
        (void)is_dead;
        return 0u;
      } else {
        uint32_t total = 0u;
        for (uint32_t e = 0u; e < held_slots; ++e) {
          const HeldEndpoint* ep = held_at(e);
          const uint32_t st = ep->state.load(std::memory_order_acquire);
          if (st != kEpBound && st != kEpDetachedWithViews && st != kEpBusy) continue;
          const uint32_t oid = ep->owner_id.load(std::memory_order_acquire);
          if (oid != 0u && static_cast<bool>(is_dead(oid))) {
            total += reclaim_owner_impl(oid);
          }
        }
        total +=
            detail::ShmConsumerTableReclaimStale(hot(), consumer_table(), consumer_table_slots, consumer_table_stride,
                                                 /*dec_active_readers=*/false, is_dead);
        for (uint32_t i = 0u; i < physical_slots; ++i) {
          const VarSlotDesc* d = desc_at(i);
          const uint32_t tag = d->slot_tag.load(std::memory_order_acquire);
          if (detail::ShmSlotTagState(tag) != detail::kShmSlotWriting) continue;
          const uint32_t wowner = d->writer_owner.load(std::memory_order_acquire);
          if (wowner != 0u && static_cast<bool>(is_dead(wowner))) {
            total += reclaim_owner_impl(wowner);
          }
        }
        if (total > 0u) {
          (void)try_advance_release(is_dead);
        }
        return total;
      }
    }
  };

  static void InitViewFromLayout(std::byte* base, const Layout& lay, RingView& out) noexcept {
    out.base = base;
    out.arena_bytes = lay.arena_bytes;
    out.granule_bytes = lay.granule_bytes;
    out.granule_shift = lay.granule_shift;
    out.arena_granules = lay.arena_granules;
    out.max_payload_bytes = lay.max_payload_bytes;
    out.queue_depth = lay.queue_depth;
    out.physical_slots = lay.physical_slots;
    out.desc_mask = lay.physical_slots - 1u;
    out.consumer_table_offset = lay.consumer_table_offset;
    out.consumer_table_slots = lay.consumer_table_slots;
    out.consumer_table_stride = lay.consumer_table_stride;
    out.desc_offset = lay.desc_offset;
    out.desc_stride = lay.desc_stride;
    out.held_offset = lay.held_offset;
    out.held_slots = lay.held_slots;
    out.held_stride = lay.held_stride;
    out.arena_offset = lay.arena_offset;
    out.policy_flags = lay.policy_flags;
  }

  static void InitViewFromConfig(std::byte* base, const VarConfigBlock* cfg, RingView& out) noexcept {
    out.base = base;
    out.arena_bytes = cfg->arena_bytes;
    out.granule_bytes = cfg->granule_bytes;
    out.granule_shift = cfg->granule_shift;
    out.arena_granules = cfg->arena_granules;
    out.max_payload_bytes = cfg->max_payload_bytes;
    out.queue_depth = cfg->queue_depth;
    out.physical_slots = cfg->physical_slots;
    out.desc_mask = cfg->physical_slots - 1u;
    out.consumer_table_offset = cfg->consumer_table_offset;
    out.consumer_table_slots = cfg->consumer_table_slots;
    out.consumer_table_stride = cfg->consumer_table_stride;
    out.desc_offset = cfg->desc_offset;
    out.desc_stride = cfg->desc_stride;
    out.held_offset = cfg->held_offset;
    out.held_slots = cfg->held_slots;
    out.held_stride = cfg->held_stride;
    out.arena_offset = cfg->arena_offset;
    out.policy_flags = cfg->policy_flags;
  }

  ShmMpmcVarRing(const RingView& v, size_t total_bytes) noexcept : view_(v), total_bytes_(total_bytes) {}

 public:
  ShmMpmcVarRing() noexcept = default;
  ShmMpmcVarRing(const ShmMpmcVarRing&) = delete;
  ShmMpmcVarRing& operator=(const ShmMpmcVarRing&) = delete;

  ShmMpmcVarRing(ShmMpmcVarRing&& other) noexcept : view_(other.view_), total_bytes_(other.total_bytes_) {
    other.view_ = RingView{};
    other.total_bytes_ = 0u;
  }

  ShmMpmcVarRing& operator=(ShmMpmcVarRing&& other) noexcept {
    if (this != &other) {
      view_ = other.view_;
      total_bytes_ = other.total_bytes_;
      other.view_ = RingView{};
      other.total_bytes_ = 0u;
    }
    return *this;
  }

  static size_t RequiredBufferBytes(const ShmMpmcVarOptions& opt) noexcept {
    Layout lay{};
    return ComputeLayout(opt, lay) ? lay.total_bytes : 0u;
  }

  static ShmMpmcVarRing CreateInPlace(void* buffer, size_t buffer_bytes, const ShmMpmcVarOptions& opt,
                                      bool bump_epoch_if_existing = false) noexcept {
    Layout lay{};
    if (buffer == nullptr || !ComputeLayout(opt, lay) || buffer_bytes < lay.total_bytes) {
      return {};
    }
    const size_t req_align =
        detail::ShmMax(LineBytes, detail::ShmMax(kDescAlign, static_cast<size_t>(lay.payload_align)));
    if ((reinterpret_cast<uintptr_t>(buffer) & (req_align - 1u)) != 0u) {
      return {};
    }

    auto* base = static_cast<std::byte*>(buffer);
    auto* hdr = reinterpret_cast<detail::ShmHeader*>(base);
    auto* cfg = reinterpret_cast<VarConfigBlock*>(base + kConfigOffset);
    auto* hot = reinterpret_cast<detail::ShmMpmcHotCommon*>(base + kHotOffset);
    auto* ahot = reinterpret_cast<VarArenaHotBlock*>(base + kArenaHotOffset);

    uint32_t next_epoch = 1u;
    uint32_t init_wake_bell = 0u;
    uint32_t init_space_bell = 0u;
    bool bumped_existing = false;
    if (bump_epoch_if_existing && hdr->magic == detail::kShmMagic && hdr->version == detail::kShmVersion &&
        hdr->kind == static_cast<uint32_t>(ShmEngineKind::kMpmcVar) &&
        hdr->line_bytes == static_cast<uint32_t>(LineBytes) && hdr->checksum == hdr->expected_checksum() &&
        hdr->ready.load(std::memory_order_acquire) == detail::kShmStateReady) {
      next_epoch = detail::ShmNextEpoch(hot->epoch.load(std::memory_order_acquire));
      init_wake_bell = hot->wake_bell.load(std::memory_order_acquire) + 1u;
      init_space_bell = hot->space_bell.load(std::memory_order_acquire) + 1u;
      hot->epoch.store(0u, std::memory_order_release);
      hdr->ready.store(detail::kShmStateInit, std::memory_order_seq_cst);
      bumped_existing = true;
    } else if (bump_epoch_if_existing) {
      hdr->ready.store(detail::kShmStateInit, std::memory_order_seq_cst);
    }

    ::new (hdr) detail::ShmHeader{};
    hdr->ready.store(detail::kShmStateInit, std::memory_order_relaxed);
    hdr->magic = detail::kShmMagic;
    hdr->version = detail::kShmVersion;
    hdr->kind = static_cast<uint32_t>(ShmEngineKind::kMpmcVar);
    hdr->line_bytes = static_cast<uint32_t>(LineBytes);
    hdr->elem_size = lay.max_payload_bytes;
    hdr->elem_align = lay.payload_align;
    hdr->capacity = lay.queue_depth;
    hdr->data_offset = lay.arena_offset;
    hdr->aux_offset = lay.desc_offset;
    hdr->aux_count = lay.physical_slots;
    hdr->total_bytes = static_cast<uint32_t>(lay.total_bytes);
    hdr->checksum = hdr->expected_checksum();

    cfg->arena_bytes = lay.arena_bytes;
    cfg->granule_bytes = lay.granule_bytes;
    cfg->granule_shift = lay.granule_shift;
    cfg->arena_granules = lay.arena_granules;
    cfg->payload_align = lay.payload_align;
    cfg->max_payload_bytes = lay.max_payload_bytes;
    cfg->queue_depth = lay.queue_depth;
    cfg->physical_slots = lay.physical_slots;
    cfg->consumer_table_offset = lay.consumer_table_offset;
    cfg->consumer_table_slots = lay.consumer_table_slots;
    cfg->consumer_table_stride = lay.consumer_table_stride;
    cfg->desc_offset = lay.desc_offset;
    cfg->desc_stride = lay.desc_stride;
    cfg->held_offset = lay.held_offset;
    cfg->held_slots = lay.held_slots;
    cfg->held_stride = lay.held_stride;
    cfg->arena_offset = lay.arena_offset;
    cfg->policy_flags = lay.policy_flags;
    cfg->meta_size = kMetaSize;
    cfg->meta_align = kMetaAlign;
    cfg->reserved[0] = 0u;
    cfg->reserved[1] = 0u;
    cfg->reserved[2] = 0u;
    cfg->config_checksum = cfg->expected_checksum();

    detail::ShmInitMpmcHotCommon(hot, 0u, init_wake_bell, init_space_bell);
    ::new (ahot) VarArenaHotBlock{};
    ahot->prod_state.store(0u, std::memory_order_relaxed);
    ahot->release_seq13.store(0u, std::memory_order_relaxed);
    ahot->tail_granules.store(0u, std::memory_order_relaxed);
    ahot->oldest_ring_seq.store(0u, std::memory_order_relaxed);
    ahot->reserved[0] = 0u;
    ahot->reserved[1] = 0u;
    ahot->reserved[2] = 0u;
    ahot->reserved[3] = 0u;

    detail::ShmConsumerTableInit(base + lay.consumer_table_offset, lay.consumer_table_slots, lay.consumer_table_stride);

    RingView v{};
    InitViewFromLayout(base, lay, v);
    const uint32_t init_gen16 = (((next_epoch - 1u) * 257u) & 0xFFFEu) | 1u;
    for (uint32_t i = 0u; i < lay.physical_slots; ++i) {
      auto* d = ::new (v.desc_at(i)) VarSlotDesc{};
      d->slot_tag.store(detail::ShmMakeSlotTag(i, detail::kShmSlotEmpty), std::memory_order_relaxed);
      d->lease_state.store(init_gen16 << 16u, std::memory_order_relaxed);
      d->slot_seq.store(i, std::memory_order_relaxed);
      d->payload_offset.store(0u, std::memory_order_relaxed);
      d->actual_len.store(0u, std::memory_order_relaxed);
      d->capacity.store(0u, std::memory_order_relaxed);
      d->claimed_granules.store(0u, std::memory_order_relaxed);
      d->epoch.store(0u, std::memory_order_relaxed);
      d->write_end_gran.store(0u, std::memory_order_relaxed);
      d->writer_owner.store(0u, std::memory_order_relaxed);
      d->consumed_mark.store(0u, std::memory_order_relaxed);
      d->reserved = 0u;
      if constexpr (kHasMeta) {
        std::memset(v.desc_meta(i), 0, sizeof(MetaT));
      }
    }

    for (uint32_t e = 0u; e < lay.held_slots; ++e) {
      auto* ep = ::new (v.held_at(e)) HeldEndpoint{};
      ep->state.store(kEpFree, std::memory_order_relaxed);
      ep->owner_id.store(0u, std::memory_order_relaxed);
      ep->consumer_slot.store(kNoConsumerSlot, std::memory_order_relaxed);
      ep->reserved = 0u;
      for (size_t k = 0u; k < kMaxHeldPerReader; ++k) {
        ep->held[k].store(0u, std::memory_order_relaxed);
      }
    }

    hot->epoch.store(next_epoch, std::memory_order_release);
    hdr->ready.store(detail::kShmStateReady, std::memory_order_release);
    if (bumped_existing) {
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      hot->space_bell.fetch_add(1u, std::memory_order_release);
    }
    return ShmMpmcVarRing(v, lay.total_bytes);
  }

  static ShmMpmcVarRing AttachExisting(void* buffer, size_t buffer_bytes,
                                       const ShmMpmcVarOptions* expected_opt = nullptr) noexcept {
    const size_t min_hdr = kConsumerTableOffset;
    if (buffer == nullptr || buffer_bytes < min_hdr || (reinterpret_cast<uintptr_t>(buffer) & (LineBytes - 1u)) != 0u) {
      return {};
    }

    auto* base = static_cast<std::byte*>(buffer);
    detail::ShmHeaderSnapshot hs{};
    if (!detail::ShmReadReadyHeaderSnapshot(base, hs)) return {};
    if (hs.magic != detail::kShmMagic || hs.version != detail::kShmVersion ||
        hs.kind != static_cast<uint32_t>(ShmEngineKind::kMpmcVar) ||
        hs.line_bytes != static_cast<uint32_t>(LineBytes) || hs.total_bytes < min_hdr ||
        buffer_bytes < hs.total_bytes) {
      return {};
    }

    // Stack-snapshot immutable config block once to prevent TOCTOU double-reads.
    const VarConfigBlock cfg = *reinterpret_cast<const VarConfigBlock*>(base + kConfigOffset);
    if (reinterpret_cast<const detail::ShmHeader*>(base)->ready.load(std::memory_order_seq_cst) !=
        detail::kShmStateReady) {
      return {};
    }
    if (cfg.config_checksum != cfg.expected_checksum()) return {};
    if (cfg.meta_size != kMetaSize || cfg.meta_align != kMetaAlign) return {};
    if (!core::IsPowerOfTwo(cfg.payload_align) || cfg.payload_align < 4u || cfg.payload_align > 128u ||
        !core::IsPowerOfTwo(cfg.queue_depth) || cfg.queue_depth < kMinQueueDepth || cfg.queue_depth > kMaxQueueDepth ||
        cfg.physical_slots != cfg.queue_depth * 2u || cfg.physical_slots > kMaxPhysSlots ||
        !core::IsPowerOfTwo(cfg.arena_bytes) || cfg.arena_bytes < kMinArenaBytes || cfg.arena_bytes > kMaxArenaBytes ||
        !core::IsPowerOfTwo(cfg.granule_bytes) || cfg.granule_bytes < 8u || cfg.granule_shift >= 31u ||
        (uint32_t{1u} << cfg.granule_shift) != cfg.granule_bytes ||
        cfg.arena_granules != (cfg.arena_bytes >> cfg.granule_shift) || cfg.arena_granules < 2u ||
        cfg.arena_granules > kMaxArenaGranules || cfg.max_payload_bytes == 0u ||
        cfg.max_payload_bytes > (cfg.arena_bytes >> 1u) ||
        cfg.consumer_table_offset != static_cast<uint32_t>(kConsumerTableOffset) || cfg.consumer_table_slots == 0u ||
        cfg.consumer_table_slots > kMaxTrackedConsumers ||
        cfg.consumer_table_stride != static_cast<uint32_t>(kConsumerStride) ||
        cfg.desc_stride != static_cast<uint32_t>(kDescStride) || cfg.held_slots == 0u || cfg.held_slots > kMaxReaders ||
        cfg.held_stride != static_cast<uint32_t>(kHeldStride)) {
      return {};
    }

    const size_t req_align =
        detail::ShmMax(LineBytes, detail::ShmMax(kDescAlign, static_cast<size_t>(cfg.payload_align)));
    if ((reinterpret_cast<uintptr_t>(buffer) & (req_align - 1u)) != 0u) {
      return {};
    }

    const size_t exp_desc_off =
        detail::ShmAlignUp(static_cast<size_t>(cfg.consumer_table_offset) +
                               static_cast<size_t>(cfg.consumer_table_slots) * cfg.consumer_table_stride,
                           kDescAlign);
    const size_t exp_held_off =
        detail::ShmAlignUp(exp_desc_off + static_cast<size_t>(cfg.physical_slots) * cfg.desc_stride,
                           detail::ShmMax(LineBytes, size_t{64}));
    const size_t arena_align = detail::ShmMax(LineBytes, static_cast<size_t>(cfg.payload_align));
    const size_t exp_arena_off =
        detail::ShmAlignUp(exp_held_off + static_cast<size_t>(cfg.held_slots) * cfg.held_stride, arena_align);
    const uint64_t end_bytes = static_cast<uint64_t>(exp_arena_off) + static_cast<uint64_t>(cfg.arena_bytes);
    if (cfg.desc_offset != exp_desc_off || cfg.held_offset != exp_held_off || cfg.arena_offset != exp_arena_off ||
        end_bytes > hs.total_bytes || hs.data_offset != cfg.arena_offset || hs.aux_offset != cfg.desc_offset ||
        hs.aux_count != cfg.physical_slots) {
      return {};
    }

    if (expected_opt != nullptr) {
      Layout exp_lay{};
      if (!ComputeLayout(*expected_opt, exp_lay)) return {};
      if (cfg.arena_bytes != exp_lay.arena_bytes || cfg.max_payload_bytes != exp_lay.max_payload_bytes ||
          cfg.payload_align != exp_lay.payload_align || cfg.queue_depth != exp_lay.queue_depth ||
          cfg.policy_flags != exp_lay.policy_flags || cfg.held_slots != exp_lay.held_slots ||
          cfg.consumer_table_slots != exp_lay.consumer_table_slots) {
        return {};
      }
    }

    RingView v{};
    InitViewFromConfig(base, &cfg, v);
    return ShmMpmcVarRing(v, static_cast<size_t>(hs.total_bytes));
  }

  bool valid() const noexcept { return view_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  size_t total_bytes() const noexcept { return total_bytes_; }

  uint32_t arena_bytes() const noexcept { return view_.arena_bytes; }
  uint32_t granule_bytes() const noexcept { return view_.granule_bytes; }
  uint32_t max_payload_bytes() const noexcept { return view_.max_payload_bytes; }
  uint32_t queue_depth() const noexcept { return view_.queue_depth; }
  uint32_t physical_slots() const noexcept { return view_.physical_slots; }
  OverflowPolicy overflow_policy() const noexcept { return view_.overflow(); }
  RetentionPolicy retention_policy() const noexcept { return view_.retention(); }

  size_t free_arena_bytes() const noexcept {
    if (!valid()) return 0u;
    const uint32_t head = UnpackHeadGran(view_.arena_hot()->prod_state.load(std::memory_order_acquire));
    const uint32_t tail = view_.arena_hot()->tail_granules.load(std::memory_order_acquire) & kGranuleMask;
    const uint32_t used = (head - tail) & kGranuleMask;
    if (used >= view_.arena_granules) return 0u;
    return static_cast<size_t>(view_.arena_granules - used) << view_.granule_shift;
  }

  uint32_t epoch() const noexcept { return valid() ? view_.hot()->epoch.load(std::memory_order_acquire) : 0u; }
  uint32_t active_writers() const noexcept {
    return valid() ? view_.hot()->active_writers.load(std::memory_order_acquire) : 0u;
  }
  uint32_t active_readers() const noexcept {
    return valid() ? view_.hot()->active_readers.load(std::memory_order_acquire) : 0u;
  }
  uint32_t published_count() const noexcept {
    return valid() ? view_.hot()->published_count.load(std::memory_order_acquire) : 0u;
  }

  void close() noexcept {
    if (valid()) {
      view_.hot()->closed.store(1u, std::memory_order_release);
      view_.hot()->wake_bell.fetch_add(1u, std::memory_order_release);
      view_.hot()->space_bell.fetch_add(1u, std::memory_order_release);
    }
  }
  ZERORING_NODISCARD bool is_closed() const noexcept {
    return valid() && view_.hot()->closed.load(std::memory_order_acquire) != 0u;
  }

  std::atomic<uint32_t>* wake_bell() noexcept { return valid() ? &view_.hot()->wake_bell : nullptr; }
  const std::atomic<uint32_t>* wake_bell() const noexcept { return valid() ? &view_.hot()->wake_bell : nullptr; }
  std::atomic<uint32_t>* wake_waiters() noexcept { return valid() ? &view_.hot()->wake_waiters : nullptr; }
  const std::atomic<uint32_t>* wake_waiters() const noexcept { return valid() ? &view_.hot()->wake_waiters : nullptr; }
  std::atomic<uint32_t>* space_bell() noexcept { return valid() ? &view_.hot()->space_bell : nullptr; }
  const std::atomic<uint32_t>* space_bell() const noexcept { return valid() ? &view_.hot()->space_bell : nullptr; }
  std::atomic<uint32_t>* space_waiters() noexcept { return valid() ? &view_.hot()->space_waiters : nullptr; }
  const std::atomic<uint32_t>* space_waiters() const noexcept {
    return valid() ? &view_.hot()->space_waiters : nullptr;
  }

  struct Snapshot {
    bool valid{false};
    bool closed{false};
    uint32_t epoch{0u};
    uint32_t arena_bytes{0u};
    uint32_t max_payload_bytes{0u};
    uint32_t granule_bytes{0u};
    uint32_t queue_depth{0u};
    uint32_t physical_slots{0u};
    uint32_t write_seq{0u};
    uint32_t latest_seq{detail::kShmInvalidSeq};
    uint32_t oldest_ring_seq{0u};
    uint32_t floor_seq{0u};
    uint32_t consumed_seq{0u};
    uint32_t used_granules{0u};
    uint32_t arena_granules{0u};
    uint32_t published_count{0u};
    uint32_t active_writers{0u};
    uint32_t active_readers{0u};
    uint32_t strict_consumer_groups{0u};
    uint32_t pinned_slots{0u};
    uint32_t writing_slots{0u};
    uint32_t wake_bell{0u};
    uint32_t wake_waiters{0u};
    uint32_t space_bell{0u};
    uint32_t space_waiters{0u};
  };

  ZERORING_NODISCARD Snapshot inspect() const noexcept {
    Snapshot s{};
    if (!valid()) return s;
    const auto* hot = view_.hot();
    const auto* ahot = view_.arena_hot();
    s.valid = true;
    s.closed = hot->closed.load(std::memory_order_acquire) != 0u;
    s.epoch = hot->epoch.load(std::memory_order_acquire);
    s.arena_bytes = view_.arena_bytes;
    s.max_payload_bytes = view_.max_payload_bytes;
    s.granule_bytes = view_.granule_bytes;
    s.queue_depth = view_.queue_depth;
    s.physical_slots = view_.physical_slots;
    s.write_seq = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
    s.latest_seq = hot->latest_seq.load(std::memory_order_acquire);
    s.oldest_ring_seq = ahot->oldest_ring_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
    s.floor_seq = hot->floor_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
    s.consumed_seq = hot->consumed_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
    const uint32_t head_gran = UnpackHeadGran(ahot->prod_state.load(std::memory_order_acquire));
    const uint32_t tail_gran = ahot->tail_granules.load(std::memory_order_acquire) & kGranuleMask;
    const uint32_t used_gran = (head_gran - tail_gran) & kGranuleMask;
    s.arena_granules = view_.arena_granules;
    s.used_granules = (used_gran <= view_.arena_granules) ? used_gran : view_.arena_granules;
    s.published_count = hot->published_count.load(std::memory_order_acquire);
    s.active_writers = hot->active_writers.load(std::memory_order_acquire);
    s.active_readers = hot->active_readers.load(std::memory_order_acquire);
    uint32_t mask = hot->strict_mask.load(std::memory_order_acquire);
    while (mask != 0u) {
      mask &= (mask - 1u);
      ++s.strict_consumer_groups;
    }
    for (uint32_t i = 0u; i < view_.physical_slots; ++i) {
      const VarSlotDesc* d = view_.desc_at(i);
      if ((d->lease_state.load(std::memory_order_acquire) & kLeaseReadersMask) != 0u) ++s.pinned_slots;
      if (detail::ShmSlotTagState(d->slot_tag.load(std::memory_order_acquire)) == detail::kShmSlotWriting) {
        ++s.writing_slots;
      }
    }
    s.wake_bell = hot->wake_bell.load(std::memory_order_acquire);
    s.wake_waiters = hot->wake_waiters.load(std::memory_order_acquire);
    s.space_bell = hot->space_bell.load(std::memory_order_acquire);
    s.space_waiters = hot->space_waiters.load(std::memory_order_acquire);
    return s;
  }

  uint32_t reclaim_owner(uint32_t dead_owner_id, ShmDoorbell doorbell = {},
                         ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter, ShmDoorbell space_doorbell = {}) noexcept {
    if (!valid()) return 0u;
    const uint32_t n = view_.reclaim_owner_impl(dead_owner_id);
    if (n > 0u) {
      detail::ShmSignalDoorbell(doorbell, mode, view_.hot()->wake_waiters);
      detail::ShmSignalDoorbell(space_doorbell, mode, view_.hot()->space_waiters);
    }
    return n;
  }

  template <typename IsDeadPred>
  uint32_t reclaim_stale_owners(IsDeadPred&& is_dead, ShmDoorbell doorbell = {},
                                ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter,
                                ShmDoorbell space_doorbell = {}) noexcept {
    if (!valid()) return 0u;
    const uint32_t n = view_.reclaim_stale_impl(is_dead);
    if (n > 0u) {
      detail::ShmSignalDoorbell(doorbell, mode, view_.hot()->wake_waiters);
      detail::ShmSignalDoorbell(space_doorbell, mode, view_.hot()->space_waiters);
    }
    return n;
  }

  bool has_group_delivery_conflict(uint32_t group_id, DeliveryMode delivery) const noexcept {
    if (!valid() || group_id == 0u) return false;
    const bool eff_strict = detail::ShmResolveEffectiveStrict(view_.overflow(), delivery);
    return detail::ShmConsumerTableHasDeliveryConflict(view_.consumer_table(), view_.consumer_table_slots,
                                                       view_.consumer_table_stride, group_id, eff_strict);
  }

#ifdef ZERORING_RELACY_MODE
  void destroy_relacy_atomics() noexcept {
    if (!valid()) return;
    for (uint32_t e = 0u; e < view_.held_slots; ++e) {
      view_.held_at(e)->~HeldEndpoint();
    }
    for (uint32_t i = 0u; i < view_.physical_slots; ++i) {
      view_.desc_at(i)->~VarSlotDesc();
    }
    detail::ShmDestroyConsumerTable(view_.consumer_table(), view_.consumer_table_slots, view_.consumer_table_stride);
    view_.arena_hot()->~VarArenaHotBlock();
    detail::ShmDestroyMpmcHotCommon(view_.hot());
    view_.header()->~ShmHeader();
    view_ = RingView{};
  }
#endif

  class Writer;
  class Reader;

  // ---------------------------------------------------------------------------
  // Reservation (move-only RAII variable-length writer lease with Shrink-on-Commit)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD Reservation {
   public:
    Reservation() noexcept = default;
    Reservation(const Reservation&) = delete;
    Reservation& operator=(const Reservation&) = delete;

    Reservation(Reservation&& other) noexcept
        : view_(other.view_),
          phys_idx_(other.phys_idx_),
          payload_offset_(other.payload_offset_),
          capacity_(other.capacity_),
          seq_(other.seq_),
          next_seq13_(other.next_seq13_),
          epoch_(other.epoch_),
          gen16_(other.gen16_),
          claimed_granules_(other.claimed_granules_),
          write_end_gran_(other.write_end_gran_),
          doorbell_(other.doorbell_),
          doorbell_mode_(other.doorbell_mode_) {
      other.view_ = RingView{};
    }

    Reservation& operator=(Reservation&& other) noexcept {
      if (this != &other) {
        cancel();
        view_ = other.view_;
        phys_idx_ = other.phys_idx_;
        payload_offset_ = other.payload_offset_;
        capacity_ = other.capacity_;
        seq_ = other.seq_;
        next_seq13_ = other.next_seq13_;
        epoch_ = other.epoch_;
        gen16_ = other.gen16_;
        claimed_granules_ = other.claimed_granules_;
        write_end_gran_ = other.write_end_gran_;
        doorbell_ = other.doorbell_;
        doorbell_mode_ = other.doorbell_mode_;
        other.view_ = RingView{};
      }
      return *this;
    }

    ~Reservation() noexcept { cancel(); }

    bool valid() const noexcept { return view_.valid(); }
    explicit operator bool() const noexcept { return valid(); }

    void* data() noexcept { return valid() ? static_cast<void*>(view_.arena_base() + payload_offset_) : nullptr; }
    const void* data() const noexcept {
      return valid() ? static_cast<const void*>(view_.arena_base() + payload_offset_) : nullptr;
    }
    std::byte* bytes() noexcept { return valid() ? (view_.arena_base() + payload_offset_) : nullptr; }
    const std::byte* bytes() const noexcept { return valid() ? (view_.arena_base() + payload_offset_) : nullptr; }
#if ZERORING_HAS_SPAN
    std::span<std::byte> byte_span() noexcept { return {bytes(), valid() ? capacity_ : 0u}; }
    std::span<const std::byte> byte_span() const noexcept { return {bytes(), valid() ? capacity_ : 0u}; }
#endif
    uint32_t payload_offset() const noexcept { return payload_offset_; }
    uint32_t capacity() const noexcept { return capacity_; }
    uint32_t seq() const noexcept { return seq_; }

    bool write_bytes(const void* src, uint32_t len) noexcept {
      if (!valid() || (len > 0u && src == nullptr) || len > capacity_) return false;
      if (len > 0u) std::memcpy(bytes(), src, len);
      return true;
    }

    // Commit `actual_len` (<= capacity()) bytes and shrink unused trailing granules in O(1)
    // when no concurrent writer has claimed behind this reservation.
    ZERORING_NODISCARD bool commit(uint32_t actual_len, const MetaT& meta = MetaT{}) noexcept {
      if (!valid() || actual_len > capacity_) return false;
      RingView v = view_;
      const uint32_t phys = phys_idx_;
      const uint32_t cap = capacity_;
      const uint32_t seq = seq_;
      const uint32_t next_s13 = next_seq13_;
      const uint32_t ep = epoch_;
      const uint32_t gen16 = gen16_;
      const uint32_t claimed_gran = claimed_granules_;
      const uint32_t end_gran = write_end_gran_;
      const ShmDoorbell db = doorbell_;
      const ShmDoorbellMode mode = doorbell_mode_;
      view_ = RingView{};

      auto* hot = v.hot();
      auto* ahot = v.arena_hot();
      if (hot->epoch.load(std::memory_order_acquire) != ep) return false;

      VarSlotDesc* d = v.desc_at(phys);
      const uint32_t writing_tag = detail::ShmMakeSlotTag(seq, detail::kShmSlotWriting);
      if (d->slot_tag.load(std::memory_order_acquire) != writing_tag) {
        return false;
      }

      // 1. Uncontended Shrink-on-Commit using locally cached granule bounds (immune to SHM tampering).
      // Store shrunk `claimed_granules` BEFORE rewinding `prod_state` (and restore if CAS fails)
      // so a SIGKILL mid-shrink can never leave `tail_granules` over-advancing past `head_gran`.
      const uint32_t gbytes = v.granule_bytes;
      const uint32_t gshift = v.granule_shift;
      const uint32_t cap_gran = cap >> gshift;
      const uint32_t act_gran =
          actual_len == 0u ? 1u : static_cast<uint32_t>(detail::ShmAlignUp(actual_len, gbytes) >> gshift);
      bool shrunk_space = false;
      if (act_gran < cap_gran) {
        const uint32_t saved = cap_gran - act_gran;
        if (saved < claimed_gran) {
          const uint32_t rewound_gran = (end_gran - saved) & kGranuleMask;
          uint32_t exp_prod = PackProdState(end_gran, next_s13);
          const uint32_t des_prod = PackProdState(rewound_gran, next_s13);
          d->claimed_granules.store(claimed_gran - saved, std::memory_order_release);
          if (ahot->prod_state.compare_exchange_strong(exp_prod, des_prod, std::memory_order_acq_rel,
                                                       std::memory_order_acquire)) {
            d->capacity.store(act_gran << gshift, std::memory_order_relaxed);
            shrunk_space = true;
          } else {
            d->claimed_granules.store(claimed_gran, std::memory_order_release);
          }
        }
      }

      d->actual_len.store(actual_len, std::memory_order_relaxed);
      d->epoch.store(ep, std::memory_order_relaxed);
      d->consumed_mark.store(0u, std::memory_order_relaxed);
      if constexpr (kHasMeta) {
        std::memcpy(v.desc_meta(phys), &meta, sizeof(MetaT));
      } else {
        (void)meta;
      }

      // `d->lease_state` was already initialized exclusively to `(gen16 << 16) | kLeaseRingBit`
      // in `try_reserve_with_reclaim()` while `slot_tag == kShmSlotEmpty`, so a reclaimed slow
      // writer NEVER overwrites live readers' `lease_state` here!
      uint32_t exp_tag = writing_tag;
      if (!d->slot_tag.compare_exchange_strong(exp_tag, detail::ShmMakeSlotTag(seq, detail::kShmSlotCommitted),
                                               std::memory_order_acq_rel, std::memory_order_acquire)) {
        // Reclaimed concurrently while committing: drop ring bit only if still our gen16.
        ClearLeaseRingBitForGen(d, gen16);
        (void)v.try_advance_release(detail::ShmNeverDeadPred{});
        return false;
      }

      detail::ShmAdvanceSeqMonotonic(hot->write_seq, (seq + 1u) & detail::kShmSeqMask);
      detail::ShmPublishLatestSeq(hot->latest_seq, hot->published_count, seq);
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      if (shrunk_space) {
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (hot->space_waiters.load(std::memory_order_relaxed) != 0u) {
          hot->space_bell.fetch_add(1u, std::memory_order_release);
        }
      }
      detail::ShmSignalDoorbell(db, mode, hot->wake_waiters);

      if (v.overflow() == OverflowPolicy::kDropOldest) {
        const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
        uint32_t min_floor = cur_write;
        const bool has_floor = detail::ShmComputeBackpressureFloor(
            v.overflow(), v.retention(), v.drop_when_no_readers(), hot, v.consumer_table(), v.consumer_table_slots,
            v.consumer_table_stride, cur_write, &min_floor);

        // Dekker check: if concurrent writers pushed oldest_ring_seq past `seq`, drop our ring bit.
        const uint32_t cur_oldest = ahot->oldest_ring_seq.load(std::memory_order_seq_cst) & detail::kShmSeqMask;
        if (detail::ShmSeqAfter(cur_oldest, seq) && (!has_floor || detail::ShmSeqAfter(min_floor, seq))) {
          ClearLeaseRingBitForGen(d, gen16);
        }

        // Enforce logical queue_depth window respecting strict consumers / retention floor.
        uint32_t oldest = ahot->oldest_ring_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
        if (detail::ShmSeqDiff(cur_write, oldest) > v.queue_depth) {
          uint32_t target_oldest = (cur_write - v.queue_depth) & detail::kShmSeqMask;
          if (has_floor && detail::ShmSeqAfter(target_oldest, min_floor)) {
            target_oldest = min_floor;
          }
          if (detail::ShmSeqAfter(target_oldest, oldest)) {
            detail::ShmAdvanceSeqMonotonic(ahot->oldest_ring_seq, target_oldest);
            while (detail::ShmSeqAfter(target_oldest, oldest)) {
              VarSlotDesc* od = v.desc_at(oldest & v.desc_mask);
              (void)ClearLeaseRingBitForSeq(od, oldest);
              oldest = (oldest + 1u) & detail::kShmSeqMask;
            }
          }
        }
        (void)v.try_advance_release(detail::ShmNeverDeadPred{});
      }
      return true;
    }

    void cancel() noexcept {
      if (!valid()) return;
      RingView v = view_;
      const uint32_t phys = phys_idx_;
      const uint32_t seq = seq_;
      const uint32_t ep = epoch_;
      const ShmDoorbell db = doorbell_;
      const ShmDoorbellMode mode = doorbell_mode_;
      view_ = RingView{};

      auto* hot = v.hot();
      if (hot->epoch.load(std::memory_order_acquire) != ep) return;
      VarSlotDesc* d = v.desc_at(phys);
      uint32_t exp_tag = detail::ShmMakeSlotTag(seq, detail::kShmSlotWriting);
      bool discarded = false;
      if (d->slot_tag.compare_exchange_strong(exp_tag, detail::ShmMakeSlotTag(seq, detail::kShmSlotDiscarded),
                                              std::memory_order_acq_rel, std::memory_order_acquire)) {
        d->actual_len.store(0u, std::memory_order_relaxed);
        d->writer_owner.store(0u, std::memory_order_release);
        const uint32_t gen16 = NextGen16(d->lease_state.load(std::memory_order_relaxed));
        d->lease_state.store(gen16 << 16u, std::memory_order_release);
        discarded = true;
      }
      detail::ShmAdvanceSeqMonotonic(hot->write_seq, (seq + 1u) & detail::kShmSeqMask);
      if (v.retention() == RetentionPolicy::kAtLeastOneConsumed) {
        v.advance_consumed_seq();
      }
      const bool advanced = v.try_advance_release(detail::ShmNeverDeadPred{});
      if (discarded || advanced) {
        hot->space_bell.fetch_add(1u, std::memory_order_release);
      }
      if (discarded) {
        hot->wake_bell.fetch_add(1u, std::memory_order_release);
        detail::ShmSignalDoorbell(db, mode, hot->wake_waiters);
      }
    }

   private:
    friend class Writer;

    Reservation(const RingView& v, uint32_t phys, uint32_t off, uint32_t cap, uint32_t seq, uint32_t next_s13,
                uint32_t ep, uint32_t gen16, uint32_t claimed_gran, uint32_t write_end_gran, ShmDoorbell db,
                ShmDoorbellMode mode) noexcept
        : view_(v),
          phys_idx_(phys),
          payload_offset_(off),
          capacity_(cap),
          seq_(seq),
          next_seq13_(next_s13),
          epoch_(ep),
          gen16_(gen16),
          claimed_granules_(claimed_gran),
          write_end_gran_(write_end_gran),
          doorbell_(db),
          doorbell_mode_(mode) {}

    RingView view_{};
    uint32_t phys_idx_{0u};
    uint32_t payload_offset_{0u};
    uint32_t capacity_{0u};
    uint32_t seq_{0u};
    uint32_t next_seq13_{0u};
    uint32_t epoch_{0u};
    uint32_t gen16_{0u};
    uint32_t claimed_granules_{0u};
    uint32_t write_end_gran_{0u};
    ShmDoorbell doorbell_{};
    ShmDoorbellMode doorbell_mode_{ShmDoorbellMode::kOnWaiter};
  };

  // ---------------------------------------------------------------------------
  // View (move-only RAII zero-copy read lease; may outlive its Reader)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD View {
   public:
    View() noexcept = default;
    View(const View&) = delete;
    View& operator=(const View&) = delete;

    View(View&& other) noexcept
        : view_(other.view_),
          phys_idx_(other.phys_idx_),
          payload_offset_(other.payload_offset_),
          size_(other.size_),
          seq_(other.seq_),
          epoch_(other.epoch_),
          held_token_(other.held_token_),
          ep_slot_(other.ep_slot_),
          held_idx_(other.held_idx_),
          meta_(other.meta_),
          space_doorbell_(other.space_doorbell_),
          space_doorbell_mode_(other.space_doorbell_mode_) {
      other.view_ = RingView{};
      other.held_token_ = 0u;
      other.ep_slot_ = -1;
      other.held_idx_ = -1;
    }

    View& operator=(View&& other) noexcept {
      if (this != &other) {
        release();
        view_ = other.view_;
        phys_idx_ = other.phys_idx_;
        payload_offset_ = other.payload_offset_;
        size_ = other.size_;
        seq_ = other.seq_;
        epoch_ = other.epoch_;
        held_token_ = other.held_token_;
        ep_slot_ = other.ep_slot_;
        held_idx_ = other.held_idx_;
        meta_ = other.meta_;
        space_doorbell_ = other.space_doorbell_;
        space_doorbell_mode_ = other.space_doorbell_mode_;
        other.view_ = RingView{};
        other.held_token_ = 0u;
        other.ep_slot_ = -1;
        other.held_idx_ = -1;
      }
      return *this;
    }

    ~View() noexcept { release(); }

    bool valid() const noexcept { return view_.valid(); }
    explicit operator bool() const noexcept { return valid(); }

    const void* data() const noexcept {
      return valid() ? static_cast<const void*>(view_.arena_base() + payload_offset_) : nullptr;
    }
    const std::byte* bytes() const noexcept { return valid() ? (view_.arena_base() + payload_offset_) : nullptr; }
#if ZERORING_HAS_SPAN
    std::span<const std::byte> byte_span() const noexcept { return {bytes(), valid() ? size_ : 0u}; }
#endif
    uint32_t payload_offset() const noexcept { return payload_offset_; }
    uint32_t size() const noexcept { return size_; }
    uint32_t seq() const noexcept { return seq_; }
    uint32_t epoch() const noexcept { return epoch_; }
    const MetaT& meta() const noexcept { return meta_; }

    void release() noexcept {
      if (!valid()) return;
      RingView v = view_;
      const uint32_t phys = phys_idx_;
      const uint32_t ep_num = epoch_;
      const uint32_t tok = held_token_;
      const int8_t ep_s = ep_slot_;
      const int8_t h_idx = held_idx_;
      const ShmDoorbell space_db = space_doorbell_;
      const ShmDoorbellMode space_mode = space_doorbell_mode_;
      view_ = RingView{};
      held_token_ = 0u;
      ep_slot_ = -1;
      held_idx_ = -1;

      if (v.hot()->epoch.load(std::memory_order_acquire) != ep_num) return;

      bool should_dec_lease = true;
      if (ep_s >= 0 && h_idx >= 0 && tok != 0u) {
        HeldEndpoint* ep = v.held_at(static_cast<uint32_t>(ep_s));
        uint32_t exp_tok = tok;
        if (!ep->held[h_idx].compare_exchange_strong(exp_tok, 0u, std::memory_order_acq_rel,
                                                     std::memory_order_acquire)) {
          should_dec_lease = false;
        } else {
          std::atomic_thread_fence(std::memory_order_seq_cst);
          if (ep->state.load(std::memory_order_acquire) == kEpDetachedWithViews && !EndpointHasAnyHeldViews(ep)) {
            uint32_t exp_st = kEpDetachedWithViews;
            if (ep->state.compare_exchange_strong(exp_st, kEpBusy, std::memory_order_acq_rel,
                                                  std::memory_order_acquire)) {
              if (!EndpointHasAnyHeldViews(ep)) {
                ep->owner_id.store(0u, std::memory_order_relaxed);
                ep->consumer_slot.store(kNoConsumerSlot, std::memory_order_relaxed);
                ep->state.store(kEpFree, std::memory_order_release);
              } else {
                ep->state.store(kEpDetachedWithViews, std::memory_order_release);
              }
            }
          }
        }
      }

      if (should_dec_lease) {
        VarSlotDesc* d = v.desc_at(phys);
        const uint32_t gen16 = (tok >> 16u) & 0xFFFFu;
        const bool became_zero = DecrementLeaseReaderForGen(d, gen16);
        if (became_zero || v.overflow() == OverflowPolicy::kWaitAllReaders ||
            v.retention() == RetentionPolicy::kAtLeastOneConsumed ||
            v.hot()->strict_mask.load(std::memory_order_acquire) != 0u) {
          (void)v.try_advance_release(detail::ShmNeverDeadPred{});
          auto* hot = v.hot();
          std::atomic_thread_fence(std::memory_order_seq_cst);
          if (ZERORING_UNLIKELY(space_mode == ShmDoorbellMode::kAlways ||
                                hot->space_waiters.load(std::memory_order_relaxed) != 0u)) {
            hot->space_bell.fetch_add(1u, std::memory_order_release);
            detail::ShmSignalDoorbell(space_db, space_mode, hot->space_waiters);
          }
        }
      }
    }

   private:
    friend class Reader;

    View(const RingView& v, uint32_t phys, uint32_t off, uint32_t sz, uint32_t seq, uint32_t ep, uint32_t tok,
         int8_t ep_slot, int8_t held_idx, const MetaT& meta, ShmDoorbell space_db = {},
         ShmDoorbellMode space_mode = ShmDoorbellMode::kOnWaiter) noexcept
        : view_(v),
          phys_idx_(phys),
          payload_offset_(off),
          size_(sz),
          seq_(seq),
          epoch_(ep),
          held_token_(tok),
          ep_slot_(ep_slot),
          held_idx_(held_idx),
          meta_(meta),
          space_doorbell_(space_db),
          space_doorbell_mode_(space_mode) {}

    RingView view_{};
    uint32_t phys_idx_{0u};
    uint32_t payload_offset_{0u};
    uint32_t size_{0u};
    uint32_t seq_{0u};
    uint32_t epoch_{0u};
    uint32_t held_token_{0u};
    int8_t ep_slot_{-1};
    int8_t held_idx_{-1};
    MetaT meta_{};
    ShmDoorbell space_doorbell_{};
    ShmDoorbellMode space_doorbell_mode_{ShmDoorbellMode::kOnWaiter};
  };

  // ---------------------------------------------------------------------------
  // Writer (multi-writer lock-free variable-length zero-copy producer)
  // ---------------------------------------------------------------------------
  class Writer {
   public:
    Writer() noexcept = default;
    explicit Writer(ShmMpmcVarRing& ring, uint32_t owner_id = 0u, ShmDoorbell doorbell = {},
                    ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      (void)bind(ring, owner_id, doorbell, mode);
    }

    Writer(const Writer&) = delete;
    Writer& operator=(const Writer&) = delete;

    Writer(Writer&& other) noexcept
        : view_(other.view_),
          owner_id_(other.owner_id_),
          doorbell_(other.doorbell_),
          doorbell_mode_(other.doorbell_mode_),
          cached_tail_gran_(other.cached_tail_gran_),
          cached_min_seq_(other.cached_min_seq_),
          cached_strict_mask_(other.cached_strict_mask_),
          registered_(other.registered_) {
      other.view_ = RingView{};
      other.registered_ = false;
    }

    Writer& operator=(Writer&& other) noexcept {
      if (this != &other) {
        close();
        view_ = other.view_;
        owner_id_ = other.owner_id_;
        doorbell_ = other.doorbell_;
        doorbell_mode_ = other.doorbell_mode_;
        cached_tail_gran_ = other.cached_tail_gran_;
        cached_min_seq_ = other.cached_min_seq_;
        cached_strict_mask_ = other.cached_strict_mask_;
        registered_ = other.registered_;
        other.view_ = RingView{};
        other.registered_ = false;
      }
      return *this;
    }

    ~Writer() noexcept { close(); }

    bool bind(ShmMpmcVarRing& ring, uint32_t owner_id = 0u, ShmDoorbell doorbell = {},
              ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      close();
      if (!ring.valid()) return false;
      view_ = ring.view_;
      owner_id_ = owner_id;
      doorbell_ = doorbell;
      doorbell_mode_ = mode;
      cached_tail_gran_ = view_.arena_hot()->tail_granules.load(std::memory_order_acquire) & kGranuleMask;
      const uint32_t cur_write = view_.hot()->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      (void)detail::ShmComputeBackpressureFloor(
          view_.overflow(), view_.retention(), view_.drop_when_no_readers(), view_.hot(), view_.consumer_table(),
          view_.consumer_table_slots, view_.consumer_table_stride, cur_write, &cached_min_seq_, &cached_strict_mask_);
      view_.hot()->active_writers.fetch_add(1u, std::memory_order_acq_rel);
      registered_ = true;
      return true;
    }

    void close() noexcept {
      if (registered_ && view_.valid()) {
        detail::ShmSubClampedAtomic(view_.hot()->active_writers, 1u);
      }
      registered_ = false;
      view_ = RingView{};
    }

    void set_doorbell(ShmDoorbell db, ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      doorbell_ = db;
      doorbell_mode_ = mode;
    }

    void notify_close() noexcept {
      if (!valid()) return;
      auto* hot = view_.hot();
      hot->closed.store(1u, std::memory_order_release);
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      hot->space_bell.fetch_add(1u, std::memory_order_release);
      detail::ShmSignalDoorbell(doorbell_, doorbell_mode_, hot->wake_waiters);
    }

    ZERORING_NODISCARD bool valid() const noexcept { return view_.valid(); }
    explicit operator bool() const noexcept { return valid(); }

    ZERORING_NODISCARD bool has_space(uint32_t size) const noexcept {
      if (!valid() || size > view_.max_payload_bytes) return false;
      const auto* hot = view_.hot();
      const auto* ahot = view_.arena_hot();
      if (hot->closed.load(std::memory_order_acquire) != 0u) return false;

      const bool is_overwrite = (view_.overflow() == OverflowPolicy::kDropOldest);
      const bool is_at_least_one = (view_.retention() == RetentionPolicy::kAtLeastOneConsumed);
      const bool protect_zero = !is_overwrite && !view_.drop_when_no_readers();
      const uint32_t gbytes = view_.granule_bytes;
      const uint32_t gshift = view_.granule_shift;
      const uint32_t req_gran = size == 0u ? 1u : static_cast<uint32_t>(detail::ShmAlignUp(size, gbytes) >> gshift);
      const uint32_t arena_gran_mask = view_.arena_granules - 1u;

      const uint32_t state = ahot->prod_state.load(std::memory_order_acquire);
      const uint32_t seq13 = UnpackSeq13(state);
      const uint32_t head_gran = UnpackHeadGran(state);
      const uint32_t phys = seq13 & view_.desc_mask;
      const VarSlotDesc* d = view_.desc_at(phys);

      const uint32_t cur_seq30 = d->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      const uint32_t live_mask = hot->strict_mask.load(std::memory_order_acquire);
      const bool has_backpressure = protect_zero || is_at_least_one || (live_mask != 0u);
      if (has_backpressure) {
        uint32_t min_seq = cur_seq30;
        const bool has_floor = detail::ShmComputeBackpressureFloor(
            view_.overflow(), view_.retention(), view_.drop_when_no_readers(), hot, view_.consumer_table(),
            view_.consumer_table_slots, view_.consumer_table_stride, cur_seq30, &min_seq);
        if (has_floor && detail::ShmSeqDiff(cur_seq30, min_seq) >= view_.queue_depth) {
          return false;
        }
      }

      const uint32_t rel13 = ahot->release_seq13.load(std::memory_order_acquire) & kProdSeqMask;
      // Mirrors `evict_one_oldest_for_space()` against the actual release-frontier slot `rel13`
      // so `wait_for_space()` never livelocks when `rel13` is pinned, writing, or held by a strict floor.
      auto can_evict_rel = [&]() noexcept -> bool {
        if (!is_overwrite || rel13 == seq13) return false;
        const VarSlotDesc* rd = view_.desc_at(rel13 & view_.desc_mask);
        const uint32_t rs = rd->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
        const uint32_t rtag = rd->slot_tag.load(std::memory_order_acquire);
        if (rtag == detail::ShmMakeSlotTag(rs, detail::kShmSlotDiscarded)) {
          return true;
        }
        if (rtag != detail::ShmMakeSlotTag(rs, detail::kShmSlotCommitted)) {
          return false;
        }
        if ((rd->lease_state.load(std::memory_order_acquire) & kLeaseReadersMask) != 0u) {
          return false;
        }
        if (has_backpressure) {
          const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
          uint32_t min_floor = cur_write;
          const bool has_floor = detail::ShmComputeBackpressureFloor(
              view_.overflow(), view_.retention(), view_.drop_when_no_readers(), hot, view_.consumer_table(),
              view_.consumer_table_slots, view_.consumer_table_stride, cur_write, &min_floor);
          if (has_floor && !detail::ShmSeqAfter(min_floor, rs)) {
            return false;
          }
        }
        return true;
      };

      const bool slots_full = ((seq13 - rel13) & kProdSeqMask) >= view_.physical_slots;
      if (slots_full || detail::ShmSlotTagState(d->slot_tag.load(std::memory_order_acquire)) != detail::kShmSlotEmpty) {
        return can_evict_rel();
      }

      const uint32_t off_gran = head_gran & arena_gran_mask;
      const uint32_t tail_to_end = view_.arena_granules - off_gran;
      const uint32_t claim_gran = (tail_to_end >= req_gran) ? req_gran : (tail_to_end + req_gran);
      const uint32_t tail_gran = ahot->tail_granules.load(std::memory_order_acquire) & kGranuleMask;
      const uint32_t used_gran = (head_gran - tail_gran) & kGranuleMask;
      if (used_gran <= view_.arena_granules && (view_.arena_granules - used_gran) >= claim_gran) {
        return true;
      }
      return can_evict_rel();
    }

    // Dekker zero-spin backpressure waiter: publishes `space_waiters`, re-checks `has_space(size)` / `closed`,
    // and invokes `wait_fn()` or `wait_fn(space_bell, expected_bell)` (e.g. Linux futex / RTOS sem).
    template <typename WaitFn>
    ZERORING_NODISCARD bool wait_for_space(uint32_t size, WaitFn&& wait_fn) noexcept {
      if (!valid() || size > view_.max_payload_bytes) return false;
      auto* hot = view_.hot();
      return detail::ShmDekkerWait(
          hot->space_bell, hot->space_waiters,
          [this, size]() noexcept {
            (void)view_.try_advance_release(detail::ShmNeverDeadPred{});
            return has_space(size);
          },
          [hot]() noexcept { return hot->closed.load(std::memory_order_acquire) != 0u; },
          static_cast<WaitFn&&>(wait_fn));
    }

    Reservation try_reserve(uint32_t size) noexcept {
      return try_reserve_with_reclaim(size, detail::ShmNeverDeadPred{});
    }

    template <typename IsDeadPred>
    Reservation try_reserve_with_reclaim(uint32_t size, IsDeadPred&& is_dead) noexcept {
      if (!valid() || size > view_.max_payload_bytes || view_.hot()->closed.load(std::memory_order_acquire) != 0u) {
        return {};
      }

      auto* hot = view_.hot();
      auto* ahot = view_.arena_hot();
      const bool is_overwrite = (view_.overflow() == OverflowPolicy::kDropOldest);
      const bool is_at_least_one = (view_.retention() == RetentionPolicy::kAtLeastOneConsumed);
      const bool protect_zero = !is_overwrite && !view_.drop_when_no_readers();
      const uint32_t gbytes = view_.granule_bytes;
      const uint32_t gshift = view_.granule_shift;
      const uint32_t req_gran = size == 0u ? 1u : static_cast<uint32_t>(detail::ShmAlignUp(size, gbytes) >> gshift);
      const uint32_t arena_gran_mask = view_.arena_granules - 1u;

      bool reclaimed_stale = false;
      uint32_t spin_iter = 0u;
      uint32_t state = ahot->prod_state.load(std::memory_order_acquire);

      for (;;) {
        const uint32_t seq13 = UnpackSeq13(state);
        const uint32_t head_gran = UnpackHeadGran(state);
        const uint32_t phys = seq13 & view_.desc_mask;
        VarSlotDesc* d = view_.desc_at(phys);

        const uint32_t live_mask = hot->strict_mask.load(std::memory_order_acquire);
        const bool has_backpressure = protect_zero || is_at_least_one || (live_mask != 0u);

        // 1. Ensure descriptor slot is free (and inflight < physical_slots so a concurrent
        // writer that just CAS'd prod_state before storing kShmSlotWriting cannot be lapped).
        const uint32_t rel13 = ahot->release_seq13.load(std::memory_order_acquire) & kProdSeqMask;
        const bool slots_full = ((seq13 - rel13) & kProdSeqMask) >= view_.physical_slots;
        const uint32_t tag = d->slot_tag.load(std::memory_order_acquire);
        if (slots_full || detail::ShmSlotTagState(tag) != detail::kShmSlotEmpty) {
          (void)view_.try_advance_release(is_dead);
          const uint32_t rel13_after = ahot->release_seq13.load(std::memory_order_acquire) & kProdSeqMask;
          const bool still_full = ((seq13 - rel13_after) & kProdSeqMask) >= view_.physical_slots;
          if (still_full || detail::ShmSlotTagState(d->slot_tag.load(std::memory_order_acquire)) != detail::kShmSlotEmpty) {
            if (is_overwrite && evict_one_oldest_for_space(is_dead)) {
              state = ahot->prod_state.load(std::memory_order_acquire);
              continue;
            }
            const uint32_t fresh_state = ahot->prod_state.load(std::memory_order_acquire);
            if (fresh_state != state) {
              state = fresh_state;
              continue;
            }
            return {};
          }
        }

        const uint32_t cur_seq30 = d->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
        if (has_backpressure) {
          const bool need_refresh = (live_mask != cached_strict_mask_) ||
                                    (detail::ShmSeqDiff(cur_seq30, cached_min_seq_) >= view_.queue_depth);
          if (need_refresh) {
            (void)view_.try_advance_release(is_dead);
            uint32_t min_seq = cur_seq30;
            const bool has_floor = detail::ShmComputeBackpressureFloor(
                view_.overflow(), view_.retention(), view_.drop_when_no_readers(), hot, view_.consumer_table(),
                view_.consumer_table_slots, view_.consumer_table_stride, cur_seq30, &min_seq, &cached_strict_mask_);
            cached_min_seq_ = min_seq;
            if (has_floor && detail::ShmSeqDiff(cur_seq30, cached_min_seq_) >= view_.queue_depth) {
              if constexpr (!std::is_same_v<std::decay_t<IsDeadPred>, detail::ShmNeverDeadPred>) {
                if (!reclaimed_stale && view_.reclaim_stale_impl(is_dead) > 0u) {
                  reclaimed_stale = true;
                  state = ahot->prod_state.load(std::memory_order_acquire);
                  continue;
                }
              }
              return {};
            }
          }
        }

        // 2. Compute contiguous arena span (wrapping to offset 0 when tail < req_gran).
        const uint32_t off_gran = head_gran & arena_gran_mask;
        const uint32_t to_end_gran = view_.arena_granules - off_gran;
        const bool wraps = req_gran > to_end_gran;
        const uint32_t claimed_gran = wraps ? (to_end_gran + req_gran) : req_gran;
        const uint32_t payload_off_gran = wraps ? 0u : off_gran;

        uint32_t used_gran = (head_gran - cached_tail_gran_) & kGranuleMask;
        uint32_t free_gran = used_gran >= view_.arena_granules ? 0u : (view_.arena_granules - used_gran);

        if (free_gran < claimed_gran) {
          (void)view_.try_advance_release(is_dead);
          cached_tail_gran_ = ahot->tail_granules.load(std::memory_order_acquire) & kGranuleMask;
          used_gran = (head_gran - cached_tail_gran_) & kGranuleMask;
          free_gran = used_gran >= view_.arena_granules ? 0u : (view_.arena_granules - used_gran);
        }

        while (free_gran < claimed_gran && is_overwrite) {
          if (!evict_one_oldest_for_space(is_dead)) break;
          cached_tail_gran_ = ahot->tail_granules.load(std::memory_order_acquire) & kGranuleMask;
          used_gran = (head_gran - cached_tail_gran_) & kGranuleMask;
          free_gran = used_gran >= view_.arena_granules ? 0u : (view_.arena_granules - used_gran);
        }

        if (free_gran < claimed_gran) {
          // If another writer advanced prod_state while we checked, reload before giving up.
          const uint32_t fresh_state = ahot->prod_state.load(std::memory_order_acquire);
          if (fresh_state != state) {
            state = fresh_state;
            continue;
          }
          if constexpr (!std::is_same_v<std::decay_t<IsDeadPred>, detail::ShmNeverDeadPred>) {
            if (!reclaimed_stale && view_.reclaim_stale_impl(is_dead) > 0u) {
              reclaimed_stale = true;
              cached_tail_gran_ = ahot->tail_granules.load(std::memory_order_acquire) & kGranuleMask;
              state = ahot->prod_state.load(std::memory_order_acquire);
              continue;
            }
          }
          return {};
        }

        // 3. Single 32-bit packed CAS claims BOTH descriptor and contiguous byte span!
        const uint32_t new_head_gran = (head_gran + claimed_gran) & kGranuleMask;
        const uint32_t next_seq13 = (seq13 + 1u) & kProdSeqMask;
        const uint32_t desired = PackProdState(new_head_gran, next_seq13);
        if (ahot->prod_state.compare_exchange_weak(state, desired, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
          const uint32_t seq30 = d->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
          const uint32_t byte_off = payload_off_gran << gshift;
          const uint32_t byte_cap = req_gran << gshift;
          const uint32_t ep = hot->epoch.load(std::memory_order_relaxed);
          const uint32_t gen16 = NextGen16(d->lease_state.load(std::memory_order_relaxed));

          d->payload_offset.store(byte_off, std::memory_order_relaxed);
          d->capacity.store(byte_cap, std::memory_order_relaxed);
          d->actual_len.store(0u, std::memory_order_relaxed);
          d->claimed_granules.store(claimed_gran, std::memory_order_relaxed);
          d->write_end_gran.store(new_head_gran, std::memory_order_relaxed);
          d->writer_owner.store(owner_id_, std::memory_order_release);
          d->epoch.store(ep, std::memory_order_relaxed);
          d->consumed_mark.store(0u, std::memory_order_relaxed);
          // Initialize lease_state with release ordering so `slot_seq` from the prior
          // recycle is guaranteed visible to any reader/reclaimer that acquires this `gen16`.
          d->lease_state.store((gen16 << 16u) | kLeaseRingBit, std::memory_order_release);
          d->slot_tag.store(detail::ShmMakeSlotTag(seq30, detail::kShmSlotWriting), std::memory_order_release);
          detail::ShmAdvanceSeqMonotonic(hot->write_seq, (seq30 + 1u) & detail::kShmSeqMask);
          return Reservation(view_, phys, byte_off, byte_cap, seq30, next_seq13, ep, gen16, claimed_gran, new_head_gran,
                             doorbell_, doorbell_mode_);
        }
        detail::SpinBackoffStep(spin_iter);
      }
    }

    ZERORING_NODISCARD bool try_publish(const void* data, uint32_t size, const MetaT& meta = MetaT{}) noexcept {
      return try_publish_with_reclaim(data, size, detail::ShmNeverDeadPred{}, meta);
    }

    template <typename IsDeadPred>
    ZERORING_NODISCARD bool try_publish_with_reclaim(const void* data, uint32_t size, IsDeadPred&& is_dead,
                                                     const MetaT& meta = MetaT{}) noexcept {
      if (size > 0u && data == nullptr) return false;
      auto res = try_reserve_with_reclaim(size, is_dead);
      if (!res) return false;
      if (size > 0u) {
        std::memcpy(res.data(), data, size);
      }
      return res.commit(size, meta);
    }

   private:
    template <typename IsDeadPred>
    bool evict_one_oldest_for_space(IsDeadPred&& is_dead) noexcept {
      auto* hot = view_.hot();
      auto* ahot = view_.arena_hot();
      const uint32_t rel13 = ahot->release_seq13.load(std::memory_order_acquire) & kProdSeqMask;
      const uint32_t prod13 = UnpackSeq13(ahot->prod_state.load(std::memory_order_acquire));
      if (rel13 == prod13) return false;

      VarSlotDesc* d = view_.desc_at(rel13 & view_.desc_mask);
      const uint32_t s = d->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      const uint32_t tag = d->slot_tag.load(std::memory_order_acquire);

      if (tag == detail::ShmMakeSlotTag(s, detail::kShmSlotDiscarded)) {
        return view_.try_advance_release(is_dead);
      }
      if (tag == detail::ShmMakeSlotTag(s, detail::kShmSlotCommitted)) {
        if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
          view_.advance_consumed_seq();
        }
        const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
        uint32_t min_floor = cur_write;
        bool has_floor = detail::ShmComputeBackpressureFloor(
            view_.overflow(), view_.retention(), view_.drop_when_no_readers(), hot, view_.consumer_table(),
            view_.consumer_table_slots, view_.consumer_table_stride, cur_write, &min_floor);
        if (has_floor && !detail::ShmSeqAfter(min_floor, s)) {
          if (view_.reclaim_stale_impl(is_dead) > 0u) {
            has_floor = detail::ShmComputeBackpressureFloor(
                view_.overflow(), view_.retention(), view_.drop_when_no_readers(), hot, view_.consumer_table(),
                view_.consumer_table_slots, view_.consumer_table_stride, cur_write, &min_floor);
          }
          if (has_floor && !detail::ShmSeqAfter(min_floor, s)) return false;
        }

        if ((d->lease_state.load(std::memory_order_acquire) & kLeaseReadersMask) != 0u) {
          (void)view_.reclaim_stale_impl(is_dead);
          if ((d->lease_state.load(std::memory_order_acquire) & kLeaseReadersMask) != 0u) {
            return false;
          }
        }
        detail::ShmAdvanceSeqMonotonic(ahot->oldest_ring_seq, (s + 1u) & detail::kShmSeqMask);
        (void)ClearLeaseRingBitForSeq(d, s);
        return view_.try_advance_release(is_dead);
      }
      return view_.try_advance_release(is_dead);
    }

    RingView view_{};
    uint32_t owner_id_{0u};
    ShmDoorbell doorbell_{};
    ShmDoorbellMode doorbell_mode_{ShmDoorbellMode::kOnWaiter};
    uint32_t cached_tail_gran_{0u};
    uint32_t cached_min_seq_{0u};
    uint32_t cached_strict_mask_{0u};
    bool registered_{false};
  };

  // ---------------------------------------------------------------------------
  // Reader (zero-copy subscriber or competing consumer group worker)
  // ---------------------------------------------------------------------------
  class Reader {
   public:
    Reader() noexcept = default;
    explicit Reader(ShmMpmcVarRing& ring, const ShmMpmcReaderOptions& opts = ShmMpmcReaderOptions{}) noexcept {
      (void)bind(ring, opts);
    }

    Reader(const Reader&) = delete;
    Reader& operator=(const Reader&) = delete;

    Reader(Reader&& other) noexcept
        : view_(other.view_),
          opts_(other.opts_),
          is_strict_(other.is_strict_),
          epoch_(other.epoch_),
          next_seq_(other.next_seq_),
          dropped_count_(other.dropped_count_),
          ep_slot_(other.ep_slot_),
          consumer_slot_(other.consumer_slot_),
          registered_(other.registered_) {
      other.view_ = RingView{};
      other.ep_slot_ = -1;
      other.consumer_slot_ = -1;
      other.registered_ = false;
    }

    Reader& operator=(Reader&& other) noexcept {
      if (this != &other) {
        close();
        view_ = other.view_;
        opts_ = other.opts_;
        is_strict_ = other.is_strict_;
        epoch_ = other.epoch_;
        next_seq_ = other.next_seq_;
        dropped_count_ = other.dropped_count_;
        ep_slot_ = other.ep_slot_;
        consumer_slot_ = other.consumer_slot_;
        registered_ = other.registered_;
        other.view_ = RingView{};
        other.ep_slot_ = -1;
        other.consumer_slot_ = -1;
        other.registered_ = false;
      }
      return *this;
    }

    ~Reader() noexcept { close(); }

    bool bind(ShmMpmcVarRing& ring, const ShmMpmcReaderOptions& opts = ShmMpmcReaderOptions{}) noexcept {
      return bind_with_reclaim(ring, opts, detail::ShmNeverDeadPred{});
    }

    template <typename IsDeadPred>
    bool bind_with_reclaim(ShmMpmcVarRing& ring, const ShmMpmcReaderOptions& opts, IsDeadPred&& is_dead) noexcept {
      close();
      if (!ring.valid()) return false;
      return bind_view(ring.view_, opts, is_dead);
    }

    void close() noexcept {
      if (registered_ && view_.valid()) {
        auto* hot = view_.hot();
        if (hot->epoch.load(std::memory_order_acquire) == epoch_) {
          if (consumer_slot_ >= 0) {
            detail::ShmConsumerTableUnbind(hot, view_.consumer_table(), view_.consumer_table_slots,
                                           view_.consumer_table_stride, consumer_slot_, opts_.owner_id,
                                           detail::ShmNeverDeadPred{});
          }
          if (ep_slot_ >= 0) {
            HeldEndpoint* ep = view_.held_at(static_cast<uint32_t>(ep_slot_));
            uint32_t st = ep->state.load(std::memory_order_acquire);
            if (st == kEpBound &&
                ep->state.compare_exchange_strong(st, kEpBusy, std::memory_order_acq_rel, std::memory_order_acquire)) {
              ep->consumer_slot.store(kNoConsumerSlot, std::memory_order_relaxed);
              if (EndpointHasAnyHeldViews(ep)) {
                ep->state.store(kEpDetachedWithViews, std::memory_order_release);
                std::atomic_thread_fence(std::memory_order_seq_cst);
                if (!EndpointHasAnyHeldViews(ep)) {
                  uint32_t exp_det = kEpDetachedWithViews;
                  if (ep->state.compare_exchange_strong(exp_det, kEpBusy, std::memory_order_acq_rel,
                                                        std::memory_order_acquire)) {
                    if (!EndpointHasAnyHeldViews(ep)) {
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
          detail::ShmSubClampedAtomic(hot->active_readers, 1u);
          (void)view_.try_advance_release(detail::ShmNeverDeadPred{});
          hot->space_bell.fetch_add(1u, std::memory_order_release);
          detail::ShmSignalDoorbell(opts_.space_doorbell, opts_.space_doorbell_mode, hot->space_waiters);
        }
        consumer_slot_ = -1;
        ep_slot_ = -1;
      }
      registered_ = false;
      is_strict_ = false;
      view_ = RingView{};
    }

    void set_space_doorbell(ShmDoorbell db, ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      opts_.space_doorbell = db;
      opts_.space_doorbell_mode = mode;
    }

    void notify_close() noexcept {
      if (!valid()) return;
      auto* hot = view_.hot();
      hot->closed.store(1u, std::memory_order_release);
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      hot->space_bell.fetch_add(1u, std::memory_order_release);
      detail::ShmSignalDoorbell(opts_.space_doorbell, opts_.space_doorbell_mode, hot->space_waiters);
    }

    ZERORING_NODISCARD bool valid() const noexcept { return view_.valid() && ep_slot_ >= 0; }
    explicit operator bool() const noexcept { return valid(); }
    uint64_t dropped_frames() const noexcept { return dropped_count_; }
    uint32_t next_seq() const noexcept { return next_seq_; }
    uint32_t group_id() const noexcept { return opts_.group_id; }
    bool is_strict() const noexcept { return is_strict_; }

    ZERORING_NODISCARD bool has_data() const noexcept {
      if (!valid()) return false;
      const auto* hot = view_.hot();
      const auto* ahot = view_.arena_hot();
      const uint32_t latest = hot->latest_seq.load(std::memory_order_acquire);
      if (latest == detail::kShmInvalidSeq) return false;
      const uint32_t live_epoch = hot->epoch.load(std::memory_order_acquire);
      if (live_epoch != epoch_) {
        return live_epoch != 0u;
      }

      const uint32_t cursor_seq =
          (opts_.group_id != 0u && consumer_slot_ >= 0)
              ? (view_.consumer_at(static_cast<uint32_t>(consumer_slot_))->claim_seq.load(std::memory_order_acquire) &
                 detail::kShmSeqMask)
              : next_seq_;

      if (opts_.consume == ConsumePolicy::kLatest) {
        const uint32_t after_latest = (latest + 1u) & detail::kShmSeqMask;
        if (!detail::ShmSeqAfter(after_latest, cursor_seq)) return false;
        const VarSlotDesc* d = view_.desc_at(latest & view_.desc_mask);
        return d->slot_tag.load(std::memory_order_acquire) ==
                   detail::ShmMakeSlotTag(latest, detail::kShmSlotCommitted) &&
               (d->lease_state.load(std::memory_order_acquire) & kLeaseRingBit) != 0u;
      }

      const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      const uint32_t avail = detail::ShmSeqDiff(cur_write, cursor_seq);
      if (avail == 0u || avail >= detail::kShmSeqHalf) return false;

      uint32_t start_seq = cursor_seq;
      const uint32_t oldest_live = ahot->oldest_ring_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      if (!is_strict_ && detail::ShmSeqAfter(oldest_live, start_seq)) {
        start_seq = oldest_live;
      }
      const uint32_t span = detail::ShmSeqDiff(cur_write, start_seq);
      const uint32_t limit = span > 256u ? 256u : span;
      for (uint32_t i = 0u; i < limit; ++i) {
        const uint32_t s = (start_seq + i) & detail::kShmSeqMask;
        const VarSlotDesc* d = view_.desc_at(s & view_.desc_mask);
        const uint32_t tag = d->slot_tag.load(std::memory_order_acquire);
        if (tag == detail::ShmMakeSlotTag(s, detail::kShmSlotCommitted) &&
            (d->lease_state.load(std::memory_order_acquire) & kLeaseRingBit) != 0u) {
          return true;
        }
        if (tag == detail::ShmMakeSlotTag(s, detail::kShmSlotDiscarded)) continue;
        const uint32_t slot_s = d->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
        if (detail::ShmSeqAfter(slot_s, s)) continue;
        break;
      }
      return false;
    }

    View try_take(TakeStatus* status_out = nullptr) noexcept {
      return try_take_with_reclaim(detail::ShmNeverDeadPred{}, status_out);
    }

    // Dekker zero-spin blocking waiter: publishes `wake_waiters`, re-checks `has_data()` / `closed`,
    // and invokes `wait_fn()` or `wait_fn(wake_bell, expected_bell)` (e.g. Linux futex / RTOS sem).
    template <typename WaitFn>
    ZERORING_NODISCARD bool wait_for_data(WaitFn&& wait_fn) noexcept {
      if (!valid()) return false;
      auto* hot = view_.hot();
      return detail::ShmDekkerWait(
          hot->wake_bell, hot->wake_waiters, [this]() noexcept { return has_data(); },
          [hot]() noexcept { return hot->closed.load(std::memory_order_acquire) != 0u; },
          static_cast<WaitFn&&>(wait_fn));
    }

    template <typename IsDeadPred>
    View try_take_with_reclaim(IsDeadPred&& is_dead, TakeStatus* status_out = nullptr) noexcept {
      if (!view_.valid()) {
        if (status_out != nullptr) *status_out = TakeStatus::kInvalid;
        return {};
      }

      auto* hot = view_.hot();
      auto* ahot = view_.arena_hot();
      const uint32_t live_epoch = hot->epoch.load(std::memory_order_acquire);
      if (ZERORING_UNLIKELY(!registered_ || ep_slot_ < 0 || live_epoch != epoch_)) {
        if (live_epoch == 0u) {
          if (status_out != nullptr) *status_out = TakeStatus::kBusy;
          return {};
        }
        const uint64_t saved_drops = dropped_count_;
        const RingView saved_view = view_;
        const ShmMpmcReaderOptions saved_opts = opts_;
        ShmMpmcReaderOptions rebind_opts = saved_opts;
        if (rebind_opts.start == SubscribeStart::kTail) {
          rebind_opts.start = SubscribeStart::kOldestAvailable;
        }
        registered_ = false;
        ep_slot_ = -1;
        consumer_slot_ = -1;
        if (!bind_view(saved_view, rebind_opts, is_dead)) {
          view_ = saved_view;  // Preserve view_ so subsequent try_take() can retry rebind.
          opts_ = saved_opts;
          dropped_count_ = saved_drops;
          if (status_out != nullptr) *status_out = TakeStatus::kBusy;
          return {};
        }
        opts_ = saved_opts;
        dropped_count_ = saved_drops;
      }

      if (hot->latest_seq.load(std::memory_order_acquire) == detail::kShmInvalidSeq) {
        if (status_out != nullptr) *status_out = TakeStatus::kEmpty;
        return {};
      }

      HeldEndpoint* ep = view_.held_at(static_cast<uint32_t>(ep_slot_));
      int free_held_idx = -1;
      for (size_t k = 0u; k < kMaxHeldPerReader; ++k) {
        if (ep->held[k].load(std::memory_order_relaxed) == 0u) {
          free_held_idx = static_cast<int>(k);
          break;
        }
      }
      if (free_held_idx < 0) {
        if (status_out != nullptr) *status_out = TakeStatus::kBusy;
        return {};
      }

      if (opts_.group_id != 0u && consumer_slot_ >= 0) {
        return try_take_grouped(ep, static_cast<int8_t>(free_held_idx), is_dead, status_out);
      }

      if (opts_.consume == ConsumePolicy::kLatest) {
        uint32_t spins = 0u;
        for (uint32_t retry = 0u; retry < 8u; ++retry) {
          const uint32_t latest = hot->latest_seq.load(std::memory_order_acquire);
          if (latest == detail::kShmInvalidSeq) break;
          const uint32_t after_latest = (latest + 1u) & detail::kShmSeqMask;
          if (!detail::ShmSeqAfter(after_latest, next_seq_)) break;

          const uint32_t phys = latest & view_.desc_mask;
          VarSlotDesc* d = view_.desc_at(phys);
          uint32_t gen16 = 0u;
          uint32_t validated_off = 0u;
          uint32_t validated_len = 0u;
          TakeStatus lease_st = TakeStatus::kOk;
          if (!try_lease_slot(latest, d, gen16, validated_off, validated_len, lease_st)) {
            if (lease_st != TakeStatus::kOk) {
              if (status_out != nullptr) *status_out = lease_st;
              return {};
            }
            detail::SpinBackoffStep(spins);
            continue;
          }
          const uint32_t skipped = detail::ShmSeqDiff(latest, next_seq_);
          if (skipped > 0u && skipped < detail::kShmSeqHalf) dropped_count_ += skipped;
          next_seq_ = after_latest;
          publish_reader_cursor();
          View result =
              build_view(ep, static_cast<int8_t>(free_held_idx), phys, latest, gen16, validated_off, validated_len, d);
          if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
            view_.advance_consumed_seq();
          }
          if (is_strict_ || view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
            (void)view_.try_advance_release(is_dead);
            notify_space();
          }
          if (status_out != nullptr) *status_out = TakeStatus::kOk;
          return result;
        }
        if (status_out != nullptr) *status_out = TakeStatus::kEmpty;
        return {};
      }

      // Standalone ConsumePolicy::kSequential
      const uint32_t max_iters = view_.physical_slots * 4u + 64u;
      bool advanced_cursor = false;
      auto finish_empty = [&]() noexcept -> View {
        if (advanced_cursor) {
          publish_reader_cursor();
          if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
            view_.advance_consumed_seq();
          }
          (void)view_.try_advance_release(is_dead);
          notify_space();
        }
        if (status_out != nullptr) *status_out = TakeStatus::kEmpty;
        return {};
      };
      for (uint32_t iter = 0u; iter < max_iters; ++iter) {
        const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
        const uint32_t avail = detail::ShmSeqDiff(cur_write, next_seq_);
        if (avail == 0u || avail >= detail::kShmSeqHalf) {
          return finish_empty();
        }

        if (!is_strict_) {
          const uint32_t oldest_live = ahot->oldest_ring_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
          if (detail::ShmSeqAfter(oldest_live, next_seq_)) {
            dropped_count_ += detail::ShmSeqDiff(oldest_live, next_seq_);
            next_seq_ = oldest_live;
            advanced_cursor = true;
          }
        }

        const uint32_t desired = next_seq_;
        const uint32_t phys = desired & view_.desc_mask;
        VarSlotDesc* d = view_.desc_at(phys);
        const uint32_t exp_committed = detail::ShmMakeSlotTag(desired, detail::kShmSlotCommitted);
        const uint32_t exp_discarded = detail::ShmMakeSlotTag(desired, detail::kShmSlotDiscarded);

        uint32_t tag = d->slot_tag.load(std::memory_order_acquire);
        if (tag == exp_discarded) {
          next_seq_ = (desired + 1u) & detail::kShmSeqMask;
          publish_reader_cursor();
          advanced_cursor = true;
          continue;
        }
        if (tag != exp_committed) {
          if (!is_strict_) {
            const uint32_t oldest_live = ahot->oldest_ring_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
            if (detail::ShmSeqAfter(oldest_live, desired)) continue;
          }
          const uint32_t slot_s = d->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
          if (detail::ShmSeqAfter(slot_s, desired)) {
            if (!is_strict_) {
              const uint32_t oldest_live = ahot->oldest_ring_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
              if (detail::ShmSeqAfter(oldest_live, desired)) continue;
            }
            next_seq_ = (desired + 1u) & detail::kShmSeqMask;
            publish_reader_cursor();
            advanced_cursor = true;
            continue;
          }
          if (tag == detail::ShmMakeSlotTag(desired, detail::kShmSlotWriting)) {
            const uint32_t wowner = d->writer_owner.load(std::memory_order_acquire);
            if (wowner != 0u && wowner != opts_.owner_id && static_cast<bool>(is_dead(wowner))) {
              if (d->slot_tag.compare_exchange_strong(tag, exp_discarded, std::memory_order_acq_rel,
                                                      std::memory_order_acquire)) {
                d->writer_owner.store(0u, std::memory_order_relaxed);
                ++dropped_count_;
                next_seq_ = (desired + 1u) & detail::kShmSeqMask;
                publish_reader_cursor();
                advanced_cursor = true;
                (void)view_.try_advance_release(is_dead);
              }
              continue;
            }
          }
          return finish_empty();
        }

        uint32_t gen16 = 0u;
        uint32_t validated_off = 0u;
        uint32_t validated_len = 0u;
        TakeStatus lease_st = TakeStatus::kOk;
        if (!try_lease_slot(desired, d, gen16, validated_off, validated_len, lease_st)) {
          if (lease_st != TakeStatus::kOk) {
            if (status_out != nullptr) *status_out = lease_st;
            return {};
          }
          ++dropped_count_;
          next_seq_ = (desired + 1u) & detail::kShmSeqMask;
          publish_reader_cursor();
          advanced_cursor = true;
          continue;
        }

        next_seq_ = (desired + 1u) & detail::kShmSeqMask;
        publish_reader_cursor();
        View result =
            build_view(ep, static_cast<int8_t>(free_held_idx), phys, desired, gen16, validated_off, validated_len, d);
        if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
          view_.advance_consumed_seq();
        }
        if (is_strict_ || view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
          (void)view_.try_advance_release(is_dead);
          notify_space();
        }
        if (status_out != nullptr) *status_out = TakeStatus::kOk;
        return result;
      }
      return finish_empty();
    }

   private:
    void notify_space() noexcept {
      if (!is_strict_ && view_.overflow() != OverflowPolicy::kWaitAllReaders &&
          view_.retention() != RetentionPolicy::kAtLeastOneConsumed) {
        return;
      }
      auto* hot = view_.hot();
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (ZERORING_UNLIKELY(opts_.space_doorbell_mode == ShmDoorbellMode::kAlways ||
                            hot->space_waiters.load(std::memory_order_relaxed) != 0u)) {
        hot->space_bell.fetch_add(1u, std::memory_order_release);
        detail::ShmSignalDoorbell(opts_.space_doorbell, opts_.space_doorbell_mode, hot->space_waiters);
      }
    }

    template <typename IsDeadPred>
    bool bind_view(const RingView& v, const ShmMpmcReaderOptions& opts, IsDeadPred&& is_dead) noexcept {
      const bool eff_strict = detail::ShmResolveEffectiveStrict(v.overflow(), opts.delivery);
      if (eff_strict && opts.consume == ConsumePolicy::kLatest) return false;

      view_ = v;
      opts_ = opts;
      is_strict_ = eff_strict;
      dropped_count_ = 0u;
      epoch_ = view_.hot()->epoch.load(std::memory_order_acquire);
      next_seq_ = compute_initial_cursor();

      auto* hot = view_.hot();
      const bool anchor_current = (opts_.start == SubscribeStart::kTail);

      // 1. Bind ConsumerTable FIRST (so we never hold a HeldEndpoint in `kEpBusy` across `table_lock`).
      int8_t bound_cslot = -1;
      if (is_strict_ || opts_.group_id != 0u) {
        if (!detail::ShmConsumerTableBind(hot, view_.consumer_table(), view_.consumer_table_slots,
                                          view_.consumer_table_stride, opts_.group_id, is_strict_, next_seq_,
                                          anchor_current, epoch_, opts_.owner_id,
                                          /*dec_stale_active_readers=*/false, &bound_cslot, is_dead)) {
          view_ = RingView{};
          return false;
        }
        detail::ShmConsumerEntry* ce = view_.consumer_at(static_cast<uint32_t>(bound_cslot));
        if (is_strict_ && !anchor_current) {
          const uint32_t oldest_live =
              view_.arena_hot()->oldest_ring_seq.load(std::memory_order_seq_cst) & detail::kShmSeqMask;
          const uint32_t c0 = ce->claim_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
          if (detail::ShmSeqAfter(oldest_live, c0)) {
            detail::ShmAdvanceSeqMonotonic(ce->claim_seq, oldest_live);
            detail::ShmAdvanceSeqMonotonic(ce->safe_seq, oldest_live);
          }
        }
        next_seq_ = ce->claim_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      }

      // 2. Acquire a HeldEndpoint slot (reclaiming dead owners once if full).
      int acquired_ep = -1;
      for (int attempt = 0; attempt < 2 && acquired_ep < 0; ++attempt) {
        for (uint32_t e = 0u; e < view_.held_slots; ++e) {
          HeldEndpoint* ep = view_.held_at(e);
          uint32_t expected = kEpFree;
          if (ep->state.compare_exchange_strong(expected, kEpBusy, std::memory_order_acq_rel,
                                                std::memory_order_acquire)) {
            ep->owner_id.store(opts_.owner_id, std::memory_order_relaxed);
            ep->consumer_slot.store(
                bound_cslot >= 0 ? static_cast<uint32_t>(bound_cslot) : kNoConsumerSlot, std::memory_order_relaxed);
            for (size_t k = 0u; k < kMaxHeldPerReader; ++k) {
              ep->held[k].store(0u, std::memory_order_relaxed);
            }
            acquired_ep = static_cast<int>(e);
            break;
          }
        }
        if (acquired_ep < 0 && attempt == 0) {
          if (view_.reclaim_stale_impl(is_dead) == 0u) break;
        }
      }
      if (acquired_ep < 0) {
        if (bound_cslot >= 0) {
          detail::ShmConsumerTableUnbind(hot, view_.consumer_table(), view_.consumer_table_slots,
                                         view_.consumer_table_stride, bound_cslot, opts_.owner_id, is_dead);
        }
        view_ = RingView{};
        return false;
      }
      consumer_slot_ = bound_cslot;
      ep_slot_ = static_cast<int8_t>(acquired_ep);
      HeldEndpoint* ep = view_.held_at(static_cast<uint32_t>(ep_slot_));

      ep->state.store(kEpBound, std::memory_order_release);
      hot->active_readers.fetch_add(1u, std::memory_order_acq_rel);
      registered_ = true;
      if (is_strict_ && anchor_current) {
        (void)view_.try_advance_release(is_dead);
        notify_space();
      }
      return true;
    }

    uint32_t compute_initial_cursor() const noexcept {
      const auto* hot = view_.hot();
      const auto* ahot = view_.arena_hot();
      const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      const uint32_t latest = hot->latest_seq.load(std::memory_order_acquire);

      if (opts_.start == SubscribeStart::kTail) return cur_write;
      if (opts_.start == SubscribeStart::kLatestSample) {
        return (latest != detail::kShmInvalidSeq) ? (latest & detail::kShmSeqMask) : cur_write;
      }
      // SubscribeStart::kOldestAvailable (wrap-proof via oldest_ring_seq).
      if (latest == detail::kShmInvalidSeq) return cur_write;
      const uint32_t oldest = ahot->oldest_ring_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      return detail::ShmSeqAfter(cur_write, oldest) ? oldest : cur_write;
    }

    void publish_reader_cursor() noexcept {
      if (opts_.group_id == 0u && consumer_slot_ >= 0) {
        auto* e = view_.consumer_at(static_cast<uint32_t>(consumer_slot_));
        e->claim_seq.store(next_seq_, std::memory_order_release);
        e->safe_seq.store(next_seq_, std::memory_order_release);
      }
    }

    bool try_lease_slot(uint32_t target_seq, VarSlotDesc* d, uint32_t& out_gen16, uint32_t& out_off, uint32_t& out_len,
                        TakeStatus& status_out) noexcept {
      status_out = TakeStatus::kOk;
      const uint32_t expected_tag = detail::ShmMakeSlotTag(target_seq, detail::kShmSlotCommitted);
      if (d->slot_tag.load(std::memory_order_acquire) != expected_tag) {
        return false;
      }
      ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kShmVarAfterTagBeforeLease);
      uint32_t ls = d->lease_state.load(std::memory_order_acquire);
      for (;;) {
        if ((ls & kLeaseRingBit) == 0u) return false;
        if ((ls & kLeaseReadersMask) == kLeaseReadersMask) {
          status_out = TakeStatus::kBusy;
          return false;
        }
        if (d->lease_state.compare_exchange_weak(ls, ls + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
          break;
        }
      }

      const uint32_t gen16 = (ls >> 16u) & 0xFFFFu;
      const uint32_t confirm_tag = d->slot_tag.load(std::memory_order_acquire);
      const uint32_t off = d->payload_offset.load(std::memory_order_relaxed);
      const uint32_t cap = d->capacity.load(std::memory_order_relaxed);
      const uint32_t len = d->actual_len.load(std::memory_order_relaxed);
      if (confirm_tag != expected_tag || cap == 0u || cap > view_.arena_bytes || off > view_.arena_bytes - cap ||
          len > cap) {
        if (confirm_tag == expected_tag) {
          status_out = TakeStatus::kCorrupted;
        }
        (void)DecrementLeaseReaderForGen(d, gen16);
        (void)view_.try_advance_release(detail::ShmNeverDeadPred{});
        return false;
      }
      out_gen16 = gen16;
      out_off = off;
      out_len = len;
      return true;
    }

    View build_view(HeldEndpoint* ep, int8_t held_idx, uint32_t phys, uint32_t seq, uint32_t gen16,
                    uint32_t validated_off, uint32_t validated_len, VarSlotDesc* d) noexcept {
      const uint32_t dep = d->epoch.load(std::memory_order_relaxed);
      const uint32_t tok = MakeHeldToken(gen16, phys);
      ep->held[held_idx].store(tok, std::memory_order_release);
      d->consumed_mark.store(detail::ShmMakeConsumedMark(seq), std::memory_order_release);

      MetaT meta{};
      if constexpr (kHasMeta) {
        std::memcpy(&meta, view_.desc_meta(phys), sizeof(MetaT));
      }
      return View(view_, phys, validated_off, validated_len, seq, dep, tok, ep_slot_, held_idx, meta,
                  opts_.space_doorbell, opts_.space_doorbell_mode);
    }

    template <typename IsDeadPred>
    View try_take_grouped(HeldEndpoint* ep, int8_t held_idx, IsDeadPred&& is_dead, TakeStatus* status_out) noexcept {
      auto* hot = view_.hot();
      auto* ahot = view_.arena_hot();
      detail::ShmConsumerEntry* entry = view_.consumer_at(static_cast<uint32_t>(consumer_slot_));

      View result{};
      bool advanced_cursor = false;
      TakeStatus hard_err = TakeStatus::kOk;
      {
        detail::ShmConsumerInflightGuard inflight_guard(entry);

        if (opts_.consume == ConsumePolicy::kLatest) {
          uint32_t spins = 0u;
          for (uint32_t retry = 0u; retry < 8u; ++retry) {
            const uint32_t latest = hot->latest_seq.load(std::memory_order_acquire);
            if (latest == detail::kShmInvalidSeq) break;
            const uint32_t after_latest = (latest + 1u) & detail::kShmSeqMask;
            uint32_t cur_claim = entry->claim_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
            if (!detail::ShmSeqAfter(after_latest, cur_claim)) break;

            const uint32_t phys = latest & view_.desc_mask;
            VarSlotDesc* d = view_.desc_at(phys);
            if (d->slot_tag.load(std::memory_order_acquire) !=
                detail::ShmMakeSlotTag(latest, detail::kShmSlotCommitted)) {
              detail::SpinBackoffStep(spins);
              continue;
            }
            if (!entry->claim_seq.compare_exchange_weak(cur_claim, after_latest, std::memory_order_acq_rel,
                                                        std::memory_order_acquire)) {
              continue;
            }
            advanced_cursor = true;
            uint32_t gen16 = 0u;
            uint32_t validated_off = 0u;
            uint32_t validated_len = 0u;
            TakeStatus lease_st = TakeStatus::kOk;
            if (!try_lease_slot(latest, d, gen16, validated_off, validated_len, lease_st)) {
              if (lease_st != TakeStatus::kOk) {
                hard_err = lease_st;
                break;
              }
              const uint32_t lost = detail::ShmSeqDiff(after_latest, cur_claim);
              if (lost > 0u && lost < detail::kShmSeqHalf) dropped_count_ += lost;
              detail::SpinBackoffStep(spins);
              continue;
            }
            const uint32_t skipped = detail::ShmSeqDiff(latest, cur_claim);
            if (skipped > 0u && skipped < detail::kShmSeqHalf) dropped_count_ += skipped;
            next_seq_ = after_latest;
            result = build_view(ep, held_idx, phys, latest, gen16, validated_off, validated_len, d);
            break;
          }
        } else {
          const uint32_t max_iters = view_.physical_slots * 4u + 64u;
          for (uint32_t iter = 0u; iter < max_iters; ++iter) {
            const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
            uint32_t desired = entry->claim_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
            const uint32_t avail = detail::ShmSeqDiff(cur_write, desired);
            if (avail == 0u || avail >= detail::kShmSeqHalf) break;

            if (!is_strict_) {
              const uint32_t oldest_live = ahot->oldest_ring_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
              if (detail::ShmSeqAfter(oldest_live, desired)) {
                if (entry->claim_seq.compare_exchange_weak(desired, oldest_live, std::memory_order_acq_rel,
                                                           std::memory_order_acquire)) {
                  dropped_count_ += detail::ShmSeqDiff(oldest_live, desired);
                  advanced_cursor = true;
                }
                continue;
              }
            }

            const uint32_t phys = desired & view_.desc_mask;
            VarSlotDesc* d = view_.desc_at(phys);
            const uint32_t exp_committed = detail::ShmMakeSlotTag(desired, detail::kShmSlotCommitted);
            const uint32_t exp_discarded = detail::ShmMakeSlotTag(desired, detail::kShmSlotDiscarded);

            uint32_t tag = d->slot_tag.load(std::memory_order_acquire);
            if (tag == exp_discarded) {
              if (entry->claim_seq.compare_exchange_weak(desired, (desired + 1u) & detail::kShmSeqMask,
                                                         std::memory_order_acq_rel, std::memory_order_acquire)) {
                advanced_cursor = true;
              }
              continue;
            }
            if (tag != exp_committed) {
              if (!is_strict_) {
                const uint32_t oldest_live =
                    ahot->oldest_ring_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
                if (detail::ShmSeqAfter(oldest_live, desired)) continue;
              }
              const uint32_t slot_s = d->slot_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
              if (detail::ShmSeqAfter(slot_s, desired)) {
                if (entry->claim_seq.compare_exchange_weak(desired, (desired + 1u) & detail::kShmSeqMask,
                                                           std::memory_order_acq_rel, std::memory_order_acquire)) {
                  advanced_cursor = true;
                }
                continue;
              }
              if (tag == detail::ShmMakeSlotTag(desired, detail::kShmSlotWriting)) {
                const uint32_t wowner = d->writer_owner.load(std::memory_order_acquire);
                if (wowner != 0u && wowner != opts_.owner_id && static_cast<bool>(is_dead(wowner))) {
                  if (d->slot_tag.compare_exchange_strong(tag, exp_discarded, std::memory_order_acq_rel,
                                                          std::memory_order_acquire)) {
                    d->writer_owner.store(0u, std::memory_order_relaxed);
                    if (entry->claim_seq.compare_exchange_weak(desired, (desired + 1u) & detail::kShmSeqMask,
                                                               std::memory_order_acq_rel, std::memory_order_acquire)) {
                      ++dropped_count_;
                      advanced_cursor = true;
                    }
                    (void)view_.try_advance_release(is_dead);
                  }
                  continue;
                }
              }
              break;
            }

            const uint32_t next_s = (desired + 1u) & detail::kShmSeqMask;
            if (!entry->claim_seq.compare_exchange_weak(desired, next_s, std::memory_order_acq_rel,
                                                        std::memory_order_acquire)) {
              continue;
            }
            advanced_cursor = true;

            uint32_t gen16 = 0u;
            uint32_t validated_off = 0u;
            uint32_t validated_len = 0u;
            TakeStatus lease_st = TakeStatus::kOk;
            if (!try_lease_slot(desired, d, gen16, validated_off, validated_len, lease_st)) {
              if (lease_st != TakeStatus::kOk) {
                hard_err = lease_st;
                break;
              }
              ++dropped_count_;
              continue;
            }
            next_seq_ = next_s;
            result = build_view(ep, held_idx, phys, desired, gen16, validated_off, validated_len, d);
            break;
          }
        }
      }  // ShmConsumerInflightGuard updates entry->safe_seq before TryAdvanceRelease!

      if (result) {
        if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
          view_.advance_consumed_seq();
        }
        if (is_strict_ || view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
          (void)view_.try_advance_release(is_dead);
          notify_space();
        }
        if (status_out != nullptr) *status_out = TakeStatus::kOk;
      } else {
        if (advanced_cursor) {
          if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
            view_.advance_consumed_seq();
          }
          (void)view_.try_advance_release(is_dead);
          notify_space();
        }
        if (status_out != nullptr) {
          *status_out = (hard_err != TakeStatus::kOk) ? hard_err : TakeStatus::kEmpty;
        }
      }
      return result;
    }

    RingView view_{};
    ShmMpmcReaderOptions opts_{};
    bool is_strict_{false};
    uint32_t epoch_{0u};
    uint32_t next_seq_{0u};
    uint64_t dropped_count_{0u};
    int8_t ep_slot_{-1};
    int8_t consumer_slot_{-1};
    bool registered_{false};
  };

 private:
  ZERORING_TEST_HOOK_FRIEND

  RingView view_{};
  size_t total_bytes_{0u};
};

}  // namespace zeroring

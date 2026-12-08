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

// Configuration for `ShmMpmcSlotRing<MetaT, LineBytes>`.
struct ShmMpmcSlotOptions {
  uint32_t payload_size{0u};            // Fixed payload byte size in [1, 64 MiB]
  uint32_t payload_align{8u};           // Power of 2 in [4, 128]
  uint32_t queue_depth{16u};            // Logical depth (pow2 in [1, 65536]); physical = 2 * depth
  uint32_t max_tracked_consumers{16u};  // ConsumerTable slots in [1, 32]
  OverflowPolicy overflow_policy{OverflowPolicy::kDropOldest};
  RetentionPolicy retention_policy{RetentionPolicy::kDefault};
  bool drop_when_no_readers{true};  // Under kWaitAllReaders: if false, protect unread slots via floor_seq
};

/**
 * @brief Pointer-free, 32-bit lock-free single-block shared-memory fixed-size MPMC ring.
 *
 * Designed for cross-process POSIX `mmap` IPC and heterogeneous multi-core shared SRAM:
 *  - **Zero pointers, strictly 32-bit atomics**: identical binary layout across 32-bit MCUs
 *    and 64-bit Linux hosts (`0 __atomic_*_8`, `0` heap, `-fno-exceptions -fno-rtti`).
 *  - **Ping-pong 2x physical slots + Seqlock atomic-word reads**: wait-free `kDropOldest`
 *    writers (when no strict reader is active), TSan-clean tear-free reads without mutating
 *    slot payloads, plus zero-copy `Reservation` in-place construction.
 *  - **Full Kafka-style Consumer Groups & Mixed Delivery Modes**: supports per-reader
 *    `kStrict` / `kBestEffort` coexistence on the same ring, competing consumer groups
 *    (`group_id != 0`) with Dekker-epoch in-flight protection, `RetentionPolicy::kAtLeastOneConsumed`,
 *    `ConsumePolicy::kSequential` / `kLatest`, and `SubscribeStart::kTail` / `kOldestAvailable` /
 *    `kLatestSample`.
 *  - **OS-agnostic crash recovery & wakeup hooks**: `reclaim_owner(owner_id)` /
 *    `reclaim_stale_owners(is_dead)` recover dead writers and strict readers after `SIGKILL`
 *    or remote-core reset; `wake_bell()` / `wake_waiters()` + `ShmDoorbell` integrate directly
 *    with Linux `futex`/`futex_waitv`, `eventfd`, or MCU Mailbox IRQs.
 */
template <typename MetaT = EmptyShmMeta, size_t LineBytes = kDefaultShmLineSize>
class ZERORING_NODISCARD ShmMpmcSlotRing {
  static_assert(std::is_trivially_copyable_v<MetaT>,
                "zeroring::ShmMpmcSlotRing<MetaT> requires trivially copyable MetaT");
  static_assert(core::IsPowerOfTwo(LineBytes) && LineBytes >= 32u,
                "zeroring::ShmMpmcSlotRing LineBytes must be power of two >= 32");

 public:
  using meta_type = MetaT;
  using Options = ShmMpmcSlotOptions;
  using ReaderOptions = ShmMpmcReaderOptions;
  using TakeStatus = ShmTakeStatus;

  struct SampleInfo {
    uint32_t seq{0u};
    uint32_t epoch{0u};
    MetaT meta{};
  };

  static constexpr size_t kLineBytes = LineBytes;
  static constexpr uint32_t kMaxQueueDepth = 65536u;
  static constexpr uint32_t kMaxPayloadBytes = 64u * 1024u * 1024u;
  static constexpr uint32_t kMaxTrackedConsumers = detail::kShmMaxTrackedConsumers;

 private:
  static constexpr bool kHasMeta = !std::is_same_v<MetaT, EmptyShmMeta>;
  static constexpr uint32_t kMetaSize = kHasMeta ? static_cast<uint32_t>(sizeof(MetaT)) : 0u;
  static constexpr uint32_t kMetaAlign = kHasMeta ? static_cast<uint32_t>(alignof(MetaT)) : 1u;

  static constexpr uint32_t kFlagWaitAll = 1u << 0u;
  static constexpr uint32_t kFlagAtLeastOne = 1u << 1u;
  static constexpr uint32_t kFlagDropNoReaders = 1u << 2u;

  // Fixed 64-byte immutable geometry header (read-only after CreateInPlace).
  struct SlotConfigBlock {
    uint32_t payload_size;
    uint32_t payload_align;
    uint32_t queue_depth;
    uint32_t physical_slots;
    uint32_t slot_stride;
    uint32_t meta_offset;
    uint32_t payload_offset;
    uint32_t ring_offset;
    uint32_t consumer_table_offset;
    uint32_t consumer_table_slots;
    uint32_t consumer_table_stride;
    uint32_t policy_flags;
    uint32_t meta_size;
    uint32_t meta_align;
    uint32_t config_checksum;
    uint32_t reserved;

    static constexpr uint32_t ComputeChecksum(uint32_t ps, uint32_t pa, uint32_t qd, uint32_t ph, uint32_t ss,
                                              uint32_t moff, uint32_t poff, uint32_t roff, uint32_t coff,
                                              uint32_t cslots, uint32_t cstr, uint32_t pf, uint32_t msz,
                                              uint32_t mal) noexcept {
      uint32_t h = 2166136261u;
      h = detail::ShmHashStep(h, ps);
      h = detail::ShmHashStep(h, pa);
      h = detail::ShmHashStep(h, qd);
      h = detail::ShmHashStep(h, ph);
      h = detail::ShmHashStep(h, ss);
      h = detail::ShmHashStep(h, moff);
      h = detail::ShmHashStep(h, poff);
      h = detail::ShmHashStep(h, roff);
      h = detail::ShmHashStep(h, coff);
      h = detail::ShmHashStep(h, cslots);
      h = detail::ShmHashStep(h, cstr);
      h = detail::ShmHashStep(h, pf);
      h = detail::ShmHashStep(h, msz);
      h = detail::ShmHashStep(h, mal);
      return h;
    }

    uint32_t expected_checksum() const noexcept {
      return ComputeChecksum(payload_size, payload_align, queue_depth, physical_slots, slot_stride, meta_offset,
                             payload_offset, ring_offset, consumer_table_offset, consumer_table_slots,
                             consumer_table_stride, policy_flags, meta_size, meta_align);
    }

    OverflowPolicy overflow() const noexcept {
      return (policy_flags & kFlagWaitAll) != 0u ? OverflowPolicy::kWaitAllReaders : OverflowPolicy::kDropOldest;
    }
    RetentionPolicy retention() const noexcept {
      return (policy_flags & kFlagAtLeastOne) != 0u ? RetentionPolicy::kAtLeastOneConsumed : RetentionPolicy::kDefault;
    }
    bool drop_when_no_readers() const noexcept { return (policy_flags & kFlagDropNoReaders) != 0u; }
  };

  // Fixed 16-byte per-slot control header (followed by optional MetaT + aligned payload).
  struct SlotHeader {
    std::atomic<uint32_t> slot_tag;       // (seq30 << 2) | state2
    std::atomic<uint32_t> epoch;          // ring epoch when written
    std::atomic<uint32_t> writer_owner;   // caller owner_id for dead-writer recovery
    std::atomic<uint32_t> consumed_mark;  // (seq30 << 1) | 1 once consumed by >= 1 reader
  };

#ifndef ZERORING_RELACY_MODE
  static_assert(sizeof(SlotConfigBlock) == 64u, "SlotConfigBlock must be fixed 64B ABI");
  static_assert(sizeof(SlotHeader) == 16u, "SlotHeader must be fixed 16B ABI");
#endif

  static constexpr size_t kConfigOffset = detail::ShmAlignUp(sizeof(detail::ShmHeader), LineBytes);
  static constexpr size_t kHotOffset = kConfigOffset + detail::ShmAlignUp(sizeof(SlotConfigBlock), LineBytes);
  static constexpr size_t kConsumerTableOffset =
      kHotOffset + detail::ShmAlignUp(sizeof(detail::ShmMpmcHotCommon), LineBytes);
  static constexpr size_t kConsumerStride = detail::ShmAlignUp(sizeof(detail::ShmConsumerEntry), LineBytes);

  struct Layout {
    uint32_t payload_size{0u};
    uint32_t payload_align{0u};
    uint32_t queue_depth{0u};
    uint32_t physical_slots{0u};
    uint32_t slot_stride{0u};
    uint32_t meta_offset{0u};
    uint32_t payload_offset{0u};
    uint32_t ring_offset{0u};
    uint32_t consumer_table_offset{0u};
    uint32_t consumer_table_slots{0u};
    uint32_t consumer_table_stride{0u};
    uint32_t policy_flags{0u};
    size_t total_bytes{0u};
  };

  static uint32_t PackPolicyFlags(const ShmMpmcSlotOptions& opt) noexcept {
    uint32_t f = 0u;
    if (opt.overflow_policy == OverflowPolicy::kWaitAllReaders) f |= kFlagWaitAll;
    if (opt.retention_policy == RetentionPolicy::kAtLeastOneConsumed) f |= kFlagAtLeastOne;
    if (opt.drop_when_no_readers) f |= kFlagDropNoReaders;
    return f;
  }

  static bool ComputeLayout(const ShmMpmcSlotOptions& opt, Layout& out) noexcept {
    if (opt.payload_size == 0u || opt.payload_size > kMaxPayloadBytes) return false;
    if (!core::IsPowerOfTwo(opt.payload_align) || opt.payload_align < 4u || opt.payload_align > 128u) {
      return false;
    }
    if (opt.queue_depth == 0u || opt.queue_depth > kMaxQueueDepth) return false;
    if (opt.max_tracked_consumers == 0u || opt.max_tracked_consumers > kMaxTrackedConsumers) {
      return false;
    }

    const uint32_t qdepth = core::RoundUpPowOfTwo(opt.queue_depth);
    if (qdepth == 0u || qdepth > kMaxQueueDepth) return false;
    const uint32_t phys_slots = qdepth * 2u;

    const size_t cons_bytes = static_cast<size_t>(opt.max_tracked_consumers) * kConsumerStride;
    const size_t meta_align = kHasMeta ? detail::ShmMax(size_t{4}, static_cast<size_t>(kMetaAlign)) : 4u;
    const size_t eff_align = detail::ShmMax(size_t{4}, static_cast<size_t>(opt.payload_align));
    const size_t ring_align = detail::ShmMax(LineBytes, detail::ShmMax(eff_align, meta_align));
    const size_t ring_off = detail::ShmAlignUp(kConsumerTableOffset + cons_bytes, ring_align);

    const size_t meta_off = detail::ShmAlignUp(sizeof(SlotHeader), meta_align);
    const size_t after_meta =
        kHasMeta ? (meta_off + detail::ShmPayloadStorageBytes(sizeof(MetaT))) : sizeof(SlotHeader);

    const size_t payload_off = detail::ShmAlignUp(after_meta, eff_align);
    const size_t payload_storage = detail::ShmPayloadStorageBytes(opt.payload_size);
    const size_t slot_align = detail::ShmMax(size_t{8}, detail::ShmMax(eff_align, meta_align));
    const size_t stride = detail::ShmAlignUp(payload_off + payload_storage, slot_align);

    if (stride > static_cast<size_t>(std::numeric_limits<uint32_t>::max()) / phys_slots) {
      return false;
    }
    const size_t slots_bytes = stride * static_cast<size_t>(phys_slots);
    if (slots_bytes > static_cast<size_t>(std::numeric_limits<uint32_t>::max()) - ring_off) {
      return false;
    }

    out.payload_size = opt.payload_size;
    out.payload_align = opt.payload_align;
    out.queue_depth = qdepth;
    out.physical_slots = phys_slots;
    out.slot_stride = static_cast<uint32_t>(stride);
    out.meta_offset = static_cast<uint32_t>(meta_off);
    out.payload_offset = static_cast<uint32_t>(payload_off);
    out.ring_offset = static_cast<uint32_t>(ring_off);
    out.consumer_table_offset = static_cast<uint32_t>(kConsumerTableOffset);
    out.consumer_table_slots = opt.max_tracked_consumers;
    out.consumer_table_stride = static_cast<uint32_t>(kConsumerStride);
    out.policy_flags = PackPolicyFlags(opt);
    out.total_bytes = ring_off + slots_bytes;
    return true;
  }

  // Lightweight copyable geometry view stored by value inside Ring, Writer, Reservation, and Reader.
  struct RingView {
    std::byte* base{nullptr};
    uint32_t payload_size{0u};
    uint32_t queue_depth{0u};
    uint32_t physical_slots{0u};
    uint32_t phys_mask{0u};
    uint32_t slot_stride{0u};
    uint32_t meta_offset{0u};
    uint32_t payload_offset{0u};
    uint32_t ring_offset{0u};
    uint32_t consumer_table_offset{0u};
    uint32_t consumer_table_slots{0u};
    uint32_t consumer_table_stride{0u};
    uint32_t policy_flags{0u};

    bool valid() const noexcept { return base != nullptr; }

    detail::ShmHeader* header() const noexcept { return reinterpret_cast<detail::ShmHeader*>(base); }
    const SlotConfigBlock* config() const noexcept {
      return reinterpret_cast<const SlotConfigBlock*>(base + kConfigOffset);
    }
    detail::ShmMpmcHotCommon* hot() const noexcept {
      return reinterpret_cast<detail::ShmMpmcHotCommon*>(base + kHotOffset);
    }
    std::byte* consumer_table() const noexcept { return base + consumer_table_offset; }
    detail::ShmConsumerEntry* consumer_at(uint32_t idx) const noexcept {
      return detail::ShmConsumerEntryAt(consumer_table(), idx, consumer_table_stride);
    }
    std::byte* slot_base(uint32_t phys_idx) const noexcept {
      return base + ring_offset + static_cast<size_t>(phys_idx) * slot_stride;
    }
    SlotHeader* slot_hdr(uint32_t phys_idx) const noexcept {
      return reinterpret_cast<SlotHeader*>(slot_base(phys_idx));
    }
    std::byte* slot_meta(uint32_t phys_idx) const noexcept { return slot_base(phys_idx) + meta_offset; }
    std::byte* slot_payload(uint32_t phys_idx) const noexcept { return slot_base(phys_idx) + payload_offset; }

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
        const SlotHeader* hdr = slot_hdr(s & phys_mask);
        const uint32_t cm = hdr->consumed_mark.load(std::memory_order_acquire);
        if (cm == detail::ShmMakeConsumedMark(s) ||
            hdr->slot_tag.load(std::memory_order_acquire) == detail::ShmMakeSlotTag(s, detail::kShmSlotDiscarded)) {
          ++adv;
        } else {
          break;
        }
      }
      if (adv > 0u) {
        detail::ShmAdvanceSeqMonotonic(h->consumed_seq, (cur + adv) & detail::kShmSeqMask);
      }
    }

    uint32_t reclaim_stuck_writers_for_owner(uint32_t dead_owner_id) const noexcept {
      if (dead_owner_id == 0u) return 0u;
      uint32_t reclaimed = 0u;
      for (uint32_t i = 0u; i < physical_slots; ++i) {
        SlotHeader* hdr = slot_hdr(i);
        uint32_t tag = hdr->slot_tag.load(std::memory_order_acquire);
        if (detail::ShmSlotTagState(tag) != detail::kShmSlotWriting) continue;
        if (hdr->writer_owner.load(std::memory_order_acquire) != dead_owner_id) continue;
        const uint32_t seq = detail::ShmSlotTagSeq(tag);
        if (hdr->slot_tag.compare_exchange_strong(tag, detail::ShmMakeSlotTag(seq, detail::kShmSlotDiscarded),
                                                  std::memory_order_acq_rel, std::memory_order_acquire)) {
          hdr->writer_owner.store(0u, std::memory_order_release);
          ++reclaimed;
        }
      }
      if (reclaimed > 0u) {
        detail::ShmSubClampedAtomic(hot()->active_writers, 1u);
        if (retention() == RetentionPolicy::kAtLeastOneConsumed) {
          advance_consumed_seq();
        }
      }
      return reclaimed;
    }

    template <typename IsDeadPred>
    uint32_t reclaim_stale_writers(IsDeadPred&& is_dead) const noexcept {
      uint32_t reclaimed = 0u;
      for (uint32_t i = 0u; i < physical_slots; ++i) {
        SlotHeader* hdr = slot_hdr(i);
        uint32_t tag = hdr->slot_tag.load(std::memory_order_acquire);
        if (detail::ShmSlotTagState(tag) != detail::kShmSlotWriting) continue;
        const uint32_t wowner = hdr->writer_owner.load(std::memory_order_acquire);
        if (wowner == 0u || !static_cast<bool>(is_dead(wowner))) continue;
        const uint32_t seq = detail::ShmSlotTagSeq(tag);
        if (hdr->slot_tag.compare_exchange_strong(tag, detail::ShmMakeSlotTag(seq, detail::kShmSlotDiscarded),
                                                  std::memory_order_acq_rel, std::memory_order_acquire)) {
          hdr->writer_owner.store(0u, std::memory_order_release);
          ++reclaimed;
        }
      }
      if (reclaimed > 0u) {
        detail::ShmSubClampedAtomic(hot()->active_writers, 1u);
        if (retention() == RetentionPolicy::kAtLeastOneConsumed) {
          advance_consumed_seq();
        }
      }
      return reclaimed;
    }
  };

  static void StoreMeta(const RingView& v, uint32_t phys_idx, const MetaT& meta) noexcept {
    if constexpr (kHasMeta) {
      detail::ShmWritePayloadAtomic(v.slot_meta(phys_idx), &meta, static_cast<uint32_t>(sizeof(MetaT)));
    } else {
      (void)v;
      (void)phys_idx;
      (void)meta;
    }
  }

  static void LoadMeta(const RingView& v, uint32_t phys_idx, MetaT& out) noexcept {
    if constexpr (kHasMeta) {
      detail::ShmReadPayloadAtomic(&out, v.slot_meta(phys_idx), static_cast<uint32_t>(sizeof(MetaT)));
    } else {
      (void)v;
      (void)phys_idx;
      out = MetaT{};
    }
  }

  static void InitViewFromLayout(std::byte* base, const Layout& lay, RingView& out) noexcept {
    out.base = base;
    out.payload_size = lay.payload_size;
    out.queue_depth = lay.queue_depth;
    out.physical_slots = lay.physical_slots;
    out.phys_mask = lay.physical_slots - 1u;
    out.slot_stride = lay.slot_stride;
    out.meta_offset = lay.meta_offset;
    out.payload_offset = lay.payload_offset;
    out.ring_offset = lay.ring_offset;
    out.consumer_table_offset = lay.consumer_table_offset;
    out.consumer_table_slots = lay.consumer_table_slots;
    out.consumer_table_stride = lay.consumer_table_stride;
    out.policy_flags = lay.policy_flags;
  }

  static void InitViewFromConfig(std::byte* base, const SlotConfigBlock* cfg, RingView& out) noexcept {
    out.base = base;
    out.payload_size = cfg->payload_size;
    out.queue_depth = cfg->queue_depth;
    out.physical_slots = cfg->physical_slots;
    out.phys_mask = cfg->physical_slots - 1u;
    out.slot_stride = cfg->slot_stride;
    out.meta_offset = cfg->meta_offset;
    out.payload_offset = cfg->payload_offset;
    out.ring_offset = cfg->ring_offset;
    out.consumer_table_offset = cfg->consumer_table_offset;
    out.consumer_table_slots = cfg->consumer_table_slots;
    out.consumer_table_stride = cfg->consumer_table_stride;
    out.policy_flags = cfg->policy_flags;
  }

  ShmMpmcSlotRing(const RingView& v, size_t total_bytes) noexcept : view_(v), total_bytes_(total_bytes) {}

 public:
  ShmMpmcSlotRing() noexcept = default;
  ShmMpmcSlotRing(const ShmMpmcSlotRing&) = delete;
  ShmMpmcSlotRing& operator=(const ShmMpmcSlotRing&) = delete;

  ShmMpmcSlotRing(ShmMpmcSlotRing&& other) noexcept : view_(other.view_), total_bytes_(other.total_bytes_) {
    other.view_ = RingView{};
    other.total_bytes_ = 0u;
  }

  ShmMpmcSlotRing& operator=(ShmMpmcSlotRing&& other) noexcept {
    if (this != &other) {
      view_ = other.view_;
      total_bytes_ = other.total_bytes_;
      other.view_ = RingView{};
      other.total_bytes_ = 0u;
    }
    return *this;
  }

  static size_t RequiredBufferBytes(const ShmMpmcSlotOptions& opt) noexcept {
    Layout lay{};
    return ComputeLayout(opt, lay) ? lay.total_bytes : 0u;
  }

  static ShmMpmcSlotRing CreateInPlace(void* buffer, size_t buffer_bytes, const ShmMpmcSlotOptions& opt,
                                       bool bump_epoch_if_existing = false) noexcept {
    Layout lay{};
    if (buffer == nullptr || !ComputeLayout(opt, lay) || buffer_bytes < lay.total_bytes) {
      return {};
    }
    const size_t req_align = detail::ShmMax(
        LineBytes, detail::ShmMax(static_cast<size_t>(lay.payload_align), static_cast<size_t>(kMetaAlign)));
    if ((reinterpret_cast<uintptr_t>(buffer) & (req_align - 1u)) != 0u) {
      return {};
    }

    auto* base = static_cast<std::byte*>(buffer);
    auto* hdr = reinterpret_cast<detail::ShmHeader*>(base);
    auto* cfg = reinterpret_cast<SlotConfigBlock*>(base + kConfigOffset);
    auto* hot = reinterpret_cast<detail::ShmMpmcHotCommon*>(base + kHotOffset);

    uint32_t next_epoch = 1u;
    uint32_t init_wake_bell = 0u;
    uint32_t init_space_bell = 0u;
    bool bumped_existing = false;
    if (bump_epoch_if_existing && hdr->magic == detail::kShmMagic && hdr->version == detail::kShmVersion &&
        hdr->kind == static_cast<uint32_t>(ShmEngineKind::kMpmcSlot) &&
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
    hdr->kind = static_cast<uint32_t>(ShmEngineKind::kMpmcSlot);
    hdr->line_bytes = static_cast<uint32_t>(LineBytes);
    hdr->elem_size = lay.payload_size;
    hdr->elem_align = lay.payload_align;
    hdr->capacity = lay.queue_depth;
    hdr->data_offset = lay.ring_offset;
    hdr->aux_offset = lay.consumer_table_offset;
    hdr->aux_count = lay.consumer_table_slots;
    hdr->total_bytes = static_cast<uint32_t>(lay.total_bytes);
    hdr->checksum = hdr->expected_checksum();

    cfg->payload_size = lay.payload_size;
    cfg->payload_align = lay.payload_align;
    cfg->queue_depth = lay.queue_depth;
    cfg->physical_slots = lay.physical_slots;
    cfg->slot_stride = lay.slot_stride;
    cfg->meta_offset = lay.meta_offset;
    cfg->payload_offset = lay.payload_offset;
    cfg->ring_offset = lay.ring_offset;
    cfg->consumer_table_offset = lay.consumer_table_offset;
    cfg->consumer_table_slots = lay.consumer_table_slots;
    cfg->consumer_table_stride = lay.consumer_table_stride;
    cfg->policy_flags = lay.policy_flags;
    cfg->meta_size = kMetaSize;
    cfg->meta_align = kMetaAlign;
    cfg->reserved = 0u;
    cfg->config_checksum = cfg->expected_checksum();

    detail::ShmInitMpmcHotCommon(hot, 0u, init_wake_bell, init_space_bell);
    detail::ShmConsumerTableInit(base + lay.consumer_table_offset, lay.consumer_table_slots, lay.consumer_table_stride);

    RingView v{};
    InitViewFromLayout(base, lay, v);
    for (uint32_t i = 0u; i < lay.physical_slots; ++i) {
      auto* sh = ::new (v.slot_hdr(i)) SlotHeader{};
      sh->slot_tag.store(detail::kShmSlotEmpty, std::memory_order_relaxed);
      sh->epoch.store(0u, std::memory_order_relaxed);
      sh->writer_owner.store(0u, std::memory_order_relaxed);
      sh->consumed_mark.store(0u, std::memory_order_relaxed);
      if constexpr (kHasMeta) {
        detail::ShmInitPayloadAtomicWords(v.slot_meta(i), static_cast<uint32_t>(sizeof(MetaT)));
      }
      detail::ShmInitPayloadAtomicWords(v.slot_payload(i), lay.payload_size);
    }

    hot->epoch.store(next_epoch, std::memory_order_release);
    hdr->ready.store(detail::kShmStateReady, std::memory_order_release);
    if (bumped_existing) {
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      hot->space_bell.fetch_add(1u, std::memory_order_release);
    }
    return ShmMpmcSlotRing(v, lay.total_bytes);
  }

  static ShmMpmcSlotRing AttachExisting(void* buffer, size_t buffer_bytes,
                                        const ShmMpmcSlotOptions* expected_opt = nullptr) noexcept {
    const size_t min_hdr = kConsumerTableOffset;
    if (buffer == nullptr || buffer_bytes < min_hdr || (reinterpret_cast<uintptr_t>(buffer) & (LineBytes - 1u)) != 0u) {
      return {};
    }

    auto* base = static_cast<std::byte*>(buffer);
    detail::ShmHeaderSnapshot hs{};
    if (!detail::ShmReadReadyHeaderSnapshot(base, hs)) return {};
    if (hs.magic != detail::kShmMagic || hs.version != detail::kShmVersion ||
        hs.kind != static_cast<uint32_t>(ShmEngineKind::kMpmcSlot) ||
        hs.line_bytes != static_cast<uint32_t>(LineBytes) || hs.total_bytes < min_hdr ||
        buffer_bytes < hs.total_bytes) {
      return {};
    }

    // Stack-snapshot immutable config block once to prevent TOCTOU double-reads.
    const SlotConfigBlock cfg = *reinterpret_cast<const SlotConfigBlock*>(base + kConfigOffset);
    if (reinterpret_cast<const detail::ShmHeader*>(base)->ready.load(std::memory_order_seq_cst) !=
        detail::kShmStateReady) {
      return {};
    }
    if (cfg.config_checksum != cfg.expected_checksum()) return {};
    if (cfg.meta_size != kMetaSize || cfg.meta_align != kMetaAlign) return {};
    if (!core::IsPowerOfTwo(cfg.queue_depth)) return {};

    ShmMpmcSlotOptions parsed{};
    parsed.payload_size = cfg.payload_size;
    parsed.payload_align = cfg.payload_align;
    parsed.queue_depth = cfg.queue_depth;
    parsed.max_tracked_consumers = cfg.consumer_table_slots;
    parsed.overflow_policy =
        (cfg.policy_flags & kFlagWaitAll) != 0u ? OverflowPolicy::kWaitAllReaders : OverflowPolicy::kDropOldest;
    parsed.retention_policy =
        (cfg.policy_flags & kFlagAtLeastOne) != 0u ? RetentionPolicy::kAtLeastOneConsumed : RetentionPolicy::kDefault;
    parsed.drop_when_no_readers = (cfg.policy_flags & kFlagDropNoReaders) != 0u;

    Layout exp_lay{};
    if (!ComputeLayout(parsed, exp_lay)) return {};
    const size_t req_align = detail::ShmMax(
        LineBytes, detail::ShmMax(static_cast<size_t>(exp_lay.payload_align), static_cast<size_t>(kMetaAlign)));
    if ((reinterpret_cast<uintptr_t>(buffer) & (req_align - 1u)) != 0u) {
      return {};
    }

    if (cfg.physical_slots != exp_lay.physical_slots || cfg.slot_stride != exp_lay.slot_stride ||
        cfg.meta_offset != exp_lay.meta_offset || cfg.payload_offset != exp_lay.payload_offset ||
        cfg.ring_offset != exp_lay.ring_offset || cfg.consumer_table_offset != exp_lay.consumer_table_offset ||
        cfg.consumer_table_stride != exp_lay.consumer_table_stride || cfg.policy_flags != exp_lay.policy_flags ||
        hs.elem_size != exp_lay.payload_size || hs.elem_align != exp_lay.payload_align ||
        hs.capacity != exp_lay.queue_depth || hs.data_offset != exp_lay.ring_offset ||
        hs.aux_offset != exp_lay.consumer_table_offset || hs.aux_count != exp_lay.consumer_table_slots ||
        hs.total_bytes != static_cast<uint32_t>(exp_lay.total_bytes) || buffer_bytes < exp_lay.total_bytes) {
      return {};
    }

    if (expected_opt != nullptr) {
      Layout opt_lay{};
      if (!ComputeLayout(*expected_opt, opt_lay)) return {};
      if (cfg.payload_size != opt_lay.payload_size || cfg.payload_align != opt_lay.payload_align ||
          cfg.queue_depth != opt_lay.queue_depth || cfg.policy_flags != opt_lay.policy_flags ||
          cfg.consumer_table_slots != opt_lay.consumer_table_slots) {
        return {};
      }
    }

    RingView v{};
    InitViewFromConfig(base, &cfg, v);
    return ShmMpmcSlotRing(v, exp_lay.total_bytes);
  }

  bool valid() const noexcept { return view_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  size_t total_bytes() const noexcept { return total_bytes_; }

  uint32_t payload_size() const noexcept { return view_.payload_size; }
  uint32_t queue_depth() const noexcept { return view_.queue_depth; }
  uint32_t physical_slots() const noexcept { return view_.physical_slots; }
  OverflowPolicy overflow_policy() const noexcept { return view_.overflow(); }
  RetentionPolicy retention_policy() const noexcept { return view_.retention(); }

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
  bool is_closed() const noexcept { return valid() && view_.hot()->closed.load(std::memory_order_acquire) != 0u; }

  // Raw 32-bit futex/bell atomics inside SHM for external `futex_wait` / `futex_waitv` loops.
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
    uint32_t payload_size{0u};
    uint32_t queue_depth{0u};
    uint32_t physical_slots{0u};
    uint32_t write_seq{0u};
    uint32_t latest_seq{detail::kShmInvalidSeq};
    uint32_t floor_seq{0u};
    uint32_t consumed_seq{0u};
    uint32_t published_count{0u};
    uint32_t active_writers{0u};
    uint32_t active_readers{0u};
    uint32_t strict_consumer_groups{0u};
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
    s.valid = true;
    s.closed = hot->closed.load(std::memory_order_acquire) != 0u;
    s.epoch = hot->epoch.load(std::memory_order_acquire);
    s.payload_size = view_.payload_size;
    s.queue_depth = view_.queue_depth;
    s.physical_slots = view_.physical_slots;
    s.write_seq = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
    s.latest_seq = hot->latest_seq.load(std::memory_order_acquire);
    s.floor_seq = hot->floor_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
    s.consumed_seq = hot->consumed_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
    s.published_count = hot->published_count.load(std::memory_order_acquire);
    s.active_writers = hot->active_writers.load(std::memory_order_acquire);
    s.active_readers = hot->active_readers.load(std::memory_order_acquire);
    uint32_t mask = hot->strict_mask.load(std::memory_order_acquire);
    while (mask != 0u) {
      mask &= (mask - 1u);
      ++s.strict_consumer_groups;
    }
    for (uint32_t i = 0u; i < view_.physical_slots; ++i) {
      if (detail::ShmSlotTagState(view_.slot_hdr(i)->slot_tag.load(std::memory_order_acquire)) ==
          detail::kShmSlotWriting) {
        ++s.writing_slots;
      }
    }
    s.wake_bell = hot->wake_bell.load(std::memory_order_acquire);
    s.wake_waiters = hot->wake_waiters.load(std::memory_order_acquire);
    s.space_bell = hot->space_bell.load(std::memory_order_acquire);
    s.space_waiters = hot->space_waiters.load(std::memory_order_acquire);
    return s;
  }

  // OS-agnostic crash recovery: reclaim dead strict consumers + stuck writing slots for `dead_owner_id`.
  uint32_t reclaim_owner(uint32_t dead_owner_id, ShmDoorbell doorbell = {},
                         ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter, ShmDoorbell space_doorbell = {}) noexcept {
    if (!valid() || dead_owner_id == 0u) return 0u;
    const uint32_t dead_c =
        detail::ShmConsumerTableReclaimOwner(view_.hot(), view_.consumer_table(), view_.consumer_table_slots,
                                             view_.consumer_table_stride, dead_owner_id, /*dec_active_readers=*/true);
    const uint32_t stuck_w = view_.reclaim_stuck_writers_for_owner(dead_owner_id);
    const uint32_t total = dead_c + stuck_w;
    auto* hot = view_.hot();
    if (stuck_w > 0u) {
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      detail::ShmSignalDoorbell(doorbell, mode, hot->wake_waiters);
    }
    if (total > 0u) {
      hot->space_bell.fetch_add(1u, std::memory_order_release);
      detail::ShmSignalDoorbell(space_doorbell, mode, hot->space_waiters);
    }
    return total;
  }

  // OS-agnostic stale scan: caller supplies `bool is_dead(uint32_t owner_id)`.
  template <typename IsDeadPred>
  uint32_t reclaim_stale_owners(IsDeadPred&& is_dead, ShmDoorbell doorbell = {},
                                ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter,
                                ShmDoorbell space_doorbell = {}) noexcept {
    if (!valid()) return 0u;
    const uint32_t dead_c =
        detail::ShmConsumerTableReclaimStale(view_.hot(), view_.consumer_table(), view_.consumer_table_slots,
                                             view_.consumer_table_stride, /*dec_active_readers=*/true, is_dead);
    const uint32_t stuck_w = view_.reclaim_stale_writers(is_dead);
    const uint32_t total = dead_c + stuck_w;
    auto* hot = view_.hot();
    if (stuck_w > 0u) {
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      detail::ShmSignalDoorbell(doorbell, mode, hot->wake_waiters);
    }
    if (total > 0u) {
      hot->space_bell.fetch_add(1u, std::memory_order_release);
      detail::ShmSignalDoorbell(space_doorbell, mode, hot->space_waiters);
    }
    return total;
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
    for (uint32_t i = 0u; i < view_.physical_slots; ++i) {
      detail::ShmDestroyPayloadAtomicWords(view_.slot_payload(i), view_.payload_size);
      if constexpr (kHasMeta) {
        detail::ShmDestroyPayloadAtomicWords(view_.slot_meta(i), static_cast<uint32_t>(sizeof(MetaT)));
      }
      view_.slot_hdr(i)->~SlotHeader();
    }
    detail::ShmDestroyConsumerTable(view_.consumer_table(), view_.consumer_table_slots, view_.consumer_table_stride);
    detail::ShmDestroyMpmcHotCommon(view_.hot());
    view_.header()->~ShmHeader();
    view_ = RingView{};
  }
#endif

  class Writer;
  class Reader;

  // ---------------------------------------------------------------------------
  // Reservation (move-only RAII zero-copy writer slot handle)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD Reservation {
   public:
    Reservation() noexcept = default;
    Reservation(const Reservation&) = delete;
    Reservation& operator=(const Reservation&) = delete;

    Reservation(Reservation&& other) noexcept
        : view_(other.view_),
          phys_idx_(other.phys_idx_),
          seq_(other.seq_),
          epoch_(other.epoch_),
          doorbell_(other.doorbell_),
          doorbell_mode_(other.doorbell_mode_) {
      other.view_ = RingView{};
    }

    Reservation& operator=(Reservation&& other) noexcept {
      if (this != &other) {
        cancel();
        view_ = other.view_;
        phys_idx_ = other.phys_idx_;
        seq_ = other.seq_;
        epoch_ = other.epoch_;
        doorbell_ = other.doorbell_;
        doorbell_mode_ = other.doorbell_mode_;
        other.view_ = RingView{};
      }
      return *this;
    }

    ~Reservation() noexcept { cancel(); }

    bool valid() const noexcept { return view_.valid(); }
    explicit operator bool() const noexcept { return valid(); }

    void* data() noexcept { return valid() ? static_cast<void*>(view_.slot_payload(phys_idx_)) : nullptr; }
    const void* data() const noexcept {
      return valid() ? static_cast<const void*>(view_.slot_payload(phys_idx_)) : nullptr;
    }
    std::byte* bytes() noexcept { return valid() ? view_.slot_payload(phys_idx_) : nullptr; }
    const std::byte* bytes() const noexcept { return valid() ? view_.slot_payload(phys_idx_) : nullptr; }
#if ZERORING_HAS_SPAN
    std::span<std::byte> byte_span() noexcept { return {bytes(), capacity()}; }
    std::span<const std::byte> byte_span() const noexcept { return {bytes(), capacity()}; }
#endif
    uint32_t capacity() const noexcept { return valid() ? view_.payload_size : 0u; }
    uint32_t seq() const noexcept { return seq_; }

    // TSan-clean atomic word copy helper for writing into a reserved slot.
    bool write_bytes(const void* src, uint32_t len) noexcept {
      if (!valid() || (len > 0u && src == nullptr) || len > view_.payload_size) return false;
      if (len > 0u) {
        detail::ShmWritePayloadAtomic(view_.slot_payload(phys_idx_), src, len);
      }
      return true;
    }

    ZERORING_NODISCARD bool commit(const MetaT& meta = MetaT{}) noexcept {
      if (!valid()) return false;
      RingView v = view_;
      const uint32_t phys = phys_idx_;
      const uint32_t seq = seq_;
      const uint32_t ep = epoch_;
      const ShmDoorbell db = doorbell_;
      const ShmDoorbellMode mode = doorbell_mode_;
      view_ = RingView{};

      auto* hot = v.hot();
      if (hot->epoch.load(std::memory_order_acquire) != ep) return false;

      SlotHeader* hdr = v.slot_hdr(phys);
      uint32_t exp_tag = detail::ShmMakeSlotTag(seq, detail::kShmSlotWriting);
      if (hdr->slot_tag.load(std::memory_order_acquire) != exp_tag) {
        return false;
      }
      StoreMeta(v, phys, meta);
      if (!hdr->slot_tag.compare_exchange_strong(exp_tag, detail::ShmMakeSlotTag(seq, detail::kShmSlotCommitted),
                                                 std::memory_order_acq_rel, std::memory_order_acquire)) {
        return false;
      }
      if (hot->ever_filled_depth.load(std::memory_order_relaxed) == 0u &&
          detail::ShmSeqDiff((seq + 1u) & detail::kShmSeqMask, 0u) >= v.queue_depth) {
        hot->ever_filled_depth.store(1u, std::memory_order_release);
      }
      detail::ShmPublishLatestSeq(hot->latest_seq, hot->published_count, seq);
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      detail::ShmSignalDoorbell(db, mode, hot->wake_waiters);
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
      SlotHeader* hdr = v.slot_hdr(phys);
      uint32_t exp_tag = detail::ShmMakeSlotTag(seq, detail::kShmSlotWriting);
      bool discarded = false;
      if (hdr->slot_tag.compare_exchange_strong(exp_tag, detail::ShmMakeSlotTag(seq, detail::kShmSlotDiscarded),
                                                std::memory_order_acq_rel, std::memory_order_acquire)) {
        hdr->writer_owner.store(0u, std::memory_order_release);
        discarded = true;
      }
      if (v.retention() == RetentionPolicy::kAtLeastOneConsumed) {
        v.advance_consumed_seq();
      }
      if (discarded) {
        hot->wake_bell.fetch_add(1u, std::memory_order_release);
        hot->space_bell.fetch_add(1u, std::memory_order_release);
        detail::ShmSignalDoorbell(db, mode, hot->wake_waiters);
      }
    }

   private:
    friend class Writer;

    Reservation(const RingView& v, uint32_t phys_idx, uint32_t seq, uint32_t ep, ShmDoorbell db,
                ShmDoorbellMode mode) noexcept
        : view_(v), phys_idx_(phys_idx), seq_(seq), epoch_(ep), doorbell_(db), doorbell_mode_(mode) {}

    RingView view_{};
    uint32_t phys_idx_{0u};
    uint32_t seq_{0u};
    uint32_t epoch_{0u};
    ShmDoorbell doorbell_{};
    ShmDoorbellMode doorbell_mode_{ShmDoorbellMode::kOnWaiter};
  };

  // ---------------------------------------------------------------------------
  // Writer (multi-writer lock-free / wait-free producer endpoint)
  // ---------------------------------------------------------------------------
  class Writer {
   public:
    Writer() noexcept = default;
    explicit Writer(ShmMpmcSlotRing& ring, uint32_t owner_id = 0u, ShmDoorbell doorbell = {},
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
        cached_min_seq_ = other.cached_min_seq_;
        cached_strict_mask_ = other.cached_strict_mask_;
        registered_ = other.registered_;
        other.view_ = RingView{};
        other.registered_ = false;
      }
      return *this;
    }

    ~Writer() noexcept { close(); }

    bool bind(ShmMpmcSlotRing& ring, uint32_t owner_id = 0u, ShmDoorbell doorbell = {},
              ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      close();
      if (!ring.valid()) return false;
      view_ = ring.view_;
      owner_id_ = owner_id;
      doorbell_ = doorbell;
      doorbell_mode_ = mode;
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

    bool valid() const noexcept { return view_.valid(); }
    explicit operator bool() const noexcept { return valid(); }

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

    ZERORING_NODISCARD bool has_space() const noexcept {
      if (!valid()) return false;
      const auto* hot = view_.hot();
      if (hot->closed.load(std::memory_order_acquire) != 0u) return false;
      const uint32_t cur_seq = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      const bool is_wait_all = (view_.overflow() == OverflowPolicy::kWaitAllReaders);
      const bool protect_zero = is_wait_all && !view_.drop_when_no_readers();
      const bool is_at_least_one = (view_.retention() == RetentionPolicy::kAtLeastOneConsumed);
      if (protect_zero || is_at_least_one || hot->strict_mask.load(std::memory_order_acquire) != 0u) {
        uint32_t min_seq = cur_seq;
        const bool has_floor = detail::ShmComputeBackpressureFloor(
            view_.overflow(), view_.retention(), view_.drop_when_no_readers(), hot, view_.consumer_table(),
            view_.consumer_table_slots, view_.consumer_table_stride, cur_seq, &min_seq);
        if (has_floor && detail::ShmSeqDiff(cur_seq, min_seq) >= view_.queue_depth) {
          return false;
        }
      }
      const uint32_t phys = cur_seq & view_.phys_mask;
      const uint32_t cur_tag = view_.slot_hdr(phys)->slot_tag.load(std::memory_order_acquire);
      return detail::ShmSlotTagState(cur_tag) != detail::kShmSlotWriting;
    }

    // Dekker zero-spin backpressure waiter: publishes `space_waiters`, re-checks `has_space()` / `closed`,
    // and invokes `wait_fn()` or `wait_fn(space_bell, expected_bell)` (e.g. Linux futex / RTOS sem).
    template <typename WaitFn>
    ZERORING_NODISCARD bool wait_for_space(WaitFn&& wait_fn) noexcept {
      if (!valid()) return false;
      auto* hot = view_.hot();
      return detail::ShmDekkerWait(
          hot->space_bell, hot->space_waiters,
          [this]() noexcept {
            if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
              view_.advance_consumed_seq();
            }
            return has_space();
          },
          [hot]() noexcept { return hot->closed.load(std::memory_order_acquire) != 0u; },
          static_cast<WaitFn&&>(wait_fn));
    }

    ZERORING_NODISCARD bool try_publish(const void* data, const MetaT& meta = MetaT{}) noexcept {
      return try_publish_with_reclaim(data, detail::ShmNeverDeadPred{}, meta);
    }

    template <typename IsDeadPred>
    ZERORING_NODISCARD bool try_publish_with_reclaim(const void* data, IsDeadPred&& is_dead,
                                                     const MetaT& meta = MetaT{}) noexcept {
      if (!valid() || data == nullptr || view_.hot()->closed.load(std::memory_order_acquire) != 0u) {
        return false;
      }
      uint32_t seq = 0u;
      if (!claim_next_seq(is_dead, seq)) return false;
      ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kShmSlotAfterClaimBeforeWriting);

      auto* hot = view_.hot();
      const uint32_t phys = seq & view_.phys_mask;
      SlotHeader* hdr = view_.slot_hdr(phys);
      const uint32_t ep = hot->epoch.load(std::memory_order_relaxed);

      const SlotAcquire ar = acquire_slot_for_writing(hdr, seq, ep, is_dead);
      if (ar == SlotAcquire::kLapped) {
        hot->published_count.fetch_add(1u, std::memory_order_release);
        return true;
      }
      if (ar != SlotAcquire::kAcquired) {
        return false;
      }

      StoreMeta(view_, phys, meta);
      detail::ShmWritePayloadAtomic(view_.slot_payload(phys), data, view_.payload_size);

      uint32_t exp_tag = detail::ShmMakeSlotTag(seq, detail::kShmSlotWriting);
      if (!hdr->slot_tag.compare_exchange_strong(exp_tag, detail::ShmMakeSlotTag(seq, detail::kShmSlotCommitted),
                                                 std::memory_order_acq_rel, std::memory_order_acquire)) {
        return false;
      }
      if (hot->ever_filled_depth.load(std::memory_order_relaxed) == 0u &&
          detail::ShmSeqDiff((seq + 1u) & detail::kShmSeqMask, 0u) >= view_.queue_depth) {
        hot->ever_filled_depth.store(1u, std::memory_order_release);
      }
      detail::ShmPublishLatestSeq(hot->latest_seq, hot->published_count, seq);
      hot->wake_bell.fetch_add(1u, std::memory_order_release);
      detail::ShmSignalDoorbell(doorbell_, doorbell_mode_, hot->wake_waiters);
      return true;
    }

    Reservation try_reserve() noexcept { return try_reserve_with_reclaim(detail::ShmNeverDeadPred{}); }

    template <typename IsDeadPred>
    Reservation try_reserve_with_reclaim(IsDeadPred&& is_dead) noexcept {
      if (!valid() || view_.hot()->closed.load(std::memory_order_acquire) != 0u) return {};
      auto* hot = view_.hot();
      for (uint32_t attempt = 0u; attempt < 4u; ++attempt) {
        uint32_t seq = 0u;
        if (!claim_next_seq(is_dead, seq)) return {};

        const uint32_t phys = seq & view_.phys_mask;
        SlotHeader* hdr = view_.slot_hdr(phys);
        const uint32_t ep = hot->epoch.load(std::memory_order_relaxed);

        const SlotAcquire ar = acquire_slot_for_writing(hdr, seq, ep, is_dead);
        if (ar == SlotAcquire::kAcquired) {
          return Reservation(view_, phys, seq, ep, doorbell_, doorbell_mode_);
        }
        if (ar != SlotAcquire::kLapped) {
          return {};
        }
      }
      return {};
    }

   private:
    enum class SlotAcquire : uint8_t { kAcquired = 0u, kLapped = 1u, kBusy = 2u };

    template <typename IsDeadPred>
    SlotAcquire acquire_slot_for_writing(SlotHeader* hdr, uint32_t seq, uint32_t ep, IsDeadPred&& is_dead) noexcept {
      uint32_t spin = 0u;
      uint32_t writing_waits = 0u;
      uint32_t prev_tag = hdr->slot_tag.load(std::memory_order_acquire);
      const uint32_t writing_tag = detail::ShmMakeSlotTag(seq, detail::kShmSlotWriting);
      for (;;) {
        if (prev_tag != detail::kShmSlotEmpty) {
          const uint32_t prev_seq = detail::ShmSlotTagSeq(prev_tag);
          if (prev_seq == seq || detail::ShmSeqAfter(prev_seq, seq)) {
            return SlotAcquire::kLapped;
          }
          if (detail::ShmSlotTagState(prev_tag) == detail::kShmSlotWriting) {
            const uint32_t wowner = hdr->writer_owner.load(std::memory_order_acquire);
            const bool dead = (wowner != 0u && wowner != owner_id_ && static_cast<bool>(is_dead(wowner)));
            if (!dead) {
              if (writing_waits < 64u) {
                ++writing_waits;
                detail::SpinBackoffStep(spin);
                prev_tag = hdr->slot_tag.load(std::memory_order_acquire);
                continue;
              }
              return SlotAcquire::kBusy;
            }
          }
        }
        // Publish writer_owner BEFORE CASing slot_tag to Writing (only once previous-lap writer
        // is finished or confirmed dead) so concurrent reclaimers never see a stale dead owner.
        hdr->writer_owner.store(owner_id_, std::memory_order_release);
        if (hdr->slot_tag.compare_exchange_weak(prev_tag, writing_tag, std::memory_order_acq_rel,
                                                std::memory_order_acquire)) {
          hdr->epoch.store(ep, std::memory_order_relaxed);
          hdr->consumed_mark.store(0u, std::memory_order_relaxed);
          return SlotAcquire::kAcquired;
        }
      }
    }
    template <typename IsDeadPred>
    bool claim_next_seq(IsDeadPred&& is_dead, uint32_t& out_seq) noexcept {
      auto* hot = view_.hot();
      const bool is_wait_all = (view_.overflow() == OverflowPolicy::kWaitAllReaders);
      const bool protect_zero = is_wait_all && !view_.drop_when_no_readers();
      const bool is_at_least_one = (view_.retention() == RetentionPolicy::kAtLeastOneConsumed);

      // Lock-free fast path when no backpressure floor or strict consumer is active: still verify
      // the target physical slot is not held in `kShmSlotWriting` by a live writer before advancing
      // `write_seq`, preventing an orphan seq hole if the ring is filled with active Reservations.
      if (!protect_zero && !is_at_least_one && hot->strict_mask.load(std::memory_order_acquire) == 0u) {
        uint32_t cur_raw = hot->write_seq.load(std::memory_order_acquire);
        uint32_t spin_iter = 0u;
        uint32_t writing_waits = 0u;
        for (;;) {
          const uint32_t cur_seq = cur_raw & detail::kShmSeqMask;
          const SlotHeader* sh = view_.slot_hdr(cur_seq & view_.phys_mask);
          const uint32_t cur_tag = sh->slot_tag.load(std::memory_order_acquire);
          if (ZERORING_UNLIKELY(detail::ShmSlotTagState(cur_tag) == detail::kShmSlotWriting)) {
            const uint32_t wowner = sh->writer_owner.load(std::memory_order_acquire);
            if (wowner == 0u || wowner == owner_id_ || !static_cast<bool>(is_dead(wowner))) {
              if (writing_waits < 64u) {
                ++writing_waits;
                detail::SpinBackoffStep(spin_iter);
                cur_raw = hot->write_seq.load(std::memory_order_acquire);
                continue;
              }
              return false;
            }
          }
          if (hot->write_seq.compare_exchange_weak(cur_raw, cur_raw + 1u, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
            out_seq = cur_seq;
            return true;
          }
          detail::SpinBackoffStep(spin_iter);
        }
      }

      bool reclaimed_stale = false;
      uint32_t spin_iter = 0u;
      uint32_t writing_waits = 0u;
      uint32_t cur_raw = hot->write_seq.load(std::memory_order_acquire);
      for (;;) {
        const uint32_t cur_seq = cur_raw & detail::kShmSeqMask;
        const uint32_t live_mask = hot->strict_mask.load(std::memory_order_acquire);
        const bool need_refresh =
            (live_mask != cached_strict_mask_) || (detail::ShmSeqDiff(cur_seq, cached_min_seq_) >= view_.queue_depth);

        if (need_refresh) {
          if (is_at_least_one) {
            view_.advance_consumed_seq();
          }
          uint32_t min_seq = cur_seq;
          const bool has_floor = detail::ShmComputeBackpressureFloor(
              view_.overflow(), view_.retention(), view_.drop_when_no_readers(), hot, view_.consumer_table(),
              view_.consumer_table_slots, view_.consumer_table_stride, cur_seq, &min_seq, &cached_strict_mask_);
          cached_min_seq_ = min_seq;

          if (has_floor && detail::ShmSeqDiff(cur_seq, cached_min_seq_) >= view_.queue_depth) {
            if constexpr (!std::is_same_v<std::decay_t<IsDeadPred>, detail::ShmNeverDeadPred>) {
              if (!reclaimed_stale) {
                reclaimed_stale = true;
                const uint32_t r = detail::ShmConsumerTableReclaimStale(
                    hot, view_.consumer_table(), view_.consumer_table_slots, view_.consumer_table_stride,
                    /*dec_active_readers=*/true, is_dead, owner_id_);
                if (r > 0u) {
                  cur_raw = hot->write_seq.load(std::memory_order_acquire);
                  continue;
                }
              }
            }
            return false;
          }
        }

        const uint32_t phys = cur_seq & view_.phys_mask;
        const SlotHeader* sh = view_.slot_hdr(phys);
        const uint32_t cur_tag = sh->slot_tag.load(std::memory_order_acquire);
        if (detail::ShmSlotTagState(cur_tag) == detail::kShmSlotWriting) {
          const uint32_t wowner = sh->writer_owner.load(std::memory_order_acquire);
          if (wowner == 0u || wowner == owner_id_ || !static_cast<bool>(is_dead(wowner))) {
            if (writing_waits < 64u) {
              ++writing_waits;
              detail::SpinBackoffStep(spin_iter);
              cur_raw = hot->write_seq.load(std::memory_order_acquire);
              continue;
            }
            return false;
          }
        }

        if (hot->write_seq.compare_exchange_weak(cur_raw, cur_raw + 1u, std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
          out_seq = cur_seq;
          return true;
        }
        detail::SpinBackoffStep(spin_iter);
      }
    }

    RingView view_{};
    uint32_t owner_id_{0u};
    ShmDoorbell doorbell_{};
    ShmDoorbellMode doorbell_mode_{ShmDoorbellMode::kOnWaiter};
    uint32_t cached_min_seq_{0u};
    uint32_t cached_strict_mask_{0u};
    bool registered_{false};
  };

  // ---------------------------------------------------------------------------
  // Reader (lock-free subscriber or competing consumer group worker)
  // ---------------------------------------------------------------------------
  class Reader {
   public:
    Reader() noexcept = default;
    explicit Reader(ShmMpmcSlotRing& ring, const ShmMpmcReaderOptions& opts = ShmMpmcReaderOptions{}) noexcept {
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
          consumer_slot_(other.consumer_slot_),
          registered_(other.registered_) {
      other.view_ = RingView{};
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
        consumer_slot_ = other.consumer_slot_;
        registered_ = other.registered_;
        other.view_ = RingView{};
        other.consumer_slot_ = -1;
        other.registered_ = false;
      }
      return *this;
    }

    ~Reader() noexcept { close(); }

    bool bind(ShmMpmcSlotRing& ring, const ShmMpmcReaderOptions& opts = ShmMpmcReaderOptions{}) noexcept {
      return bind_with_reclaim(ring, opts, detail::ShmNeverDeadPred{});
    }

    template <typename IsDeadPred>
    bool bind_with_reclaim(ShmMpmcSlotRing& ring, const ShmMpmcReaderOptions& opts, IsDeadPred&& is_dead) noexcept {
      close();
      if (!ring.valid()) return false;
      const bool eff_strict = detail::ShmResolveEffectiveStrict(ring.view_.overflow(), opts.delivery);
      if (eff_strict && opts.consume == ConsumePolicy::kLatest) {
        return false;
      }

      view_ = ring.view_;
      opts_ = opts;
      is_strict_ = eff_strict;
      dropped_count_ = 0u;
      sync_cursor_for_current_epoch();

      auto* hot = view_.hot();
      const bool anchor_current = (opts_.start == SubscribeStart::kTail);
      if (is_strict_ || opts_.group_id != 0u) {
        if (!detail::ShmConsumerTableBind(hot, view_.consumer_table(), view_.consumer_table_slots,
                                          view_.consumer_table_stride, opts_.group_id, is_strict_, next_seq_,
                                          anchor_current, epoch_, opts_.owner_id,
                                          /*dec_stale_active_readers=*/true, &consumer_slot_, is_dead)) {
          view_ = RingView{};
          consumer_slot_ = -1;
          return false;
        }
        detail::ShmConsumerEntry* e = view_.consumer_at(static_cast<uint32_t>(consumer_slot_));
        if (is_strict_ && !anchor_current) {
          // Clamp forward if writers advanced past queue_depth while binding.
          const uint32_t cw = hot->write_seq.load(std::memory_order_seq_cst) & detail::kShmSeqMask;
          const uint32_t c0 = e->claim_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
          const uint32_t lag = detail::ShmSeqDiff(cw, c0);
          if (lag > view_.queue_depth && lag < detail::kShmSeqHalf) {
            const uint32_t clamped = (cw - view_.queue_depth) & detail::kShmSeqMask;
            detail::ShmAdvanceSeqMonotonic(e->claim_seq, clamped);
            detail::ShmAdvanceSeqMonotonic(e->safe_seq, clamped);
          }
        }
        next_seq_ = e->claim_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      }

      hot->active_readers.fetch_add(1u, std::memory_order_acq_rel);
      registered_ = true;
      if (is_strict_ && anchor_current) {
        notify_space();
      }
      return true;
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
          detail::ShmSubClampedAtomic(hot->active_readers, 1u);
          notify_space();
        }
        consumer_slot_ = -1;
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

    ZERORING_NODISCARD bool valid() const noexcept { return view_.valid(); }
    explicit operator bool() const noexcept { return valid(); }
    uint64_t dropped_frames() const noexcept { return dropped_count_; }
    uint32_t next_seq() const noexcept { return next_seq_; }
    uint32_t group_id() const noexcept { return opts_.group_id; }
    bool is_strict() const noexcept { return is_strict_; }

    ZERORING_NODISCARD bool has_data() const noexcept {
      if (!valid()) return false;
      const auto* hot = view_.hot();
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
        return detail::ShmSeqAfter(after_latest, cursor_seq);
      }

      const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      const uint32_t avail = detail::ShmSeqDiff(cur_write, cursor_seq);
      if (avail == 0u || avail >= detail::kShmSeqHalf) return false;

      uint32_t start_seq = cursor_seq;
      uint32_t count = avail;
      if (!is_strict_ && avail > view_.queue_depth) {
        start_seq = (cur_write - view_.queue_depth) & detail::kShmSeqMask;
        count = view_.queue_depth;
      }
      const uint32_t scan_limit = count > 256u ? 256u : count;
      for (uint32_t i = 0u; i < scan_limit; ++i) {
        const uint32_t s = (start_seq + i) & detail::kShmSeqMask;
        const uint32_t tag = view_.slot_hdr(s & view_.phys_mask)->slot_tag.load(std::memory_order_acquire);
        if (tag == detail::ShmMakeSlotTag(s, detail::kShmSlotCommitted)) return true;
        if (tag != detail::ShmMakeSlotTag(s, detail::kShmSlotDiscarded)) break;
      }
      return false;
    }

    ZERORING_NODISCARD bool try_take(void* dst, SampleInfo* info_out = nullptr,
                                     TakeStatus* status_out = nullptr) noexcept {
      return try_take_with_reclaim(dst, detail::ShmNeverDeadPred{}, info_out, status_out);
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
    ZERORING_NODISCARD bool try_take_with_reclaim(void* dst, IsDeadPred&& is_dead, SampleInfo* info_out = nullptr,
                                                  TakeStatus* status_out = nullptr) noexcept {
      if (!valid() || dst == nullptr) {
        if (status_out != nullptr) *status_out = TakeStatus::kInvalid;
        return false;
      }
      if (opts_.group_id != 0u && consumer_slot_ >= 0) {
        return try_take_grouped(dst, is_dead, info_out, status_out);
      }

      auto* hot = view_.hot();
      const uint32_t live_epoch = hot->epoch.load(std::memory_order_acquire);
      if (ZERORING_UNLIKELY(live_epoch != epoch_)) {
        if (live_epoch == 0u) {
          if (status_out != nullptr) *status_out = TakeStatus::kBusy;
          return false;
        }
        if (!rebind_for_new_epoch(live_epoch, is_dead)) {
          if (status_out != nullptr) *status_out = TakeStatus::kBusy;
          return false;
        }
      }

      if (hot->latest_seq.load(std::memory_order_acquire) == detail::kShmInvalidSeq) {
        if (status_out != nullptr) *status_out = TakeStatus::kEmpty;
        return false;
      }

      if (opts_.consume == ConsumePolicy::kLatest) {
        uint32_t spins = 0u;
        for (uint32_t retry = 0u; retry < 8u; ++retry) {
          const uint32_t latest = hot->latest_seq.load(std::memory_order_acquire);
          if (latest == detail::kShmInvalidSeq) {
            if (status_out != nullptr) *status_out = TakeStatus::kEmpty;
            return false;
          }
          const uint32_t after_latest = (latest + 1u) & detail::kShmSeqMask;
          if (!detail::ShmSeqAfter(after_latest, next_seq_)) {
            if (status_out != nullptr) *status_out = TakeStatus::kEmpty;
            return false;
          }
          const uint32_t phys = latest & view_.phys_mask;
          SlotHeader* hdr = view_.slot_hdr(phys);
          const uint32_t exp_tag = detail::ShmMakeSlotTag(latest, detail::kShmSlotCommitted);
          if (hdr->slot_tag.load(std::memory_order_acquire) != exp_tag) {
            detail::SpinBackoffStep(spins);
            continue;
          }
          detail::ShmReadPayloadAtomic(dst, view_.slot_payload(phys), view_.payload_size);
          SampleInfo info{};
          if (info_out != nullptr) {
            info.seq = latest;
            info.epoch = hdr->epoch.load(std::memory_order_relaxed);
            LoadMeta(view_, phys, info.meta);
          }
          if (!detail::ShmVerifyTagAfterRead(hdr->slot_tag, exp_tag)) {
            detail::SpinBackoffStep(spins);
            continue;
          }
          const uint32_t skipped = detail::ShmSeqDiff(latest, next_seq_);
          if (skipped > 0u && skipped < detail::kShmSeqHalf) dropped_count_ += skipped;
          hdr->consumed_mark.store(detail::ShmMakeConsumedMark(latest), std::memory_order_release);
          next_seq_ = after_latest;
          publish_reader_cursor();
          if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
            view_.advance_consumed_seq();
          }
          notify_space();
          if (info_out != nullptr) *info_out = info;
          if (status_out != nullptr) *status_out = TakeStatus::kOk;
          return true;
        }
        if (status_out != nullptr) *status_out = TakeStatus::kEmpty;
        return false;
      }

      // ConsumePolicy::kSequential
      const uint32_t max_iters = view_.physical_slots * 4u + 64u;
      bool advanced_cursor = false;
      auto finish_empty = [&]() noexcept -> bool {
        if (advanced_cursor) {
          publish_reader_cursor();
          if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
            view_.advance_consumed_seq();
          }
          notify_space();
        }
        if (status_out != nullptr) *status_out = TakeStatus::kEmpty;
        return false;
      };
      for (uint32_t iter = 0u; iter < max_iters; ++iter) {
        const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
        const uint32_t avail = detail::ShmSeqDiff(cur_write, next_seq_);
        if (avail == 0u || avail >= detail::kShmSeqHalf) {
          return finish_empty();
        }

        const uint32_t max_window = is_strict_ ? view_.physical_slots : view_.queue_depth;
        if (!is_strict_ && avail > max_window) {
          const uint32_t oldest = (cur_write - max_window) & detail::kShmSeqMask;
          dropped_count_ += detail::ShmSeqDiff(oldest, next_seq_);
          next_seq_ = oldest;
          advanced_cursor = true;
        }

        const uint32_t desired = next_seq_;
        const uint32_t phys = desired & view_.phys_mask;
        SlotHeader* hdr = view_.slot_hdr(phys);
        const uint32_t exp_committed = detail::ShmMakeSlotTag(desired, detail::kShmSlotCommitted);
        const uint32_t exp_discarded = detail::ShmMakeSlotTag(desired, detail::kShmSlotDiscarded);

        uint32_t tag1 = hdr->slot_tag.load(std::memory_order_acquire);
        if (tag1 == exp_discarded) {
          next_seq_ = (desired + 1u) & detail::kShmSeqMask;
          publish_reader_cursor();
          advanced_cursor = true;
          continue;
        }

        if (tag1 != exp_committed) {
          if (tag1 != detail::kShmSlotEmpty && detail::ShmSeqAfter(detail::ShmSlotTagSeq(tag1), desired)) {
            continue;
          }
          if (tag1 == detail::ShmMakeSlotTag(desired, detail::kShmSlotWriting)) {
            const uint32_t wowner = hdr->writer_owner.load(std::memory_order_acquire);
            if (wowner != 0u && wowner != opts_.owner_id && static_cast<bool>(is_dead(wowner))) {
              if (hdr->slot_tag.compare_exchange_strong(tag1, exp_discarded, std::memory_order_acq_rel,
                                                        std::memory_order_acquire)) {
                hdr->writer_owner.store(0u, std::memory_order_relaxed);
                ++dropped_count_;
                next_seq_ = (desired + 1u) & detail::kShmSeqMask;
                publish_reader_cursor();
                advanced_cursor = true;
              }
              continue;
            }
          }
          return finish_empty();
        }

        detail::ShmReadPayloadAtomic(dst, view_.slot_payload(phys), view_.payload_size);
        SampleInfo info{};
        if (info_out != nullptr) {
          info.seq = desired;
          info.epoch = hdr->epoch.load(std::memory_order_relaxed);
          LoadMeta(view_, phys, info.meta);
        }
        if (!detail::ShmVerifyTagAfterRead(hdr->slot_tag, exp_committed)) {
          continue;
        }

        hdr->consumed_mark.store(detail::ShmMakeConsumedMark(desired), std::memory_order_release);
        next_seq_ = (desired + 1u) & detail::kShmSeqMask;
        publish_reader_cursor();
        if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
          view_.advance_consumed_seq();
        }
        notify_space();
        if (info_out != nullptr) *info_out = info;
        if (status_out != nullptr) *status_out = TakeStatus::kOk;
        return true;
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
    bool rebind_for_new_epoch(uint32_t live_epoch, IsDeadPred&& is_dead) noexcept {
      auto* hot = view_.hot();
      const SubscribeStart eff_start =
          (opts_.start == SubscribeStart::kTail) ? SubscribeStart::kOldestAvailable : opts_.start;
      next_seq_ = compute_initial_cursor(eff_start);
      constexpr bool anchor_current = false;
      if (is_strict_ || opts_.group_id != 0u) {
        int8_t new_slot = -1;
        if (!detail::ShmConsumerTableBind(hot, view_.consumer_table(), view_.consumer_table_slots,
                                          view_.consumer_table_stride, opts_.group_id, is_strict_, next_seq_,
                                          anchor_current, live_epoch, opts_.owner_id,
                                          /*dec_stale_active_readers=*/true, &new_slot, is_dead)) {
          return false;
        }
        consumer_slot_ = new_slot;
        detail::ShmConsumerEntry* e = view_.consumer_at(static_cast<uint32_t>(consumer_slot_));
        if (is_strict_) {
          const uint32_t cw = hot->write_seq.load(std::memory_order_seq_cst) & detail::kShmSeqMask;
          const uint32_t c0 = e->claim_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
          const uint32_t lag = detail::ShmSeqDiff(cw, c0);
          if (lag > view_.queue_depth && lag < detail::kShmSeqHalf) {
            const uint32_t clamped = (cw - view_.queue_depth) & detail::kShmSeqMask;
            detail::ShmAdvanceSeqMonotonic(e->claim_seq, clamped);
            detail::ShmAdvanceSeqMonotonic(e->safe_seq, clamped);
          }
        }
        next_seq_ = e->claim_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      }
      epoch_ = live_epoch;
      hot->active_readers.fetch_add(1u, std::memory_order_acq_rel);
      return true;
    }
    uint32_t compute_initial_cursor() const noexcept { return compute_initial_cursor(opts_.start); }
    uint32_t compute_initial_cursor(SubscribeStart start_mode) const noexcept {
      const auto* hot = view_.hot();
      const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
      const uint32_t latest = hot->latest_seq.load(std::memory_order_acquire);

      if (start_mode == SubscribeStart::kTail) {
        return cur_write;
      }
      if (start_mode == SubscribeStart::kLatestSample) {
        return (latest != detail::kShmInvalidSeq) ? (latest & detail::kShmSeqMask) : cur_write;
      }
      // SubscribeStart::kOldestAvailable
      if (latest == detail::kShmInvalidSeq) return cur_write;
      if (hot->ever_filled_depth.load(std::memory_order_acquire) == 0u &&
          detail::ShmSeqDiff(cur_write, 0u) <= view_.queue_depth) {
        return 0u;
      }
      return (cur_write - view_.queue_depth) & detail::kShmSeqMask;
    }

    void sync_cursor_for_current_epoch() noexcept {
      epoch_ = view_.hot()->epoch.load(std::memory_order_acquire);
      next_seq_ = compute_initial_cursor();
    }

    void publish_reader_cursor() noexcept {
      if (opts_.group_id == 0u && consumer_slot_ >= 0) {
        auto* e = view_.consumer_at(static_cast<uint32_t>(consumer_slot_));
        e->claim_seq.store(next_seq_, std::memory_order_release);
        e->safe_seq.store(next_seq_, std::memory_order_release);
      }
    }

    template <typename IsDeadPred>
    bool try_take_grouped(void* dst, IsDeadPred&& is_dead, SampleInfo* info_out, TakeStatus* status_out) noexcept {
      auto* hot = view_.hot();
      detail::ShmConsumerEntry* entry = view_.consumer_at(static_cast<uint32_t>(consumer_slot_));

      const uint32_t live_epoch = hot->epoch.load(std::memory_order_acquire);
      if (ZERORING_UNLIKELY(live_epoch != epoch_)) {
        if (live_epoch == 0u || !rebind_for_new_epoch(live_epoch, is_dead)) {
          if (status_out != nullptr) *status_out = TakeStatus::kBusy;
          return false;
        }
        entry = view_.consumer_at(static_cast<uint32_t>(consumer_slot_));
      }

      if (hot->latest_seq.load(std::memory_order_acquire) == detail::kShmInvalidSeq) {
        if (status_out != nullptr) *status_out = TakeStatus::kEmpty;
        return false;
      }

      bool ok = false;
      bool advanced_cursor = false;
      SampleInfo info{};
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

            const uint32_t phys = latest & view_.phys_mask;
            SlotHeader* hdr = view_.slot_hdr(phys);
            const uint32_t exp_tag = detail::ShmMakeSlotTag(latest, detail::kShmSlotCommitted);
            if (hdr->slot_tag.load(std::memory_order_acquire) != exp_tag) {
              detail::SpinBackoffStep(spins);
              continue;
            }
            if (!entry->claim_seq.compare_exchange_weak(cur_claim, after_latest, std::memory_order_acq_rel,
                                                        std::memory_order_acquire)) {
              continue;
            }
            advanced_cursor = true;
            detail::ShmReadPayloadAtomic(dst, view_.slot_payload(phys), view_.payload_size);
            if (info_out != nullptr) {
              info.seq = latest;
              info.epoch = hdr->epoch.load(std::memory_order_relaxed);
              LoadMeta(view_, phys, info.meta);
            }
            if (!detail::ShmVerifyTagAfterRead(hdr->slot_tag, exp_tag)) {
              const uint32_t lost = detail::ShmSeqDiff(after_latest, cur_claim);
              if (lost > 0u && lost < detail::kShmSeqHalf) dropped_count_ += lost;
              detail::SpinBackoffStep(spins);
              continue;
            }
            const uint32_t skipped = detail::ShmSeqDiff(latest, cur_claim);
            if (skipped > 0u && skipped < detail::kShmSeqHalf) dropped_count_ += skipped;
            hdr->consumed_mark.store(detail::ShmMakeConsumedMark(latest), std::memory_order_release);
            next_seq_ = after_latest;
            ok = true;
            break;
          }
        } else {
          const uint32_t max_window = is_strict_ ? view_.physical_slots : view_.queue_depth;
          const uint32_t max_iters = view_.physical_slots * 4u + 64u;
          for (uint32_t iter = 0u; iter < max_iters; ++iter) {
            const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
            uint32_t desired = entry->claim_seq.load(std::memory_order_acquire) & detail::kShmSeqMask;
            const uint32_t avail = detail::ShmSeqDiff(cur_write, desired);
            if (avail == 0u || avail >= detail::kShmSeqHalf) break;

            if (!is_strict_ && avail > max_window) {
              const uint32_t oldest = (cur_write - max_window) & detail::kShmSeqMask;
              if (entry->claim_seq.compare_exchange_weak(desired, oldest, std::memory_order_acq_rel,
                                                         std::memory_order_acquire)) {
                dropped_count_ += detail::ShmSeqDiff(oldest, desired);
                advanced_cursor = true;
              }
              continue;
            }

            const uint32_t phys = desired & view_.phys_mask;
            SlotHeader* hdr = view_.slot_hdr(phys);
            const uint32_t exp_committed = detail::ShmMakeSlotTag(desired, detail::kShmSlotCommitted);
            const uint32_t exp_discarded = detail::ShmMakeSlotTag(desired, detail::kShmSlotDiscarded);

            uint32_t tag1 = hdr->slot_tag.load(std::memory_order_acquire);
            if (tag1 == exp_discarded) {
              if (entry->claim_seq.compare_exchange_weak(desired, (desired + 1u) & detail::kShmSeqMask,
                                                         std::memory_order_acq_rel, std::memory_order_acquire)) {
                advanced_cursor = true;
              }
              continue;
            }

            if (tag1 != exp_committed) {
              if (tag1 != detail::kShmSlotEmpty && detail::ShmSeqAfter(detail::ShmSlotTagSeq(tag1), desired)) {
                continue;
              }
              if (tag1 == detail::ShmMakeSlotTag(desired, detail::kShmSlotWriting)) {
                const uint32_t wowner = hdr->writer_owner.load(std::memory_order_acquire);
                if (wowner != 0u && wowner != opts_.owner_id && static_cast<bool>(is_dead(wowner))) {
                  if (hdr->slot_tag.compare_exchange_strong(tag1, exp_discarded, std::memory_order_acq_rel,
                                                            std::memory_order_acquire)) {
                    hdr->writer_owner.store(0u, std::memory_order_relaxed);
                    if (entry->claim_seq.compare_exchange_weak(desired, (desired + 1u) & detail::kShmSeqMask,
                                                               std::memory_order_acq_rel, std::memory_order_acquire)) {
                      ++dropped_count_;
                      advanced_cursor = true;
                    }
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

            detail::ShmReadPayloadAtomic(dst, view_.slot_payload(phys), view_.payload_size);
            if (info_out != nullptr) {
              info.seq = desired;
              info.epoch = hdr->epoch.load(std::memory_order_relaxed);
              LoadMeta(view_, phys, info.meta);
            }
            if (!detail::ShmVerifyTagAfterRead(hdr->slot_tag, exp_committed)) {
              ++dropped_count_;
              continue;
            }

            hdr->consumed_mark.store(detail::ShmMakeConsumedMark(desired), std::memory_order_release);
            next_seq_ = next_s;
            ok = true;
            break;
          }
        }
      }  // ShmConsumerInflightGuard updates entry->safe_seq here.

      if (ok) {
        if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
          view_.advance_consumed_seq();
        }
        notify_space();
        if (info_out != nullptr) *info_out = info;
        if (status_out != nullptr) *status_out = TakeStatus::kOk;
        return true;
      }
      if (advanced_cursor) {
        if (view_.retention() == RetentionPolicy::kAtLeastOneConsumed) {
          view_.advance_consumed_seq();
        }
        notify_space();
      }
      if (status_out != nullptr) *status_out = TakeStatus::kEmpty;
      return false;
    }

    RingView view_{};
    ShmMpmcReaderOptions opts_{};
    bool is_strict_{false};
    uint32_t epoch_{0u};
    uint32_t next_seq_{0u};
    uint64_t dropped_count_{0u};
    int8_t consumer_slot_{-1};
    bool registered_{false};
  };

 private:
  ZERORING_TEST_HOOK_FRIEND

  RingView view_{};
  size_t total_bytes_{0u};
};

}  // namespace zeroring

#pragma once

#ifndef ZERORING_ENABLE_TEST_HOOKS
#define ZERORING_ENABLE_TEST_HOOKS 1
#endif

#include <atomic>
#include <cstddef>
#include <cstdint>

#include "zeroring/chunk_pool.h"
#include "zeroring/dma_ring.h"
#include "zeroring/latest_buffer.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/pubsub_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/shm_ring.h"
#include "zeroring/spsc_ring.h"

namespace zeroring {
namespace detail {

struct WrapTestHook {
  template <typename T>
  static void seed_spsc(SpscRing<T>& r, uint32_t base) noexcept {
    r.core_.in_.store(base, std::memory_order_relaxed);
    r.core_.last_.store(base, std::memory_order_relaxed);
    r.core_.out_.store(base, std::memory_order_relaxed);
  }

  template <typename T>
  static uint32_t spsc_in(const SpscRing<T>& r) noexcept {
    return r.core_.in_.load(std::memory_order_acquire);
  }

  template <typename T, size_t MaxP>
  static void seed_sharded(ShardedMpscRing<T, MaxP>& r, uint32_t base) noexcept {
    for (uint32_t i = 0; i < r.num_shards_; ++i) {
      auto* s = r.shard_at(i);
      s->core.in_.store(base, std::memory_order_relaxed);
      s->core.last_.store(base, std::memory_order_relaxed);
      s->core.out_.store(base, std::memory_order_relaxed);
      s->cached_out = base;
      s->cached_in = base;
      s->cached_last = base;
    }
  }

  template <typename T>
  static void seed_mpsc_frame(MpscRing<T>& r, uint32_t base) noexcept {
    r.write_pos_.store(base, std::memory_order_relaxed);
    r.read_pos_.store(base, std::memory_order_relaxed);
  }

  template <typename T>
  static uint32_t mpsc_frame_write_pos(const MpscRing<T>& r) noexcept {
    return r.write_pos_.load(std::memory_order_acquire);
  }

  template <typename T, size_t InlineG>
  static void seed_mpmc_frame(MpmcRing<T, InlineG>& r, uint32_t base) noexcept {
    r.write_pos_.store(base, std::memory_order_relaxed);
    r.evict_pos_.store(base, std::memory_order_relaxed);
    r.evict_probe_pos_.store(base, std::memory_order_relaxed);
    r.release_pos_.store(base, std::memory_order_relaxed);
    r.consumed_pos_.store(base, std::memory_order_relaxed);
    r.groups_.default_group().cons_pos.store(base, std::memory_order_relaxed);
  }

  template <typename T, size_t InlineG>
  static uint32_t mpmc_frame_write_pos(const MpmcRing<T, InlineG>& r) noexcept {
    return r.write_pos_.load(std::memory_order_acquire);
  }

  template <typename T>
  static void seed_pubsub_drop(PubSubRing<T>& r, uint32_t base_units, uint32_t half_epochs) noexcept {
    r.claim_units_.store(base_units, std::memory_order_relaxed);
    r.half_epochs_.store(half_epochs, std::memory_order_relaxed);
  }

  template <typename T>
  static uint64_t pubsub_drop_claim64(const PubSubRing<T>& r) noexcept {
    return r.load_claim_units_64();
  }

  template <typename T>
  static void seed_chunk_pool(ChunkPool<T>& p, uint16_t aba_tag, uint32_t gen) noexcept {
    const uint32_t cur_head = p.free_head_.load(std::memory_order_relaxed);
    p.free_head_.store((static_cast<uint32_t>(aba_tag) << 16u) | (cur_head & 0xFFFFu), std::memory_order_relaxed);
    for (uint32_t i = 0; i < p.chunk_count_; ++i) {
      p.header_at(static_cast<uint16_t>(i)).generation.store(gen, std::memory_order_relaxed);
    }
  }

  template <typename T>
  static void seed_zcb(ZeroCopyBroadcast<T>& z, uint32_t base_seq) noexcept {
    seed_zcb_with_epoch(z, base_seq, base_seq >> 31u);
  }

  template <typename T>
  static void seed_zcb_with_epoch(ZeroCopyBroadcast<T>& z, uint32_t base_seq, uint32_t half_epochs) noexcept {
    z.claim_seq_.store(base_seq, std::memory_order_relaxed);
    z.pub_seq_.store(base_seq, std::memory_order_relaxed);
    z.pub_half_epochs_.store(half_epochs, std::memory_order_relaxed);
    for (uint32_t i = 0; i < z.ring_cap_; ++i) {
      z.slots_[i].seq.store(base_seq - z.ring_cap_ - 1u, std::memory_order_relaxed);
    }
  }

  template <typename T>
  static uint32_t zcb_pub_seq(const ZeroCopyBroadcast<T>& z) noexcept {
    return z.pub_seq_.load(std::memory_order_acquire);
  }

  template <typename T, size_t MaxR>
  static void seed_latest(LatestBuffer<T, MaxR>& lb, uint32_t next_seq) noexcept {
    lb.next_seq_.store(next_seq, std::memory_order_relaxed);
  }

  template <typename T, size_t LineBytes>
  static void seed_shm_spsc(ShmSpscRing<T, LineBytes>& r, uint32_t base) noexcept {
    r.prod_line()->in.store(base, std::memory_order_relaxed);
    r.prod_line()->last.store(base, std::memory_order_relaxed);
    r.cons_line()->out.store(base, std::memory_order_relaxed);
  }

  template <typename T, size_t LineBytes>
  static uint32_t shm_spsc_in(const ShmSpscRing<T, LineBytes>& r) noexcept {
    return r.prod_line()->in.load(std::memory_order_acquire);
  }

  template <typename T, size_t LineBytes>
  static void seed_shm_pubsub(ShmPubSubRing<T, LineBytes>& r, uint32_t base_u, uint32_t half_epochs) noexcept {
    r.state_->claim_units.store(base_u, std::memory_order_relaxed);
    r.state_->half_epochs.store(half_epochs, std::memory_order_relaxed);
  }

  template <typename T, size_t LineBytes>
  static uint64_t shm_pubsub_claim64(const ShmPubSubRing<T, LineBytes>& r) noexcept {
    return r.load_claim_units_64();
  }

  template <typename T, size_t LineBytes>
  static void seed_shm_latest(ShmLatestSlot<T, LineBytes>& s, uint32_t seq) noexcept {
    s.state_->seq.store(seq, std::memory_order_relaxed);
  }

  template <typename MetaT, size_t LineBytes>
  static void seed_shm_frame_pool(ShmFramePool<MetaT, LineBytes>& p, uint32_t write_seq, uint32_t gen16,
                                  uint32_t pub_cnt = 0u) noexcept {
    using Pool = ShmFramePool<MetaT, LineBytes>;
    p.view_.hot()->write_seq.store(write_seq & Pool::kSeqMask, std::memory_order_relaxed);
    p.view_.hot()->published_count.store(pub_cnt, std::memory_order_relaxed);
    for (uint32_t i = 0u; i < p.view_.slot_count; ++i) {
      p.view_.desc_at(i)->lease_state.store(Pool::PackLease(gen16, Pool::kFrameFree, 0u), std::memory_order_relaxed);
    }
  }

  template <typename MetaT, size_t LineBytes>
  static uint32_t shm_frame_pool_write_seq(const ShmFramePool<MetaT, LineBytes>& p) noexcept {
    using Pool = ShmFramePool<MetaT, LineBytes>;
    return p.view_.hot()->write_seq.load(std::memory_order_acquire) & Pool::kSeqMask;
  }

  template <typename MetaT, size_t LineBytes>
  static void seed_shm_mpmc_slot(ShmMpmcSlotRing<MetaT, LineBytes>& r, uint32_t seq30, uint32_t pub_cnt = 0u) noexcept {
    const uint32_t s = seq30 & kShmSeqMask;
    auto* hot = r.view_.hot();
    hot->write_seq.store(s, std::memory_order_relaxed);
    hot->floor_seq.store(s, std::memory_order_relaxed);
    hot->consumed_seq.store(s, std::memory_order_relaxed);
    hot->published_count.store(pub_cnt, std::memory_order_relaxed);
    hot->ever_filled_depth.store(1u, std::memory_order_relaxed);
  }

  template <typename MetaT, size_t LineBytes>
  static uint32_t shm_mpmc_slot_write_seq(const ShmMpmcSlotRing<MetaT, LineBytes>& r) noexcept {
    return r.view_.hot()->write_seq.load(std::memory_order_acquire) & kShmSeqMask;
  }

  template <typename MetaT, size_t LineBytes>
  static void seed_shm_mpmc_var(ShmMpmcVarRing<MetaT, LineBytes>& r, uint32_t seq30, uint32_t seq13, uint32_t head_gran,
                                uint32_t gen16, uint32_t pub_cnt = 0u) noexcept {
    using Ring = ShmMpmcVarRing<MetaT, LineBytes>;
    const uint32_t s30 = seq30 & kShmSeqMask;
    const uint32_t s13 = seq13 & Ring::kProdSeqMask;
    const uint32_t hg = head_gran & Ring::kGranuleMask;
    auto* hot = r.view_.hot();
    auto* ahot = r.view_.arena_hot();
    hot->write_seq.store(s30, std::memory_order_relaxed);
    hot->floor_seq.store(s30, std::memory_order_relaxed);
    hot->consumed_seq.store(s30, std::memory_order_relaxed);
    hot->published_count.store(pub_cnt, std::memory_order_relaxed);
    ahot->prod_state.store(Ring::PackProdState(hg, s13), std::memory_order_relaxed);
    ahot->release_seq13.store(s13, std::memory_order_relaxed);
    ahot->tail_granules.store(hg, std::memory_order_relaxed);
    ahot->oldest_ring_seq.store(s30, std::memory_order_relaxed);
    for (uint32_t k = 0u; k < r.view_.physical_slots; ++k) {
      const uint32_t phys = ((s13 + k) & Ring::kProdSeqMask) & r.view_.desc_mask;
      const uint32_t slot_s = (s30 + k) & kShmSeqMask;
      auto* d = r.view_.desc_at(phys);
      d->slot_seq.store(slot_s, std::memory_order_relaxed);
      d->slot_tag.store(ShmMakeSlotTag(slot_s, kShmSlotEmpty), std::memory_order_relaxed);
      d->lease_state.store((gen16 & 0xFFFFu) << 16u, std::memory_order_relaxed);
    }
  }

  template <typename MetaT, size_t LineBytes>
  static uint32_t shm_mpmc_var_write_seq(const ShmMpmcVarRing<MetaT, LineBytes>& r) noexcept {
    return r.view_.hot()->write_seq.load(std::memory_order_acquire) & kShmSeqMask;
  }

  template <typename MetaT, size_t LineBytes>
  static uint32_t shm_mpmc_var_prod_state(const ShmMpmcVarRing<MetaT, LineBytes>& r) noexcept {
    return r.view_.arena_hot()->prod_state.load(std::memory_order_acquire);
  }

  // White-box fault-injection & corruption helpers for ShmCorruptionFuzzTest and DeterministicPreemptionTest.
  template <typename T, size_t LineBytes>
  static void corrupt_shm_spsc_cursors(ShmSpscRing<T, LineBytes>& r, uint32_t in_val, uint32_t last_val,
                                       uint32_t out_val) noexcept {
    r.prod_line()->in.store(in_val, std::memory_order_release);
    r.prod_line()->last.store(last_val, std::memory_order_release);
    r.cons_line()->out.store(out_val, std::memory_order_release);
  }

  template <typename T, size_t LineBytes>
  static void corrupt_shm_pubsub_frame(ShmPubSubRing<T, LineBytes>& r, uint32_t unit_idx, uint32_t raw_hdr,
                                       uint32_t tag2, uint32_t claim_u) noexcept {
    r.store_arena_header(unit_idx << ShmPubSubRing<T, LineBytes>::kUnitShift, raw_hdr);
    r.set_granule_tag_0cas(unit_idx, tag2);
    r.state_->claim_units.store(claim_u, std::memory_order_release);
  }

  template <typename MetaT, size_t LineBytes, typename MutateFn>
  static void mutate_shm_frame_pool_config(void* base_mem, MutateFn&& fn) noexcept {
    using Pool = ShmFramePool<MetaT, LineBytes>;
    auto* base = static_cast<std::byte*>(base_mem);
    auto* hdr = reinterpret_cast<ShmHeader*>(base);
    auto* cfg = reinterpret_cast<typename Pool::PoolConfigBlock*>(base + Pool::kConfigOffset);
    fn(*hdr, *cfg);
    hdr->checksum = hdr->expected_checksum();
    cfg->pool_checksum = cfg->expected_checksum();
  }

  template <typename MetaT, size_t LineBytes, typename MutateFn>
  static void mutate_shm_mpmc_slot_config(void* base_mem, MutateFn&& fn) noexcept {
    using Ring = ShmMpmcSlotRing<MetaT, LineBytes>;
    auto* base = static_cast<std::byte*>(base_mem);
    auto* hdr = reinterpret_cast<ShmHeader*>(base);
    auto* cfg = reinterpret_cast<typename Ring::SlotConfigBlock*>(base + Ring::kConfigOffset);
    fn(*hdr, *cfg);
    hdr->checksum = hdr->expected_checksum();
    cfg->config_checksum = cfg->expected_checksum();
  }

  template <typename MetaT, size_t LineBytes, typename MutateFn>
  static void mutate_shm_mpmc_var_config(void* base_mem, MutateFn&& fn) noexcept {
    using Ring = ShmMpmcVarRing<MetaT, LineBytes>;
    auto* base = static_cast<std::byte*>(base_mem);
    auto* hdr = reinterpret_cast<ShmHeader*>(base);
    auto* cfg = reinterpret_cast<typename Ring::VarConfigBlock*>(base + Ring::kConfigOffset);
    fn(*hdr, *cfg);
    hdr->checksum = hdr->expected_checksum();
    cfg->config_checksum = cfg->expected_checksum();
  }

  template <typename MetaT, size_t LineBytes>
  static void poison_shm_mpmc_var_descriptor(ShmMpmcVarRing<MetaT, LineBytes>& r, uint32_t phys_idx, uint32_t bad_off,
                                             uint32_t bad_cap, uint32_t bad_len) noexcept {
    auto* d = r.view_.desc_at(phys_idx);
    d->payload_offset.store(bad_off, std::memory_order_release);
    d->capacity.store(bad_cap, std::memory_order_release);
    d->actual_len.store(bad_len, std::memory_order_release);
  }

  template <typename MetaT, size_t LineBytes>
  static void poison_shm_mpmc_var_table_lock(ShmMpmcVarRing<MetaT, LineBytes>& r, uint32_t val) noexcept {
    r.view_.hot()->table_lock.store(val, std::memory_order_release);
  }

  template <typename MetaT, size_t LineBytes>
  static void poison_shm_mpmc_slot_table_lock(ShmMpmcSlotRing<MetaT, LineBytes>& r, uint32_t val) noexcept {
    r.view_.hot()->table_lock.store(val, std::memory_order_release);
  }

  template <typename MetaT, size_t LineBytes>
  static void poison_shm_frame_pool_seq_entry(ShmFramePool<MetaT, LineBytes>& pool, uint32_t seq_idx,
                                              uint32_t bad_packed) noexcept {
    pool.view_.seq_at(seq_idx & pool.view_.seq_ring_mask)->slot_packed.store(bad_packed, std::memory_order_release);
  }

  template <typename MetaT, size_t LineBytes>
  static void poison_shm_frame_pool_actual_len(ShmFramePool<MetaT, LineBytes>& pool, uint32_t slot_idx,
                                               uint32_t bad_len) noexcept {
    pool.view_.desc_at(slot_idx)->actual_len.store(bad_len, std::memory_order_release);
  }

  template <typename MetaT, size_t LineBytes>
  static bool call_clear_lease_ring_bit_for_seq(ShmMpmcVarRing<MetaT, LineBytes>& r, uint32_t phys_idx,
                                                uint32_t expected_seq) noexcept {
    return ShmMpmcVarRing<MetaT, LineBytes>::ClearLeaseRingBitForSeq(r.view_.desc_at(phys_idx), expected_seq);
  }

  static uint32_t notifier_epoch(const LiteNotifier& n) noexcept {
    return n.eventcount_.epoch_.load(std::memory_order_acquire);
  }

  static uint32_t notifier_waiters(const LiteNotifier& n) noexcept {
    return n.eventcount_.waiters_.load(std::memory_order_acquire);
  }

  template <typename T, size_t LineBytes>
  static void simulate_shm_pubsub_uncommitted_claim(ShmPubSubRing<T, LineBytes>& r, uint32_t claim_units) noexcept {
    r.state_->claim_units.store(claim_units, std::memory_order_seq_cst);
  }

  template <typename FrameT, typename CacheOps, size_t DmaLineBytes>
  static void seed_dma_spsc(DmaSpscRing<FrameT, CacheOps, DmaLineBytes>& r, uint32_t base) noexcept {
    r.head_.store(base, std::memory_order_relaxed);
    r.tail_.store(base, std::memory_order_relaxed);
  }

  template <typename FrameT, typename CacheOps, size_t DmaLineBytes>
  static uint32_t dma_spsc_head(const DmaSpscRing<FrameT, CacheOps, DmaLineBytes>& r) noexcept {
    return r.head_.load(std::memory_order_acquire);
  }

  template <typename MetaT, size_t LineBytes>
  static void seed_shm_mpmc_slot_epoch(ShmMpmcSlotRing<MetaT, LineBytes>& r, uint32_t ep) noexcept {
    r.view_.hot()->epoch.store(ep, std::memory_order_release);
  }

  template <typename MetaT, size_t LineBytes>
  static void seed_shm_mpmc_var_epoch(ShmMpmcVarRing<MetaT, LineBytes>& r, uint32_t ep) noexcept {
    r.view_.hot()->epoch.store(ep, std::memory_order_release);
  }

  template <typename MetaT, size_t LineBytes>
  static void seed_shm_frame_pool_epoch(ShmFramePool<MetaT, LineBytes>& p, uint32_t ep) noexcept {
    p.view_.hot()->epoch.store(ep, std::memory_order_release);
  }

  // Simulates a competing-group worker SIGKILLed mid-`ShmConsumerInflightGuard` (leaving
  // `inflight_packed` > 0 and `safe_seq` behind `claim_seq`).
  template <typename RingT>
  static bool inject_shm_group_inflight_leak(RingT& r, uint32_t group_id, uint32_t delta_inflight,
                                             uint32_t lag_safe_by = 0u) noexcept {
    for (uint32_t i = 0u; i < r.view_.consumer_table_slots; ++i) {
      auto* e = r.view_.consumer_at(i);
      const uint32_t sf = e->state_flags.load(std::memory_order_acquire);
      if (detail::ShmConsState(sf) == detail::kShmConsActive &&
          e->group_id.load(std::memory_order_acquire) == group_id) {
        e->inflight_packed.fetch_add(delta_inflight, std::memory_order_acq_rel);
        if (lag_safe_by > 0u) {
          const uint32_t cs = e->claim_seq.load(std::memory_order_acquire);
          e->safe_seq.store((cs - lag_safe_by) & kShmSeqMask, std::memory_order_release);
        }
        return true;
      }
    }
    return false;
  }

  template <typename RingT>
  static bool read_shm_group_state(const RingT& r, uint32_t group_id, uint32_t& out_members, uint32_t& out_inflight,
                                   uint32_t& out_claim, uint32_t& out_safe) noexcept {
    for (uint32_t i = 0u; i < r.view_.consumer_table_slots; ++i) {
      const auto* e = r.view_.consumer_at(i);
      const uint32_t sf = e->state_flags.load(std::memory_order_acquire);
      if (detail::ShmConsState(sf) == detail::kShmConsActive &&
          e->group_id.load(std::memory_order_acquire) == group_id) {
        out_members = detail::ShmConsMembers(sf);
        out_inflight = e->inflight_packed.load(std::memory_order_acquire) & 0xFFFFu;
        out_claim = e->claim_seq.load(std::memory_order_acquire);
        out_safe = e->safe_seq.load(std::memory_order_acquire);
        return true;
      }
    }
    return false;
  }

  // Simulates a dead writer leaving a ShmMpmcSlotRing slot stuck in kShmSlotWriting.
  template <typename MetaT, size_t LineBytes>
  static void poison_shm_mpmc_slot_writing(ShmMpmcSlotRing<MetaT, LineBytes>& r, uint32_t seq30) noexcept {
    const uint32_t idx = seq30 & r.view_.phys_mask;
    r.view_.slot_hdr(idx)->slot_tag.store(ShmMakeSlotTag(seq30, kShmSlotWriting), std::memory_order_release);
  }
};

}  // namespace detail
}  // namespace zeroring

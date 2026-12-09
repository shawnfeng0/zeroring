#pragma once

#ifndef ZERORING_ENABLE_TEST_HOOKS
#define ZERORING_ENABLE_TEST_HOOKS 1
#endif

#include <atomic>
#include <cstddef>
#include <cstdint>

#include "zeroring/chunk_pool.h"
#include "zeroring/core/notifier.h"
#include "zeroring/dma_ring.h"
#include "zeroring/latest_buffer.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/pubsub_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/slot_pubsub_ring.h"
#include "zeroring/spsc_ring.h"

namespace zeroring {
namespace detail {

struct WrapTestHook {
  template <typename T>
  static void seed_spsc(SpscRing<T>& r, uint32_t base) noexcept {
    r.ring_.core_.in_.store(base, std::memory_order_relaxed);
    r.ring_.core_.last_.store(base, std::memory_order_relaxed);
    r.ring_.core_.out_.store(base, std::memory_order_relaxed);
  }

  template <typename T>
  static uint32_t spsc_in(const SpscRing<T>& r) noexcept {
    return r.ring_.core_.in_.load(std::memory_order_acquire);
  }

  template <typename T, size_t MaxP>
  static void seed_sharded(ShardedMpscRing<T, MaxP>& r, uint32_t base) noexcept {
    for (uint32_t i = 0; i < r.ring_.num_shards_; ++i) {
      auto* s = r.ring_.shard_at(i);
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
    r.core_.write_pos_.store(base, std::memory_order_relaxed);
    r.core_.read_pos_.store(base, std::memory_order_relaxed);
  }

  template <typename T>
  static uint32_t mpsc_frame_write_pos(const MpscRing<T>& r) noexcept {
    return r.core_.write_pos_.load(std::memory_order_acquire);
  }

  template <typename T, size_t InlineG>
  static void seed_mpmc_frame(MpmcRing<T, InlineG>& r, uint32_t base) noexcept {
    r.core_.write_pos_.store(base, std::memory_order_relaxed);
    r.core_.evict_pos_.store(base, std::memory_order_relaxed);
    r.core_.evict_probe_pos_.store(base, std::memory_order_relaxed);
    r.core_.release_pos_.store(base, std::memory_order_relaxed);
    r.core_.consumed_pos_.store(base, std::memory_order_relaxed);
    r.core_.groups_.default_group().cons_pos.store(base, std::memory_order_relaxed);
  }

  template <typename T, size_t InlineG>
  static uint32_t mpmc_frame_write_pos(const MpmcRing<T, InlineG>& r) noexcept {
    return r.core_.write_pos_.load(std::memory_order_acquire);
  }

  template <typename T, bool MP>
  static void seed_pubsub_drop(PubSubRing<T, MP>& r, uint32_t base_units, uint32_t half_epochs) noexcept {
    r.core_.claim_units_.store(base_units, std::memory_order_relaxed);
    r.core_.half_epochs_.store(half_epochs, std::memory_order_relaxed);
  }

  template <typename T, bool MP>
  static uint64_t pubsub_drop_claim64(const PubSubRing<T, MP>& r) noexcept {
    return r.core_.load_claim_units_64();
  }

  template <typename T, bool VL>
  static void seed_slot_pubsub(SlotPubSubRing<T, VL>& r, uint32_t base_seq) noexcept {
    const uint32_t n = r.core_.slot_count();
    const uint32_t mask = n - 1u;
    r.core_.write_seq_.store(base_seq, std::memory_order_relaxed);
    for (uint32_t i = 0u; i < n; ++i) {
      const uint32_t s = (base_seq - n + i) & detail::SlotPubSubRingCore::kSeqMask;
      r.core_.ver_words()[s & mask].store(
          detail::SlotPubSubRingCore::MakeVer(s, detail::SlotPubSubRingCore::kStateFree), std::memory_order_relaxed);
    }
    std::atomic_thread_fence(std::memory_order_release);
  }

  template <typename T, bool VL>
  static std::atomic<uint32_t>& slot_pubsub_ver_at(SlotPubSubRing<T, VL>& r, uint32_t idx) noexcept {
    return r.core_.ver_words()[idx & r.core_.slot_mask()];
  }

  template <typename T, bool VL>
  static uint32_t slot_pubsub_write_seq(const SlotPubSubRing<T, VL>& r) noexcept {
    return r.core_.write_seq_.load(std::memory_order_acquire);
  }

  template <typename T>
  static void seed_chunk_pool(ChunkPool<T>& p, uint16_t aba_tag, uint32_t gen) noexcept {
    const uint32_t cur_head = p.core_.free_head_.load(std::memory_order_relaxed);
    p.core_.free_head_.store((static_cast<uint32_t>(aba_tag) << 16u) | (cur_head & 0xFFFFu), std::memory_order_relaxed);
    for (uint32_t i = 0; i < p.core_.chunk_count_; ++i) {
      p.core_.header_at(static_cast<uint16_t>(i)).generation.store(gen, std::memory_order_relaxed);
    }
  }

  template <typename T>
  static void seed_zcb(ZeroCopyBroadcast<T>& z, uint32_t base_seq) noexcept {
    seed_zcb_with_epoch(z, base_seq, base_seq >> 31u);
  }

  template <typename T>
  static void seed_zcb_with_epoch(ZeroCopyBroadcast<T>& z, uint32_t base_seq, uint32_t half_epochs) noexcept {
    z.zcb_.claim_seq_.store(base_seq, std::memory_order_relaxed);
    z.zcb_.pub_seq_.store(base_seq, std::memory_order_relaxed);
    z.zcb_.pub_half_epochs_.store(half_epochs, std::memory_order_relaxed);
    for (uint32_t i = 0; i < z.zcb_.ring_cap_; ++i) {
      z.zcb_.slots()[i].seq.store(base_seq - z.zcb_.ring_cap_ - 1u, std::memory_order_relaxed);
    }
  }

  template <typename T>
  static uint32_t zcb_pub_seq(const ZeroCopyBroadcast<T>& z) noexcept {
    return z.zcb_.pub_seq_.load(std::memory_order_acquire);
  }

  template <typename T, size_t MaxR>
  static void seed_latest(LatestBuffer<T, MaxR>& lb, uint32_t next_seq) noexcept {
    lb.core_.next_seq_.store(next_seq, std::memory_order_relaxed);
  }













  // White-box fault-injection & corruption helpers for ShmCorruptionFuzzTest and DeterministicPreemptionTest.











  static uint32_t notifier_epoch(const LiteNotifier& n) noexcept {
    return n.eventcount_.epoch_.load(std::memory_order_acquire);
  }

  static uint32_t notifier_waiters(const LiteNotifier& n) noexcept {
    return n.eventcount_.waiters_.load(std::memory_order_acquire);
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




  // Simulates a competing-group worker SIGKILLed mid-`ShmConsumerInflightGuard` (leaving
  // `inflight_packed` > 0 and `safe_seq` behind `claim_seq`).


  // Simulates a dead writer leaving a ShmMpmcSlotRing slot stuck in kShmSlotWriting.
};

}  // namespace detail
}  // namespace zeroring

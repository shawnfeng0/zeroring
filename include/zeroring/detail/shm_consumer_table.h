#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <new>

#include "../core/types.h"
#include "shm_common.h"

namespace zeroring {

// Sentinel `group_id` indicating an exclusive standalone broadcast subscriber on SHM MPMC rings.
inline constexpr uint32_t kShmStandaloneGroup = 0u;

// Shared reader attach options for `ShmMpmcSlotRing` and `ShmMpmcVarRing`.
// Prefer the explicit `Standalone(...)` / `Group(id, ...)` factories to avoid confusion
// with in-process `MpmcRing::Consumer` where `group_id == 0` is default competing Group 0.
struct ShmMpmcReaderOptions {
  static constexpr uint32_t kStandaloneGroup = kShmStandaloneGroup;

  uint32_t group_id{kStandaloneGroup};                // 0 = standalone subscriber, != 0 = competing group
  SubscribeStart start{SubscribeStart::kTail};        // kTail / kOldestAvailable / kLatestSample
  DeliveryMode delivery{DeliveryMode::kAuto};         // kAuto / kStrict / kBestEffort
  ConsumePolicy consume{ConsumePolicy::kSequential};  // kSequential / kLatest (kBestEffort only)
  uint32_t owner_id{0u};                              // Caller-supplied owner ID (e.g. PID / core ID)
  ShmDoorbell space_doorbell{};                       // Optional doorbell to wake writers blocked in wait_for_space()
  ShmDoorbellMode space_doorbell_mode{ShmDoorbellMode::kOnWaiter};

  static constexpr ShmMpmcReaderOptions Standalone(SubscribeStart start = SubscribeStart::kTail,
                                                   DeliveryMode delivery = DeliveryMode::kAuto,
                                                   ConsumePolicy consume = ConsumePolicy::kSequential,
                                                   uint32_t owner_id = 0u, ShmDoorbell space_doorbell = {},
                                                   ShmDoorbellMode space_mode = ShmDoorbellMode::kOnWaiter) noexcept {
    return ShmMpmcReaderOptions{kStandaloneGroup, start, delivery, consume, owner_id, space_doorbell, space_mode};
  }

  static constexpr ShmMpmcReaderOptions Group(uint32_t group_id,
                                              SubscribeStart start = SubscribeStart::kOldestAvailable,
                                              DeliveryMode delivery = DeliveryMode::kAuto,
                                              ConsumePolicy consume = ConsumePolicy::kSequential,
                                              uint32_t owner_id = 0u, ShmDoorbell space_doorbell = {},
                                              ShmDoorbellMode space_mode = ShmDoorbellMode::kOnWaiter) noexcept {
    return ShmMpmcReaderOptions{group_id, start, delivery, consume, owner_id, space_doorbell, space_mode};
  }
};

namespace detail {

inline constexpr uint32_t kShmMaxTrackedConsumers = 32u;

inline constexpr uint32_t kShmConsFree = 0u;
inline constexpr uint32_t kShmConsActive = 1u;
inline constexpr uint32_t kShmConsStateMask = 0x3u;
inline constexpr uint32_t kShmConsStrictBit = 1u << 2u;
inline constexpr uint32_t kShmConsMemberShift = 3u;
inline constexpr uint32_t kShmConsMemberMask = 0x1FFFu;
inline constexpr uint32_t kShmConsMemberInc = 1u << 3u;
inline constexpr uint32_t kShmConsInflightShift = 16u;
inline constexpr uint32_t kShmConsInflightMask = 0xFFFFu;
inline constexpr uint32_t kShmConsInflightInc = 1u << 16u;

inline constexpr uint32_t ShmConsState(uint32_t sf) noexcept { return sf & kShmConsStateMask; }
inline constexpr bool ShmConsIsStrict(uint32_t sf) noexcept { return (sf & kShmConsStrictBit) != 0u; }
inline constexpr uint32_t ShmConsMembers(uint32_t sf) noexcept {
  return (sf >> kShmConsMemberShift) & kShmConsMemberMask;
}
inline constexpr uint32_t ShmConsInflight(uint32_t sf) noexcept {
  return (sf >> kShmConsInflightShift) & kShmConsInflightMask;
}
inline constexpr uint32_t ShmMakeConsStateFlags(bool is_strict, uint32_t members) noexcept {
  return kShmConsActive | (is_strict ? kShmConsStrictBit : 0u) |
         ((members & kShmConsMemberMask) << kShmConsMemberShift);
}

struct ShmNeverDeadPred {
  constexpr bool operator()(uint32_t) const noexcept { return false; }
};

// Fixed 64-byte shared hot atomic control block for cross-process MPMC SHM rings.
// Contains 16 x 32-bit atomics (0 64-bit atomics, 32/64-bit ABI identical).
struct ShmMpmcHotCommon {
  std::atomic<uint32_t> epoch;
  std::atomic<uint32_t> write_seq;
  std::atomic<uint32_t> latest_seq;
  std::atomic<uint32_t> published_count;
  std::atomic<uint32_t> wake_bell;
  std::atomic<uint32_t> wake_waiters;
  std::atomic<uint32_t> active_writers;
  std::atomic<uint32_t> active_readers;
  std::atomic<uint32_t> floor_seq;
  std::atomic<uint32_t> strict_mask;
  std::atomic<uint32_t> consumed_seq;
  std::atomic<uint32_t> table_lock;
  std::atomic<uint32_t> ever_filled_depth;
  std::atomic<uint32_t> closed;
  std::atomic<uint32_t> space_bell;
  std::atomic<uint32_t> space_waiters;
};

// Fixed 32-byte per-consumer-group / strict-subscriber entry (strided to LineBytes in SHM).
struct ShmConsumerEntry {
  std::atomic<uint32_t> state_flags;
  std::atomic<uint32_t> group_id;
  std::atomic<uint32_t> claim_seq;
  std::atomic<uint32_t> safe_seq;
  std::atomic<uint32_t> enter_epoch;
  std::atomic<uint32_t> owner_id;
  std::atomic<uint32_t> epoch;
  std::atomic<uint32_t> reserved;
};

#ifndef ZERORING_RELACY_MODE
static_assert(sizeof(ShmMpmcHotCommon) == 64u, "ShmMpmcHotCommon must be fixed 64B ABI");
static_assert(sizeof(ShmConsumerEntry) == 32u, "ShmConsumerEntry must be fixed 32B ABI");
#endif

inline void ShmInitMpmcHotCommon(ShmMpmcHotCommon* hot, uint32_t next_epoch) noexcept {
  ::new (hot) ShmMpmcHotCommon{};
  hot->epoch.store(next_epoch, std::memory_order_relaxed);
  hot->write_seq.store(0u, std::memory_order_relaxed);
  hot->latest_seq.store(kShmInvalidSeq, std::memory_order_relaxed);
  hot->published_count.store(0u, std::memory_order_relaxed);
  hot->wake_bell.store(0u, std::memory_order_relaxed);
  hot->wake_waiters.store(0u, std::memory_order_relaxed);
  hot->active_writers.store(0u, std::memory_order_relaxed);
  hot->active_readers.store(0u, std::memory_order_relaxed);
  hot->floor_seq.store(0u, std::memory_order_relaxed);
  hot->strict_mask.store(0u, std::memory_order_relaxed);
  hot->consumed_seq.store(0u, std::memory_order_relaxed);
  hot->table_lock.store(0u, std::memory_order_relaxed);
  hot->ever_filled_depth.store(0u, std::memory_order_relaxed);
  hot->closed.store(0u, std::memory_order_relaxed);
  hot->space_bell.store(0u, std::memory_order_relaxed);
  hot->space_waiters.store(0u, std::memory_order_relaxed);
}

inline ShmConsumerEntry* ShmConsumerEntryAt(std::byte* table_base, uint32_t idx, size_t stride) noexcept {
  return reinterpret_cast<ShmConsumerEntry*>(table_base + static_cast<size_t>(idx) * stride);
}

inline const ShmConsumerEntry* ShmConsumerEntryAt(const std::byte* table_base, uint32_t idx, size_t stride) noexcept {
  return reinterpret_cast<const ShmConsumerEntry*>(table_base + static_cast<size_t>(idx) * stride);
}

inline void ShmConsumerTableInit(std::byte* table_base, uint32_t slots, size_t stride) noexcept {
  for (uint32_t i = 0u; i < slots; ++i) {
    auto* e = ::new (ShmConsumerEntryAt(table_base, i, stride)) ShmConsumerEntry{};
    e->state_flags.store(kShmConsFree, std::memory_order_relaxed);
    e->group_id.store(0u, std::memory_order_relaxed);
    e->claim_seq.store(0u, std::memory_order_relaxed);
    e->safe_seq.store(0u, std::memory_order_relaxed);
    e->enter_epoch.store(0u, std::memory_order_relaxed);
    e->owner_id.store(0u, std::memory_order_relaxed);
    e->epoch.store(0u, std::memory_order_relaxed);
    e->reserved.store(0u, std::memory_order_relaxed);
  }
}

inline bool ShmResolveEffectiveStrict(OverflowPolicy overflow, DeliveryMode delivery) noexcept {
  if (delivery == DeliveryMode::kStrict) return true;
  if (delivery == DeliveryMode::kBestEffort) return false;
  return overflow == OverflowPolicy::kWaitAllReaders;
}

// Cold-path spinlock guard (used ONLY on attach/detach/reclaim/epoch-resync — NEVER on
// publish/try_take hot paths). Recovers automatically when a peer holding `table_lock`
// is confirmed dead by `is_dead(holder_owner_id)`.
class ShmTableLockGuard {
 public:
  template <typename IsDeadPred>
  ShmTableLockGuard(ShmMpmcHotCommon* hot, uint32_t my_owner_id, IsDeadPred&& is_dead) noexcept
      : hot_(hot), lock_val_(0x80000000u | (my_owner_id & 0x7FFFFFFFu)) {
    if (hot_ == nullptr) return;
    constexpr uint32_t kMaxLockAttempts = 512u;
    uint32_t attempts = 0u;
    uint32_t spins = 0u;
    while (attempts < kMaxLockAttempts) {
      uint32_t expected = 0u;
      if (hot_->table_lock.compare_exchange_weak(expected, lock_val_, std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
        locked_ = true;
        return;
      }
      if (attempts >= 8u) {
        const uint32_t holder = expected & 0x7FFFFFFFu;
        if (holder != 0u && static_cast<bool>(is_dead(holder))) {
          if (hot_->table_lock.compare_exchange_strong(expected, lock_val_, std::memory_order_acq_rel,
                                                       std::memory_order_acquire)) {
            locked_ = true;
            return;
          }
        }
      }
      SpinBackoffStep(spins);
      ++attempts;
    }
  }

  ~ShmTableLockGuard() noexcept {
    if (locked_ && hot_ != nullptr) {
      uint32_t expected = lock_val_;
      (void)hot_->table_lock.compare_exchange_strong(expected, 0u, std::memory_order_release,
                                                     std::memory_order_relaxed);
    }
  }

  bool acquired() const noexcept { return locked_; }

  ShmTableLockGuard(const ShmTableLockGuard&) = delete;
  ShmTableLockGuard& operator=(const ShmTableLockGuard&) = delete;

 private:
  ShmMpmcHotCommon* hot_{nullptr};
  uint32_t lock_val_{0u};
  bool locked_{false};
};

// Lock-free Dekker-epoch in-flight guard for competing consumer group workers.
// Guarantees `entry->safe_seq` NEVER overtakes any in-flight worker's read while
// catching up to `entry->claim_seq` with zero permanent lag once all workers leave.
class ShmConsumerInflightGuard {
 public:
  explicit ShmConsumerInflightGuard(ShmConsumerEntry* e) noexcept : e_(e) {
    if (e_ != nullptr) {
      e_->enter_epoch.fetch_add(1u, std::memory_order_seq_cst);
      e_->state_flags.fetch_add(kShmConsInflightInc, std::memory_order_seq_cst);
    }
  }

  ~ShmConsumerInflightGuard() noexcept { leave(); }

  void leave() noexcept {
    if (e_ == nullptr) return;
    ShmConsumerEntry* e = e_;
    e_ = nullptr;
    const uint32_t prev = e->state_flags.fetch_sub(kShmConsInflightInc, std::memory_order_seq_cst);
    if (ShmConsInflight(prev) == 1u) {
      const uint32_t ep1 = e->enter_epoch.load(std::memory_order_seq_cst);
      const uint32_t s = e->claim_seq.load(std::memory_order_acquire) & kShmSeqMask;
      const uint32_t st = e->state_flags.load(std::memory_order_seq_cst);
      const uint32_t ep2 = e->enter_epoch.load(std::memory_order_seq_cst);
      if (ShmConsInflight(st) == 0u && ep1 == ep2) {
        ShmAdvanceSeqMonotonic(e->safe_seq, s);
      }
    }
  }

  ShmConsumerInflightGuard(const ShmConsumerInflightGuard&) = delete;
  ShmConsumerInflightGuard& operator=(const ShmConsumerInflightGuard&) = delete;

 private:
  ShmConsumerEntry* e_;
};

template <typename MatchOwnerPred>
inline uint32_t ShmConsumerTableReclaimMatchingLocked(ShmMpmcHotCommon* hot, std::byte* table_base, uint32_t slots,
                                                      size_t stride, bool dec_active_readers,
                                                      MatchOwnerPred&& match_owner) noexcept {
  // Pass 1: compute the combined strict bitmask and most-lagging safe_seq across all strict
  // entries being fully removed in this batch so floor_seq is slot-order-independent.
  const uint32_t cur_write = hot->write_seq.load(std::memory_order_acquire) & kShmSeqMask;
  uint32_t reclaim_strict_mask = 0u;
  uint32_t min_safe = cur_write;
  uint32_t max_lag = 0u;
  bool have_min = false;

  for (uint32_t i = 0u; i < slots; ++i) {
    const ShmConsumerEntry* e = ShmConsumerEntryAt(table_base, i, stride);
    const uint32_t sf = e->state_flags.load(std::memory_order_acquire);
    if (ShmConsState(sf) != kShmConsActive) continue;
    const uint32_t oid = e->owner_id.load(std::memory_order_acquire);
    if (oid == 0u || !static_cast<bool>(match_owner(oid))) continue;

    const uint32_t members = ShmConsMembers(sf);
    if (e->group_id.load(std::memory_order_acquire) != 0u && members > 1u) continue;
    if (ShmConsIsStrict(sf)) {
      reclaim_strict_mask |= (uint32_t{1u} << i);
      const uint32_t c = e->safe_seq.load(std::memory_order_acquire) & kShmSeqMask;
      const uint32_t lag = ShmSeqDiff(cur_write, c);
      if (lag < kShmSeqHalf) {
        if (!have_min || lag > max_lag) {
          max_lag = lag;
          min_safe = c;
          have_min = true;
        }
      } else if (!have_min) {
        min_safe = cur_write;
        have_min = true;
      }
    }
  }

  if (reclaim_strict_mask != 0u) {
    if ((hot->strict_mask.load(std::memory_order_acquire) & ~reclaim_strict_mask) == 0u) {
      hot->floor_seq.store(min_safe & kShmSeqMask, std::memory_order_release);
    }
    hot->strict_mask.fetch_and(~reclaim_strict_mask, std::memory_order_acq_rel);
  }

  // Pass 2: release all matching entries (preserving multi-member competing groups).
  uint32_t reclaimed = 0u;
  for (uint32_t i = 0u; i < slots; ++i) {
    ShmConsumerEntry* e = ShmConsumerEntryAt(table_base, i, stride);
    const uint32_t sf = e->state_flags.load(std::memory_order_acquire);
    if (ShmConsState(sf) != kShmConsActive) continue;
    const uint32_t oid = e->owner_id.load(std::memory_order_acquire);
    if (oid == 0u || !static_cast<bool>(match_owner(oid))) continue;

    const uint32_t members = ShmConsMembers(sf);
    if (e->group_id.load(std::memory_order_acquire) != 0u && members > 1u) {
      // Preserve active competing group for remaining live sibling members.
      uint32_t cur_sf = sf;
      while (ShmConsState(cur_sf) == kShmConsActive && ShmConsMembers(cur_sf) > 1u) {
        if (e->state_flags.compare_exchange_weak(cur_sf, cur_sf - kShmConsMemberInc, std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
          break;
        }
      }
      if (dec_active_readers) {
        ShmSubClampedAtomic(hot->active_readers, 1u);
      }
      e->owner_id.store(0u, std::memory_order_release);
      ++reclaimed;
      continue;
    }

    if (dec_active_readers) {
      ShmSubClampedAtomic(hot->active_readers, members > 0u ? members : 1u);
    }
    e->group_id.store(0u, std::memory_order_relaxed);
    e->owner_id.store(0u, std::memory_order_relaxed);
    e->state_flags.store(kShmConsFree, std::memory_order_release);
    ++reclaimed;
  }
  return reclaimed;
}

inline uint32_t ShmConsumerTableReclaimOwnerLocked(ShmMpmcHotCommon* hot, std::byte* table_base, uint32_t slots,
                                                   size_t stride, uint32_t dead_owner_id,
                                                   bool dec_active_readers) noexcept {
  if (dead_owner_id == 0u) return 0u;
  return ShmConsumerTableReclaimMatchingLocked(hot, table_base, slots, stride, dec_active_readers,
                                               [dead_owner_id](uint32_t oid) noexcept { return oid == dead_owner_id; });
}

template <typename IsDeadPred>
inline uint32_t ShmConsumerTableReclaimStaleLocked(ShmMpmcHotCommon* hot, std::byte* table_base, uint32_t slots,
                                                   size_t stride, bool dec_active_readers,
                                                   IsDeadPred&& is_dead) noexcept {
  return ShmConsumerTableReclaimMatchingLocked(hot, table_base, slots, stride, dec_active_readers, is_dead);
}

inline uint32_t ShmConsumerTableReclaimOwner(ShmMpmcHotCommon* hot, std::byte* table_base, uint32_t slots,
                                             size_t stride, uint32_t dead_owner_id, bool dec_active_readers) noexcept {
  if (hot == nullptr || table_base == nullptr || slots == 0u || dead_owner_id == 0u) return 0u;
  const uint32_t dead_tag = dead_owner_id & 0x7FFFFFFFu;
  ShmTableLockGuard lk(hot, 0u, [dead_tag](uint32_t holder) noexcept { return dead_tag != 0u && holder == dead_tag; });
  if (!lk.acquired()) return 0u;
  return ShmConsumerTableReclaimOwnerLocked(hot, table_base, slots, stride, dead_owner_id, dec_active_readers);
}

template <typename IsDeadPred>
inline uint32_t ShmConsumerTableReclaimStale(ShmMpmcHotCommon* hot, std::byte* table_base, uint32_t slots,
                                             size_t stride, bool dec_active_readers, IsDeadPred&& is_dead) noexcept {
  if constexpr (std::is_same_v<std::decay_t<IsDeadPred>, ShmNeverDeadPred>) {
    (void)hot;
    (void)table_base;
    (void)slots;
    (void)stride;
    (void)dec_active_readers;
    (void)is_dead;
    return 0u;
  } else {
    if (hot == nullptr || table_base == nullptr || slots == 0u) return 0u;
    bool any_dead = false;
    for (uint32_t i = 0u; i < slots; ++i) {
      const ShmConsumerEntry* e = ShmConsumerEntryAt(table_base, i, stride);
      const uint32_t sf = e->state_flags.load(std::memory_order_acquire);
      if (ShmConsState(sf) == kShmConsActive) {
        const uint32_t oid = e->owner_id.load(std::memory_order_acquire);
        if (oid != 0u && static_cast<bool>(is_dead(oid))) {
          any_dead = true;
          break;
        }
      }
    }
    if (!any_dead) return 0u;
    ShmTableLockGuard lk(hot, 0u, is_dead);
    if (!lk.acquired()) return 0u;
    return ShmConsumerTableReclaimStaleLocked(hot, table_base, slots, stride, dec_active_readers, is_dead);
  }
}

template <typename IsDeadPred>
inline bool ShmConsumerTableBind(ShmMpmcHotCommon* hot, std::byte* table_base, uint32_t slots, size_t stride,
                                 uint32_t group_id, bool is_strict, uint32_t initial_seq, bool anchor_from_current,
                                 uint32_t cur_epoch, uint32_t owner_id, bool dec_stale_active_readers, int8_t* out_slot,
                                 IsDeadPred&& is_dead) noexcept {
  if (hot == nullptr || table_base == nullptr || slots == 0u || slots > kShmMaxTrackedConsumers ||
      out_slot == nullptr) {
    return false;
  }
  ShmTableLockGuard lk(hot, owner_id, is_dead);
  if (!lk.acquired()) return false;

  // 1. Join existing competing consumer group if `group_id != 0`.
  if (group_id != 0u) {
    for (uint32_t i = 0u; i < slots; ++i) {
      ShmConsumerEntry* e = ShmConsumerEntryAt(table_base, i, stride);
      uint32_t sf = e->state_flags.load(std::memory_order_acquire);
      if (ShmConsState(sf) != kShmConsActive) continue;
      if (e->group_id.load(std::memory_order_acquire) != group_id) continue;
      if (ShmConsIsStrict(sf) != is_strict) return false;
      for (;;) {
        if (ShmConsMembers(sf) >= kShmConsMemberMask) return false;
        if (e->state_flags.compare_exchange_weak(sf, sf + kShmConsMemberInc, std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
          break;
        }
      }
      const uint32_t prev_owner = e->owner_id.load(std::memory_order_relaxed);
      if (owner_id != 0u && (prev_owner == 0u || static_cast<bool>(is_dead(prev_owner)))) {
        e->owner_id.store(owner_id, std::memory_order_release);
      }
      *out_slot = static_cast<int8_t>(i);
      return true;
    }
  }

  // 2. Allocate free slot (reclaiming dead owners once if full).
  int free_idx = -1;
  for (int attempt = 0; attempt < 2; ++attempt) {
    for (uint32_t i = 0u; i < slots; ++i) {
      const ShmConsumerEntry* e = ShmConsumerEntryAt(table_base, i, stride);
      if (ShmConsState(e->state_flags.load(std::memory_order_acquire)) == kShmConsFree) {
        free_idx = static_cast<int>(i);
        break;
      }
    }
    if (free_idx >= 0) break;
    if (attempt == 0 &&
        ShmConsumerTableReclaimStaleLocked(hot, table_base, slots, stride, dec_stale_active_readers, is_dead) > 0u) {
      continue;
    }
    break;
  }
  if (free_idx < 0) return false;

  ShmConsumerEntry* e = ShmConsumerEntryAt(table_base, static_cast<uint32_t>(free_idx), stride);
  const uint32_t seq0 = initial_seq & kShmSeqMask;
  e->group_id.store(group_id, std::memory_order_relaxed);
  e->claim_seq.store(seq0, std::memory_order_relaxed);
  e->safe_seq.store(seq0, std::memory_order_relaxed);
  e->enter_epoch.store(0u, std::memory_order_relaxed);
  e->owner_id.store(owner_id, std::memory_order_relaxed);
  e->epoch.store(cur_epoch, std::memory_order_relaxed);
  e->reserved.store(0u, std::memory_order_relaxed);
  e->state_flags.store(ShmMakeConsStateFlags(is_strict, 1u), std::memory_order_release);

  if (is_strict) {
    hot->strict_mask.fetch_or(uint32_t{1u} << static_cast<uint32_t>(free_idx), std::memory_order_seq_cst);
    if (anchor_from_current) {
      const uint32_t fresh_write = hot->write_seq.load(std::memory_order_seq_cst) & kShmSeqMask;
      e->claim_seq.store(fresh_write, std::memory_order_release);
      e->safe_seq.store(fresh_write, std::memory_order_release);
    }
  }

  *out_slot = static_cast<int8_t>(free_idx);
  return true;
}

template <typename IsDeadPred>
inline void ShmConsumerTableUnbind(ShmMpmcHotCommon* hot, std::byte* table_base, uint32_t slots, size_t stride,
                                   int8_t slot_idx, uint32_t owner_id, IsDeadPred&& is_dead,
                                   uint32_t unbinding_owner_id = 0u) noexcept {
  if (hot == nullptr || table_base == nullptr || slot_idx < 0 || static_cast<uint32_t>(slot_idx) >= slots) {
    return;
  }
  ShmTableLockGuard lk(hot, owner_id, is_dead);
  if (!lk.acquired()) return;
  ShmConsumerEntry* e = ShmConsumerEntryAt(table_base, static_cast<uint32_t>(slot_idx), stride);
  uint32_t sf = e->state_flags.load(std::memory_order_acquire);
  if (ShmConsState(sf) != kShmConsActive) return;

  uint32_t new_members = 0u;
  for (;;) {
    const uint32_t cur_m = ShmConsMembers(sf);
    if (cur_m <= 1u) {
      new_members = 0u;
      break;
    }
    if (e->state_flags.compare_exchange_weak(sf, sf - kShmConsMemberInc, std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
      new_members = cur_m - 1u;
      break;
    }
  }
  if (new_members == 0u) {
    if (ShmConsIsStrict(sf)) {
      const uint32_t bit = uint32_t{1u} << static_cast<uint32_t>(slot_idx);
      if ((hot->strict_mask.load(std::memory_order_acquire) & ~bit) == 0u) {
        hot->floor_seq.store(e->safe_seq.load(std::memory_order_acquire) & kShmSeqMask, std::memory_order_release);
      }
      hot->strict_mask.fetch_and(~bit, std::memory_order_acq_rel);
    }
    e->group_id.store(0u, std::memory_order_relaxed);
    e->owner_id.store(0u, std::memory_order_relaxed);
    e->state_flags.store(kShmConsFree, std::memory_order_release);
  } else {
    const uint32_t target_oid = (unbinding_owner_id != 0u) ? unbinding_owner_id : owner_id;
    if (target_oid != 0u && e->owner_id.load(std::memory_order_acquire) == target_oid) {
      e->owner_id.store(0u, std::memory_order_release);
    }
  }
}

template <typename IsDeadPred>
inline void ShmConsumerSyncGroupEpoch(ShmMpmcHotCommon* hot, ShmConsumerEntry* e, uint32_t new_epoch,
                                      uint32_t reset_seq, uint32_t owner_id, IsDeadPred&& is_dead) noexcept {
  ShmTableLockGuard lk(hot, owner_id, is_dead);
  if (!lk.acquired()) return;
  if (e->epoch.load(std::memory_order_acquire) != new_epoch) {
    const uint32_t s = reset_seq & kShmSeqMask;
    e->claim_seq.store(s, std::memory_order_release);
    e->safe_seq.store(s, std::memory_order_release);
    e->epoch.store(new_epoch, std::memory_order_release);
  }
}

inline bool ShmComputeBackpressureFloor(OverflowPolicy overflow, RetentionPolicy retention, bool drop_when_no_readers,
                                        const ShmMpmcHotCommon* hot, const std::byte* table_base, uint32_t table_slots,
                                        size_t table_stride, uint32_t cur_write, uint32_t* out_min,
                                        uint32_t* out_mask = nullptr) noexcept {
  const uint32_t mask = hot->strict_mask.load(std::memory_order_acquire);
  if (out_mask != nullptr) {
    *out_mask = mask;
  }

  const bool is_wait_all = (overflow == OverflowPolicy::kWaitAllReaders);
  const bool protect_zero_readers = is_wait_all && !drop_when_no_readers;
  const bool is_at_least_one = (retention == RetentionPolicy::kAtLeastOneConsumed);

  if (mask == 0u && !protect_zero_readers && !is_at_least_one) {
    if (out_min != nullptr) *out_min = cur_write;
    return false;
  }

  bool have_min = false;
  uint32_t max_lag = 0u;
  uint32_t min_seq = cur_write;

  auto fold = [&](uint32_t raw_c) noexcept {
    const uint32_t c = raw_c & kShmSeqMask;
    const uint32_t lag = ShmSeqDiff(cur_write, c);
    if (lag < kShmSeqHalf) {
      if (!have_min || lag > max_lag) {
        max_lag = lag;
        min_seq = c;
        have_min = true;
      }
    } else if (!have_min) {
      min_seq = cur_write;
      have_min = true;
    }
  };

  if (mask != 0u) {
    uint32_t m = mask;
    while (m != 0u) {
#if defined(__GNUC__) || defined(__clang__)
      const uint32_t i = static_cast<uint32_t>(__builtin_ctz(m));
#else
      uint32_t i = 0u;
      while (((m >> i) & 1u) == 0u) {
        ++i;
      }
#endif
      m &= (m - 1u);
      if (i < table_slots) {
        fold(ShmConsumerEntryAt(table_base, i, table_stride)->safe_seq.load(std::memory_order_acquire));
      }
    }
  } else if (protect_zero_readers) {
    fold(hot->floor_seq.load(std::memory_order_acquire));
  }

  if (is_at_least_one) {
    fold(hot->consumed_seq.load(std::memory_order_acquire));
  }

  if (out_min != nullptr) {
    *out_min = have_min ? min_seq : cur_write;
  }
  return true;
}

#ifdef ZERORING_RELACY_MODE
inline void ShmDestroyMpmcHotCommon(ShmMpmcHotCommon* hot) noexcept {
  if (hot != nullptr) {
    hot->~ShmMpmcHotCommon();
  }
}

inline void ShmDestroyConsumerTable(std::byte* table_base, uint32_t slots, size_t stride) noexcept {
  for (uint32_t i = 0u; i < slots; ++i) {
    ShmConsumerEntryAt(table_base, i, stride)->~ShmConsumerEntry();
  }
}
#endif

}  // namespace detail
}  // namespace zeroring

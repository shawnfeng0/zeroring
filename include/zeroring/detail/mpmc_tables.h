#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>

#include "../core/config.h"
#include "../core/math.h"
#include "../core/storage.h"
#include "../core/sync.h"
#include "../core/types.h"

namespace zeroring {
namespace detail {

template <typename ChunkT>
inline ChunkT* AllocateDynamicChunk(MemoryResource* memory, bool allow_dynamic) noexcept {
  if (!allow_dynamic) return nullptr;
#if ZERORING_HAS_EXCEPTIONS
  try {
    void* mem = AllocateAligned(memory, sizeof(ChunkT), alignof(ChunkT));
    return ::new (mem) ChunkT();
  } catch (...) {
    return nullptr;
  }
#else
  void* mem = AllocateAligned(memory, sizeof(ChunkT), alignof(ChunkT));
  return mem != nullptr ? ::new (mem) ChunkT() : nullptr;
#endif
}

template <typename ChunkT>
inline void DestroyDynamicChunkList(MemoryResource* memory, ChunkT* head) noexcept {
  while (head != nullptr) {
    ChunkT* next = head->next.load(std::memory_order_relaxed);
    head->~ChunkT();
    DeallocateAligned(memory, head, sizeof(ChunkT), alignof(ChunkT));
    head = next;
  }
}

/**
 * @brief Non-template lock-free dynamic hazard-pin table for `MpmcRing`.
 *
 * Completely independent of element type `T` so multiple `MpmcRing<T>`
 * instantiations share identical machine code in Flash/I-cache:
 *  - Inline fixed `PinChunk` (zero heap for embedded/small concurrency).
 *  - Lock-free append-only dynamic `PinChunk` growth via PMR when overflow batches
 *    or dynamic readers exceed inline capacity, reusing released slots on churn.
 */
class HazardPinTable {
 public:
#if ZERORING_SINGLE_CORE
  static constexpr uint32_t kPinChunkSize = 8u;
#elif defined(ZERORING_RELACY_MODE)
  static constexpr uint32_t kPinChunkSize = 4u;
#else
  static constexpr uint32_t kPinChunkSize = 32u;
#endif

  struct
#if !ZERORING_SINGLE_CORE && !defined(ZERORING_RELACY_MODE)
      alignas(kCacheLineSize)
#endif
          PinSlot {
    // 2-bit ownership bitmask:
    //   bit 0 (kBitReader): persistent owner (`Consumer` / `Subscriber`) holds this as its primary pin slot
    //   bit 1 (kBitBatch) : a live `Batch` / `SubBatch` holds this pin until `release()`
    //   0                 : free for lock-free acquisition
    static constexpr uint32_t kBitReader = 1u;
    static constexpr uint32_t kBitBatch = 2u;

    std::atomic<uint32_t> owner{0u};
    std::atomic<uint32_t> pin{0u};  // 0 = idle; (pos | 1u) = hazard-pinned at `pos`
  };

  struct PinChunk {
    PinSlot slots[kPinChunkSize]{};
    std::atomic<PinChunk*> next{nullptr};
  };

  HazardPinTable() noexcept = default;
  HazardPinTable(const HazardPinTable&) = delete;
  HazardPinTable& operator=(const HazardPinTable&) = delete;

  void destroy(MemoryResource* memory) noexcept {
    DestroyDynamicChunkList(memory, inline_pins_.next.load(std::memory_order_relaxed));
  }

  // Lock-free acquisition of a PinSlot (reusing detached slots; appending PinChunks if allowed).
  PinSlot* acquire_slot(uint32_t initial_owner_bit, MemoryResource* memory, bool allow_dynamic) noexcept {
    PinChunk* c = &inline_pins_;
    for (;;) {
      for (uint32_t i = 0; i < kPinChunkSize; ++i) {
        uint32_t expected = 0u;
        if (c->slots[i].owner.compare_exchange_strong(expected, initial_owner_bit, std::memory_order_acq_rel,
                                                      std::memory_order_relaxed)) {
          if (c == &inline_pins_) {
            raise_inline_pin_hw(i + 1u);
          }
          return &c->slots[i];
        }
      }
      PinChunk* nxt = c->next.load(std::memory_order_acquire);
      if (nxt != nullptr) {
        c = nxt;
        continue;
      }
      PinChunk* fresh = AllocateDynamicChunk<PinChunk>(memory, allow_dynamic);
      if (fresh == nullptr) {
        return nullptr;
      }
      fresh->slots[0].owner.store(initial_owner_bit, std::memory_order_relaxed);
      PinChunk* expected = nullptr;
      if (c->next.compare_exchange_strong(expected, fresh, std::memory_order_seq_cst, std::memory_order_acquire)) {
        return &fresh->slots[0];
      }
      // Another thread appended first; free our speculative chunk and continue on `expected`.
      fresh->~PinChunk();
      DeallocateAligned(memory, fresh, sizeof(PinChunk), alignof(PinChunk));
      c = expected;
    }
  }

  // Fast path: reuse reader's persistent `primary_pin` if no live Batch holds it; else allocate overflow pin.
  PinSlot* acquire_reader_pin(PinSlot* primary_pin, bool& is_primary, MemoryResource* memory,
                              bool allow_dynamic) noexcept {
    if (ZERORING_LIKELY(primary_pin != nullptr &&
                        (primary_pin->owner.load(std::memory_order_acquire) & PinSlot::kBitBatch) == 0u)) {
      is_primary = true;
      return primary_pin;
    }
    is_primary = false;
    return acquire_slot(PinSlot::kBitBatch, memory, allow_dynamic);
  }

  static void release_primary(PinSlot* slot) noexcept {
    // Only clear kBitReader; if a live Batch outlives its reader, kBitBatch keeps slot alive until release().
    slot->owner.fetch_and(~PinSlot::kBitReader, std::memory_order_acq_rel);
  }

  static void release_unused(PinSlot* slot, bool is_primary) noexcept {
    if (!is_primary && slot != nullptr) {
      slot->owner.store(0u, std::memory_order_release);
    }
  }

  bool is_pos_pinned_seq_cst(uint32_t pos) const noexcept {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    const uint32_t target = pos | 1u;
    const uint32_t hw = inline_pin_hw_.load(std::memory_order_acquire);
    for (uint32_t i = 0; i < hw; ++i) {
      if (inline_pins_.slots[i].pin.load(std::memory_order_acquire) == target) {
        return true;
      }
    }
    for (const PinChunk* c = inline_pins_.next.load(std::memory_order_acquire); c != nullptr;
         c = c->next.load(std::memory_order_acquire)) {
      for (uint32_t i = 0; i < kPinChunkSize; ++i) {
        if (c->slots[i].pin.load(std::memory_order_acquire) == target) {
          return true;
        }
      }
    }
    return false;
  }

  bool clamp_limit_seq_cst(uint32_t rel, uint32_t& limit) const noexcept {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    bool clamped = false;
    const uint32_t hw = inline_pin_hw_.load(std::memory_order_acquire);
    for (uint32_t i = 0; i < hw; ++i) {
      const uint32_t p = inline_pins_.slots[i].pin.load(std::memory_order_acquire);
      if ((p & 1u) != 0u) {
        const uint32_t pin_pos = p & ~1u;
        if (static_cast<uint32_t>(pin_pos - rel) < static_cast<uint32_t>(limit - rel)) {
          limit = pin_pos;
          clamped = true;
        }
      }
    }
    for (const PinChunk* c = inline_pins_.next.load(std::memory_order_acquire); c != nullptr;
         c = c->next.load(std::memory_order_acquire)) {
      for (uint32_t i = 0; i < kPinChunkSize; ++i) {
        const uint32_t p = c->slots[i].pin.load(std::memory_order_acquire);
        if ((p & 1u) != 0u) {
          const uint32_t pin_pos = p & ~1u;
          if (static_cast<uint32_t>(pin_pos - rel) < static_cast<uint32_t>(limit - rel)) {
            limit = pin_pos;
            clamped = true;
          }
        }
      }
    }
    return clamped;
  }

 private:
  void raise_inline_pin_hw(uint32_t target) noexcept {
    uint32_t hw = inline_pin_hw_.load(std::memory_order_relaxed);
    while (target > hw &&
           !inline_pin_hw_.compare_exchange_weak(hw, target, std::memory_order_seq_cst, std::memory_order_relaxed)) {
    }
  }

  std::atomic<uint32_t> inline_pin_hw_{0u};
  PinChunk inline_pins_{};
};

/**
 * @brief Kafka-style Consumer Group & Dynamic Subscriber Registry for `MpmcRing`.
 *
 * Independent of element type `T` (templated only on `InlineGroups`):
 *  - Slot 0 of `inline_groups_` is permanently reserved for default competing Group 0.
 *  - Additional competing groups (`Consumer(ring, group_id)`) and exclusive subscribers
 *    (`Subscriber(ring, start)`) occupy inline slots first and dynamically append PMR
 *    `GroupChunk`s when needed, reusing detached slots on churn.
 *  - Hot read/reclaim paths traverse lock-free; cold attach/detach serializes on `mgmt_mutex_`.
 */
template <size_t InlineGroups>
class ConsumerGroupTable {
 public:
  static constexpr uint32_t kDefaultGroupId = 0u;
  static constexpr uint32_t kExclusiveSubBit = 0x80000000u;
  static constexpr uint32_t kGroupIdMask = 0x7FFFFFFFu;
  static constexpr uint32_t kGroupChunkSize = static_cast<uint32_t>(InlineGroups);

  struct
#if !ZERORING_SINGLE_CORE && !defined(ZERORING_RELACY_MODE)
      alignas(kCacheLineSize)
#endif
          GroupSlot {
    static constexpr uint32_t kFree = 0u;
    static constexpr uint32_t kAttaching = 1u;
    static constexpr uint32_t kActive = 2u;

    std::atomic<uint32_t> state{kFree};
    std::atomic<uint32_t> cons_pos{0u};
    std::atomic<uint32_t> members{0u};
    std::atomic<uint32_t> is_strict{1u};  // 1 = kStrict (backpressure), 0 = kBestEffort (evictable)
    std::atomic<uint32_t> dropped_frames{0u};
    std::atomic<uint32_t> dropped_bytes{0u};
    uint32_t group_tag{0u};  // Guarded by `mgmt_mutex_` while `state != kFree`
  };

  struct GroupChunk {
    GroupSlot slots[kGroupChunkSize]{};
    std::atomic<GroupChunk*> next{nullptr};
  };

  ConsumerGroupTable() noexcept { inline_groups_.slots[0].group_tag = kDefaultGroupId; }

  ConsumerGroupTable(const ConsumerGroupTable&) = delete;
  ConsumerGroupTable& operator=(const ConsumerGroupTable&) = delete;

  void destroy(MemoryResource* memory) noexcept {
    DestroyDynamicChunkList(memory, inline_groups_.next.load(std::memory_order_relaxed));
  }

  GroupSlot& default_group() noexcept { return inline_groups_.slots[0]; }
  const GroupSlot& default_group() const noexcept { return inline_groups_.slots[0]; }

  size_t active_groups() const noexcept { return active_groups_.load(std::memory_order_acquire); }
  size_t active_consumers() const noexcept { return active_consumers_.load(std::memory_order_acquire); }
  size_t active_subscribers() const noexcept { return active_subscribers_.load(std::memory_order_acquire); }
  size_t strict_groups() const noexcept { return strict_groups_.load(std::memory_order_acquire); }
  size_t best_effort_groups() const noexcept { return best_effort_groups_.load(std::memory_order_acquire); }
  bool extra_groups_ever_used() const noexcept { return extra_groups_ever_used_.load(std::memory_order_acquire) != 0u; }

  void begin_g0_move() noexcept { g0_move_inflight_.fetch_add(1u, std::memory_order_acq_rel); }
  void end_g0_move() noexcept { g0_move_inflight_.fetch_sub(1u, std::memory_order_release); }

  size_t group_members(uint32_t group_id) const noexcept {
    const uint32_t tag = group_id & kGroupIdMask;
    UniqueLock<DefaultMutex> lock(mgmt_mutex_);
    for (const GroupChunk* c = &inline_groups_; c != nullptr; c = c->next.load(std::memory_order_acquire)) {
      for (uint32_t i = 0; i < kGroupChunkSize; ++i) {
        const auto& g = c->slots[i];
        if (g.state.load(std::memory_order_acquire) == GroupSlot::kActive && g.group_tag == tag) {
          return g.members.load(std::memory_order_acquire);
        }
      }
    }
    return 0u;
  }

  template <typename Fn>
  void for_each_slot(Fn&& fn) noexcept {
    for (GroupChunk* c = &inline_groups_; c != nullptr; c = c->next.load(std::memory_order_acquire)) {
      for (uint32_t i = 0; i < kGroupChunkSize; ++i) {
        const bool is_default_g0 = (c == &inline_groups_ && i == 0u);
        fn(c->slots[i], is_default_g0);
      }
    }
  }

  static void sync_cursor_ge_evict(GroupSlot& g, const std::atomic<uint32_t>& evict_pos) noexcept {
    for (;;) {
      std::atomic_thread_fence(std::memory_order_seq_cst);
      const uint32_t ev = evict_pos.load(std::memory_order_acquire);
      uint32_t cur = g.cons_pos.load(std::memory_order_acquire);
      if (!core::IsPosBehind(cur, ev)) {
        break;
      }
      (void)g.cons_pos.compare_exchange_strong(cur, ev, std::memory_order_acq_rel, std::memory_order_acquire);
    }
  }

  static void advance_cursor_at_least(GroupSlot& g, uint32_t target) noexcept {
    uint32_t gp = g.cons_pos.load(std::memory_order_acquire);
    while (core::IsPosBehind(gp, target)) {
      if (g.cons_pos.compare_exchange_weak(gp, target, std::memory_order_seq_cst, std::memory_order_acquire)) {
        break;
      }
    }
  }

  template <typename ResolveAttachFn>
  GroupSlot* attach_consumer(uint32_t group_id, SubscribeStart start, bool is_strict, bool clamp_nontrivial_to_g0,
                             const std::atomic<uint32_t>& evict_pos, MemoryResource* memory, bool allow_dynamic,
                             HazardPinTable::PinSlot* attach_pin, ResolveAttachFn&& resolve_attach) noexcept {
    if ((group_id & kExclusiveSubBit) != 0u) {
      return nullptr;
    }
    const uint32_t tag = group_id & kGroupIdMask;
    UniqueLock<DefaultMutex> lock(mgmt_mutex_);

    // Fast path for pre-reserved default Group 0 (`inline_groups_.slots[0]`).
    if (tag == kDefaultGroupId) {
      auto& g = inline_groups_.slots[0];
      const uint32_t cur_m = g.members.load(std::memory_order_relaxed);
      if (cur_m > 0u) {
        if ((g.is_strict.load(std::memory_order_relaxed) != 0u) != is_strict) {
          return nullptr;
        }
        g.members.fetch_add(1u, std::memory_order_acq_rel);
        active_consumers_.fetch_add(1u, std::memory_order_seq_cst);
        return &g;
      }

      g.is_strict.store(is_strict ? 1u : 0u, std::memory_order_relaxed);
      g.dropped_frames.store(0u, std::memory_order_relaxed);
      g.dropped_bytes.store(0u, std::memory_order_relaxed);
      g.state.store(GroupSlot::kAttaching, std::memory_order_seq_cst);
      if (start == SubscribeStart::kTail || start == SubscribeStart::kLatestSample) {
        const uint32_t init_pos = resolve_attach(start, attach_pin, 0u, false);
        g.cons_pos.store(init_pos, std::memory_order_relaxed);
      } else {
        const uint32_t cur_g0 = g.cons_pos.load(std::memory_order_acquire);
        const uint32_t init_pos = resolve_attach(SubscribeStart::kOldestAvailable, attach_pin, cur_g0, true);
        g.cons_pos.store(init_pos, std::memory_order_relaxed);
      }
      g.members.store(1u, std::memory_order_relaxed);
      active_consumers_.fetch_add(1u, std::memory_order_seq_cst);
      if (is_strict) {
        strict_groups_.fetch_add(1u, std::memory_order_acq_rel);
      } else {
        best_effort_groups_.fetch_add(1u, std::memory_order_acq_rel);
      }
      active_groups_.fetch_add(1u, std::memory_order_acq_rel);
      g.state.store(GroupSlot::kActive, std::memory_order_release);
      sync_cursor_ge_evict(g, evict_pos);
      if (attach_pin != nullptr && attach_pin->pin.load(std::memory_order_relaxed) != 0u) {
        attach_pin->pin.store(0u, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
      }
      return &g;
    }

    // 1. Join an existing active GroupSlot with matching `tag`, or record first free slot.
    GroupSlot* free_slot = nullptr;
    GroupChunk* tail = &inline_groups_;
    for (GroupChunk* c = &inline_groups_; c != nullptr; c = c->next.load(std::memory_order_acquire)) {
      tail = c;
      const uint32_t begin_i = (c == &inline_groups_) ? 1u : 0u;  // Slot 0 reserved for kDefaultGroupId
      for (uint32_t i = begin_i; i < kGroupChunkSize; ++i) {
        auto& g = c->slots[i];
        const uint32_t st = g.state.load(std::memory_order_acquire);
        if (st == GroupSlot::kActive && g.group_tag == tag) {
          if ((g.is_strict.load(std::memory_order_relaxed) != 0u) != is_strict) {
            return nullptr;
          }
          g.members.fetch_add(1u, std::memory_order_acq_rel);
          active_consumers_.fetch_add(1u, std::memory_order_seq_cst);
          return &g;
        }
        if (st == GroupSlot::kFree && free_slot == nullptr) {
          free_slot = &g;
        }
      }
    }

    // 2. Claim free slot or dynamically append a new GroupChunk.
    if (free_slot == nullptr) {
      free_slot = append_group_chunk(tail, memory, allow_dynamic);
      if (free_slot == nullptr) return nullptr;
    }

    return activate_new_group(*free_slot, tag, start, is_strict, /*is_subscriber=*/false, clamp_nontrivial_to_g0,
                              evict_pos, attach_pin, std::forward<ResolveAttachFn>(resolve_attach));
  }

  template <typename ResolveAttachFn>
  GroupSlot* attach_subscriber(SubscribeStart start, bool is_strict, size_t max_subscribers,
                               bool clamp_nontrivial_to_g0, const std::atomic<uint32_t>& evict_pos,
                               MemoryResource* memory, bool allow_dynamic, HazardPinTable::PinSlot* attach_pin,
                               ResolveAttachFn&& resolve_attach) noexcept {
    UniqueLock<DefaultMutex> lock(mgmt_mutex_);

    if (max_subscribers > 0u && active_subscribers_.load(std::memory_order_acquire) >= max_subscribers) {
      return nullptr;
    }

    GroupSlot* free_slot = nullptr;
    GroupChunk* tail = &inline_groups_;
    for (GroupChunk* c = &inline_groups_; c != nullptr; c = c->next.load(std::memory_order_acquire)) {
      tail = c;
      const uint32_t begin_i = (c == &inline_groups_) ? 1u : 0u;
      for (uint32_t i = begin_i; i < kGroupChunkSize; ++i) {
        if (c->slots[i].state.load(std::memory_order_acquire) == GroupSlot::kFree) {
          free_slot = &c->slots[i];
          break;
        }
      }
      if (free_slot != nullptr) break;
    }

    if (free_slot == nullptr) {
      free_slot = append_group_chunk(tail, memory, allow_dynamic);
      if (free_slot == nullptr) return nullptr;
    }

    const uint32_t tag = kExclusiveSubBit | (++next_sub_tag_ & kGroupIdMask);
    return activate_new_group(*free_slot, tag, start, is_strict, /*is_subscriber=*/true, clamp_nontrivial_to_g0,
                              evict_pos, attach_pin, std::forward<ResolveAttachFn>(resolve_attach));
  }

  // Returns true if detaching emptied the group (caller should trigger reclamation).
  bool detach(GroupSlot* g, bool is_subscriber) noexcept {
    UniqueLock<DefaultMutex> lock(mgmt_mutex_);
    if (is_subscriber) {
      active_subscribers_.fetch_sub(1u, std::memory_order_seq_cst);
    } else {
      active_consumers_.fetch_sub(1u, std::memory_order_seq_cst);
    }
    const uint32_t prev_m = g->members.fetch_sub(1u, std::memory_order_acq_rel);
    if (prev_m == 1u) {
      const bool was_strict = (g->is_strict.load(std::memory_order_relaxed) != 0u);
      g->state.store(GroupSlot::kFree, std::memory_order_seq_cst);
      if (was_strict) {
        strict_groups_.fetch_sub(1u, std::memory_order_seq_cst);
      } else {
        best_effort_groups_.fetch_sub(1u, std::memory_order_seq_cst);
      }
      active_groups_.fetch_sub(1u, std::memory_order_seq_cst);
      return true;
    }
    return false;
  }

 private:
  static GroupSlot* append_group_chunk(GroupChunk* tail, MemoryResource* memory, bool allow_dynamic) noexcept {
    GroupChunk* fresh = AllocateDynamicChunk<GroupChunk>(memory, allow_dynamic);
    if (fresh == nullptr) return nullptr;
    tail->next.store(fresh, std::memory_order_seq_cst);
    return &fresh->slots[0];
  }

  template <typename ResolveAttachFn>
  GroupSlot* activate_new_group(GroupSlot& g, uint32_t tag, SubscribeStart start, bool is_strict, bool is_subscriber,
                                bool clamp_nontrivial_to_g0, const std::atomic<uint32_t>& evict_pos,
                                HazardPinTable::PinSlot* attach_pin, ResolveAttachFn&& resolve_attach) noexcept {
    g.is_strict.store(is_strict ? 1u : 0u, std::memory_order_relaxed);
    g.state.store(GroupSlot::kAttaching, std::memory_order_seq_cst);
    ZERORING_TEST_SYNC_POINT(SyncPointId::kMpmcGroupAttachingWindow);
    g.group_tag = tag;
    g.dropped_frames.store(0u, std::memory_order_relaxed);
    g.dropped_bytes.store(0u, std::memory_order_relaxed);
    g.members.store(1u, std::memory_order_relaxed);

    // Dekker-order `extra_groups_ever_used_ = 1` BEFORE waiting for any in-flight Group 0
    // move-pop to finish and recording `nontrivial_move_floor_`, so NO extra group (1st or Nth)
    // can ever read a non-trivial frame that Group 0 already moved out of.
    const bool first_extra = (extra_groups_ever_used_.load(std::memory_order_relaxed) == 0u);
    extra_groups_ever_used_.store(1u, std::memory_order_release);
    std::atomic_thread_fence(std::memory_order_seq_cst);

    if (clamp_nontrivial_to_g0 && first_extra) {
      uint32_t spins = 0u;
      while (g0_move_inflight_.load(std::memory_order_acquire) != 0u) {
        SpinBackoffStep(spins);
      }
      nontrivial_move_floor_ = inline_groups_.slots[0].cons_pos.load(std::memory_order_acquire);
      has_nontrivial_move_floor_ = true;
    }

    bool use_floor = false;
    uint32_t floor_pos = 0u;
    if (clamp_nontrivial_to_g0 && has_nontrivial_move_floor_) {
      const uint32_t ev = evict_pos.load(std::memory_order_acquire);
      if (core::IsPosBehind(ev, nontrivial_move_floor_)) {
        use_floor = true;
        floor_pos = nontrivial_move_floor_;
      } else {
        has_nontrivial_move_floor_ = false;
      }
    }

    const uint32_t init_pos = resolve_attach(start, attach_pin, floor_pos, use_floor);

    g.cons_pos.store(init_pos, std::memory_order_relaxed);
    if (is_subscriber) {
      active_subscribers_.fetch_add(1u, std::memory_order_acq_rel);
    } else {
      active_consumers_.fetch_add(1u, std::memory_order_acq_rel);
    }
    if (is_strict) {
      strict_groups_.fetch_add(1u, std::memory_order_acq_rel);
    } else {
      best_effort_groups_.fetch_add(1u, std::memory_order_acq_rel);
    }
    active_groups_.fetch_add(1u, std::memory_order_acq_rel);
    g.state.store(GroupSlot::kActive, std::memory_order_release);
    sync_cursor_ge_evict(g, evict_pos);
    if (attach_pin != nullptr && attach_pin->pin.load(std::memory_order_relaxed) != 0u) {
      attach_pin->pin.store(0u, std::memory_order_release);
      std::atomic_thread_fence(std::memory_order_seq_cst);
    }
    return &g;
  }

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> active_groups_{0};
  std::atomic<uint32_t> active_consumers_{0};
  std::atomic<uint32_t> active_subscribers_{0};
  std::atomic<uint32_t> strict_groups_{0};
  std::atomic<uint32_t> best_effort_groups_{0};
  std::atomic<uint32_t> extra_groups_ever_used_{0};
  std::atomic<uint32_t> g0_move_inflight_{0};

  mutable DefaultMutex mgmt_mutex_;
  uint32_t next_sub_tag_{0};               // Protected by `mgmt_mutex_`
  uint32_t nontrivial_move_floor_{0};      // Protected by `mgmt_mutex_`
  bool has_nontrivial_move_floor_{false};  // Protected by `mgmt_mutex_`
  GroupChunk inline_groups_{};
};

}  // namespace detail
}  // namespace zeroring

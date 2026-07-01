#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>

#include "lite_notifier.h"
#include "power_of_two.h"

namespace zeroring {
namespace mpmc {
namespace varslot_v2_detail {
inline constexpr size_t kSpinWaitIterations = 1024;
#ifndef ZERORING_VARSLOT_V2_CONSTANTS_DEFINED
#define ZERORING_VARSLOT_V2_CONSTANTS_DEFINED
inline constexpr size_t kMaxConsumerClaimBatchDescriptors = 32;

#if defined(__APPLE__) && defined(__aarch64__)
inline constexpr size_t kCacheLineSize = 128;
#elif defined(__cpp_lib_hardware_interference_size) && (__cpp_lib_hardware_interference_size >= 201703L)
inline constexpr size_t kCacheLineSize = std::hardware_destructive_interference_size;
#else
inline constexpr size_t kCacheLineSize = 64;
#endif
#endif

inline constexpr size_t kMaxConsumerReleaseBatchDescriptors = 64;
inline constexpr size_t kMinCachedTailReserveSize = 3;
inline constexpr uint32_t kMetaGrowthChunk = 128;
inline constexpr uint32_t kInactiveMetaTurn = 0xFFFFFFFFu;
inline constexpr uint32_t kReleasedPayloadOffsetBit = uint32_t{1} << 31;
inline constexpr uint32_t kPayloadOffsetMask = ~kReleasedPayloadOffsetBit;

inline void CpuRelax() {
#if defined(__aarch64__) || defined(__arm__)
  __asm__ __volatile__("yield" ::: "memory");
#elif defined(__x86_64__) || defined(__i386__)
  __asm__ __volatile__("pause" ::: "memory");
#else
  std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

struct Backoff {
  size_t step = 0;
  static constexpr size_t kMaxSpins = 48;
  static constexpr size_t kMaxYields = 256;

  void operator()() {
    if (step < kMaxSpins) {
      size_t limit = size_t{1} << std::min(step, size_t{6});
      for (size_t i = 0; i < limit; ++i) {
        CpuRelax();
      }
      ++step;
    } else if (step < kMaxSpins + kMaxYields) {
      std::this_thread::yield();
      ++step;
    } else {
      std::this_thread::yield();
    }
  }
};

}  // namespace varslot_v2_detail

// Forward declarations
template <typename T = uint8_t>
class VarSlotProducerV2;
template <typename T = uint8_t>
class VarSlotConsumerV2;
template <typename T = uint8_t>
class VarSlotMq;
template <typename T = uint8_t>
class VarSlotDataPacketV2;

template <typename T>
struct VarSlotReservationV2 {
  T *data{nullptr};
  size_t capacity{0};
  uint32_t sequence{0};
  uint32_t payload_offset{0};
  uint32_t claimed{0};

  explicit operator bool() const noexcept { return data != nullptr; }
};

template <typename T>
class VarSlotDataPacketV2 {
  friend class VarSlotConsumerV2<T>;

 public:
  explicit VarSlotDataPacketV2(VarSlotMq<T> *ring = nullptr, const uint32_t sequence = 0, const size_t count = 0)
      : ring_(ring), sequence_(sequence), count_(count), releasable_(count > 0) {}

  explicit operator bool() const noexcept { return releasable_; }

  queue::Packet<T> next();

 private:
  VarSlotMq<T> *ring_{nullptr};
  uint32_t sequence_{0};
  size_t count_{0};
  size_t current_{0};
  bool releasable_{false};
};

/**
 * VarSlotMq - Redesigned variable-slot message queue with BipBuffer-style meta allocation
 *
 * Key differences from V1:
 * - Single total_capacity parameter (no separate meta_slots/payload_slots)
 * - meta_last_ acts as BipBuffer boundary between payload and metadata
 * - Payload grows from index 0 upward (head)
 * - Metadata grows from high addresses downward (tail)
 * - More efficient memory layout for mixed workloads
 */
template <typename T>
class VarSlotMq : public std::enable_shared_from_this<VarSlotMq<T>> {
  friend class VarSlotProducerV2<T>;
  friend class VarSlotConsumerV2<T>;
  friend class VarSlotDataPacketV2<T>;

  struct Private {
    explicit Private(bool notify, bool wrap) : enable_notify(notify), enable_wrap(wrap) {}
    bool enable_notify;
    bool enable_wrap;
  };

  struct SlotMeta {
    std::atomic<uint32_t> turn{0};
    std::atomic<uint32_t> payload_offset{0};
    std::atomic<uint32_t> size{0};
    std::atomic<uint32_t> claimed{0};
  };

  static_assert(sizeof(SlotMeta) == sizeof(uint32_t) * 4,
                "zeroring::mpmc::VarSlotMq SlotMeta should remain compact");

 public:
  static_assert(std::is_default_constructible_v<T>, "zeroring::mpmc::VarSlotMq<T> requires default constructible T");
  static_assert(std::is_destructible_v<T>, "zeroring::mpmc::VarSlotMq<T> requires destructible T");
  static_assert(std::is_move_assignable_v<T> || std::is_copy_assignable_v<T>,
                "zeroring::mpmc::VarSlotMq<T> requires copy- or move-assignable T");

  static constexpr uint32_t kMaxCapacity = uint32_t{1} << 31;
  static constexpr size_t kMetaBytesPerDescriptor = sizeof(uint32_t) * 4;

  /**
   * Creates a VarSlotMq with a single total buffer size.
   * The buffer grows from both ends (BipBuffer style):
   *   - Payload grows from position 0 upward (producer uses payload_head)
   *   - MetaSlots grow from high addresses downward (meta_last_ tracks boundary)
   *
   * @param total_capacity Total buffer size in number of elements
   * @param enable_notify Whether to use notifier for wake-ups
   * @param enable_wrap Whether to support wrap-around allocations
   */
  explicit VarSlotMq(size_t total_capacity, Private p)
      : total_elements_(NormalizeTotalElements(total_capacity)),
        payload_capacity_(ComputePayloadCapacityFromBudget(total_elements_)),
        meta_capacity_(payload_capacity_),
        meta_elements_per_slot_(ComputeMetaElementsPerSlot()),
        arena_(nullptr),
        prod_seq_(0),
        cons_seq_(0),
        release_seq_(0),
        payload_head_(0),
        payload_tail_(0),
        active_meta_capacity_(InitialActiveMetaSlots(meta_capacity_)),
        meta_last_(ComputeMetaBoundary(InitialActiveMetaSlots(meta_capacity_), total_elements_, ComputeMetaElementsPerSlot())),
        enable_notify_(p.enable_notify),
        enable_wrap_(p.enable_wrap) {

    const size_t alignment = std::max(alignof(T), alignof(SlotMeta));

    // Single contiguous allocation for both payload and metadata.
    // Layout: [payload area (T[payload_capacity_])][meta area (SlotMeta[meta_capacity_])]
    const size_t payload_bytes = queue::CheckedSizeMul(sizeof(T), payload_capacity_,
                                                       "zeroring::mpmc::VarSlotMq payload size overflows size_t");
    const size_t payload_aligned = round_up(payload_bytes, alignof(SlotMeta));
    const size_t meta_bytes = queue::CheckedSizeMul(sizeof(SlotMeta), meta_capacity_,
                                                    "zeroring::mpmc::VarSlotMq initial meta size overflows size_t");
    const size_t total_bytes = queue::CheckedSizeAdd(payload_aligned, meta_bytes,
                                                     "zeroring::mpmc::VarSlotMq total size overflows size_t");

    arena_ = ::operator new(total_bytes, std::align_val_t(alignment));
    auto *base = static_cast<unsigned char *>(arena_);

    payload_ = reinterpret_cast<T *>(base);
    meta_ = reinterpret_cast<SlotMeta *>(base + payload_aligned);

    // Initialize payload
    for (size_t i = 0; i < payload_capacity_; ++i) {
      new (&payload_[i]) T();
    }

    // Initialize meta slots
    for (size_t i = 0; i < meta_capacity_; ++i) {
      new (&meta_[i]) SlotMeta();
      meta_[i].turn.store(varslot_v2_detail::kInactiveMetaTurn, std::memory_order_relaxed);
    }

    // Activate the initial descriptor window from the tail backward.
    for (uint32_t raw = 0; raw < active_meta_capacity_.load(std::memory_order_relaxed); ++raw) {
      const size_t idx = (meta_capacity_ - 1) - raw;
      meta_[idx].payload_offset.store(0, std::memory_order_relaxed);
      meta_[idx].size.store(0, std::memory_order_relaxed);
      meta_[idx].claimed.store(0, std::memory_order_relaxed);
      meta_[idx].turn.store(0, std::memory_order_relaxed);
    }
  }

  ~VarSlotMq() {
    for (uint32_t i = 0; i < meta_capacity_; ++i) {
      meta_[i].~SlotMeta();
    }

    for (size_t i = 0; i < payload_capacity_; ++i) {
      payload_[i].~T();
    }

    ::operator delete(arena_, std::align_val_t(std::max(alignof(T), alignof(SlotMeta))));
  }

  /**
   * Create with a single total_capacity parameter.
   * Payload and metadata will dynamically grow to fit actual usage.
   */
  static std::shared_ptr<VarSlotMq> Create(size_t total_capacity, bool enable_notify = true, bool enable_wrap = true) {
    return std::make_shared<VarSlotMq<T>>(total_capacity, Private(enable_notify, enable_wrap));
  }

  using Producer = VarSlotProducerV2<T>;
  using Consumer = VarSlotConsumerV2<T>;
  using Reservation = VarSlotReservationV2<T>;
  using DataPacket = VarSlotDataPacketV2<T>;

  void Notify() {
    if (enable_notify_) {
      prod_notifier_.notify_all();
      cons_notifier_.notify_all();
    }
  }

  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) {
    (void)wait_time;
    Notify();
  }

 private:
  static size_t round_up(size_t value, size_t alignment) {
    const auto rounded_input = queue::CheckedSizeAdd(value, alignment - 1,
                                                     "zeroring::mpmc::VarSlotMq aligned arena size overflows size_t");
    return rounded_input & ~(alignment - 1);
  }

  static uint32_t NormalizeTotalElements(size_t requested) {
    const size_t normalized = requested < 2 ? size_t{2} : requested;
    if (normalized > static_cast<size_t>(kMaxCapacity)) {
      throw std::overflow_error("zeroring::mpmc::VarSlotMq capacity exceeds 32-bit index space");
    }
    return static_cast<uint32_t>(normalized);
  }

  static uint32_t ComputePayloadCapacityFromBudget(uint32_t total_elements) {
    // Model one descriptor per in-flight payload region and split a single budget
    // of T-elements into payload+meta bytes.
    const size_t total_bytes = queue::CheckedSizeMul(sizeof(T), total_elements,
                                                     "zeroring::mpmc::VarSlotMq total budget overflows size_t");
    const size_t pair_bytes = sizeof(T) + sizeof(SlotMeta);
    const size_t payload_slots_budget = total_bytes / pair_bytes;
    if (payload_slots_budget < 2) {
      throw std::invalid_argument("zeroring::mpmc::VarSlotMq total capacity too small for payload+metadata");
    }
    return static_cast<uint32_t>(payload_slots_budget);
  }

  static uint32_t ComputeMetaElementsPerSlot() {
    const size_t numer = sizeof(SlotMeta) + sizeof(T) - 1;
    const size_t value = numer / sizeof(T);
    return static_cast<uint32_t>(value == 0 ? 1 : value);
  }

  static uint32_t InitialActiveMetaSlots(uint32_t meta_capacity) {
    if (meta_capacity <= 2) {
      return meta_capacity;
    }
    return std::min<uint32_t>(meta_capacity, 1024u);
  }

  static uint32_t ComputeMetaBoundary(uint32_t active_meta_slots, uint32_t total_elements, uint32_t meta_elements_per_slot) {
    const uint64_t meta_used = static_cast<uint64_t>(active_meta_slots) * static_cast<uint64_t>(meta_elements_per_slot);
    if (meta_used >= total_elements) {
      return 0;
    }
    return static_cast<uint32_t>(total_elements - static_cast<uint32_t>(meta_used));
  }

  void EnsureMetaCapacityFor(uint32_t sequence) {
    const uint32_t raw = sequence % meta_capacity_;
    const uint32_t required = raw + 1;
    auto active = active_meta_capacity_.load(std::memory_order_acquire);
    while (active < required) {
      const uint32_t target = std::min<uint32_t>(meta_capacity_, std::max<uint32_t>(required, active + varslot_v2_detail::kMetaGrowthChunk));
      if (active_meta_capacity_.compare_exchange_weak(active, target, std::memory_order_acq_rel,
                                                      std::memory_order_acquire)) {
        // Activate newly exposed slots in [active, target).
        for (uint32_t newly_raw = active; newly_raw < target; ++newly_raw) {
          const size_t idx = (meta_capacity_ - 1) - newly_raw;
          meta_[idx].payload_offset.store(0, std::memory_order_relaxed);
          meta_[idx].size.store(0, std::memory_order_relaxed);
          meta_[idx].claimed.store(0, std::memory_order_relaxed);
          meta_[idx].turn.store(0, std::memory_order_release);
        }
        meta_last_.store(ComputeMetaBoundary(target, total_elements_, meta_elements_per_slot_), std::memory_order_release);
        return;
      }
    }
  }

  /**
   * Metadata slots are auto-derived from one total budget and remain stable for
   * sequence-to-slot mapping. The external API still uses one total capacity.
   */
  uint32_t ComputeMetaSlots() const {
    (void)meta_last_.load(std::memory_order_acquire);
    return active_meta_capacity_.load(std::memory_order_acquire);
  }

  size_t payload_idx(uint32_t sequence) const {
    return static_cast<size_t>(sequence % payload_capacity_);
  }

  /**
   * Compute metadata slot index from sequence.
   * Metadata slots are indexed in reverse from the end of the meta array.
   */
  size_t meta_slot_idx(uint32_t sequence) const {
    const size_t raw = static_cast<size_t>(sequence % meta_capacity_);
    return (meta_capacity_ - 1) - raw;
  }

  /**
   * Compute the turn number for this sequence in the metadata slot rotation.
   */
  uint32_t meta_turn(uint32_t sequence) const {
    return sequence / meta_capacity_;
  }

  SlotMeta &meta_for(uint32_t sequence) { return meta_[meta_slot_idx(sequence)]; }
  const SlotMeta &meta_for(uint32_t sequence) const { return meta_[meta_slot_idx(sequence)]; }

  const uint32_t total_elements_;
  const uint32_t payload_capacity_;
  const uint32_t meta_capacity_;
  const uint32_t meta_elements_per_slot_;

  SlotMeta *meta_;
  T *payload_;
  void *arena_;

  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> prod_seq_;
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> cons_seq_;
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> release_seq_;
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> payload_head_;
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> payload_tail_;
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> active_meta_capacity_;

  // BipBuffer-style 'last' pointer: marks boundary between payload and metadata regions
  // Similar to SPSC's last_ in spsc_ring.h
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> meta_last_;

  LiteNotifier prod_notifier_;
  LiteNotifier cons_notifier_;

  const bool enable_notify_;
  const bool enable_wrap_;
};

template <typename T>
queue::Packet<T> VarSlotDataPacketV2<T>::next() {
  while (ring_ && current_ < count_) {
    const auto sequence = sequence_ + static_cast<uint32_t>(current_);
    auto &meta = ring_->meta_for(sequence);
    ++current_;

    const auto expected_pub = ring_->meta_turn(sequence) * 4 + 2;
    if (meta.turn.load(std::memory_order_acquire) != expected_pub) {
      continue;
    }

    const auto size = meta.size.load(std::memory_order_relaxed);
    const auto payload_offset = meta.payload_offset.load(std::memory_order_relaxed) & varslot_v2_detail::kPayloadOffsetMask;
    return queue::Packet<T>{size, &ring_->payload_[payload_offset]};
  }

  return queue::Packet<T>{0, nullptr};
}

template <typename T>
class VarSlotProducerV2 {
 public:
  explicit VarSlotProducerV2(const std::shared_ptr<VarSlotMq<T>> &ring)
      : ring_(ring), cached_payload_tail_(ring->payload_tail_.load(std::memory_order_acquire)) {}

  VarSlotReservationV2<T> ReserveOrWait(const size_t size) {
    if (size == 0 || size > ring_->payload_capacity_) {
      return {};
    }

    for (size_t i = 0; i < varslot_v2_detail::kSpinWaitIterations; ++i) {
      if (auto reservation = Reserve(size)) {
        return reservation;
      }
      varslot_v2_detail::CpuRelax();
    }

    VarSlotReservationV2<T> reservation;
    if (!ring_->enable_notify_) {
      varslot_v2_detail::Backoff backoff;
      while (!(reservation = Reserve(size))) {
        backoff();
      }
      return reservation;
    }

    ring_->cons_notifier_.wait([&] { return static_cast<bool>(reservation = Reserve(size)); });
    return reservation;
  }

  VarSlotReservationV2<T> ReserveOrWaitFor(const size_t size, const std::chrono::milliseconds timeout) {
    if (size == 0 || size > ring_->payload_capacity_) {
      return {};
    }

    for (size_t i = 0; i < varslot_v2_detail::kSpinWaitIterations; ++i) {
      if (auto reservation = Reserve(size)) {
        return reservation;
      }
      varslot_v2_detail::CpuRelax();
    }

    VarSlotReservationV2<T> reservation;
    if (!ring_->enable_notify_) {
      auto deadline = std::chrono::steady_clock::now() + timeout;
      varslot_v2_detail::Backoff backoff;
      while (!(reservation = Reserve(size))) {
        if (std::chrono::steady_clock::now() > deadline) {
          return {};
        }
        backoff();
      }
      return reservation;
    }

    ring_->cons_notifier_.wait_for(timeout, [&] { return static_cast<bool>(reservation = Reserve(size)); });
    return reservation;
  }

  VarSlotReservationV2<T> Reserve(const size_t size) {
    if (size == 0 || size > ring_->payload_capacity_) {
      return {};
    }

    uint32_t payload_offset = 0;
    uint32_t actual = 0;
    uint32_t claimed = 0;

    const auto full_claim_fits = [&](const size_t requested_size, const uint32_t payload_head,
                                     const uint32_t payload_tail) -> bool {
      const auto used = payload_head - payload_tail;
      if (used >= ring_->payload_capacity_) {
        return false;
      }

      const auto free_space = ring_->payload_capacity_ - used;
      const auto offset = static_cast<uint32_t>(ring_->payload_idx(payload_head));
      const auto to_end = ring_->payload_capacity_ - offset;

      if (requested_size <= to_end) {
        return free_space >= requested_size;
      }
      if (ring_->enable_wrap_) {
        return free_space >= static_cast<uint32_t>(to_end + requested_size);
      }
      return free_space >= std::min<uint32_t>(requested_size, to_end);
    };

    const auto try_compute_payload_claim = [&](const size_t requested_size, const uint32_t payload_head,
                                               const uint32_t payload_tail, uint32_t *new_payload_head) -> bool {
      const auto used = payload_head - payload_tail;
      if (used >= ring_->payload_capacity_) {
        return false;
      }

      const auto free_space = ring_->payload_capacity_ - used;
      if (free_space == 0) {
        return false;
      }

      const auto offset = static_cast<uint32_t>(ring_->payload_idx(payload_head));
      const auto to_end = ring_->payload_capacity_ - offset;

      payload_offset = offset;
      actual = 0;
      claimed = 0;
      *new_payload_head = payload_head;

      if (requested_size <= to_end) {
        actual = static_cast<uint32_t>(std::min<uint32_t>(requested_size, free_space));
        if (actual == 0) {
          return false;
        }
        claimed = actual;
        *new_payload_head = payload_head + actual;
        return true;
      }

      if (ring_->enable_wrap_) {
        const auto pad = static_cast<uint32_t>(to_end);
        const auto wrap_claim = static_cast<uint32_t>(pad + requested_size);
        if (wrap_claim > free_space) {
          return false;
        }
        actual = static_cast<uint32_t>(requested_size);
        payload_offset = 0;
        claimed = wrap_claim;
        *new_payload_head = payload_head + wrap_claim;
        return true;
      }

      actual = static_cast<uint32_t>(std::min<uint32_t>(requested_size, std::min<uint32_t>(to_end, free_space)));
      if (actual == 0) {
        return false;
      }
      claimed = actual;
      *new_payload_head = payload_head + actual;
      return true;
    };

    auto cached_payload_tail = cached_payload_tail_;

    for (int reserve_attempt = 0; reserve_attempt < 4; ++reserve_attempt) {
      uint32_t sequence;
      for (;;) {
        sequence = ring_->prod_seq_.load(std::memory_order_acquire);
        ring_->EnsureMetaCapacityFor(sequence);
        auto &meta = ring_->meta_for(sequence);
        const auto expected_meta_turn = ring_->meta_turn(sequence) * 4 + 0;

        if (meta.turn.load(std::memory_order_acquire) != expected_meta_turn) {
          if (sequence != ring_->prod_seq_.load(std::memory_order_acquire)) {
            varslot_v2_detail::CpuRelax();
            continue;
          }
          return {};
        }

        // Early capacity precheck on payload area before incrementing prod_seq_ to prevent tombstone storms.
        const auto payload_head = ring_->payload_head_.load(std::memory_order_relaxed);
        auto tail = cached_payload_tail;
        if (!full_claim_fits(size, payload_head, tail)) {
          const auto refreshed_tail = ring_->payload_tail_.load(std::memory_order_acquire);
          cached_payload_tail = refreshed_tail;
          cached_payload_tail_ = refreshed_tail;
          if (!full_claim_fits(size, payload_head, refreshed_tail)) {
            return {};
          }
        }

        if (ring_->prod_seq_.compare_exchange_weak(sequence, sequence + 1, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
          break;
        }
        varslot_v2_detail::CpuRelax();
      }

      auto &meta = ring_->meta_for(sequence);
      meta.turn.store(ring_->meta_turn(sequence) * 4 + 1, std::memory_order_release);

      bool payload_claimed = false;
      bool tail_refreshed = false;

      for (int attempt = 0; attempt < 32; ++attempt) {
        auto payload_head = ring_->payload_head_.load(std::memory_order_acquire);
        uint32_t new_payload_head = payload_head;

        auto payload_tail_for_claim = cached_payload_tail;
        if (!full_claim_fits(size, payload_head, cached_payload_tail)) {
          if (!tail_refreshed) {
            const auto refreshed_payload_tail = ring_->payload_tail_.load(std::memory_order_acquire);
            cached_payload_tail = refreshed_payload_tail;
            cached_payload_tail_ = refreshed_payload_tail;
            payload_tail_for_claim = refreshed_payload_tail;
            tail_refreshed = true;
          }
        }

        if (!try_compute_payload_claim(size, payload_head, payload_tail_for_claim, &new_payload_head)) {
          break;
        }

        if (ring_->payload_head_.compare_exchange_weak(payload_head, new_payload_head, std::memory_order_acq_rel,
                                                       std::memory_order_acquire)) {
          payload_claimed = true;
          break;
        }
        varslot_v2_detail::CpuRelax();
      }

      if (payload_claimed) {
        return VarSlotReservationV2<T>{&ring_->payload_[payload_offset], actual, sequence, payload_offset, claimed};
      }

      meta.claimed.store(0, std::memory_order_relaxed);
      meta.payload_offset.store(0, std::memory_order_relaxed);
      meta.size.store(0, std::memory_order_relaxed);
      meta.turn.store(ring_->meta_turn(sequence) * 4 + 3, std::memory_order_release);

      if (reserve_attempt + 1 < 4) {
        varslot_v2_detail::CpuRelax();
      }
    }

    return {};
  }


  void Commit(VarSlotReservationV2<T> &reservation, const size_t real_size) {
    if (!reservation) {
      return;
    }
    assert(real_size <= reservation.capacity);
    const auto published_sequence = reservation.sequence;

    auto &meta = ring_->meta_for(reservation.sequence);
    meta.payload_offset.store(reservation.payload_offset, std::memory_order_relaxed);
    meta.size.store(static_cast<uint32_t>(real_size), std::memory_order_relaxed);
    meta.claimed.store(reservation.claimed, std::memory_order_relaxed);
    meta.turn.store(ring_->meta_turn(reservation.sequence) * 4 + 2, std::memory_order_release);

    if (ring_->enable_notify_ && ring_->cons_seq_.load(std::memory_order_acquire) == published_sequence) {
      ring_->prod_notifier_.notify_all();
    }

    reservation = {};
  }

  bool TryPush(const T& value) {
    auto reservation = Reserve(1);
    if (!reservation) return false;
    reservation.data[0] = value;
    Commit(reservation, 1);
    return true;
  }

  bool TryPush(T&& value) {
    auto reservation = Reserve(1);
    if (!reservation) return false;
    reservation.data[0] = std::move(value);
    Commit(reservation, 1);
    return true;
  }

  void Push(const T& value) {
    auto reservation = ReserveOrWait(1);
    assert(reservation);
    reservation.data[0] = value;
    Commit(reservation, 1);
  }

  void Push(T&& value) {
    auto reservation = ReserveOrWait(1);
    assert(reservation);
    reservation.data[0] = std::move(value);
    Commit(reservation, 1);
  }

  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) {
    (void)wait_time;
    if (ring_->enable_notify_) {
      ring_->prod_notifier_.notify_all();
      ring_->cons_notifier_.notify_all();
    }
  }

 private:
  std::shared_ptr<VarSlotMq<T>> ring_;
  uint32_t cached_payload_tail_{0};
};

template <typename T>
class VarSlotConsumerV2 {
 public:
  explicit VarSlotConsumerV2(const std::shared_ptr<VarSlotMq<T>> &ring) : ring_(ring) {}

  template <typename Condition>
  VarSlotDataPacketV2<T> ReadOrWait(const std::chrono::milliseconds timeout, Condition other_condition) {
    for (size_t i = 0; i < varslot_v2_detail::kSpinWaitIterations; ++i) {
      if (auto packet = Read()) {
        return packet;
      }
      if (other_condition()) {
        return VarSlotDataPacketV2<T>{};
      }
      varslot_v2_detail::CpuRelax();
    }

    VarSlotDataPacketV2<T> packet;
    if (!ring_->enable_notify_) {
      auto deadline = std::chrono::steady_clock::now() + timeout;
      varslot_v2_detail::Backoff backoff;
      while (!(packet = Read())) {
        if (other_condition()) {
          return VarSlotDataPacketV2<T>{};
        }
        if (std::chrono::steady_clock::now() > deadline) {
          return VarSlotDataPacketV2<T>{};
        }
        backoff();
      }
      return packet;
    }

    ring_->prod_notifier_.wait_for(timeout, [&] { return static_cast<bool>(packet = Read()) || other_condition(); });
    return packet;
  }

  VarSlotDataPacketV2<T> ReadOrWait(const std::chrono::milliseconds timeout) { return ReadOrWait(timeout, [] { return false; }); }

  template <typename Condition>
  VarSlotDataPacketV2<T> ReadOrWait(Condition other_condition) {
    for (size_t i = 0; i < varslot_v2_detail::kSpinWaitIterations; ++i) {
      if (auto packet = Read()) {
        return packet;
      }
      if (other_condition()) {
        return VarSlotDataPacketV2<T>{};
      }
      varslot_v2_detail::CpuRelax();
    }

    VarSlotDataPacketV2<T> packet;
    if (!ring_->enable_notify_) {
      varslot_v2_detail::Backoff backoff;
      while (!(packet = Read())) {
        if (other_condition()) {
          return VarSlotDataPacketV2<T>{};
        }
        backoff();
      }
      return packet;
    }

    ring_->prod_notifier_.wait([&] { return static_cast<bool>(packet = Read()) || other_condition(); });
    return packet;
  }

  VarSlotDataPacketV2<T> Read() {
    for (;;) {
      auto sequence = ring_->cons_seq_.load(std::memory_order_acquire);
      size_t span = 0;
      size_t published = 0;

      while (span < varslot_v2_detail::kMaxConsumerClaimBatchDescriptors) {
        const auto curr_sequence = sequence + static_cast<uint32_t>(span);
        auto &meta = ring_->meta_for(curr_sequence);
        const auto curr_turn = meta.turn.load(std::memory_order_acquire);
        const auto expected_pub = ring_->meta_turn(curr_sequence) * 4 + 2;
        const auto expected_can = ring_->meta_turn(curr_sequence) * 4 + 3;

        if (curr_turn == expected_pub) {
          ++published;
          ++span;
          continue;
        }
        if (curr_turn == expected_can) {
          ++span;
          continue;
        }
        break;
      }

      if (span == 0) {
        return VarSlotDataPacketV2<T>{};
      }

      const auto claimed_end = sequence + static_cast<uint32_t>(span);
      if (!ring_->cons_seq_.compare_exchange_weak(sequence, claimed_end, std::memory_order_acq_rel,
                                                  std::memory_order_acquire)) {
        varslot_v2_detail::CpuRelax();
        continue;
      }

      if (published == 0) {
        for (size_t i = 0; i < span; ++i) {
          ring_->meta_for(sequence + static_cast<uint32_t>(i)).payload_offset.fetch_or(
              varslot_v2_detail::kReleasedPayloadOffsetBit, std::memory_order_release);
        }
        if (AdvanceRelease(ring_.get()) && ring_->enable_notify_) {
          ring_->cons_notifier_.notify_all();
        }
        continue;
      }

      return VarSlotDataPacketV2<T>{ring_.get(), sequence, span};
    }
  }

  bool TryPop(T& value) {
    if (TryConsumePending(value)) {
      return true;
    }
    auto packet = ReadOne();
    return ConsumeClaimedPacket(value, packet);
  }

  void Pop(T& value) {
    if (TryConsumePending(value)) {
      return;
    }
    while (true) {
      auto packet = ReadOneOrWait([] { return false; });
      if (ConsumeClaimedPacket(value, packet)) {
        return;
      }
    }
  }

  static bool AdvanceRelease(VarSlotMq<T> *ring) {
    bool advanced = false;
    for (;;) {
      auto sequence = ring->release_seq_.load(std::memory_order_acquire);
      uint32_t claimed_total = 0;
      size_t releasable_count = 0;

      while (releasable_count < varslot_v2_detail::kMaxConsumerReleaseBatchDescriptors) {
        auto &meta = ring->meta_for(sequence + static_cast<uint32_t>(releasable_count));
        if ((meta.payload_offset.load(std::memory_order_acquire) & varslot_v2_detail::kReleasedPayloadOffsetBit) == 0) {
          break;
        }
        claimed_total += meta.claimed.load(std::memory_order_relaxed);
        ++releasable_count;
      }

      if (releasable_count == 0) {
        return advanced;
      }

      const auto next_sequence = sequence + static_cast<uint32_t>(releasable_count);
      if (!ring->release_seq_.compare_exchange_strong(sequence, next_sequence, std::memory_order_acq_rel,
                                                      std::memory_order_acquire)) {
        return advanced;
      }
      advanced = true;

      if (claimed_total != 0) {
        ring->payload_tail_.fetch_add(claimed_total, std::memory_order_release);
      }

      for (size_t i = 0; i < releasable_count; ++i) {
        const auto released_sequence = sequence + static_cast<uint32_t>(i);
        auto &meta = ring->meta_for(released_sequence);
        meta.payload_offset.store(0, std::memory_order_relaxed);
        meta.turn.store(ring->meta_turn(released_sequence + ring->meta_capacity_) * 4 + 0, std::memory_order_release);
      }
    }
  }

  void Release(const VarSlotDataPacketV2<T> &packet) const {
    if (!packet.releasable_) {
      return;
    }

    for (size_t i = 0; i < packet.count_; ++i) {
      auto &meta = ring_->meta_for(packet.sequence_ + i);
      meta.payload_offset.fetch_or(varslot_v2_detail::kReleasedPayloadOffsetBit, std::memory_order_release);
    }
    if (AdvanceRelease(ring_.get()) && ring_->enable_notify_) {
      ring_->cons_notifier_.notify_all();
    }
  }

  VarSlotDataPacketV2<T> ReadOne() {
    for (;;) {
      auto sequence = ring_->cons_seq_.load(std::memory_order_acquire);
      auto &meta = ring_->meta_for(sequence);
      const auto curr_turn = meta.turn.load(std::memory_order_acquire);
      const auto expected_pub = ring_->meta_turn(sequence) * 4 + 2;
      const auto expected_can = ring_->meta_turn(sequence) * 4 + 3;

      if (curr_turn == expected_pub) {
        if (ring_->cons_seq_.compare_exchange_weak(sequence, sequence + 1, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
          if (meta.size.load(std::memory_order_relaxed) == 0) {
            meta.payload_offset.fetch_or(varslot_v2_detail::kReleasedPayloadOffsetBit, std::memory_order_release);
            if (AdvanceRelease(ring_.get()) && ring_->enable_notify_) {
              ring_->cons_notifier_.notify_all();
            }
            continue;
          }
          return VarSlotDataPacketV2<T>{ring_.get(), sequence, 1};
        }
        varslot_v2_detail::CpuRelax();
        continue;
      }

      if (curr_turn == expected_can) {
        if (ring_->cons_seq_.compare_exchange_weak(sequence, sequence + 1, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
          meta.payload_offset.fetch_or(varslot_v2_detail::kReleasedPayloadOffsetBit, std::memory_order_release);
          if (AdvanceRelease(ring_.get()) && ring_->enable_notify_) {
            ring_->cons_notifier_.notify_all();
          }
        } else {
          varslot_v2_detail::CpuRelax();
        }
        continue;
      }

      return VarSlotDataPacketV2<T>{};
    }
  }

  template <typename Condition>
  VarSlotDataPacketV2<T> ReadOneOrWait(const std::chrono::milliseconds timeout, Condition other_condition) {
    for (size_t i = 0; i < varslot_v2_detail::kSpinWaitIterations; ++i) {
      if (auto packet = ReadOne()) {
        return packet;
      }
      if (other_condition()) {
        return VarSlotDataPacketV2<T>{};
      }
      varslot_v2_detail::CpuRelax();
    }

    VarSlotDataPacketV2<T> packet;
    if (!ring_->enable_notify_) {
      auto deadline = std::chrono::steady_clock::now() + timeout;
      varslot_v2_detail::Backoff backoff;
      while (!(packet = ReadOne())) {
        if (other_condition()) {
          return VarSlotDataPacketV2<T>{};
        }
        if (std::chrono::steady_clock::now() > deadline) {
          return VarSlotDataPacketV2<T>{};
        }
        backoff();
      }
      return packet;
    }

    ring_->prod_notifier_.wait_for(timeout, [&] { return static_cast<bool>(packet = ReadOne()) || other_condition(); });
    return packet;
  }

  template <typename Condition>
  VarSlotDataPacketV2<T> ReadOneOrWait(Condition other_condition) {
    for (size_t i = 0; i < varslot_v2_detail::kSpinWaitIterations; ++i) {
      if (auto packet = ReadOne()) {
        return packet;
      }
      if (other_condition()) {
        return VarSlotDataPacketV2<T>{};
      }
      varslot_v2_detail::CpuRelax();
    }

    VarSlotDataPacketV2<T> packet;
    if (!ring_->enable_notify_) {
      varslot_v2_detail::Backoff backoff;
      while (!(packet = ReadOne())) {
        if (other_condition()) {
          return VarSlotDataPacketV2<T>{};
        }
        backoff();
      }
      return packet;
    }

    ring_->prod_notifier_.wait([&] { return static_cast<bool>(packet = ReadOne()) || other_condition(); });
    return packet;
  }

  bool TryConsumePending(T& value) {
    if (!has_pending_chunk_) {
      return false;
    }

    value = pending_chunk_.data[pending_index_++];
    if (pending_index_ == pending_chunk_.size) {
      Release(VarSlotDataPacketV2<T>{ring_.get(), pending_sequence_, 1});
      pending_chunk_ = queue::Packet<T>{};
      pending_index_ = 0;
      pending_sequence_ = 0;
      has_pending_chunk_ = false;
    }
    return true;
  }

  bool ConsumeClaimedPacket(T& value, VarSlotDataPacketV2<T>& packet) {
    if (!packet) {
      return false;
    }

    while (auto chunk = packet.next()) {
      if (chunk.size == 0) {
        continue;
      }

      value = chunk.data[0];
      if (chunk.size == 1) {
        Release(packet);
      } else {
        pending_chunk_ = chunk;
        pending_index_ = 1;
        pending_sequence_ = packet.sequence_;
        has_pending_chunk_ = true;
      }
      return true;
    }

    Release(packet);
    return false;
  }

  std::shared_ptr<VarSlotMq<T>> ring_;
  queue::Packet<T> pending_chunk_{};
  size_t pending_index_{0};
  uint32_t pending_sequence_{0};
  bool has_pending_chunk_{false};
};

}  // namespace mpmc
}  // namespace zeroring



#pragma once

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
inline constexpr size_t kMaxConsumerClaimBatchDescriptors = 32;

#if defined(__APPLE__) && defined(__aarch64__)
inline constexpr size_t kCacheLineSize = 128;
#elif defined(__cpp_lib_hardware_interference_size) && (__cpp_lib_hardware_interference_size >= 201703L)
inline constexpr size_t kCacheLineSize = std::hardware_destructive_interference_size;
#else
inline constexpr size_t kCacheLineSize = 64;
#endif

}  // namespace varslot_v2_detail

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
  uint64_t logical_tail{0};

  explicit operator bool() const noexcept { return data != nullptr; }
};

template <typename T>
class VarSlotDataPacketV2 {
 public:
  explicit VarSlotDataPacketV2(VarSlotMq<T> *ring = nullptr, const uint32_t sequence = 0, const size_t count = 0)
      : ring_(ring), sequence_(sequence), count_(count), releasable_(count > 0) {}

  explicit operator bool() const noexcept { return releasable_; }

  queue::Packet<T> next() {
    while (current_ < count_ && ring_) {
      const uint32_t sequence = sequence_ + static_cast<uint32_t>(current_++);
      auto &meta = ring_->meta_at(sequence);
      const uint32_t size = meta.size;
      if (size == 0) {
        continue;
      }
      return queue::Packet<T>{size, ring_->payload_ptr(meta.payload_offset.load(std::memory_order_relaxed) & VarSlotMq<T>::kPayloadOffsetMask)};
    }
    return queue::Packet<T>{};
  }

 private:
  VarSlotMq<T> *ring_{nullptr};
  uint32_t sequence_{0};
  size_t count_{0};
  size_t current_{0};
  bool releasable_{false};

  friend class VarSlotConsumerV2<T>;
};

template <typename T>
class VarSlotMq {
 public:
  using Producer = VarSlotProducerV2<T>;
  using Consumer = VarSlotConsumerV2<T>;
  using Reservation = VarSlotReservationV2<T>;
  using DataPacket = VarSlotDataPacketV2<T>;

  struct alignas(uint32_t) SlotMeta {
    std::atomic<uint32_t> turn{0};
    std::atomic<uint32_t> payload_offset{0};
    std::atomic<uint32_t> claim_offset{0};
    std::atomic<uint32_t> claim_limit{0};
    uint32_t size{0};
    std::atomic<uint32_t> claimed{0};
  };
  static_assert(sizeof(SlotMeta) == 24, "VarSlotMq Option-A metadata tracks payload claim ranges explicitly");

  static_assert(std::is_default_constructible_v<T>, "zeroring::mpmc::VarSlotMq<T> requires default constructible T");
  static_assert(std::is_destructible_v<T>, "zeroring::mpmc::VarSlotMq<T> requires destructible T");
  static_assert(std::is_move_assignable_v<T> || std::is_copy_assignable_v<T>,
                "zeroring::mpmc::VarSlotMq<T> requires copy- or move-assignable T");

  static constexpr uint32_t kReleasedFlag = 1u << 31;
  static constexpr uint32_t kPayloadOffsetMask = ~kReleasedFlag;
  static constexpr uint32_t kClaimedMask = ~kReleasedFlag;
  static constexpr uint32_t kMaxTotalCapacity = uint32_t{1} << 31;
  static constexpr size_t kMetaBytesPerDescriptor = sizeof(SlotMeta);
  static constexpr size_t kArenaAlignment = alignof(T) > alignof(SlotMeta) ? alignof(T) : alignof(SlotMeta);

  static std::shared_ptr<VarSlotMq> Create(const size_t total_capacity, const bool enable_wrap = true, const bool enable_notify = false) {
    if (total_capacity > kMaxTotalCapacity) {
      throw std::overflow_error("zeroring::mpmc::VarSlotMq capacity exceeds supported range");
    }
    return std::shared_ptr<VarSlotMq>(new VarSlotMq(total_capacity, enable_wrap, enable_notify));
  }

  ~VarSlotMq() {
    DrainLiveObjects();
    DestroyMetadataObjects();
    ::operator delete(arena_, std::align_val_t{kArenaAlignment});
  }

  size_t Size() const { return static_cast<size_t>(prod_seq_.load(std::memory_order_acquire) - release_seq_.load(std::memory_order_acquire)); }

  void Notify() {
    if (!enable_notify_) return;
    prod_notifier_.notify_all();
    cons_notifier_.notify_all();
  }

 private:
  explicit VarSlotMq(const size_t total_capacity, const bool enable_wrap, const bool enable_notify)
      : total_bytes_(queue::CheckedSizeMul(sizeof(T), total_capacity,
                                           "zeroring::mpmc::VarSlotMq backing allocation exceeds size_t")),
        enable_wrap_(enable_wrap),
        enable_notify_(enable_notify) {
    if (total_bytes_ < sizeof(SlotMeta) + sizeof(T)) {
      throw std::invalid_argument("zeroring::mpmc::VarSlotMq capacity is too small for one descriptor and one payload element");
    }
    arena_ = static_cast<uint8_t *>(::operator new(total_bytes_, std::align_val_t{kArenaAlignment}));
    RetuneForEmptyEpoch(1);
  }

  static constexpr size_t AlignDown(const size_t value, const size_t alignment) {
    return value & ~(alignment - 1);
  }

  static constexpr size_t AlignUpPow2(const size_t value, const size_t alignment) {
    return (value + alignment - 1) & ~(alignment - 1);
  }

  static constexpr uint32_t FreeTurn(const uint32_t sequence, const uint32_t meta_capacity) {
    return static_cast<uint32_t>((sequence / meta_capacity) << 1);
  }

  static constexpr uint32_t PublishedTurn(const uint32_t sequence, const uint32_t meta_capacity) {
    return FreeTurn(sequence, meta_capacity) + 1u;
  }

  SlotMeta &meta_slot_for_raw(const size_t raw) const {
    return *reinterpret_cast<SlotMeta *>(arena_ + total_bytes_ - (raw + 1) * sizeof(SlotMeta));
  }

  SlotMeta &meta_at(const uint32_t sequence) const {
    const size_t raw = static_cast<size_t>(sequence) % virtual_meta_capacity_.load(std::memory_order_acquire);
    return meta_slot_for_raw(raw);
  }

  T *payload_ptr(const uint32_t payload_offset) const {
    return reinterpret_cast<T *>(arena_ + payload_offset);
  }

  bool EmptyEpoch() const {
    const auto released = release_cleanup_seq_.load(std::memory_order_acquire);
    return release_operations_inflight_.load(std::memory_order_acquire) == 0 &&
           prod_seq_.load(std::memory_order_acquire) == released &&
           cons_seq_.load(std::memory_order_acquire) == released;
  }

  size_t ComputeClaimedBytes(const size_t elements) const {
    return AlignUpPow2(queue::CheckedSizeMul(sizeof(T), elements,
                                             "zeroring::mpmc::VarSlotMq payload reservation exceeds size_t"),
                       alignof(T));
  }

  bool CanEverReserve(const size_t elements) const {
    if (elements == 0) {
      return false;
    }
    return ComputeClaimedBytes(elements) + sizeof(SlotMeta) <= total_bytes_;
  }

  size_t MaxVirtualMetaCapacity() const {
    const size_t min_payload_bytes = ComputeClaimedBytes(1);
    return total_bytes_ / (sizeof(SlotMeta) + min_payload_bytes);
  }

  size_t PayloadFrontierForActiveMeta(const size_t active_meta_slots) const {
    return AlignDown(total_bytes_ - active_meta_slots * sizeof(SlotMeta), alignof(T));
  }

  bool ActivePayloadOverlaps(const size_t begin, const size_t end) const {
    if (begin >= end) {
      return false;
    }

    const uint32_t released = release_cleanup_seq_.load(std::memory_order_acquire);
    const uint32_t produced = prod_seq_.load(std::memory_order_acquire);
    for (uint32_t sequence = released; sequence < produced; ++sequence) {
      auto &meta = meta_at(sequence);
      const uint32_t claimed = meta.claimed.load(std::memory_order_acquire) & kClaimedMask;
      if (claimed == 0) {
        continue;
      }
      const size_t claim_offset = meta.claim_offset.load(std::memory_order_acquire);
      const size_t claim_limit = meta.claim_limit.load(std::memory_order_acquire);
      if (claim_limit == 0) {
        continue;
      }

      const size_t first_begin = claim_offset;
      const size_t first_end = std::min(claim_limit, claim_offset + static_cast<size_t>(claimed));
      if (first_begin < end && begin < first_end) {
        return true;
      }

      if (claim_offset + static_cast<size_t>(claimed) > claim_limit) {
        const size_t second_end = (claim_offset + static_cast<size_t>(claimed)) - claim_limit;
        if (begin < second_end) {
          return true;
        }
      }
    }
    return false;
  }

  bool ClaimOverlapsActivePayload(const size_t claim_offset, const size_t claimed, const size_t claim_limit) const {
    if (claimed == 0 || claim_limit == 0) {
      return false;
    }
    const size_t first_end = std::min(claim_limit, claim_offset + claimed);
    if (ActivePayloadOverlaps(claim_offset, first_end)) {
      return true;
    }
    if (claim_offset + claimed > claim_limit) {
      return ActivePayloadOverlaps(0, (claim_offset + claimed) - claim_limit);
    }
    return false;
  }

  bool TryEnterOperation() {
    const uint32_t epoch = topology_epoch_.load(std::memory_order_seq_cst);
    if ((epoch & 1u) != 0) {
      return false;
    }

    operations_inflight_.fetch_add(1, std::memory_order_seq_cst);
    if (topology_epoch_.load(std::memory_order_seq_cst) == epoch) {
      return true;
    }

    operations_inflight_.fetch_sub(1, std::memory_order_seq_cst);
    return false;
  }

  void LeaveOperation() {
    operations_inflight_.fetch_sub(1, std::memory_order_seq_cst);
  }

  void EnterReleaseOperation() {
    release_operations_inflight_.fetch_add(1, std::memory_order_seq_cst);
  }

  void LeaveReleaseOperation() {
    release_operations_inflight_.fetch_sub(1, std::memory_order_seq_cst);
  }

  class OperationGuard {
   public:
    explicit OperationGuard(VarSlotMq *ring) : ring_(ring), active_(ring != nullptr && ring->TryEnterOperation()) {}
    OperationGuard(const OperationGuard &) = delete;
    OperationGuard &operator=(const OperationGuard &) = delete;
    OperationGuard(OperationGuard &&other) noexcept : ring_(other.ring_), active_(other.active_) {
      other.ring_ = nullptr;
      other.active_ = false;
    }
    OperationGuard &operator=(OperationGuard &&other) noexcept {
      if (this != &other) {
        Reset();
        ring_ = other.ring_;
        active_ = other.active_;
        other.ring_ = nullptr;
        other.active_ = false;
      }
      return *this;
    }
    ~OperationGuard() { Reset(); }

    explicit operator bool() const noexcept { return active_; }

    void Reset() {
      if (active_) {
        ring_->LeaveOperation();
        active_ = false;
      }
    }

   private:
    VarSlotMq *ring_{nullptr};
    bool active_{false};
  };

  class ReleaseOperationGuard {
   public:
    explicit ReleaseOperationGuard(VarSlotMq *ring) : ring_(ring) {
      if (ring_ != nullptr) {
        ring_->EnterReleaseOperation();
        active_ = true;
      }
    }
    ReleaseOperationGuard(const ReleaseOperationGuard &) = delete;
    ReleaseOperationGuard &operator=(const ReleaseOperationGuard &) = delete;
    ReleaseOperationGuard(ReleaseOperationGuard &&other) noexcept : ring_(other.ring_), active_(other.active_) {
      other.ring_ = nullptr;
      other.active_ = false;
    }
    ReleaseOperationGuard &operator=(ReleaseOperationGuard &&other) noexcept {
      if (this != &other) {
        Reset();
        ring_ = other.ring_;
        active_ = other.active_;
        other.ring_ = nullptr;
        other.active_ = false;
      }
      return *this;
    }
    ~ReleaseOperationGuard() { Reset(); }

    explicit operator bool() const noexcept { return active_; }

    void Reset() {
      if (active_) {
        ring_->LeaveReleaseOperation();
        active_ = false;
      }
    }

   private:
    VarSlotMq *ring_{nullptr};
    bool active_{false};
  };

  bool TryBeginTopologyChange(uint32_t &epoch) {
    if (release_operations_inflight_.load(std::memory_order_seq_cst) != 0) {
      return false;
    }

    epoch = topology_epoch_.load(std::memory_order_seq_cst);
    if ((epoch & 1u) != 0) {
      return false;
    }
    if (!topology_epoch_.compare_exchange_strong(epoch, epoch + 1, std::memory_order_seq_cst, std::memory_order_seq_cst)) {
      return false;
    }
    if (operations_inflight_.load(std::memory_order_seq_cst) == 0 &&
        release_operations_inflight_.load(std::memory_order_seq_cst) == 0) {
      return true;
    }
    topology_epoch_.store(epoch + 2, std::memory_order_seq_cst);
    Notify();
    return false;
  }

  void EndTopologyChange(const uint32_t epoch) {
    topology_epoch_.store(epoch + 2, std::memory_order_seq_cst);
    Notify();
  }

  bool ActivateMetadataThroughRaw(const size_t raw, const size_t required_payload_bytes) {
    uint32_t topology_epoch = 0;
    if (!TryBeginTopologyChange(topology_epoch)) {
      return false;
    }

    uint32_t active_meta_capacity = active_meta_capacity_.load(std::memory_order_acquire);
    bool result = false;
    if (raw < active_meta_capacity) {
      result = required_payload_bytes <= payload_capacity_bytes_.load(std::memory_order_acquire);
      EndTopologyChange(topology_epoch);
      return result;
    }
    if (raw >= virtual_meta_capacity_.load(std::memory_order_acquire)) {
      EndTopologyChange(topology_epoch);
      return false;
    }

    while (active_meta_capacity <= raw) {
      const size_t next_active = static_cast<size_t>(active_meta_capacity) + 1;
      const size_t new_payload_frontier = PayloadFrontierForActiveMeta(next_active);
      if (new_payload_frontier < required_payload_bytes) {
        EndTopologyChange(topology_epoch);
        return false;
      }
      const size_t old_payload_frontier = payload_capacity_bytes_.load(std::memory_order_acquire);
      if (new_payload_frontier >= old_payload_frontier) {
        EndTopologyChange(topology_epoch);
        return false;
      }
      if (ActivePayloadOverlaps(new_payload_frontier, old_payload_frontier)) {
        EndTopologyChange(topology_epoch);
        return false;
      }

      new (&meta_slot_for_raw(active_meta_capacity)) SlotMeta();
      active_meta_capacity_.store(active_meta_capacity + 1, std::memory_order_release);
      ++active_meta_capacity;
      ++constructed_meta_capacity_;
      payload_capacity_bytes_.store(static_cast<uint32_t>(new_payload_frontier), std::memory_order_release);
    }

    result = required_payload_bytes <= payload_capacity_bytes_.load(std::memory_order_acquire);
    EndTopologyChange(topology_epoch);
    return result;
  }

  bool RetuneForEmptyEpoch(const size_t first_request_elements) {
    uint32_t topology_epoch = 0;
    if (!TryBeginTopologyChange(topology_epoch)) {
      return true;
    }

    if (!EmptyEpoch()) {
      EndTopologyChange(topology_epoch);
      return true;
    }

    const size_t requested_bytes = ComputeClaimedBytes(first_request_elements);
    if (requested_bytes + sizeof(SlotMeta) > total_bytes_) {
      EndTopologyChange(topology_epoch);
      return false;
    }

    const size_t max_virtual_meta_slots = MaxVirtualMetaCapacity();
    size_t desired_meta_slots = total_bytes_ / (requested_bytes + sizeof(SlotMeta));
    if (desired_meta_slots == 0) {
      desired_meta_slots = 1;
    }
    desired_meta_slots = std::min(desired_meta_slots, max_virtual_meta_slots);

    while (desired_meta_slots > 0) {
      const size_t meta_start = PayloadFrontierForActiveMeta(desired_meta_slots);
      if (meta_start >= requested_bytes && meta_start > 0) {
        DestroyMetadataObjects();
        payload_capacity_bytes_.store(static_cast<uint32_t>(meta_start), std::memory_order_release);
        active_meta_capacity_.store(static_cast<uint32_t>(desired_meta_slots), std::memory_order_release);
        virtual_meta_capacity_.store(static_cast<uint32_t>(max_virtual_meta_slots), std::memory_order_release);
        for (size_t i = 0; i < desired_meta_slots; ++i) {
          new (&meta_slot_for_raw(i)) SlotMeta();
        }
        constructed_meta_capacity_ = desired_meta_slots;
        prod_seq_.store(0, std::memory_order_relaxed);
        cons_seq_.store(0, std::memory_order_relaxed);
        release_seq_.store(0, std::memory_order_relaxed);
        release_cleanup_seq_.store(0, std::memory_order_relaxed);
        payload_head_.store(0, std::memory_order_relaxed);
        payload_tail_.store(0, std::memory_order_relaxed);
        EndTopologyChange(topology_epoch);
        return true;
      }
      --desired_meta_slots;
    }

    EndTopologyChange(topology_epoch);
    return false;
  }

  bool MaybeRetuneForRequest(const size_t request_elements) {
    if (!EmptyEpoch()) {
      return true;
    }
    return RetuneForEmptyEpoch(request_elements);
  }

  void TryAdvanceReleaseCleanup() {
    uint32_t cleanup_sequence = release_cleanup_seq_.load(std::memory_order_acquire);
    while (cleanup_sequence < release_seq_.load(std::memory_order_acquire)) {
      const uint32_t virtual_meta_capacity = virtual_meta_capacity_.load(std::memory_order_acquire);
      auto &meta = meta_at(cleanup_sequence);
      if (meta.turn.load(std::memory_order_acquire) != FreeTurn(cleanup_sequence + virtual_meta_capacity, virtual_meta_capacity)) {
        break;
      }

      uint32_t expected_cleanup = cleanup_sequence;
      if (!release_cleanup_seq_.compare_exchange_strong(expected_cleanup, cleanup_sequence + 1, std::memory_order_acq_rel,
                                                        std::memory_order_acquire)) {
        cleanup_sequence = expected_cleanup;
        continue;
      }
      ++cleanup_sequence;
    }
  }

  void DrainLiveObjects() {
    if constexpr (!std::is_trivially_destructible_v<T>) {
      const uint32_t released = release_seq_.load(std::memory_order_acquire);
      const uint32_t produced = prod_seq_.load(std::memory_order_acquire);
      for (uint32_t sequence = released; sequence < produced; ++sequence) {
        auto &meta = meta_at(sequence);
        if (meta.turn.load(std::memory_order_acquire) == PublishedTurn(sequence, virtual_meta_capacity_.load(std::memory_order_acquire))) {
          T *data = payload_ptr(meta.payload_offset.load(std::memory_order_relaxed) & kPayloadOffsetMask);
          for (size_t i = 0; i < meta.size; ++i) {
            data[i].~T();
          }
        }
      }
    }
  }

  void DestroyMetadataObjects() {
    if (constructed_meta_capacity_ == 0) {
      return;
    }
    for (size_t i = 0; i < constructed_meta_capacity_; ++i) {
      meta_slot_for_raw(i).~SlotMeta();
    }
    constructed_meta_capacity_ = 0;
  }

  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> prod_seq_{0};
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> cons_seq_{0};
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> release_seq_{0};
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint32_t> release_cleanup_seq_{0};
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint64_t> payload_head_{0};
  alignas(varslot_v2_detail::kCacheLineSize) std::atomic<uint64_t> payload_tail_{0};

  uint8_t *arena_{nullptr};
  const size_t total_bytes_;
  std::atomic<uint32_t> payload_capacity_bytes_{0};
  std::atomic<uint32_t> active_meta_capacity_{1};
  std::atomic<uint32_t> virtual_meta_capacity_{1};
  std::atomic<uint32_t> topology_epoch_{0};
  std::atomic<uint32_t> operations_inflight_{0};
  std::atomic<uint32_t> release_operations_inflight_{0};
  size_t constructed_meta_capacity_{0};

  const bool enable_wrap_{true};
  const bool enable_notify_{false};

  LiteNotifier prod_notifier_{};
  LiteNotifier cons_notifier_{};

  friend class VarSlotProducerV2<T>;
  friend class VarSlotConsumerV2<T>;
  friend class VarSlotDataPacketV2<T>;
};

template <typename T>
class VarSlotProducerV2 {
 public:
  explicit VarSlotProducerV2(std::shared_ptr<VarSlotMq<T>> ring) : ring_(std::move(ring)) {}

  VarSlotReservationV2<T> ReserveOrWaitFor(const size_t size, const std::chrono::milliseconds timeout) {
    if (!ring_ || !ring_->CanEverReserve(size)) return {};

    VarSlotReservationV2<T> reservation;
    if (ring_->enable_notify_) {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (!(reservation = Reserve(size))) {
        if (std::chrono::steady_clock::now() > deadline) {
          return {};
        }
        ring_->cons_notifier_.wait_for(std::chrono::milliseconds(1), [] { return false; });
      }
      return reservation;
    }

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!(reservation = Reserve(size))) {
      if (std::chrono::steady_clock::now() > deadline) {
        return {};
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return reservation;
  }

  VarSlotReservationV2<T> ReserveOrWait(const size_t size) {
    if (!ring_ || !ring_->CanEverReserve(size)) return {};

    VarSlotReservationV2<T> reservation;
    if (ring_->enable_notify_) {
      while (!(reservation = Reserve(size))) {
        ring_->cons_notifier_.wait_for(std::chrono::milliseconds(1), [] { return false; });
      }
      return reservation;
    }

    while (!(reservation = Reserve(size))) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return reservation;
  }

  VarSlotReservationV2<T> Reserve(const size_t size) {
    if (!ring_ || !ring_->CanEverReserve(size)) return {};


    if (!ring_->MaybeRetuneForRequest(size)) {
      return {};
    }

    typename VarSlotMq<T>::OperationGuard operation(ring_.get());
    if (!operation) {
      return {};
    }

    const size_t claimed_bytes = ring_->ComputeClaimedBytes(size);
    uint32_t payload_capacity = ring_->payload_capacity_bytes_.load(std::memory_order_acquire);
    if (claimed_bytes > payload_capacity) {
      return {};
    }

    const uint32_t release_seq = ring_->release_seq_.load(std::memory_order_acquire);
    const uint32_t sequence = ring_->prod_seq_.load(std::memory_order_relaxed);
    const uint32_t virtual_meta_capacity = ring_->virtual_meta_capacity_.load(std::memory_order_acquire);
    const uint32_t active_meta_capacity = ring_->active_meta_capacity_.load(std::memory_order_acquire);
    const size_t raw = static_cast<size_t>(sequence) % virtual_meta_capacity;
    if (sequence - release_seq >= active_meta_capacity || raw >= active_meta_capacity) {
      operation.Reset();
      if (!ring_->ActivateMetadataThroughRaw(raw, claimed_bytes)) {
        return {};
      }
      typename VarSlotMq<T>::OperationGuard retry_operation(ring_.get());
      if (!retry_operation) {
        return {};
      }
      return ReserveAfterTopologyReady(size, claimed_bytes, std::move(retry_operation));
    }

    return ReserveAfterTopologyReady(size, claimed_bytes, std::move(operation));
  }

  VarSlotReservationV2<T> ReserveAfterTopologyReady(const size_t size, const size_t claimed_bytes,
                                                    typename VarSlotMq<T>::OperationGuard operation) {
    (void)operation;
    uint32_t payload_capacity = ring_->payload_capacity_bytes_.load(std::memory_order_acquire);
    if (claimed_bytes > payload_capacity) {
      return {};
    }

    const uint32_t release_seq = ring_->release_seq_.load(std::memory_order_acquire);
    const uint32_t sequence = ring_->prod_seq_.load(std::memory_order_acquire);
    const uint32_t virtual_meta_capacity = ring_->virtual_meta_capacity_.load(std::memory_order_acquire);
    const uint32_t active_meta_capacity = ring_->active_meta_capacity_.load(std::memory_order_acquire);
    const size_t raw = static_cast<size_t>(sequence) % virtual_meta_capacity;
    if (sequence - release_seq >= active_meta_capacity || raw >= active_meta_capacity) {
      return {};
    }

    auto &meta = ring_->meta_at(sequence);
    if (meta.turn.load(std::memory_order_acquire) != VarSlotMq<T>::FreeTurn(sequence, virtual_meta_capacity)) {
      return {};
    }

    const uint64_t payload_head = ring_->payload_head_.load(std::memory_order_acquire);
    const uint64_t payload_tail = ring_->payload_tail_.load(std::memory_order_acquire);
    payload_capacity = ring_->payload_capacity_bytes_.load(std::memory_order_acquire);
    const uint32_t offset = static_cast<uint32_t>(payload_head % payload_capacity);
    const size_t remaining = payload_capacity - offset;

    uint32_t payload_offset = offset;
    uint32_t total_claimed = static_cast<uint32_t>(claimed_bytes);
    if (claimed_bytes > remaining) {
      if (!ring_->enable_wrap_) {
        return {};
      }
      total_claimed = static_cast<uint32_t>(remaining + claimed_bytes);
      payload_offset = 0;
    }

    if (payload_head + total_claimed - payload_tail > payload_capacity) {
      return {};
    }
    if (ring_->ClaimOverlapsActivePayload(offset, total_claimed, payload_capacity)) {
      return {};
    }

    uint32_t expected_sequence = sequence;
    if (!ring_->prod_seq_.compare_exchange_strong(expected_sequence, sequence + 1, std::memory_order_acq_rel,
                                                  std::memory_order_acquire)) {
      return {};
    }

    uint64_t expected_payload_head = payload_head;
    if (!ring_->payload_head_.compare_exchange_strong(expected_payload_head, payload_head + total_claimed,
                                                      std::memory_order_acq_rel, std::memory_order_acquire)) {
      PublishEmpty(sequence, virtual_meta_capacity);
      return {};
    }

    meta.payload_offset.store(payload_offset, std::memory_order_relaxed);
    meta.claim_offset.store(offset, std::memory_order_relaxed);
    meta.claim_limit.store(payload_capacity, std::memory_order_relaxed);
    meta.size = 0;
    meta.claimed.store(total_claimed, std::memory_order_release);

    T *data_ptr = ring_->payload_ptr(payload_offset);
    if constexpr (!std::is_trivially_default_constructible_v<T>) {
      for (size_t i = 0; i < size; ++i) {
        new (&data_ptr[i]) T();
      }
    }

    return VarSlotReservationV2<T>{data_ptr, size, sequence, payload_offset, total_claimed, 0};
  }

  void PublishEmpty(const uint32_t sequence, const uint32_t virtual_meta_capacity) {
    auto &meta = ring_->meta_at(sequence);
    meta.payload_offset.store(0, std::memory_order_relaxed);
    meta.claim_offset.store(0, std::memory_order_relaxed);
    meta.claim_limit.store(0, std::memory_order_relaxed);
    meta.size = 0;
    meta.claimed.store(0, std::memory_order_release);
    meta.turn.store(VarSlotMq<T>::PublishedTurn(sequence, virtual_meta_capacity), std::memory_order_release);
    if (ring_->enable_notify_) {
      ring_->prod_notifier_.notify_all();
    }
  }

  void Commit(VarSlotReservationV2<T> &reservation, const size_t real_size) {
    if (!reservation) return;
    assert(real_size <= reservation.capacity);

    auto &meta = ring_->meta_at(reservation.sequence);
    if constexpr (!std::is_trivially_destructible_v<T>) {
      for (size_t i = real_size; i < reservation.capacity; ++i) {
        reservation.data[i].~T();
      }
    }

    meta.size = static_cast<uint32_t>(real_size);
    meta.turn.store(VarSlotMq<T>::PublishedTurn(reservation.sequence, ring_->virtual_meta_capacity_.load(std::memory_order_acquire)), std::memory_order_release);

    if (ring_->enable_notify_) {
      ring_->prod_notifier_.notify_all();
    }
    reservation = {};
  }

  bool TryPush(const T &value) {
    auto reservation = Reserve(1);
    if (!reservation) return false;
    reservation.data[0] = value;
    Commit(reservation, 1);
    return true;
  }

  bool TryPush(T &&value) {
    auto reservation = Reserve(1);
    if (!reservation) return false;
    reservation.data[0] = std::move(value);
    Commit(reservation, 1);
    return true;
  }

  void Push(const T &value) {
    auto reservation = ReserveOrWait(1);
    assert(reservation);
    reservation.data[0] = value;
    Commit(reservation, 1);
  }

  void Push(T &&value) {
    auto reservation = ReserveOrWait(1);
    assert(reservation);
    reservation.data[0] = std::move(value);
    Commit(reservation, 1);
  }

  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) const {
    (void)wait_time;
    if (ring_ && ring_->enable_notify_) {
      ring_->Notify();
    }
  }

 private:
  std::shared_ptr<VarSlotMq<T>> ring_{nullptr};
};

template <typename T>
class VarSlotConsumerV2 {
 public:
  explicit VarSlotConsumerV2(std::shared_ptr<VarSlotMq<T>> ring) : ring_(std::move(ring)) {}

  template <typename Condition>
  VarSlotDataPacketV2<T> ReadOrWait(const std::chrono::milliseconds timeout, Condition other_condition) {
    VarSlotDataPacketV2<T> packet;
    if (ring_->enable_notify_) {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (!(packet = Read())) {
        if (other_condition() || std::chrono::steady_clock::now() > deadline) {
          return VarSlotDataPacketV2<T>{ring_.get()};
        }
        ring_->prod_notifier_.wait_for(std::chrono::milliseconds(1), [&] { return other_condition(); });
      }
      return packet;
    }

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!(packet = Read())) {
      if (other_condition() || std::chrono::steady_clock::now() > deadline) {
        return VarSlotDataPacketV2<T>{ring_.get()};
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return packet;
  }

  VarSlotDataPacketV2<T> ReadOrWait(const std::chrono::milliseconds timeout) {
    return ReadOrWait(timeout, [] { return false; });
  }

  template <typename Condition>
  VarSlotDataPacketV2<T> ReadOrWait(Condition other_condition) {
    VarSlotDataPacketV2<T> packet;
    if (ring_->enable_notify_) {
      while (!(packet = Read())) {
        if (other_condition()) {
          return VarSlotDataPacketV2<T>{ring_.get()};
        }
        ring_->prod_notifier_.wait_for(std::chrono::milliseconds(1), [&] { return other_condition(); });
      }
      return packet;
    }

    while (!(packet = Read())) {
      if (other_condition()) {
        return VarSlotDataPacketV2<T>{ring_.get()};
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return packet;
  }

  VarSlotDataPacketV2<T> Read() {
    if (!ring_) return VarSlotDataPacketV2<T>{ring_.get()};

    typename VarSlotMq<T>::OperationGuard operation(ring_.get());
    if (!operation) {
      return VarSlotDataPacketV2<T>{ring_.get()};
    }

    uint32_t sequence = ring_->cons_seq_.load(std::memory_order_acquire);
    const uint32_t produced = ring_->prod_seq_.load(std::memory_order_acquire);
    if (sequence >= produced) {
      return VarSlotDataPacketV2<T>{ring_.get()};
    }

    auto &meta = ring_->meta_at(sequence);
    if (meta.turn.load(std::memory_order_acquire) != VarSlotMq<T>::PublishedTurn(sequence, ring_->virtual_meta_capacity_.load(std::memory_order_acquire))) {
      return VarSlotDataPacketV2<T>{ring_.get()};
    }

    size_t claimed = 1;
    uint32_t claim_end = sequence + 1;
    while (claimed < varslot_v2_detail::kMaxConsumerClaimBatchDescriptors && claim_end < produced) {
      auto &next = ring_->meta_at(claim_end);
      if (next.turn.load(std::memory_order_acquire) != VarSlotMq<T>::PublishedTurn(claim_end, ring_->virtual_meta_capacity_.load(std::memory_order_acquire))) {
        break;
      }
      ++claim_end;
      ++claimed;
    }

    uint32_t expected = sequence;
    if (ring_->cons_seq_.compare_exchange_strong(expected, claim_end, std::memory_order_acq_rel, std::memory_order_acquire)) {
      return VarSlotDataPacketV2<T>{ring_.get(), sequence, claimed};
    }
    return VarSlotDataPacketV2<T>{ring_.get()};
  }

  VarSlotDataPacketV2<T> ReadOne() {
    if (!ring_) return VarSlotDataPacketV2<T>{ring_.get()};

    typename VarSlotMq<T>::OperationGuard operation(ring_.get());
    if (!operation) {
      return VarSlotDataPacketV2<T>{ring_.get()};
    }

    uint32_t sequence = ring_->cons_seq_.load(std::memory_order_acquire);
    const uint32_t produced = ring_->prod_seq_.load(std::memory_order_acquire);
    if (sequence >= produced) {
      return VarSlotDataPacketV2<T>{ring_.get()};
    }

    auto &meta = ring_->meta_at(sequence);
    if (meta.turn.load(std::memory_order_acquire) != VarSlotMq<T>::PublishedTurn(sequence, ring_->virtual_meta_capacity_.load(std::memory_order_acquire))) {
      return VarSlotDataPacketV2<T>{ring_.get()};
    }

    uint32_t expected = sequence;
    if (ring_->cons_seq_.compare_exchange_strong(expected, sequence + 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
      return VarSlotDataPacketV2<T>{ring_.get(), sequence, 1};
    }
    return VarSlotDataPacketV2<T>{ring_.get()};
  }

  void Release(const VarSlotDataPacketV2<T> &packet) const {
    if (!packet.releasable_ || !ring_) return;

    while (true) {
      typename VarSlotMq<T>::OperationGuard operation(ring_.get());
      if (!operation) {
        std::this_thread::yield();
        continue;
      }

      typename VarSlotMq<T>::ReleaseOperationGuard release_operation(ring_.get());
      for (size_t i = 0; i < packet.count_; ++i) {
        const uint32_t sequence = packet.sequence_ + static_cast<uint32_t>(i);
        auto &meta = ring_->meta_at(sequence);
        if constexpr (!std::is_trivially_destructible_v<T>) {
          T *data = ring_->payload_ptr(meta.payload_offset.load(std::memory_order_relaxed) & VarSlotMq<T>::kPayloadOffsetMask);
          for (size_t j = 0; j < meta.size; ++j) {
            data[j].~T();
          }
        }
        meta.claimed.fetch_or(VarSlotMq<T>::kReleasedFlag, std::memory_order_release);
      }

      const bool advanced = AdvanceRelease(ring_.get());
      release_operation.Reset();
      operation.Reset();
      if (advanced && ring_->enable_notify_) {
        ring_->cons_notifier_.notify_all();
      }
      return;
    }
  }

  bool TryPop(T &value) {
    if (TryConsumePending(value)) {
      return true;
    }
    auto packet = ReadOne();
    return ConsumeClaimedPacket(value, packet);
  }

  void Pop(T &value) {
    if (TryConsumePending(value)) {
      return;
    }

    while (true) {
      auto packet = ReadOneOrWait(std::chrono::milliseconds(1000), [] { return false; });
      if (ConsumeClaimedPacket(value, packet)) {
        return;
      }
    }
  }

  template <typename Predicate>
  bool WaitUntil(Predicate &&pred, const std::chrono::milliseconds timeout = std::chrono::milliseconds(10)) {
    if (pred()) return true;
    if (!ring_->enable_notify_) return pred();
    return ring_->prod_notifier_.wait_for(timeout, pred);
  }

  static bool AdvanceRelease(VarSlotMq<T> *ring) {
    if (!ring) return false;

    bool advanced = false;
    uint32_t release_sequence = ring->release_seq_.load(std::memory_order_acquire);
    while (release_sequence < ring->cons_seq_.load(std::memory_order_acquire)) {
      auto &meta = ring->meta_at(release_sequence);
      const uint32_t virtual_meta_capacity = ring->virtual_meta_capacity_.load(std::memory_order_acquire);
      if (meta.turn.load(std::memory_order_acquire) != VarSlotMq<T>::PublishedTurn(release_sequence, virtual_meta_capacity)) {
        break;
      }
      const uint32_t claimed_state = meta.claimed.load(std::memory_order_acquire);
      if ((claimed_state & VarSlotMq<T>::kReleasedFlag) == 0) {
        break;
      }

      uint32_t expected_release = release_sequence;
      if (!ring->release_seq_.compare_exchange_strong(expected_release, release_sequence + 1, std::memory_order_acq_rel,
                                                      std::memory_order_acquire)) {
        release_sequence = expected_release;
        continue;
      }

      ring->payload_tail_.fetch_add(claimed_state & VarSlotMq<T>::kClaimedMask, std::memory_order_release);
      meta.payload_offset.store(0, std::memory_order_release);
      meta.claim_offset.store(0, std::memory_order_release);
      meta.claim_limit.store(0, std::memory_order_release);
      meta.size = 0;
      meta.claimed.store(0, std::memory_order_release);
      meta.turn.store(VarSlotMq<T>::FreeTurn(release_sequence + virtual_meta_capacity, virtual_meta_capacity), std::memory_order_release);
      ring->TryAdvanceReleaseCleanup();
      ++release_sequence;
      advanced = true;
    }
    return advanced;
  }

 private:
  std::shared_ptr<VarSlotMq<T>> ring_{nullptr};
  queue::Packet<T> pending_chunk_{};
  VarSlotDataPacketV2<T> pending_packet_{};
  size_t pending_index_{0};
  bool has_pending_chunk_{false};

  template <typename Condition>
  VarSlotDataPacketV2<T> ReadOneOrWait(const std::chrono::milliseconds timeout, Condition other_condition) {
    VarSlotDataPacketV2<T> packet;
    if (ring_->enable_notify_) {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (!(packet = ReadOne())) {
        if (other_condition() || std::chrono::steady_clock::now() > deadline) {
          return VarSlotDataPacketV2<T>{ring_.get()};
        }
        ring_->prod_notifier_.wait_for(std::chrono::milliseconds(1), [&] { return other_condition(); });
      }
      return packet;
    }

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!(packet = ReadOne())) {
      if (other_condition() || std::chrono::steady_clock::now() > deadline) {
        return VarSlotDataPacketV2<T>{ring_.get()};
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return packet;
  }

  bool TryConsumePending(T &value) {
    if (!has_pending_chunk_) {
      return false;
    }

    value = std::move(pending_chunk_.data[pending_index_++]);
    if (pending_index_ == pending_chunk_.size) {
      Release(pending_packet_);
      pending_chunk_ = queue::Packet<T>{};
      pending_packet_ = VarSlotDataPacketV2<T>{};
      pending_index_ = 0;
      has_pending_chunk_ = false;
    }
    return true;
  }

  bool ConsumeClaimedPacket(T &value, VarSlotDataPacketV2<T> &packet) {
    if (!packet) {
      return false;
    }

    while (auto chunk = packet.next()) {
      if (chunk.size == 0) {
        continue;
      }

      value = std::move(chunk.data[0]);
      if (chunk.size == 1) {
        Release(packet);
      } else {
        pending_chunk_ = chunk;
        pending_packet_ = packet;
        pending_index_ = 1;
        has_pending_chunk_ = true;
      }
      return true;
    }

    Release(packet);
    return false;
  }
};


}  // namespace mpmc
}  // namespace zeroring

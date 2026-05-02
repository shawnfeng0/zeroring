#pragma once

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <thread>
#include <type_traits>
#include <utility>

#include "lite_notifier.h"
#include "power_of_two.h"

namespace zeroring {
namespace mpmc {
namespace slot_detail {
inline constexpr size_t kSpinWaitIterations = 1024;

#if defined(__APPLE__) && defined(__aarch64__)
inline constexpr size_t kCacheLineSize = 128;
#elif defined(__cpp_lib_hardware_interference_size) && (__cpp_lib_hardware_interference_size >= 201703L)
inline constexpr size_t kCacheLineSize = std::hardware_destructive_interference_size;
#else
inline constexpr size_t kCacheLineSize = 64;
#endif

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
  static constexpr size_t kMaxSpins = 32;
  static constexpr size_t kMaxYields = 64;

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
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }
  void reset() { step = 0; }
};

inline void RelaxOrYield(size_t &spin_count) {
  if (spin_count < slot_detail::kSpinWaitIterations) {
    slot_detail::CpuRelax();
    ++spin_count;
  } else {
    std::this_thread::yield();
  }
}

}  // namespace slot_detail

template <typename T = uint8_t>
class SlotProducer;
template <typename T = uint8_t>
class SlotConsumer;
template <typename T = uint8_t>
class SlotMq;
template <typename T = uint8_t>
class SlotDataPacket;

template <typename T>
struct SlotReservation {
  T *data{nullptr};
  size_t capacity{0};
  uint32_t sequence{0};
  size_t pad{0};

  explicit operator bool() const noexcept { return data != nullptr; }
};

template <typename T>
class SlotDataPacket {
  friend class SlotConsumer<T>;

 public:
  explicit SlotDataPacket(SlotMq<T> *ring = nullptr, const uint32_t sequence = 0, const size_t count = 0)
      : ring_(ring), sequence_(sequence), count_(count), releasable_(count > 0) {}

  explicit operator bool() const noexcept { return releasable_; }
  size_t remain() const { return current_ < count_ ? count_ - current_ : 0; }

  queue::Packet<T> next() {
    if (current_ < count_) {
      auto &meta = ring_->meta_[ring_->idx(sequence_ + current_)];
      auto &data = ring_->data_[ring_->idx(sequence_ + current_)];
      ++current_;
      return queue::Packet<T>{meta.count, &data};
    }
    return queue::Packet<T>{0, nullptr};
  }

 private:
  SlotMq<T> *ring_{nullptr};
  uint32_t sequence_{0};
  size_t count_{0};
  size_t current_{0};
  bool releasable_{false};
};

template <typename T>
class SlotMq : public std::enable_shared_from_this<SlotMq<T>> {
  friend class SlotProducer<T>;
  friend class SlotConsumer<T>;
  friend class SlotDataPacket<T>;

  struct Private {
    explicit Private(bool notify, size_t payload_per_slot_value, bool wrap)
        : enable_notify(notify), payload_per_slot(payload_per_slot_value == 0 ? 1 : payload_per_slot_value), enable_wrap(wrap) {}
    bool enable_notify;
    size_t payload_per_slot;
    bool enable_wrap;
  };

  struct SlotMeta {
    std::atomic<uint32_t> turn{0};
    uint32_t count{0};
  };

  static SlotMeta* AllocateMeta(uint32_t capacity) {
    (void)queue::CheckedSizeMul(sizeof(SlotMeta), capacity,
                                "zeroring::mpmc::SlotMq metadata allocation exceeds size_t");
    return new SlotMeta[capacity];
  }

  static T* AllocateData(uint32_t capacity) {
    (void)queue::CheckedSizeMul(sizeof(T), capacity, "zeroring::mpmc::SlotMq payload allocation exceeds size_t");
    return new T[capacity];
  }

 public:
  static_assert(std::is_default_constructible_v<T>,
                "zeroring::mpmc::SlotMq<T> requires default constructible T");
  static_assert(std::is_destructible_v<T>,
                "zeroring::mpmc::SlotMq<T> requires destructible T");
  static_assert(std::is_move_assignable_v<T> || std::is_copy_assignable_v<T>,
                "zeroring::mpmc::SlotMq<T> requires copy- or move-assignable T");
  static constexpr uint32_t kMaxCapacity = uint32_t{1} << 30;

  explicit SlotMq(size_t num_elements, Private p)
      : capacity_(queue::CheckedRoundUpPowOfTwo(num_elements < 2 ? size_t{2} : num_elements, kMaxCapacity,
                                                "zeroring::mpmc::SlotMq capacity exceeds 32-bit turn space")),
        mask_(capacity_ - 1),
        shift_(log2_capacity(capacity_)),
        payload_per_slot_(p.payload_per_slot),
        meta_(AllocateMeta(capacity_)),
        data_(AllocateData(capacity_)),
        head_(0),
        tail_(0),
        enable_notify_(p.enable_notify),
        enable_wrap_(p.enable_wrap) {
    for (size_t i = 0; i < capacity_; ++i) {
      meta_[i].turn.store(turn(static_cast<uint32_t>(i)), std::memory_order_relaxed);
    }
  }

  ~SlotMq() {
    delete[] meta_;
    delete[] data_;
  }

  static std::shared_ptr<SlotMq> Create(size_t num_elements, bool enable_notify = true) {
    return std::make_shared<SlotMq<T>>(num_elements, Private(enable_notify, 1, true));
  }

  static std::shared_ptr<SlotMq> CreateWithPayload(size_t num_slots, size_t payload_per_slot,
                                                   bool enable_notify = true, bool enable_wrap = true) {
    return std::make_shared<SlotMq<T>>(num_slots, Private(enable_notify, payload_per_slot, enable_wrap));
  }

  using Producer = SlotProducer<T>;
  using Consumer = SlotConsumer<T>;
  using Reservation = SlotReservation<T>;
  using DataPacket = SlotDataPacket<T>;

  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) {
    (void)wait_time;
    if (enable_notify_) {
      prod_notifier_.notify_all();
      cons_notifier_.notify_all();
    }
  }

  void Notify() {
    if (enable_notify_) {
      prod_notifier_.notify_all();
      cons_notifier_.notify_all();
    }
  }

 private:
  static uint32_t log2_capacity(uint32_t capacity) {
    uint32_t shift = 0;
    while (capacity > 1) {
      capacity >>= 1;
      ++shift;
    }
    return shift;
  }

  bool release_may_unblock_producer(const uint32_t released_sequence, const size_t released_count) const {
    if (released_count == 0 || payload_per_slot_ <= 1) {
      return false;
    }

    const auto head = head_.load(std::memory_order_acquire);
    const auto head_idx = idx(head);
    const auto available_contiguous = capacity_ - head_idx;

    size_t max_claim_span = std::min(payload_per_slot_, available_contiguous);
    if (enable_wrap_ && payload_per_slot_ > available_contiguous) {
      max_claim_span = available_contiguous + payload_per_slot_;
    }
    if (max_claim_span == 0) {
      return false;
    }

    const auto future_begin = static_cast<uint64_t>(released_sequence) + capacity_;
    const auto future_end = future_begin + released_count - 1;
    const auto claim_begin = static_cast<uint64_t>(head);
    const auto claim_end = claim_begin + max_claim_span - 1;
    return future_begin <= claim_end && claim_begin <= future_end;
  }

  size_t idx(const uint32_t sequence) const { return static_cast<size_t>(sequence) & mask_; }
  uint32_t turn(const uint32_t sequence) const { return sequence << 1; }

  const uint32_t capacity_;
  const size_t mask_;
  const uint32_t shift_;
  const size_t payload_per_slot_;
  SlotMeta *meta_;
  T *data_;
  alignas(slot_detail::kCacheLineSize) std::atomic<uint32_t> head_;
  alignas(slot_detail::kCacheLineSize) std::atomic<uint32_t> tail_;
  LiteNotifier prod_notifier_;
  LiteNotifier cons_notifier_;
  const bool enable_notify_;
  const bool enable_wrap_;
};

template <typename T>
class SlotProducer {
 public:
  explicit SlotProducer(const std::shared_ptr<SlotMq<T>> &ring) : ring_(ring) {}

  SlotReservation<T> ReserveOrWaitFor(const size_t size, const std::chrono::milliseconds timeout) {
    if (size == 0 || size > ring_->payload_per_slot_ || size > ring_->capacity_) {
      return {};
    }

    for (size_t i = 0; i < slot_detail::kSpinWaitIterations; ++i) {
      if (auto reservation = Reserve(size)) {
        return reservation;
      }
      slot_detail::CpuRelax();
    }

    SlotReservation<T> reservation;
    if (!ring_->enable_notify_) {
      auto deadline = std::chrono::steady_clock::now() + timeout;
      slot_detail::Backoff backoff;
      while (!(reservation = Reserve(size))) {
        if (std::chrono::steady_clock::now() > deadline) {
          return SlotReservation<T>{};
        }
        backoff();
      }
      return reservation;
    }

    ring_->cons_notifier_.wait_for(timeout, [&] { return static_cast<bool>(reservation = Reserve(size)); });
    return reservation;
  }

  SlotReservation<T> ReserveOrWait(const size_t size) {
    if (size == 0 || size > ring_->payload_per_slot_ || size > ring_->capacity_) {
      return {};
    }

    if (size == 1) {
      const auto sequence = ring_->head_.fetch_add(1, std::memory_order_relaxed);
      auto &meta = ring_->meta_[ring_->idx(sequence)];
      auto &data = ring_->data_[ring_->idx(sequence)];
      const auto expected_turn = ring_->turn(sequence);
      slot_detail::Backoff backoff;
      while (meta.turn.load(std::memory_order_acquire) != expected_turn) {
        backoff();
      }
      last_reserved_sequence_ = sequence;
      return SlotReservation<T>{&data, 1, sequence};
    }

    for (size_t i = 0; i < slot_detail::kSpinWaitIterations; ++i) {
      if (auto reservation = Reserve(size)) {
        return reservation;
      }
      slot_detail::CpuRelax();
    }

    SlotReservation<T> reservation;
    if (!ring_->enable_notify_) {
      slot_detail::Backoff backoff;
      while (!(reservation = Reserve(size))) {
        backoff();
      }
      return reservation;
    }

    ring_->cons_notifier_.wait([&] { return static_cast<bool>(reservation = Reserve(size)); });
    return reservation;
  }

  SlotReservation<T> Reserve(const size_t size) {
    if (size == 0 || size > ring_->payload_per_slot_ || size > ring_->capacity_) return {};

    auto head = ring_->head_.load(std::memory_order_acquire);
    slot_detail::Backoff backoff;

    auto are_slots_ready = [&](uint32_t begin, size_t slots) {
      for (size_t i = 0; i < slots; ++i) {
        const auto sequence = begin + i;
        auto &slot_meta = ring_->meta_[ring_->idx(sequence)];
        const auto expected = ring_->turn(sequence);
        if (slot_meta.turn.load(std::memory_order_acquire) != expected) {
          return false;
        }
      }
      return true;
    };

    for (;;) {
      const auto idx = ring_->idx(head);
      const auto available_contiguous = ring_->capacity_ - idx;

      if (size <= available_contiguous) {
        if (are_slots_ready(head, size) && ring_->head_.compare_exchange_weak(head, head + size, std::memory_order_relaxed)) {
          last_reserved_sequence_ = head;
          auto &data = ring_->data_[idx];
          return SlotReservation<T>{&data, size, head, 0};
        }
      } else {
        if (ring_->enable_wrap_) {
          // BipBuffer-style wrap: discard the tail gap so the requested payload is contiguous at ring start.
          const auto pad = available_contiguous;
          const auto claim_size = pad + size;
          if (are_slots_ready(head, claim_size) && ring_->head_.compare_exchange_weak(head, head + claim_size, std::memory_order_relaxed)) {
            last_reserved_sequence_ = head;
            const auto payload_sequence = head + pad;
            auto &data = ring_->data_[ring_->idx(payload_sequence)];
            return SlotReservation<T>{&data, size, head, pad};
          }
        } else {
          const auto actual_size = available_contiguous;
          if (are_slots_ready(head, actual_size) && ring_->head_.compare_exchange_weak(head, head + actual_size, std::memory_order_relaxed)) {
            last_reserved_sequence_ = head;
            auto &data = ring_->data_[idx];
            return SlotReservation<T>{&data, actual_size, head, 0};
          }
        }
      }

      const auto prev_head = head;
      head = ring_->head_.load(std::memory_order_acquire);
      if (head == prev_head) {
        return {};
      }
      backoff();
    }
  }

  void Commit(SlotReservation<T> &reservation, const size_t real_size) {
    if (!reservation) return;
    assert(real_size <= reservation.capacity);
    const auto published_sequence = reservation.sequence;

    // Publish wrap padding as empty packets so consumers can advance tail through the discarded tail region.
    for (size_t i = 0; i < reservation.pad; ++i) {
      auto &meta = ring_->meta_[ring_->idx(reservation.sequence + i)];
      const auto turn = ring_->turn(reservation.sequence + i);
      meta.count = 0;
      meta.turn.store(turn + 1, std::memory_order_release);
    }

    const auto payload_base = reservation.sequence + reservation.pad;

    for (size_t i = 0; i < reservation.capacity; ++i) {
      auto &meta = ring_->meta_[ring_->idx(payload_base + i)];
      const auto turn = ring_->turn(payload_base + i);
      if (i < real_size) {
        meta.count = 1;
        meta.turn.store(turn + 1, std::memory_order_release);
      } else {
        meta.count = 0;
        meta.turn.store(turn + 1, std::memory_order_release);
      }
    }

    if (ring_->enable_notify_ && ring_->tail_.load(std::memory_order_acquire) == published_sequence) {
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

  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) const {
    (void)wait_time;
    if (ring_->enable_notify_) {
      ring_->prod_notifier_.notify_all();
      ring_->cons_notifier_.notify_all();
    }
  }

 private:
  std::shared_ptr<SlotMq<T>> ring_;
  uint32_t last_reserved_sequence_{0};
};

template <typename T>
class SlotConsumer {
 public:
  explicit SlotConsumer(const std::shared_ptr<SlotMq<T>> &ring) : ring_(ring) {}

  template <typename Condition>
  SlotDataPacket<T> ReadOrWait(const std::chrono::milliseconds timeout, Condition other_condition) {
    for (size_t i = 0; i < slot_detail::kSpinWaitIterations; ++i) {
      if (auto packet = Read()) {
        return packet;
      }
      if (other_condition()) {
        return SlotDataPacket<T>{};
      }
      slot_detail::CpuRelax();
    }

    SlotDataPacket<T> packet;
    if (!ring_->enable_notify_) {
      auto deadline = std::chrono::steady_clock::now() + timeout;
      slot_detail::Backoff backoff;
      while (!(packet = Read())) {
        if (other_condition()) {
          return SlotDataPacket<T>{};
        }
        if (std::chrono::steady_clock::now() > deadline) {
          return SlotDataPacket<T>{};
        }
        backoff();
      }
      return packet;
    }

    ring_->prod_notifier_.wait_for(timeout, [&] { return static_cast<bool>(packet = Read()) || other_condition(); });
    return packet;
  }

  SlotDataPacket<T> ReadOrWait(const std::chrono::milliseconds timeout) { return ReadOrWait(timeout, [] { return false; }); }

  template <typename Condition>
  SlotDataPacket<T> ReadOrWait(Condition other_condition) {
    for (size_t i = 0; i < slot_detail::kSpinWaitIterations; ++i) {
      if (auto packet = Read()) {
        return packet;
      }
      if (other_condition()) {
        return SlotDataPacket<T>{};
      }
      slot_detail::CpuRelax();
    }

    SlotDataPacket<T> packet;
    if (!ring_->enable_notify_) {
      slot_detail::Backoff backoff;
      while (!(packet = Read())) {
        if (other_condition()) {
          return SlotDataPacket<T>{};
        }
        backoff();
      }
      return packet;
    }

    ring_->prod_notifier_.wait([&] { return static_cast<bool>(packet = Read()) || other_condition(); });
    return packet;
  }

  SlotDataPacket<T> Read() {
    auto tail = ring_->tail_.load(std::memory_order_acquire);
    slot_detail::Backoff backoff;
    for (;;) {
      auto &meta = ring_->meta_[ring_->idx(tail)];
      const auto expected_turn = ring_->turn(tail) + 1;

      // Prevent False Sharing: load head to check if we can read safely beforehand
      auto head = ring_->head_.load(std::memory_order_acquire);
      if (tail >= head) {
        return SlotDataPacket<T>{};
      }

      if (meta.turn.load(std::memory_order_acquire) == expected_turn) {
        if (ring_->tail_.compare_exchange_weak(tail, tail + 1, std::memory_order_relaxed)) {
          size_t claimed = 1;
          auto claim_end = tail + 1;
          while (claimed < kMaxReadBatch) {
            const auto produced_head = ring_->head_.load(std::memory_order_acquire);
            const auto available = produced_head > claim_end ? static_cast<size_t>(produced_head - claim_end) : size_t{0};
            if (available == 0) {
              break;
            }

            const auto max_additional = std::min(kMaxReadBatch - claimed, available);
            size_t additional = 0;
            while (additional < max_additional) {
              const auto sequence = claim_end + additional;
              auto &next_meta = ring_->meta_[ring_->idx(sequence)];
              const auto next_turn = ring_->turn(sequence) + 1;
              if (next_meta.turn.load(std::memory_order_acquire) != next_turn) {
                break;
              }
              ++additional;
            }

            if (additional == 0) {
              break;
            }

            auto expected_tail = claim_end;
            const auto desired_tail = claim_end + additional;
            if (!ring_->tail_.compare_exchange_weak(expected_tail, desired_tail, std::memory_order_relaxed)) {
              break;
            }

            claimed += additional;
            claim_end = desired_tail;
          }

          return SlotDataPacket<T>{ring_.get(), tail, claimed};
        }
      } else {
        const auto prev_tail = tail;
        tail = ring_->tail_.load(std::memory_order_acquire);
        if (tail == prev_tail) {
          return SlotDataPacket<T>{};
        }
      }
      backoff();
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

  void Release(const SlotDataPacket<T> &packet) const {
    if (!packet.releasable_) return;
    for (size_t i = 0; i < packet.count_; ++i) {
      auto &meta = ring_->meta_[ring_->idx(packet.sequence_ + i)];
      meta.turn.store(ring_->turn(packet.sequence_ + i + ring_->capacity_) + 0, std::memory_order_release);
    }
    if (ring_->enable_notify_ && ring_->release_may_unblock_producer(packet.sequence_, packet.count_)) {
      ring_->cons_notifier_.notify_all();
    }
  }

 private:
  SlotDataPacket<T> ReadOne() {
    auto tail = ring_->tail_.load(std::memory_order_acquire);
    slot_detail::Backoff backoff;
    for (;;) {
      auto &meta = ring_->meta_[ring_->idx(tail)];
      const auto expected_turn = ring_->turn(tail) + 1;
      auto head = ring_->head_.load(std::memory_order_acquire);
      if (tail >= head) {
        return SlotDataPacket<T>{};
      }

      if (meta.turn.load(std::memory_order_acquire) == expected_turn) {
        if (ring_->tail_.compare_exchange_weak(tail, tail + 1, std::memory_order_relaxed)) {
          return SlotDataPacket<T>{ring_.get(), tail, 1};
        }
      } else {
        const auto prev_tail = tail;
        tail = ring_->tail_.load(std::memory_order_acquire);
        if (tail == prev_tail) {
          return SlotDataPacket<T>{};
        }
      }
      backoff();
    }
  }

  template <typename Condition>
  SlotDataPacket<T> ReadOneOrWait(const std::chrono::milliseconds timeout, Condition other_condition) {
    for (size_t i = 0; i < slot_detail::kSpinWaitIterations; ++i) {
      if (auto packet = ReadOne()) {
        return packet;
      }
      if (other_condition()) {
        return SlotDataPacket<T>{};
      }
      slot_detail::CpuRelax();
    }

    SlotDataPacket<T> packet;
    if (!ring_->enable_notify_) {
      auto deadline = std::chrono::steady_clock::now() + timeout;
      slot_detail::Backoff backoff;
      while (!(packet = ReadOne())) {
        if (other_condition()) {
          return SlotDataPacket<T>{};
        }
        if (std::chrono::steady_clock::now() > deadline) {
          return SlotDataPacket<T>{};
        }
        backoff();
      }
      return packet;
    }

    ring_->prod_notifier_.wait_for(timeout, [&] { return static_cast<bool>(packet = ReadOne()) || other_condition(); });
    return packet;
  }

  template <typename Condition>
  SlotDataPacket<T> ReadOneOrWait(Condition other_condition) {
    for (size_t i = 0; i < slot_detail::kSpinWaitIterations; ++i) {
      if (auto packet = ReadOne()) {
        return packet;
      }
      if (other_condition()) {
        return SlotDataPacket<T>{};
      }
      slot_detail::CpuRelax();
    }

    SlotDataPacket<T> packet;
    if (!ring_->enable_notify_) {
      slot_detail::Backoff backoff;
      while (!(packet = ReadOne())) {
        if (other_condition()) {
          return SlotDataPacket<T>{};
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
      Release(SlotDataPacket<T>{ring_.get(), pending_sequence_, 1});
      pending_chunk_ = queue::Packet<T>{};
      pending_index_ = 0;
      pending_sequence_ = 0;
      has_pending_chunk_ = false;
    }
    return true;
  }

  bool ConsumeClaimedPacket(T& value, SlotDataPacket<T>& packet) {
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

  static constexpr size_t kMaxReadBatch = 8;

  std::shared_ptr<SlotMq<T>> ring_;
  queue::Packet<T> pending_chunk_{};
  size_t pending_index_{0};
  uint32_t pending_sequence_{0};
  bool has_pending_chunk_{false};
};

}  // namespace mpmc
}  // namespace zeroring


#pragma once

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <thread>
#include <type_traits>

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

inline void RelaxOrYield(size_t &spin_count) {
  if (spin_count < 64) {
    ++spin_count;
    CpuRelax();
    return;
  }
  std::this_thread::yield();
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
  uint64_t sequence{0};

  explicit operator bool() const noexcept { return data != nullptr; }
};

template <typename T>
class SlotDataPacket {
  friend class SlotConsumer<T>;

 public:
  explicit SlotDataPacket(SlotMq<T> *ring = nullptr, const uint64_t sequence = 0, const size_t count = 0)
      : ring_(ring), sequence_(sequence), count_(count), releasable_(count > 0) {}

  explicit operator bool() const noexcept { return releasable_; }
  size_t remain() const { return current_ < count_ ? count_ - current_ : 0; }

  queue::Packet<T> next() {
    if (current_ < count_) {
      auto &slot = ring_->slots_[ring_->idx(sequence_ + current_)];
      ++current_;
      return queue::Packet<T>{slot.count, &slot.storage};
    }
    return queue::Packet<T>{0, nullptr};
  }

 private:
  SlotMq<T> *ring_{nullptr};
  uint64_t sequence_{0};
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
    explicit Private() = default;
  };

  struct alignas(slot_detail::kCacheLineSize) Slot {
    std::atomic<uint64_t> turn{0};
    uint32_t count{0};
    T storage{};
  };

 public:
  static_assert(std::is_trivially_copyable_v<T>, "zeroring::mpmc::SlotMq<T> requires trivially copyable T");

  explicit SlotMq(size_t num_elements, Private)
      : capacity_(queue::RoundUpPowOfTwo(static_cast<uint32_t>(num_elements < 2 ? 2 : num_elements))),
        mask_(capacity_ - 1),
        slots_(new Slot[capacity_]),
        head_(0),
        tail_(0) {}

  ~SlotMq() { delete[] slots_; }

  static std::shared_ptr<SlotMq> Create(size_t num_elements) {
    return std::make_shared<SlotMq<T>>(num_elements, Private());
  }

  using Producer = SlotProducer<T>;
  using Consumer = SlotConsumer<T>;
  using Reservation = SlotReservation<T>;
  using DataPacket = SlotDataPacket<T>;

  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) {
    (void)wait_time;
    prod_notifier_.notify_all();
    cons_notifier_.notify_all();
  }

  void Notify() {
    prod_notifier_.notify_all();
    cons_notifier_.notify_all();
  }

 private:
  size_t idx(const uint64_t sequence) const { return static_cast<size_t>(sequence) & mask_; }
  uint64_t turn(const uint64_t sequence) const { return sequence / capacity_; }

  const uint64_t capacity_;
  const size_t mask_;
  Slot *slots_;
  alignas(slot_detail::kCacheLineSize) std::atomic<uint64_t> head_;
  alignas(slot_detail::kCacheLineSize) std::atomic<uint64_t> tail_;
  LiteNotifier prod_notifier_;
  LiteNotifier cons_notifier_;
};

template <typename T>
class SlotProducer {
 public:
  explicit SlotProducer(const std::shared_ptr<SlotMq<T>> &ring) : ring_(ring) {}

  SlotReservation<T> ReserveOrWaitFor(const size_t size, const std::chrono::milliseconds timeout) {
    for (size_t i = 0; i < slot_detail::kSpinWaitIterations; ++i) {
      if (auto reservation = Reserve(size)) {
        return reservation;
      }
      slot_detail::CpuRelax();
    }

    SlotReservation<T> reservation;
    ring_->cons_notifier_.wait_for(timeout, [&] { return static_cast<bool>(reservation = Reserve(size)); });
    return reservation;
  }

  SlotReservation<T> ReserveOrWait(const size_t size) {
    if (size == 1) {
      const auto sequence = ring_->head_.fetch_add(1, std::memory_order_relaxed);
      auto &slot = ring_->slots_[ring_->idx(sequence)];
      const auto expected_turn = ring_->turn(sequence) * 2;
      size_t spin_count = 0;
      while (slot.turn.load(std::memory_order_acquire) != expected_turn) {
        slot_detail::RelaxOrYield(spin_count);
      }
      last_reserved_sequence_ = sequence;
      return SlotReservation<T>{&slot.storage, 1, sequence};
    }

    for (size_t i = 0; i < slot_detail::kSpinWaitIterations; ++i) {
      if (auto reservation = Reserve(size)) {
        return reservation;
      }
      slot_detail::CpuRelax();
    }

    SlotReservation<T> reservation;
    ring_->cons_notifier_.wait([&] { return static_cast<bool>(reservation = Reserve(size)); });
    return reservation;
  }

  SlotReservation<T> Reserve(const size_t size) {
    if (size != 1) return {};

    auto head = ring_->head_.load(std::memory_order_acquire);
    size_t spin_count = 0;
    for (;;) {
      auto &slot = ring_->slots_[ring_->idx(head)];
      const auto expected_turn = ring_->turn(head) * 2;
      if (slot.turn.load(std::memory_order_acquire) == expected_turn) {
        if (ring_->head_.compare_exchange_weak(head, head + 1, std::memory_order_relaxed)) {
          last_reserved_sequence_ = head;
          return SlotReservation<T>{&slot.storage, 1, head};
        }
      } else {
        const auto prev_head = head;
        head = ring_->head_.load(std::memory_order_acquire);
        if (head == prev_head) {
          return {};
        }
      }
      slot_detail::RelaxOrYield(spin_count);
    }
  }

  void Commit(SlotReservation<T> &reservation, const size_t real_size) {
    if (!reservation) return;
    assert(real_size <= 1);

    auto &slot = ring_->slots_[ring_->idx(reservation.sequence)];
    const auto turn = ring_->turn(reservation.sequence);
    slot.count = static_cast<uint32_t>(real_size);
    slot.turn.store(turn * 2 + 1, std::memory_order_release);
    ring_->prod_notifier_.notify_all();
    reservation = {};
  }

  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) const {
    (void)wait_time;
    ring_->prod_notifier_.notify_all();
    ring_->cons_notifier_.notify_all();
  }

 private:
  std::shared_ptr<SlotMq<T>> ring_;
  uint64_t last_reserved_sequence_{0};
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
    ring_->prod_notifier_.wait([&] { return static_cast<bool>(packet = Read()) || other_condition(); });
    return packet;
  }

  SlotDataPacket<T> Read() {
    auto tail = ring_->tail_.load(std::memory_order_acquire);
    size_t spin_count = 0;
    for (;;) {
      auto &slot = ring_->slots_[ring_->idx(tail)];
      const auto expected_turn = ring_->turn(tail) * 2 + 1;
      if (slot.turn.load(std::memory_order_acquire) == expected_turn) {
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
              auto &next_slot = ring_->slots_[ring_->idx(sequence)];
              const auto next_turn = ring_->turn(sequence) * 2 + 1;
              if (next_slot.turn.load(std::memory_order_acquire) != next_turn) {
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
      slot_detail::RelaxOrYield(spin_count);
    }
  }

  void Release(const SlotDataPacket<T> &packet) const {
    if (!packet.releasable_) return;
    for (size_t i = 0; i < packet.count_; ++i) {
      auto &slot = ring_->slots_[ring_->idx(packet.sequence_ + i)];
      slot.turn.store(ring_->turn(packet.sequence_ + i) * 2 + 2, std::memory_order_release);
    }
    ring_->cons_notifier_.notify_all();
  }

 private:
  static constexpr size_t kMaxReadBatch = 8;

  std::shared_ptr<SlotMq<T>> ring_;
};

}  // namespace mpmc
}  // namespace zeroring


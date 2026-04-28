#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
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
namespace varslot_detail {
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
      // Keep low-latency retry behavior for queue hot paths; sleeping 1ms causes visible p99 spikes.
      std::this_thread::yield();
    }
  }
};

}  // namespace varslot_detail

template <typename T = uint8_t>
class VarSlotProducer;
template <typename T = uint8_t>
class VarSlotConsumer;
template <typename T = uint8_t>
class VarSlotMq;
template <typename T = uint8_t>
class VarSlotDataPacket;

template <typename T>
struct VarSlotReservation {
  T *data{nullptr};
  size_t capacity{0};
  uint32_t sequence{0};
  uint32_t payload_offset{0};
  uint32_t pad{0};
  uint32_t claimed{0};

  explicit operator bool() const noexcept { return data != nullptr; }
};

template <typename T>
class VarSlotDataPacket {
  friend class VarSlotConsumer<T>;

 public:
  explicit VarSlotDataPacket(VarSlotMq<T> *ring = nullptr, const uint32_t sequence = 0, const size_t count = 0)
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

template <typename T>
class VarSlotMq : public std::enable_shared_from_this<VarSlotMq<T>> {
  friend class VarSlotProducer<T>;
  friend class VarSlotConsumer<T>;
  friend class VarSlotDataPacket<T>;

  struct Private {
    explicit Private(bool notify, bool wrap) : enable_notify(notify), enable_wrap(wrap) {}
    bool enable_notify;
    bool enable_wrap;
  };

  struct SlotMeta {
    std::atomic<uint32_t> turn{0};
    uint32_t payload_offset{0};
    uint32_t size{0};
    uint32_t pad{0};
    uint32_t claimed{0};
    std::atomic<uint8_t> released{0};
  };

 public:
  static_assert(std::is_trivially_copyable_v<T>, "zeroring::mpmc::VarSlotMq<T> requires trivially copyable T");
  static_assert(std::is_default_constructible_v<T>, "zeroring::mpmc::VarSlotMq<T> requires default constructible T");
  static constexpr uint32_t kMaxMetaCapacity = uint32_t{1} << 31;
  static constexpr uint32_t kMaxPayloadCapacity = uint32_t{1} << 31;

  explicit VarSlotMq(size_t meta_slots, size_t payload_slots, Private p)
      : meta_capacity_(queue::CheckedRoundUpPowOfTwo(meta_slots < 2 ? size_t{2} : meta_slots, kMaxMetaCapacity,
                                                     "zeroring::mpmc::VarSlotMq metadata capacity exceeds 32-bit index space")),
        payload_capacity_(queue::CheckedRoundUpPowOfTwo(payload_slots < 2 ? size_t{2} : payload_slots, kMaxPayloadCapacity,
                                                        "zeroring::mpmc::VarSlotMq payload capacity exceeds 32-bit index space")),
        meta_mask_(meta_capacity_ - 1),
        payload_mask_(payload_capacity_ - 1),
        meta_shift_(log2_capacity(meta_capacity_)),
        meta_(nullptr),
        payload_(nullptr),
        arena_(nullptr),
        prod_seq_(0),
        cons_seq_(0),
        release_seq_(0),
        payload_head_(0),
        payload_tail_(0),
        enable_notify_(p.enable_notify),
        enable_wrap_(p.enable_wrap) {
    const size_t alignment = std::max(alignof(T), alignof(SlotMeta));
    const size_t payload_bytes = queue::CheckedSizeMul(sizeof(T), payload_capacity_,
                                                       "zeroring::mpmc::VarSlotMq payload arena size overflows size_t");
    const size_t payload_aligned = round_up(payload_bytes, alignof(SlotMeta));
    const size_t meta_bytes = queue::CheckedSizeMul(sizeof(SlotMeta), meta_capacity_,
                                                    "zeroring::mpmc::VarSlotMq metadata arena size overflows size_t");
    const size_t total_bytes = queue::CheckedSizeAdd(payload_aligned, meta_bytes,
                                                     "zeroring::mpmc::VarSlotMq total arena size overflows size_t");

    arena_ = ::operator new(total_bytes, std::align_val_t(alignment));
    auto *base = static_cast<unsigned char *>(arena_);
    payload_ = reinterpret_cast<T *>(base);
    meta_ = reinterpret_cast<SlotMeta *>(base + payload_aligned);

    for (size_t i = 0; i < payload_capacity_; ++i) {
      new (&payload_[i]) T();
    }
    for (size_t i = 0; i < meta_capacity_; ++i) {
      new (&meta_[i]) SlotMeta();
      meta_[i].turn.store(0, std::memory_order_relaxed);
    }
  }

  ~VarSlotMq() {
    for (size_t i = 0; i < meta_capacity_; ++i) {
      meta_[i].~SlotMeta();
    }
    for (size_t i = 0; i < payload_capacity_; ++i) {
      payload_[i].~T();
    }
    ::operator delete(arena_, std::align_val_t(std::max(alignof(T), alignof(SlotMeta))));
  }

  static std::shared_ptr<VarSlotMq> Create(size_t num_slots, bool enable_notify = true, bool enable_wrap = true) {
    return std::make_shared<VarSlotMq<T>>(num_slots, num_slots, Private(enable_notify, enable_wrap));
  }

  static std::shared_ptr<VarSlotMq> CreateWithLayout(size_t meta_slots, size_t payload_slots, bool enable_notify = true,
                                                     bool enable_wrap = true) {
    return std::make_shared<VarSlotMq<T>>(meta_slots, payload_slots, Private(enable_notify, enable_wrap));
  }

  using Producer = VarSlotProducer<T>;
  using Consumer = VarSlotConsumer<T>;
  using Reservation = VarSlotReservation<T>;
  using DataPacket = VarSlotDataPacket<T>;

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

  static uint32_t log2_capacity(uint32_t capacity) {
    uint32_t shift = 0;
    while (capacity > 1) {
      capacity >>= 1;
      ++shift;
    }
    return shift;
  }

  size_t payload_idx(uint32_t sequence) const { return static_cast<size_t>(sequence) & payload_mask_; }
  size_t meta_slot_idx(uint32_t sequence) const {
    const size_t raw = static_cast<size_t>(sequence) & meta_mask_;
    return (meta_capacity_ - 1) - raw;
  }
  uint32_t meta_turn(uint32_t sequence) const { return sequence >> meta_shift_; }

  SlotMeta &meta_for(uint32_t sequence) { return meta_[meta_slot_idx(sequence)]; }
  const SlotMeta &meta_for(uint32_t sequence) const { return meta_[meta_slot_idx(sequence)]; }

  const uint32_t meta_capacity_;
  const uint32_t payload_capacity_;
  const size_t meta_mask_;
  const size_t payload_mask_;
  const uint32_t meta_shift_;

  SlotMeta *meta_;
  T *payload_;
  void *arena_;

  alignas(varslot_detail::kCacheLineSize) std::atomic<uint32_t> prod_seq_;
  alignas(varslot_detail::kCacheLineSize) std::atomic<uint32_t> cons_seq_;
  alignas(varslot_detail::kCacheLineSize) std::atomic<uint32_t> release_seq_;
  alignas(varslot_detail::kCacheLineSize) std::atomic<uint32_t> payload_head_;
  alignas(varslot_detail::kCacheLineSize) std::atomic<uint32_t> payload_tail_;

  LiteNotifier prod_notifier_;
  LiteNotifier cons_notifier_;

  const bool enable_notify_;
  const bool enable_wrap_;
};

template <typename T>
queue::Packet<T> VarSlotDataPacket<T>::next() {
  if (!ring_ || current_ >= count_) {
    return queue::Packet<T>{0, nullptr};
  }
  auto &meta = ring_->meta_for(sequence_ + current_);
  ++current_;
  return queue::Packet<T>{meta.size, &ring_->payload_[meta.payload_offset]};
}

template <typename T>
class VarSlotProducer {
 public:
  explicit VarSlotProducer(const std::shared_ptr<VarSlotMq<T>> &ring) : ring_(ring) {}

  VarSlotReservation<T> ReserveOrWait(const size_t size) {
    if (size == 0 || size > ring_->payload_capacity_) {
      return {};
    }

    // Fast spin: try Reserve() (lock-based, try-once) up to kSpinWaitIterations times.
    // The lock in Reserve() ensures prod_seq_ is claimed by exactly one producer at a time,
    // preventing the sequence-ownership race that the old fetch_add path introduced.
    for (size_t i = 0; i < varslot_detail::kSpinWaitIterations; ++i) {
      if (auto reservation = Reserve(size)) {
        return reservation;
      }
      varslot_detail::CpuRelax();
    }

    VarSlotReservation<T> reservation;
    if (!ring_->enable_notify_) {
      varslot_detail::Backoff backoff;
      while (!(reservation = Reserve(size))) {
        backoff();
      }
      return reservation;
    }

    ring_->cons_notifier_.wait([&] { return static_cast<bool>(reservation = Reserve(size)); });
    return reservation;
  }

  VarSlotReservation<T> ReserveOrWaitFor(const size_t size, const std::chrono::milliseconds timeout) {
    if (size == 0 || size > ring_->payload_capacity_) {
      return {};
    }

    for (size_t i = 0; i < varslot_detail::kSpinWaitIterations; ++i) {
      if (auto reservation = Reserve(size)) {
        return reservation;
      }
      varslot_detail::CpuRelax();
    }

    VarSlotReservation<T> reservation;
    if (!ring_->enable_notify_) {
      auto deadline = std::chrono::steady_clock::now() + timeout;
      varslot_detail::Backoff backoff;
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

  VarSlotReservation<T> Reserve(const size_t size) {
    if (size == 0 || size > ring_->payload_capacity_) {
      return {};
    }

    uint32_t sequence;
    for (;;) {
      sequence = ring_->prod_seq_.load(std::memory_order_acquire);
      auto &meta = ring_->meta_for(sequence);
      const auto expected_meta_turn = ring_->meta_turn(sequence) * 4 + 0;

      if (meta.turn.load(std::memory_order_acquire) != expected_meta_turn) {
        if (sequence != ring_->prod_seq_.load(std::memory_order_acquire)) {
          varslot_detail::CpuRelax();
          continue;
        }
        return {};
      }

      if (ring_->prod_seq_.compare_exchange_weak(sequence, sequence + 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
        break;
      }
      varslot_detail::CpuRelax();
    }

    auto &meta = ring_->meta_for(sequence);
    meta.turn.store(ring_->meta_turn(sequence) * 4 + 1, std::memory_order_release); // Mark RESERVED

    bool payload_claimed = false;
    uint32_t payload_offset = 0;
    uint32_t actual = 0;
    uint32_t pad = 0;
    uint32_t claimed = 0;

    for (int attempt = 0; attempt < 8; ++attempt) {
      auto payload_head = ring_->payload_head_.load(std::memory_order_acquire);
      auto payload_tail = ring_->payload_tail_.load(std::memory_order_acquire);
      const auto used = payload_head - payload_tail;
      if (used >= ring_->payload_capacity_) {
        break;
      }
      const auto free_space = ring_->payload_capacity_ - used;
      if (free_space == 0) {
        break;
      }

      const auto offset = static_cast<uint32_t>(ring_->payload_idx(payload_head));
      const auto to_end = ring_->payload_capacity_ - offset;

      uint32_t new_payload_head = payload_head;
      if (size <= to_end) {
        actual = static_cast<uint32_t>(std::min<uint32_t>(size, free_space));
        if (actual == 0) {
           varslot_detail::CpuRelax();
           continue;
        }
        claimed = actual;
        new_payload_head = payload_head + actual;
        payload_offset = offset;
      } else if (ring_->enable_wrap_) {
        pad = static_cast<uint32_t>(to_end);
        const auto claim = pad + size;
        if (claim > free_space) {
           varslot_detail::CpuRelax();
           continue;
        }
        actual = static_cast<uint32_t>(size);
        payload_offset = 0;
        claimed = static_cast<uint32_t>(claim);
        new_payload_head = payload_head + claim;
      } else {
        actual = static_cast<uint32_t>(std::min<uint32_t>(size, std::min<uint32_t>(to_end, free_space)));
        if (actual == 0) {
           varslot_detail::CpuRelax();
           continue;
        }
        claimed = actual;
        new_payload_head = payload_head + actual;
        payload_offset = offset;
      }

      if (ring_->payload_head_.compare_exchange_weak(payload_head, new_payload_head, std::memory_order_acq_rel, std::memory_order_acquire)) {
        payload_claimed = true;
        break;
      }
      varslot_detail::CpuRelax();
    }

    if (!payload_claimed) {
      meta.claimed = 0;
      meta.payload_offset = 0;
      meta.size = 0;
      meta.pad = 0;
      meta.turn.store(ring_->meta_turn(sequence) * 4 + 3, std::memory_order_release); // Mark CANCELLED
      return {};
    }

    return VarSlotReservation<T>{&ring_->payload_[payload_offset], actual, sequence, payload_offset, pad, claimed};
  }

  void Commit(VarSlotReservation<T> &reservation, const size_t real_size) {
    if (!reservation) {
      return;
    }
    assert(real_size <= reservation.capacity);
    const auto published_sequence = reservation.sequence;

    auto &meta = ring_->meta_for(reservation.sequence);
    meta.payload_offset = reservation.payload_offset;
    meta.size = static_cast<uint32_t>(real_size);
    meta.pad = reservation.pad;
    meta.claimed = reservation.claimed;
    meta.released.store(0, std::memory_order_relaxed);
    meta.turn.store(ring_->meta_turn(reservation.sequence) * 4 + 2, std::memory_order_release); // Mark PUBLISHED

    if (ring_->enable_notify_ && ring_->cons_seq_.load(std::memory_order_acquire) == published_sequence) {
      ring_->prod_notifier_.notify_all();
    }

    reservation = {};
  }

  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) const {
    (void)wait_time;
    if (ring_->enable_notify_) {
      ring_->prod_notifier_.notify_all();
      ring_->cons_notifier_.notify_all();
    }
  }

 private:
  std::shared_ptr<VarSlotMq<T>> ring_;
};

template <typename T>
class VarSlotConsumer {
 public:
  explicit VarSlotConsumer(const std::shared_ptr<VarSlotMq<T>> &ring) : ring_(ring) {}

  template <typename Condition>
  VarSlotDataPacket<T> ReadOrWait(const std::chrono::milliseconds timeout, Condition other_condition) {
    for (size_t i = 0; i < varslot_detail::kSpinWaitIterations; ++i) {
      if (auto packet = Read()) {
        return packet;
      }
      if (other_condition()) {
        return VarSlotDataPacket<T>{};
      }
      varslot_detail::CpuRelax();
    }

    VarSlotDataPacket<T> packet;
    if (!ring_->enable_notify_) {
      auto deadline = std::chrono::steady_clock::now() + timeout;
      varslot_detail::Backoff backoff;
      while (!(packet = Read())) {
        if (other_condition()) {
          return VarSlotDataPacket<T>{};
        }
        if (std::chrono::steady_clock::now() > deadline) {
          return VarSlotDataPacket<T>{};
        }
        backoff();
      }
      return packet;
    }

    ring_->prod_notifier_.wait_for(timeout, [&] { return static_cast<bool>(packet = Read()) || other_condition(); });
    return packet;
  }

  VarSlotDataPacket<T> ReadOrWait(const std::chrono::milliseconds timeout) { return ReadOrWait(timeout, [] { return false; }); }

  template <typename Condition>
  VarSlotDataPacket<T> ReadOrWait(Condition other_condition) {
    for (size_t i = 0; i < varslot_detail::kSpinWaitIterations; ++i) {
      if (auto packet = Read()) {
        return packet;
      }
      if (other_condition()) {
        return VarSlotDataPacket<T>{};
      }
      varslot_detail::CpuRelax();
    }

    VarSlotDataPacket<T> packet;
    if (!ring_->enable_notify_) {
      varslot_detail::Backoff backoff;
      while (!(packet = Read())) {
        if (other_condition()) {
          return VarSlotDataPacket<T>{};
        }
        backoff();
      }
      return packet;
    }

    ring_->prod_notifier_.wait([&] { return static_cast<bool>(packet = Read()) || other_condition(); });
    return packet;
  }

  VarSlotDataPacket<T> Read() {
    auto sequence = ring_->cons_seq_.load(std::memory_order_acquire);
    for (;;) {
      auto &meta = ring_->meta_for(sequence);
      const auto curr_turn = meta.turn.load(std::memory_order_acquire);
      const auto expected_pub = ring_->meta_turn(sequence) * 4 + 2;
      const auto expected_can = ring_->meta_turn(sequence) * 4 + 3;

      if (curr_turn == expected_pub) {
        if (ring_->cons_seq_.compare_exchange_weak(sequence, sequence + 1, std::memory_order_relaxed)) {
          return VarSlotDataPacket<T>{ring_.get(), sequence, 1};
        }
        varslot_detail::CpuRelax();
      } else if (curr_turn == expected_can) {
        if (ring_->cons_seq_.compare_exchange_weak(sequence, sequence + 1, std::memory_order_relaxed)) {
          meta.released.store(1, std::memory_order_release);
          AdvanceRelease(ring_.get());
          sequence++;
        } else {
          varslot_detail::CpuRelax();
        }
      } else {
        return VarSlotDataPacket<T>{};
      }
    }
  }

  static void AdvanceRelease(VarSlotMq<T> *ring) {
    for (;;) {
      auto sequence = ring->release_seq_.load(std::memory_order_acquire);
      auto &meta = ring->meta_for(sequence);
      if (meta.released.load(std::memory_order_acquire) == 0) {
        return;
      }

      if (!ring->release_seq_.compare_exchange_strong(sequence, sequence + 1, std::memory_order_acq_rel,
                                                    std::memory_order_acquire)) {
        return;
      }

      ring->payload_tail_.fetch_add(meta.claimed, std::memory_order_release);
      meta.released.store(0, std::memory_order_relaxed);
      meta.turn.store(ring->meta_turn(sequence + ring->meta_capacity_) * 4 + 0, std::memory_order_release);
    }
  }

  void Release(const VarSlotDataPacket<T> &packet) const {
    if (!packet.releasable_) {
      return;
    }

    for (size_t i = 0; i < packet.count_; ++i) {
      auto &meta = ring_->meta_for(packet.sequence_ + i);
      meta.released.store(1, std::memory_order_release);
    }
    AdvanceRelease(ring_.get());

    if (ring_->enable_notify_) {
      ring_->cons_notifier_.notify_all();
    }
  }

 private:
  std::shared_ptr<VarSlotMq<T>> ring_;
};

}  // namespace mpmc
}  // namespace zeroring


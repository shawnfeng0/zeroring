#pragma once

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <memory>
#include <new>
#include <thread>
#include <type_traits>

#include "lite_notifier.h"
#include "power_of_two.h"

// The basic principle of circular queue implementation:
// A - B is the position of A relative to B

// Diagram example:
// 0--_____________0--_____________
//    ^in    ^new

// Explain:
// 0: The starting position of each range
// -: Positions already occupied by other producers
// _: Positions not occupied by producers

// Experience in lock-free queue design:
// 1. When using yield() and loop calls like the disruptor, when the number of competing threads exceeds the number of
// CPUs , using yield() may not necessarily schedule to the target thread, and there will be a serious performance
// degradation , even worse than the traditional locking method.The use of yield() should be minimized.
// 2. Using cache lines to fill the frequently used write_index and read_index variables can indeed increase performance
// by about 15 %.

namespace zeroring {
namespace mpmc {

namespace detail {
#if defined(__APPLE__) && defined(__aarch64__)
inline constexpr size_t kConcurrentCacheLineSize = 128;
#elif defined(__cpp_lib_hardware_interference_size) && (__cpp_lib_hardware_interference_size >= 201703L)
inline constexpr size_t kConcurrentCacheLineSize = std::hardware_destructive_interference_size;
#else
inline constexpr size_t kConcurrentCacheLineSize = 64;
#endif
static_assert(kConcurrentCacheLineSize >= 64, "cacheline size fallback must remain >= 64 bytes");

inline void CpuRelax() {
#if defined(__aarch64__) || defined(__arm__)
  __asm__ __volatile__("yield" ::: "memory");
#elif defined(__x86_64__) || defined(__i386__)
  __asm__ __volatile__("pause" ::: "memory");
#else
  std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

inline void RelaxOrYield(size_t& spin_count) {
  if (spin_count < 64) {
    ++spin_count;
    CpuRelax();
    return;
  }

  std::this_thread::yield();
}
}  // namespace detail

// We no longer need inline unsigned align8, MPMC uses reservation and descriptors directly.

template <typename T = uint8_t>
class Producer;
template <typename T = uint8_t>
class Consumer;
template <typename T = uint8_t>
class PacketGroup;
template <typename T = uint8_t>
class DataPacket;

template <typename T>
struct Reservation;

template <typename T>
struct Reservation {
  T* data{nullptr};
  size_t capacity{0};

  // Internal metadata for commit path.
  uint32_t reserved_bytes{0};
  uint32_t desc_index{0};

  explicit operator bool() const noexcept { return data != nullptr; }
};

union alignas(16) ProdState {
  struct {
    uint32_t byte_head;
    uint32_t desc_head;
  };
  uint64_t state;

  ProdState(uint64_t s = 0) : state(s) {}
  ProdState(uint32_t b, uint32_t d) : byte_head(b), desc_head(d) {}
};

struct Descriptor {
  std::atomic<uint32_t> seq{0};  // free -> ready -> next-turn free
  uint32_t base_index{0};        // absolute byte position in the data ring
  uint32_t payload_size{0};      // committed real size
  uint32_t span{0};              // align_to(reserved_bytes)
};

template <typename T>
class Mq : public std::enable_shared_from_this<Mq<T>> {
  friend class Producer<T>;
  friend class Consumer<T>;
  friend class PacketGroup<T>;

  struct alignas(detail::kConcurrentCacheLineSize) ConsumerStateBlock {
    std::atomic<uint32_t> tail{0};
  };

  struct alignas(detail::kConcurrentCacheLineSize) ProducerStateBlock {
    std::atomic<uint64_t> state{0};
  };

  struct alignas(detail::kConcurrentCacheLineSize) DescriptorStateBlock {
    std::atomic<uint64_t> head{0};
    std::atomic<uint64_t> tail{0};
  };

  struct Private {
    explicit Private() = default;
  };

 public:
  static_assert(std::is_trivially_copyable_v<T>, "zeroring::mpmc::Mq<T> requires trivially copyable T");
  static constexpr size_t cacheline_size = detail::kConcurrentCacheLineSize;

  explicit Mq(size_t num_elements, Private)
      : consumer_state_(),
        producer_state_(),
        descriptor_state_() {
    if (num_elements < 2) num_elements = 2;

    const auto total_bytes = static_cast<uint32_t>(num_elements * sizeof(T));
    const auto capacity_bytes = queue::RoundUpPowOfTwo(total_bytes);

    mask_ = capacity_bytes - 1;
    data_ = new uint8_t[capacity_bytes]{0};

    // descriptor ring: worst-case one descriptor per minimum-sized packet
    desc_size_ = queue::RoundUpPowOfTwo(capacity_bytes / sizeof(T));
    if (desc_size_ < 2) desc_size_ = 2;
    desc_mask_ = desc_size_ - 1;
    descriptors_ = new Descriptor[desc_size_];
    for (size_t i = 0; i < desc_size_; i++) {
      descriptors_[i].seq.store(0, std::memory_order_relaxed);
    }
  }
  ~Mq() {
    delete[] data_;
    delete[] descriptors_;
  }

  // Everyone else has to use this factory function
  static std::shared_ptr<Mq> Create(size_t num_elements) { return std::make_shared<Mq<T>>(num_elements, Private()); }
  using Producer = mpmc::Producer<T>;
  using Consumer = mpmc::Consumer<T>;
  using Reservation = mpmc::Reservation<T>;

  /**
   * Ensure that all currently written data has been read and processed
   * @param wait_time The maximum waiting time
   */
  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) {
    prod_notifier_.notify_all();
    const auto pstate = ProdState(producer_state_.state.load());
    cons_notifier_.wait_for(wait_time,
                            [&]() { return queue::IsPassed(pstate.byte_head, consumer_state_.tail.load()); });
  }

  /**
   * Notify all waiting threads, so that they can check the status of the queue
   */
  void Notify() {
    prod_notifier_.notify_all();
    cons_notifier_.notify_all();
  }

  static constexpr uint32_t align_to(uint32_t size) {
    return (size + alignof(T) - 1) & ~(alignof(T) - 1);
  }

  static constexpr uint32_t descriptor_seq_stride(const size_t desc_size) {
    return static_cast<uint32_t>(desc_size * 2);
  }

  static constexpr uint32_t descriptor_free_seq(const uint64_t abs_desc_index, const size_t desc_size) {
    return static_cast<uint32_t>((abs_desc_index / desc_size) * descriptor_seq_stride(desc_size));
  }

  static constexpr uint32_t descriptor_ready_seq(const uint64_t abs_desc_index, const size_t desc_size) {
    return descriptor_free_seq(abs_desc_index, desc_size) + 1;
  }

  static constexpr uint32_t descriptor_next_turn_free_seq(const uint64_t abs_desc_index, const size_t desc_size) {
    return descriptor_free_seq(abs_desc_index + desc_size, desc_size);
  }

 private:
  size_t size() const { return mask_ + 1; }

  size_t mask() const { return mask_; }

  size_t next_buffer(const size_t index) const { return (index & ~mask()) + size(); }

  // Accessors for internal friend classes (do not use from user code)
  Descriptor* descriptor_ptr() const { return descriptors_; }
  size_t descriptor_mask() const { return desc_mask_; }
  uint8_t* buffer_data() const { return data_; }
  size_t buffer_mask() const { return mask_; }

  uint8_t* data_;  // the buffer holding the data
  size_t mask_;

  ConsumerStateBlock consumer_state_;
  ProducerStateBlock producer_state_;
  LiteNotifier prod_notifier_;
  LiteNotifier cons_notifier_;

  // Descriptor ring (lock-free metadata for MPMC consumer claims)
  Descriptor* descriptors_{nullptr};
  size_t desc_size_{0};
  size_t desc_mask_{0};
  DescriptorStateBlock descriptor_state_;
};

template <typename T>
class Producer {
 public:
  explicit Producer(const std::shared_ptr<Mq<T>>& ring) : ring_(ring) {}
  ~Producer() = default;

  /**
   * Reserve space of size, automatically retry until timeout
   * @param size size of space to reserve
   * @param timeout The maximum waiting time if there is insufficient space in the queue
   * @return data pointer if successful, otherwise nullptr
   */
  Reservation<T> ReserveOrWaitFor(const size_t size, const std::chrono::milliseconds timeout) {
    Reservation<T> reservation;
    ring_->cons_notifier_.wait_for(timeout, [&] { return static_cast<bool>(reservation = Reserve(size)); });
    return reservation;
  }

  Reservation<T> ReserveOrWait(const size_t size) {
    Reservation<T> reservation;
    ring_->cons_notifier_.wait([&] { return static_cast<bool>(reservation = Reserve(size)); });
    return reservation;
  }

  /**
   * Try to reserve space of size
   * @param size size of space to reserve
   * @return data pointer if successful, otherwise nullptr
   */
  Reservation<T> Reserve(const size_t size) {
    const auto reserved_bytes = static_cast<uint32_t>(size * sizeof(T));
    const auto packet_size = Mq<T>::align_to(reserved_bytes);
    uint8_t* pending_packet_ = nullptr;
    uint32_t pending_base = 0;  // actual absolute base index for this packet slot
    uint32_t claimed_desc_idx = 0;

    auto pstate_val = ring_->producer_state_.state.load(std::memory_order_relaxed);
    ProdState pstate(pstate_val);
    auto cons_tail = ring_->consumer_state_.tail.load(std::memory_order_acquire);
    size_t cas_spin_count = 0;
    do {
      const auto desc_idx = pstate.desc_head & ring_->desc_mask_;
      auto* desc = &ring_->descriptors_[desc_idx];
      const auto expected_seq = Mq<T>::descriptor_free_seq(pstate.desc_head, ring_->desc_size_);
      if (desc->seq.load(std::memory_order_acquire) != expected_seq) {
        const auto prev_state = pstate_val;
        pstate_val = ring_->producer_state_.state.load(std::memory_order_acquire);
        if (pstate_val == prev_state) {
          return {};
        }
        pstate = ProdState(pstate_val);
        detail::RelaxOrYield(cas_spin_count);
        continue;
      }

      packet_next_ = pstate.byte_head + packet_size;

      // Not enough space
      if (packet_next_ - cons_tail > ring_->size()) {
        cons_tail = ring_->consumer_state_.tail.load(std::memory_order_acquire);
        if (packet_next_ - cons_tail <= ring_->size()) {
          continue;
        }
        return {};
      }

      const auto relate_pos = packet_next_ & ring_->mask();
      // Both new position and write_index are in the same range
      // 0--_____________________________0--_____________________________
      //    ^in               ^new
      // OR
      // 0--_____________________________0--_____________________________
      //    ^in                          ^new
      if (relate_pos >= packet_size || relate_pos == 0) {
        ProdState next_state(packet_next_, pstate.desc_head + 1);
        if (!ring_->producer_state_.state.compare_exchange_weak(pstate_val, next_state.state,
                                                                std::memory_order_relaxed)) {
          pstate = ProdState(pstate_val);
          detail::RelaxOrYield(cas_spin_count);
          if ((cas_spin_count & 0x7u) == 0) {
            cons_tail = ring_->consumer_state_.tail.load(std::memory_order_acquire);
          }
          continue;
        }

        pending_packet_ = &ring_->data_[pstate.byte_head & ring_->mask()];
        pending_base = static_cast<uint32_t>(pstate.byte_head);
        claimed_desc_idx = pstate.desc_head;
        break;
      }

      if ((cons_tail & ring_->mask()) >= packet_size) {
        // new_pos is in the next block
        // 0__________------------------___0__________------------------___
        //            ^out              ^in
        // packet wraps to the beginning of the buffer; compute next_buffer BEFORE CAS
        // changes packet_head_.
        const auto wrap_base = ring_->next_buffer(pstate.byte_head);
        packet_next_ = wrap_base + packet_size;
        ProdState next_state(packet_next_, pstate.desc_head + 1);
        if (!ring_->producer_state_.state.compare_exchange_weak(pstate_val, next_state.state,
                                                                std::memory_order_relaxed)) {
          pstate = ProdState(pstate_val);
          detail::RelaxOrYield(cas_spin_count);
          if ((cas_spin_count & 0x7u) == 0) {
            cons_tail = ring_->consumer_state_.tail.load(std::memory_order_acquire);
          }
          continue;
        }

        pending_packet_ = &ring_->data_[0];
        // The actual absolute base is wrap_base (maps to buffer position 0).
        pending_base = static_cast<uint32_t>(wrap_base);
        claimed_desc_idx = pstate.desc_head;
        break;
      }
      // Neither the end of the current range nor the head of the next range is enough
      return {};
    } while (true);

    auto* desc = &ring_->descriptors_[claimed_desc_idx & ring_->desc_mask_];

    desc->base_index = pending_base;
    desc->span = static_cast<uint32_t>(packet_size);
    desc->payload_size = 0;  // filled in Commit

    return Reservation<T>{reinterpret_cast<T*>(pending_packet_), size, reserved_bytes, claimed_desc_idx};
  }

  /**
   * Commits the data to the buffer, so that it can be read out.
   */
  void Commit(Reservation<T>& reservation, const size_t real_size) {
    if (!reservation) return;
    assert(real_size <= reservation.capacity);

    const auto real_bytes = static_cast<uint32_t>(real_size * sizeof(T));
    assert(real_bytes <= reservation.reserved_bytes);

    // Publish the descriptor
    const auto full_desc_index = reservation.desc_index;
    auto* desc = &ring_->descriptors_[full_desc_index & ring_->desc_mask_];
    desc->payload_size = real_bytes;
    desc->seq.store(Mq<T>::descriptor_ready_seq(full_desc_index, ring_->desc_size_), std::memory_order_release);

    // prod_tail cannot be modified here:
    // 1. If you wait for prod_tail to update to the current position, there will be a lot of performance loss
    // 2. If you don't wait for prod_tail, just do a check and mark? It doesn't work either. Because it is a wait-free
    // process, in a highly competitive scenario, the queue may have been updated once, and the data is unreliable.
    ring_->prod_notifier_.notify_all();
    reservation = {};
  }

  /**
   * Ensure that all currently written data has been read and processed
   * @param wait_time The maximum waiting time
   */
  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) const {
    ring_->cons_notifier_.wait_for(wait_time,
                                   [&]() { return queue::IsPassed(packet_next_, ring_->consumer_state_.tail.load()); });
  }

 private:
  std::shared_ptr<Mq<T>> ring_;
  uint32_t packet_next_{0};
};

// PacketGroup definition (must be after Mq for complete type)
template <typename T>
class PacketGroup {
 public:
  PacketGroup() = default;

  // New descriptor-based constructor
  PacketGroup(Mq<T>* ring, uint64_t desc_start, size_t count, size_t raw_size)
      : ring_(ring), desc_start_(desc_start), count_(count), current_(0), raw_size_(raw_size) {}

  explicit operator bool() const noexcept { return remain() > 0; }
  size_t remain() const { return count_ - current_; }

  queue::Packet<T> next() {
    if (!remain()) return queue::Packet<T>{};

    const auto idx = (desc_start_ + current_) & ring_->descriptor_mask();
    const auto* desc = &ring_->descriptor_ptr()[idx];
    auto* payload = reinterpret_cast<T*>(&ring_->buffer_data()[desc->base_index & ring_->buffer_mask()]);
    current_++;
    return queue::Packet<T>{desc->payload_size / sizeof(T), payload};
  }

  size_t raw_size() const { return raw_size_; }

  // Internal accessors for Consumer::Release
  uint64_t desc_start() const { return desc_start_; }
  size_t packet_count() const { return count_; }

 private:
  Mq<T>* ring_{nullptr};
  uint64_t desc_start_{0};
  size_t count_{0};
  size_t current_{0};
  size_t raw_size_{0};
};

// DataPacket definition (must be after PacketGroup)
template <typename T>
class DataPacket {
  friend class Consumer<T>;

 public:
  explicit DataPacket(const PacketGroup<T>& group0 = PacketGroup<T>{}, const PacketGroup<T>& group1 = PacketGroup<T>{})
      : group0_(group0), group1_(group1) {}

  explicit operator bool() const noexcept { return remain() > 0; }
  size_t remain() const { return group0_.remain() + group1_.remain(); }

  queue::Packet<T> next() {
    if (group0_.remain()) return group0_.next();
    if (group1_.remain()) return group1_.next();
    return queue::Packet<T>{0, nullptr};
  }

 private:
  PacketGroup<T> group0_;
  PacketGroup<T> group1_;
};

template <typename T>
class Consumer {
 public:
  explicit Consumer(const std::shared_ptr<Mq<T>>& ring) : ring_(ring) {}

  ~Consumer() = default;

  /**
   * Gets a pointer to the contiguous block in the buffer, and returns the size of that block. automatically retry until
   * timeout
   * @param timeout The maximum waiting time
   * @param other_condition Other wake-up conditions
   * @return pointer to the contiguous block
   */
  template <typename Condition>
  DataPacket<T> ReadOrWait(const std::chrono::milliseconds timeout, Condition other_condition) {
    DataPacket<T> ptr;
    ring_->prod_notifier_.wait_for(timeout, [&] { return (ptr = Read()).remain() > 0 || other_condition(); });
    return ptr;
  }
  DataPacket<T> ReadOrWait(const std::chrono::milliseconds timeout) {
    return ReadOrWait(timeout, [] { return false; });
  }
  template <typename Condition>
  DataPacket<T> ReadOrWait(Condition other_condition) {
    DataPacket<T> ptr;
    ring_->prod_notifier_.wait([&] { return (ptr = Read()).remain() > 0 || other_condition(); });
    return ptr;
  }

  /**
   * Gets a pointer to the contiguous block in the buffer, and returns the size of that block.
   * @return pointer to the contiguous block
   */
  DataPacket<T> Read() {
    auto claimed = size_t{0};
    desc_head_ = ring_->descriptor_state_.head.load(std::memory_order_relaxed);
    do {
      desc_head_prev_ = desc_head_;
      if (!IsDescriptorReady(ring_.get(), desc_head_prev_)) {
        return DataPacket<T>{};
      }

      // MPMC: first claim a single ready descriptor, then greedily extend the claim.
      desc_head_next_ = desc_head_prev_ + 1;
      if (!ring_->descriptor_state_.head.compare_exchange_weak(desc_head_, desc_head_next_,
                                                               std::memory_order_relaxed)) {
        continue;
      }

      claimed = 1;
      auto claim_end = desc_head_next_;
      while (claimed < kMaxDescriptorReadBatch) {
        const auto additional = ScanReadyCount(ring_.get(), claim_end, kMaxDescriptorReadBatch - claimed);
        if (additional == 0) {
          break;
        }

        auto expected = claim_end;
        const auto desired = claim_end + additional;
        if (!ring_->descriptor_state_.head.compare_exchange_weak(expected, desired, std::memory_order_relaxed)) {
          break;
        }

        claimed += additional;
        claim_end = desired;
      }

      return BuildDataPacket(ring_.get(), desc_head_prev_, claimed);
    } while (true);
  }

  /**
   * Releases data from the buffer, so that more data can be written in.
   */
  void Release(const DataPacket<T>& data) const {
    // Compute total descriptor count and byte range
    uint64_t total_desc = 0;
    for (auto& group : {data.group0_, data.group1_}) {
      if (!group.raw_size()) continue;
      total_desc += group.packet_count();
    }

    if (total_desc == 0) return;


    // Release descriptors and advance tails strictly in claim order.
    const auto desc_prev = data.group0_.desc_start();
    const auto desc_next = desc_prev + total_desc;
    const auto* last_desc = &ring_->descriptor_ptr()[(desc_next - 1) & ring_->descriptor_mask()];
    const uint32_t byte_end = last_desc->base_index + last_desc->span;

    size_t spin_count = 0;
    while (ring_->descriptor_state_.tail.load(std::memory_order_acquire) != desc_prev) {
      detail::RelaxOrYield(spin_count);
    }

    for (auto i = desc_prev; i < desc_next; i++) {
      const auto idx = i & ring_->descriptor_mask();
      auto* desc = &ring_->descriptor_ptr()[idx];
      desc->seq.store(Mq<T>::descriptor_next_turn_free_seq(i, ring_->desc_size_), std::memory_order_release);
    }

    ring_->consumer_state_.tail.store(byte_end, std::memory_order_release);
    ring_->descriptor_state_.tail.store(desc_next, std::memory_order_release);
    ring_->cons_notifier_.notify_all();
  }

 private:
  static constexpr size_t kMaxDescriptorReadBatch = 1024;

  static size_t ScanContiguousExpectedSeq(const Descriptor* descriptors, size_t limit, const uint32_t expected_seq) {
    size_t ready = 0;

    while (ready + 4 <= limit) {
#if defined(__clang__) || defined(__GNUC__)
      if (ready + 8 < limit) {
        __builtin_prefetch(descriptors + ready + 8, 0, 1);
      }
#endif

      const auto seq0 = descriptors[ready + 0].seq.load(std::memory_order_acquire);
      if (seq0 != expected_seq) return ready;
      const auto seq1 = descriptors[ready + 1].seq.load(std::memory_order_acquire);
      if (seq1 != expected_seq) return ready + 1;
      const auto seq2 = descriptors[ready + 2].seq.load(std::memory_order_acquire);
      if (seq2 != expected_seq) return ready + 2;
      const auto seq3 = descriptors[ready + 3].seq.load(std::memory_order_acquire);
      if (seq3 != expected_seq) return ready + 3;

      ready += 4;
    }

    while (ready < limit && descriptors[ready].seq.load(std::memory_order_acquire) == expected_seq) {
      ready++;
    }

    return ready;
  }

  static bool IsDescriptorReady(Mq<T>* ring, const uint64_t desc_index) {
    const auto idx = static_cast<size_t>(desc_index & ring->descriptor_mask());
    const auto expected_seq = Mq<T>::descriptor_ready_seq(desc_index, ring->desc_size_);
    return ring->descriptor_ptr()[idx].seq.load(std::memory_order_acquire) == expected_seq;
  }

  static size_t ScanReadyCount(Mq<T>* ring, uint64_t desc_start, const size_t limit) {
    size_t ready = 0;
    auto idx = desc_start;

    while (ready < limit) {
      const auto desc_idx = static_cast<size_t>(idx & ring->descriptor_mask());
      const auto remaining = limit - ready;
      const auto contiguous = ring->desc_size_ - desc_idx;
      const auto span = contiguous < remaining ? contiguous : remaining;
      const auto expected_seq = Mq<T>::descriptor_ready_seq(idx, ring->desc_size_);
      const auto contiguous_ready = ScanContiguousExpectedSeq(ring->descriptor_ptr() + desc_idx, span, expected_seq);

      ready += contiguous_ready;
      if (contiguous_ready != span) {
        break;
      }

      idx += contiguous_ready;
    }

    return ready;
  }


  static DataPacket<T> BuildDataPacket(Mq<T>* ring, uint64_t desc_start, size_t count) {
    if (count == 0) return DataPacket<T>{};

    const auto* first = &ring->descriptor_ptr()[desc_start & ring->descriptor_mask()];
    const auto* last = &ring->descriptor_ptr()[(desc_start + count - 1) & ring->descriptor_mask()];

    const uint32_t start_pos = first->base_index;
    const uint32_t end_pos = last->base_index + last->span;

    const uint32_t start_block = start_pos & ~ring->buffer_mask();
    const uint32_t end_block = (end_pos - 1) & ~ring->buffer_mask();

    if (start_block == end_block) {
      // Single contiguous block in the byte ring
      size_t total_size = end_pos - start_pos;
      return DataPacket<T>{PacketGroup<T>(ring, desc_start, count, total_size)};
    }

    // Crosses wrap-around: split into two PacketGroups
    const uint32_t boundary = ring->next_buffer(start_pos);
    size_t split = 0;
    for (size_t i = 0; i < count; i++) {
      const auto* desc = &ring->descriptor_ptr()[(desc_start + i) & ring->descriptor_mask()];
      if (desc->base_index >= boundary) {
        split = i;
        break;
      }
    }

    // Group 0: before wrap
    size_t size0 = boundary - start_pos;

    // Group 1: after wrap
    size_t size1 = end_pos - boundary;

    return DataPacket<T>{PacketGroup<T>(ring, desc_start, split, size0),
                         PacketGroup<T>(ring, desc_start + split, count - split, size1)};
  }

  uint64_t desc_head_next_ = 0;
  uint64_t desc_head_prev_ = 0;
  uint64_t desc_head_ = 0;
  std::shared_ptr<Mq<T>> ring_;
};
}  // namespace mpmc
}  // namespace zeroring

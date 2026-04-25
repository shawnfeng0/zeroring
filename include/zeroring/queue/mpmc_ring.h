#pragma once

#include <atomic>
#include <cassert>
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

template <typename T>
inline constexpr size_t storage_alignment_v = alignof(T) > 8 ? alignof(T) : 8;

template <typename T>
inline uint32_t align_storage(const uint32_t size) {
  constexpr auto kAlignment = static_cast<uint32_t>(storage_alignment_v<T>);
  return (size + kAlignment - 1) & ~(kAlignment - 1);
}

template <typename T = uint8_t>
class Producer;
template <typename T = uint8_t>
class Consumer;
template <typename T = uint8_t>
class PacketGroup;
template <typename T = uint8_t>
class DataPacket;
template <typename T = uint8_t>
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

template <typename T>
struct alignas(storage_alignment_v<T>) Header {
  static constexpr size_t kFlagMask = 1U << 31;
  static constexpr size_t kSizeMask = kFlagMask - 1;

  void set_size(const uint32_t size, const std::memory_order m) { data_size.store(size, m); }
  uint32_t size(const std::memory_order m) const { return data_size.load(m) & kSizeMask; }

  void mark_discarded(const std::memory_order m) { data_size.fetch_or(kFlagMask, m); }
  bool discarded(const std::memory_order m) const { return data_size.load(m) & kFlagMask; }
  bool valid(const std::memory_order m) const { return data_size.load(m) != 0; }

  std::atomic_uint32_t reserved_bytes{0};
  uint64_t desc_index{0};  // full descriptor index (turn * desc_size + slot)

 private:
  std::atomic_uint32_t data_size{0};

 public:
  alignas(T) uint8_t data[0];
};

template <typename T>
union HeaderPtr {
  explicit HeaderPtr(void* ptr = nullptr) : ptr_(static_cast<uint8_t*>(ptr)) {}

  HeaderPtr& operator=(uint8_t* ptr) {
    ptr_ = ptr;
    return *this;
  }

  explicit operator bool() const noexcept { return ptr_ != nullptr; }
  auto operator->() const -> Header<T>* { return header; }
  auto get() const -> uint8_t* { return this->ptr_; }
  HeaderPtr next() const { return HeaderPtr(ptr_ + (sizeof(Header<T>) + align_storage<T>(header->reserved_bytes))); }

 private:
  Header<T>* header;
  uint8_t* ptr_;
};

union alignas(8) ProdState {
  struct {
    uint32_t byte_head;
    uint32_t desc_head;
  };
  uint64_t state;

  ProdState(uint64_t s = 0) : state(s) {}
  ProdState(uint32_t b, uint32_t d) : byte_head(b), desc_head(d) {}
};

struct Descriptor {
  std::atomic<uint32_t> seq{0};  // even = free, odd = ready
  uint32_t base_index{0};        // absolute byte position in the data ring
  uint32_t payload_size{0};      // committed real size in bytes
  uint32_t span{0};              // sizeof(Header<T>) + align_storage<T>(reserved_bytes)
};

template <typename T = uint8_t>
class Mq : public std::enable_shared_from_this<Mq<T>> {
  friend class Producer<T>;
  friend class Consumer<T>;
  friend class PacketGroup<T>;

  struct Private {
    explicit Private() = default;
  };

 public:
  static_assert(std::is_trivially_copyable_v<T>, "zeroring::mpmc::Mq<T> requires trivially copyable T");

  explicit Mq(size_t num_elements, Private)
      : cons_head_(0),
        cons_tail_(0),
        prod_state_(0),
        prod_last_(0),
        desc_cons_head_(0),
        desc_cons_tail_(0) {
    if (num_elements < 2) num_elements = 2;

    const auto total_bytes = static_cast<uint32_t>(num_elements * sizeof(T));
    const auto capacity_bytes = queue::RoundUpPowOfTwo(total_bytes);

    mask_ = capacity_bytes - 1;
    data_ = static_cast<uint8_t*>(::operator new[](capacity_bytes, std::align_val_t(storage_alignment_v<T>)));


    // descriptor ring: worst-case one descriptor per minimum-sized packet
    desc_size_ = queue::RoundUpPowOfTwo(capacity_bytes / sizeof(Header<T>));
    if (desc_size_ < 2) desc_size_ = 2;
    desc_mask_ = desc_size_ - 1;
    descriptors_ = new Descriptor[desc_size_];
    for (size_t i = 0; i < desc_size_; i++) {
      descriptors_[i].seq.store(0, std::memory_order_relaxed);
    }
  }
  ~Mq() {
    ::operator delete[](data_, std::align_val_t(storage_alignment_v<T>));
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
    const auto pstate = ProdState(prod_state_.load());
    cons_notifier_.wait_for(wait_time, [&]() { return queue::IsPassed(pstate.byte_head, cons_tail_.load()); });
  }

  /**
   * Notify all waiting threads, so that they can check the status of the queue
   */
  void Notify() {
    prod_notifier_.notify_all();
    cons_notifier_.notify_all();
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

  [[maybe_unused]] uint8_t pad0[64]{};  // Using cache line filling technology can improve performance by 15%
  // cons_head_: claim pointer, advanced by consumers in Read() via CAS to serialize claims.
  std::atomic<uint32_t> cons_head_;
  // cons_tail_: free pointer, advanced by consumers in Release() AFTER memset, strictly in
  // claim order. Producers use this for free-space calculation so they are synchronized-with
  // the consumer's memset (release/acquire pair).
  std::atomic<uint32_t> cons_tail_;

  [[maybe_unused]] uint8_t pad1[64]{};
  std::atomic<uint64_t> prod_state_;  // includes both byte_head and desc_head
  std::atomic<uint32_t> prod_last_;

  [[maybe_unused]] uint8_t pad2[64]{};
  LiteNotifier prod_notifier_;
  LiteNotifier cons_notifier_;

  // Descriptor ring (lock-free metadata for MPMC consumer claims)
  Descriptor* descriptors_{nullptr};
  size_t desc_size_{0};
  size_t desc_mask_{0};

  [[maybe_unused]] uint8_t pad3[64]{};
  std::atomic<uint64_t> desc_cons_head_;
  std::atomic<uint64_t> desc_cons_tail_;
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
    if (size == 0) return {};

    const auto reserved_bytes = static_cast<uint32_t>(size * sizeof(T));
    const auto packet_size = static_cast<uint32_t>(sizeof(Header<T>) + align_storage<T>(reserved_bytes));
    HeaderPtr<T> pending_packet_;
    uint32_t pending_base = 0;  // actual absolute base index for this packet slot
    uint32_t claimed_desc_idx = 0;

    auto pstate_val = ring_->prod_state_.load(std::memory_order_relaxed);
    ProdState pstate(pstate_val);
    do {
      // cons_tail_ is advanced by consumers only AFTER they memset the released region,
      // so using it (with acquire) guarantees any region before cons_tail_ has been zeroed.
      const auto cons_tail = ring_->cons_tail_.load(std::memory_order_acquire);
      packet_next_ = pstate.byte_head + packet_size;

      // Not enough space
      if (packet_next_ - cons_tail > ring_->size()) {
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
        if (!ring_->prod_state_.compare_exchange_weak(pstate_val, next_state.state, std::memory_order_relaxed)) {
          pstate = ProdState(pstate_val);
          continue;
        }

        // Whenever we wrap around, we update the last variable to ensure logical
        // consistency.
        if (relate_pos == 0) {
          ring_->prod_last_.store(packet_next_, std::memory_order_relaxed);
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
        if (!ring_->prod_state_.compare_exchange_weak(pstate_val, next_state.state, std::memory_order_relaxed)) {
          pstate = ProdState(pstate_val);
          continue;
        }

        ring_->prod_last_.store(pstate.byte_head, std::memory_order_relaxed);
        pending_packet_ = &ring_->data_[0];
        // The actual absolute base is wrap_base (maps to buffer position 0).
        pending_base = static_cast<uint32_t>(wrap_base);
        claimed_desc_idx = pstate.desc_head;
        break;
      }
      // Neither the end of the current range nor the head of the next range is enough
      return {};
    } while (true);

    // Claim a descriptor slot
    Descriptor* desc;

    const auto idx = claimed_desc_idx & ring_->desc_mask_;
    desc = &ring_->descriptors_[idx];
    const auto turn = claimed_desc_idx / ring_->desc_size_;
    const auto expected_seq = turn * ring_->desc_size_ * 2;
    while (desc->seq.load(std::memory_order_acquire) != expected_seq) {
      std::this_thread::yield();
    }

    desc->base_index = pending_base;
    desc->span = static_cast<uint32_t>(packet_size);
    desc->payload_size = 0;  // filled in Commit

    return Reservation<T>{reinterpret_cast<T*>(pending_packet_->data), size, reserved_bytes, claimed_desc_idx};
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
    const auto turn = full_desc_index / ring_->desc_size_;
    desc->seq.store(turn * ring_->desc_size_ * 2 + 1, std::memory_order_release);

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
                                   [&]() { return queue::IsPassed(packet_next_, ring_->cons_tail_.load()); });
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
  PacketGroup(Mq<T>* ring, uint64_t desc_start, size_t count, uint8_t* raw_ptr, size_t raw_size)
      : ring_(ring), desc_start_(desc_start), count_(count), current_(0), raw_ptr_(raw_ptr), raw_size_(raw_size) {}

  // Legacy constructor (kept for internal use where needed)
  explicit PacketGroup(const HeaderPtr<T> packet_head, const size_t count = 0, const size_t total_size = 0)
      : count_(count), current_(0), raw_ptr_(packet_head.get()), raw_size_(total_size) {}

  explicit operator bool() const noexcept { return remain() > 0; }
  size_t remain() const { return count_ - current_; }

  queue::Packet<T> next() {
    if (!remain()) return queue::Packet<T>{};

    const auto idx = (desc_start_ + current_) & ring_->descriptor_mask();
    const auto* desc = &ring_->descriptor_ptr()[idx];
    // Use hdr->data (offsetof(Header,data)) rather than base+sizeof(Header) to
    // correctly locate the payload regardless of trailing-padding in Header.
    auto* hdr = reinterpret_cast<Header<T>*>(&ring_->buffer_data()[desc->base_index & ring_->buffer_mask()]);
    current_++;
    return queue::Packet<T>{desc->payload_size / sizeof(T), reinterpret_cast<T*>(hdr->data)};
  }

  uint8_t* raw_ptr() const { return raw_ptr_; }
  size_t raw_size() const { return raw_size_; }

  // Internal accessors for Consumer::Release
  uint64_t desc_start() const { return desc_start_; }
  size_t packet_count() const { return count_; }

 private:
  Mq<T>* ring_{nullptr};
  uint64_t desc_start_{0};
  size_t count_{0};
  size_t current_{0};
  uint8_t* raw_ptr_{nullptr};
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
    desc_head_ = ring_->desc_cons_head_.load(std::memory_order_relaxed);
    do {
      // Walk ready descriptors starting from desc_cons_head_
      size_t count = 0;
      uint64_t idx = desc_head_;

      while (count < 1024) {
        const auto desc_idx = idx & ring_->descriptor_mask();
        const auto* desc = &ring_->descriptor_ptr()[desc_idx];
        const auto seq = desc->seq.load(std::memory_order_acquire);
        const auto turn = idx / ring_->desc_size_;
        const auto expected_seq = turn * ring_->desc_size_ * 2 + 1;
        if (seq != expected_seq) break;

        count++;
        idx++;
      }

      if (count == 0) {
        return DataPacket<T>{};
      }

      // MPMC: CAS to claim descriptor region exclusively
      desc_head_prev_ = desc_head_;
      desc_head_next_ = desc_head_ + count;
      if (!ring_->desc_cons_head_.compare_exchange_weak(desc_head_, desc_head_next_, std::memory_order_relaxed)) {
        continue;
      }

       return BuildDataPacket(ring_.get(), desc_head_prev_, count);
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


    // 1. Advance desc_cons_tail_ and cons_tail_ in claim order.
    //
    // Ordering contract:
    //   - We wait for desc_cons_tail_ == desc_prev (acquire) to ensure the
    //     PREVIOUS Release has already stored cons_tail_ (because we advance
    //     cons_tail_ BEFORE desc_cons_tail_ below, so the previous release's
    //     desc_cons_tail_ store release-synchronizes with our acquire here,
    //     making its cons_tail_ store visible to us).
    //   - We then advance cons_tail_ directly (no spin on cons_tail_) which
    //     correctly handles producer wrap-around "gaps": bytes skipped by the
    //     producer when it wrapped are never claimed as packets, so cons_tail_
    //     may be behind byte_start by the gap size — that is safe to skip.
    //   - We advance desc_cons_tail_ AFTER cons_tail_ so the invariant holds
    //     for the next Release caller.
    const auto desc_prev = data.group0_.desc_start();
    const auto desc_next = desc_prev + total_desc;

    const auto* first_desc = &ring_->descriptor_ptr()[data.group0_.desc_start() & ring_->descriptor_mask()];
    const auto* last_desc = &ring_->descriptor_ptr()[(desc_next - 1) & ring_->descriptor_mask()];
    const uint32_t byte_end = last_desc->base_index + last_desc->span;

    // Wait for our turn in the strict ordering (desc_cons_tail_ serialises releases).
    while (ring_->desc_cons_tail_.load(std::memory_order_acquire) != desc_prev) {
      std::this_thread::yield();
    }

    // Bump descriptor seqs so producers can reuse them.
    for (auto i = desc_prev; i < desc_next; i++) {
      const auto idx = i & ring_->descriptor_mask();
      auto* desc = &ring_->descriptor_ptr()[idx];
      const auto turn = i / ring_->desc_size_;
      desc->seq.store((turn + 1) * ring_->desc_size_ * 2, std::memory_order_release);
    }

    // Advance cons_tail_ first (release), then desc_cons_tail_ (release).
    // The next Release will acquire-load desc_cons_tail_ and thereby observe
    // this cons_tail_ store, so no separate cons_tail_ ordering spin is needed.
    ring_->cons_tail_.store(byte_end, std::memory_order_release);
    ring_->desc_cons_tail_.store(desc_next, std::memory_order_release);
    ring_->cons_notifier_.notify_all();
  }

 private:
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
      uint8_t* ptr = &ring->buffer_data()[start_pos & ring->buffer_mask()];
      size_t total_size = end_pos - start_pos;
       return DataPacket<T>{PacketGroup<T>(ring, desc_start, count, ptr, total_size)};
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
    uint8_t* ptr0 = &ring->buffer_data()[start_pos & ring->buffer_mask()];
    size_t size0 = boundary - start_pos;

    // Group 1: after wrap
    const auto* first1 = &ring->descriptor_ptr()[(desc_start + split) & ring->descriptor_mask()];
    uint8_t* ptr1 = &ring->buffer_data()[first1->base_index & ring->buffer_mask()];
    size_t size1 = end_pos - boundary;

     return DataPacket<T>{PacketGroup<T>(ring, desc_start, split, ptr0, size0),
                          PacketGroup<T>(ring, desc_start + split, count - split, ptr1, size1)};
  }

  uint64_t desc_head_next_ = 0;
  uint64_t desc_head_prev_ = 0;
  uint64_t desc_head_ = 0;
  std::shared_ptr<Mq<T>> ring_;
};
}  // namespace mpmc
}  // namespace zeroring

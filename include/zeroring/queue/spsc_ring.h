#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <type_traits>
#include <utility>

#include "lite_notifier.h"
#include "power_of_two.h"

namespace zeroring {
namespace spsc {
namespace spsc_detail {

inline constexpr size_t kSpinWaitIterations = 1024;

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

  void operator()() {
    if (step < kMaxSpins) {
      const size_t limit = size_t{1} << std::min(step, size_t{6});
      for (size_t i = 0; i < limit; ++i) {
        CpuRelax();
      }
      ++step;
      return;
    }
    std::this_thread::yield();
  }
};

}  // namespace spsc_detail

template <typename T>
class Producer;
template <typename T>
class Consumer;
template <typename T>
class Mq;
template <typename T>
struct Reservation;

template <typename T = uint8_t>
struct Reservation {
  T* data{nullptr};
  size_t capacity{0};

  // Internal metadata for commit path.
  uint32_t start_index{0};
  bool wrapped{false};

  explicit operator bool() const noexcept { return data != nullptr; }
};

template <typename T>
class DataPacket {
  friend class Mq<T>;
  friend class Consumer<T>;

 public:
  explicit DataPacket(const uint32_t end_index = 0, queue::Packet<T> group0 = queue::Packet<T>{},
                      queue::Packet<T> group1 = queue::Packet<T>{})
      : end_index_(end_index), group0_(std::move(group0)), group1_(std::move(group1)) {}

  explicit operator bool() const noexcept { return remain() > 0; }
  size_t remain() const { return (group0_ ? 1 : 0) + (group1_ ? 1 : 0); }

  queue::Packet<T> next() {
    if (group0_) return std::move(group0_);
    if (group1_) return std::move(group1_);
    return queue::Packet<T>{0, nullptr};
  }

 private:
  uint32_t end_index_;
  queue::Packet<T> group0_;
  queue::Packet<T> group1_;
};

template <typename T = uint8_t>
class Mq : public std::enable_shared_from_this<Mq<T>> {
  friend class Producer<T>;
  friend class Consumer<T>;

  struct Private {
    explicit Private(const bool notify) : enable_notify(notify) {}
    bool enable_notify;
  };

 public:
  static_assert(std::is_trivially_copyable_v<T>, "zeroring::spsc::Mq<T> requires trivially copyable T");
  static constexpr uint32_t kMaxCapacity = uint32_t{1} << 31;

  explicit Mq(size_t num_elements, Private p) : out_(0), in_(0), last_(0), enable_notify_(p.enable_notify) {
    num_elements = queue::CheckedRoundUpPowOfTwo(num_elements < 2 ? size_t{2} : num_elements, kMaxCapacity,
                                                 "zeroring::spsc::Mq capacity exceeds 32-bit index space");
    (void)queue::CheckedSizeMul(sizeof(T), num_elements, "zeroring::spsc::Mq backing allocation exceeds size_t");
    mask_ = num_elements - 1;
    data_ = new T[num_elements];
  }
  ~Mq() { delete[] data_; }

  // Everyone else has to use this factory function
  static std::shared_ptr<Mq> Create(size_t num_elements, bool enable_notify = true) {
    return std::make_shared<Mq>(num_elements, Private(enable_notify));
  }
  using Producer = spsc::Producer<T>;
  using Consumer = spsc::Consumer<T>;
  using Reservation = spsc::Reservation<T>;

  /**
   * Ensure that all currently written data has been read and processed
   * @param wait_time The maximum waiting time
   */
  void Flush(const std::chrono::milliseconds wait_time = std::chrono::milliseconds(1000)) {
    const auto prod_head = in_.load();
    if (enable_notify_) {
      prod_notifier_.notify_all();
      cons_notifier_.wait_for(wait_time, [&]() { return queue::IsPassed(prod_head, out_.load()); });
      return;
    }

    const auto deadline = std::chrono::steady_clock::now() + wait_time;
    spsc_detail::Backoff backoff;
    while (!queue::IsPassed(prod_head, out_.load(std::memory_order_acquire))) {
      if (std::chrono::steady_clock::now() >= deadline) {
        return;
      }
      backoff();
    }
  }

  /**
   * Notify all waiting threads, so that they can check the status of the queue
   */
  void Notify() {
    if (enable_notify_) {
      prod_notifier_.notify_all();
      cons_notifier_.notify_all();
    }
  }

 private:
  size_t size() const { return mask_ + 1; }

  size_t mask() const { return mask_; }

  size_t next_buffer(const size_t index) const { return (index & ~mask()) + size(); }

  T* data_;
  size_t mask_;

  [[maybe_unused]] uint8_t pad0[64]{};  // Using cache line filling technology can improve performance by 15%

  // for reader thread
  std::atomic<uint32_t> out_;

  [[maybe_unused]] uint8_t pad1[64]{};

  // for writer thread
  std::atomic<uint32_t> in_;
  std::atomic<uint32_t> last_;

  [[maybe_unused]] uint8_t pad2[64]{};
  LiteNotifier prod_notifier_;
  LiteNotifier cons_notifier_;
  const bool enable_notify_;
};

template <typename T>
class Producer {
 public:
  explicit Producer(const std::shared_ptr<Mq<T>>& ring)
      : ring_(ring), cached_out_(ring_->out_.load(std::memory_order_acquire)) {}

  /**
   * Reserve space of size, automatically retry until timeout
   * @param size size of space to reserve
   * @param timeout The maximum waiting time if there is insufficient space in the queue
   * @return data pointer if successful, otherwise nullptr
   */
  Reservation<T> ReserveOrWaitFor(const size_t size, const std::chrono::milliseconds timeout) {
    Reservation<T> reservation;
    if (!ring_->enable_notify_) {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      spsc_detail::Backoff backoff;
      while (!(reservation = Reserve(size))) {
        if (std::chrono::steady_clock::now() >= deadline) {
          return {};
        }
        backoff();
      }
      return reservation;
    }
    ring_->cons_notifier_.wait_for(timeout, [&] { return static_cast<bool>(reservation = Reserve(size)); });
    return reservation;
  }

  Reservation<T> ReserveOrWait(const size_t size) {
    Reservation<T> reservation;
    if (!ring_->enable_notify_) {
      spsc_detail::Backoff backoff;
      while (!(reservation = Reserve(size))) {
        backoff();
      }
      return reservation;
    }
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

    const auto in = ring_->in_.load(std::memory_order_relaxed);
    auto out = cached_out_;

    auto unused = ring_->size() - (in - out);
    if (unused < size) {
      out = ring_->out_.load(std::memory_order_acquire);
      cached_out_ = out;
      unused = ring_->size() - (in - out);
      if (unused < size) {
        return {};
      }
    }

    // The current block has enough free space
    if (ring_->size() - (in & ring_->mask()) >= size) {
      return Reservation<T>{&ring_->data_[in & ring_->mask()], size, static_cast<uint32_t>(in), false};
    }

    // new_pos is in the next block
    if ((out & ring_->mask()) >= size) {
      return Reservation<T>{&ring_->data_[0], size, static_cast<uint32_t>(in), true};
    }

    out = ring_->out_.load(std::memory_order_acquire);
    cached_out_ = out;
    unused = ring_->size() - (in - out);
    if (unused < size) {
      return {};
    }

    if ((out & ring_->mask()) >= size) {
      return Reservation<T>{&ring_->data_[0], size, static_cast<uint32_t>(in), true};
    }

    return {};
  }

  /**
   * Commits the data to the buffer, so that it can be read out.
   * @param size the size of the data to be committed
   *
   * NOTE:
   * The validity of the size is not checked, it needs to be within the range
   * returned by the TryReserve function.
   */
  void Commit(Reservation<T>& reservation, const size_t size) {
    if (!reservation) return;
    assert(size <= reservation.capacity);
    if (size == 0) {
      reservation = {};
      return;  // Discard empty data
    }

    // only written from push thread, use the index captured at Reserve().
    const auto in = reservation.start_index;

    if (reservation.wrapped) {
      ring_->last_.store(in, std::memory_order_relaxed);
      ring_->in_.store(ring_->next_buffer(in) + size, std::memory_order_release);
    } else {
      // Whenever we wrap around, we update the last variable to ensure logical
      // consistency.
      const auto new_pos = in + size;
      if ((new_pos & ring_->mask()) == 0) {
        ring_->last_.store(new_pos, std::memory_order_relaxed);
      }
      ring_->in_.store(new_pos, std::memory_order_release);
    }

    if (ring_->enable_notify_) {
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
    ring_->Flush(wait_time);
  }

 private:
  std::shared_ptr<Mq<T>> ring_;
  uint32_t cached_out_;
};

template <typename T>
class Consumer {
 public:
  explicit Consumer(const std::shared_ptr<Mq<T>>& ring)
      : ring_(ring),
        cached_in_(ring_->in_.load(std::memory_order_acquire)),
        cached_last_(ring_->last_.load(std::memory_order_relaxed)) {}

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
    if (!ring_->enable_notify_) {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      spsc_detail::Backoff backoff;
      while (!((ptr = Read()).remain() > 0)) {
        if (other_condition() || std::chrono::steady_clock::now() >= deadline) {
          return DataPacket<T>{};
        }
        backoff();
      }
      return ptr;
    }
    ring_->prod_notifier_.wait_for(timeout, [&] { return (ptr = Read()).remain() > 0 || other_condition(); });
    return ptr;
  }
  DataPacket<T> ReadOrWait(const std::chrono::milliseconds timeout) {
    return ReadOrWait(timeout, [] { return false; });
  }
  template <typename Condition>
  DataPacket<T> ReadOrWait(Condition other_condition) {
    DataPacket<T> ptr;
    if (!ring_->enable_notify_) {
      spsc_detail::Backoff backoff;
      while (!((ptr = Read()).remain() > 0)) {
        if (other_condition()) {
          return DataPacket<T>{};
        }
        backoff();
      }
      return ptr;
    }
    ring_->prod_notifier_.wait([&] { return (ptr = Read()).remain() > 0 || other_condition(); });
    return ptr;
  }

  DataPacket<T> Read() {
    const auto out = ring_->out_.load(std::memory_order_relaxed);
    auto in = cached_in_;
    auto last = cached_last_;

    if (out == in) {
      in = ring_->in_.load(std::memory_order_acquire);
      cached_in_ = in;
      if (out == in) {
        return DataPacket<T>{static_cast<uint32_t>(out)};
      }
      last = ring_->last_.load(std::memory_order_relaxed);
      cached_last_ = last;
    }

    const auto cur_in = in & ring_->mask();
    const auto cur_out = out & ring_->mask();

    // read and write are still in the same block
    if (cur_out < cur_in) {
      return DataPacket<T>{static_cast<uint32_t>(in), queue::Packet<T>(in - out, &ring_->data_[cur_out])};
    }

    // read and write are in different blocks, read the current remaining data
    if (out != last) {
      queue::Packet<T> group0{last - out, &ring_->data_[cur_out]};
      queue::Packet<T> group1{cur_in, cur_in != 0 ? &ring_->data_[0] : nullptr};
      return DataPacket<T>{static_cast<uint32_t>(in), group0, group1};
    }

    if (cur_in == 0) {
      return DataPacket<T>{static_cast<uint32_t>(in)};
    }

    return DataPacket<T>{static_cast<uint32_t>(in), queue::Packet<T>{cur_in, &ring_->data_[0]}};
  }

  bool TryPop(T& value) { return ConsumePacket(value, ReadOne()); }

  void Pop(T& value) {
    auto packet = ReadOneOrWait([] { return false; });
    const bool popped = ConsumePacket(value, packet);
    assert(popped);
    (void)popped;
  }

  void Release(const DataPacket<T>& data) {
    ring_->out_.store(data.end_index_, std::memory_order_release);
    if (ring_->enable_notify_) {
      ring_->cons_notifier_.notify_all();
    }
  }

 private:
  DataPacket<T> ReadOne() {
    const auto out = ring_->out_.load(std::memory_order_relaxed);
    auto in = cached_in_;
    auto last = cached_last_;

    if (out == in) {
      in = ring_->in_.load(std::memory_order_acquire);
      cached_in_ = in;
      if (out == in) {
        return DataPacket<T>{static_cast<uint32_t>(out)};
      }
      last = ring_->last_.load(std::memory_order_relaxed);
      cached_last_ = last;
    }

    const auto cur_in = in & ring_->mask();
    const auto cur_out = out & ring_->mask();

    if (cur_out < cur_in || out != last) {
      return DataPacket<T>{static_cast<uint32_t>(out + 1), queue::Packet<T>{1, &ring_->data_[cur_out]}};
    }

    if (cur_in == 0) {
      return DataPacket<T>{static_cast<uint32_t>(in)};
    }

    return DataPacket<T>{static_cast<uint32_t>(ring_->next_buffer(out) + 1), queue::Packet<T>{1, &ring_->data_[0]}};
  }

  template <typename Condition>
  DataPacket<T> ReadOneOrWait(const std::chrono::milliseconds timeout, Condition other_condition) {
    DataPacket<T> ptr;
    if (!ring_->enable_notify_) {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      spsc_detail::Backoff backoff;
      while (!((ptr = ReadOne()).remain() > 0)) {
        if (other_condition() || std::chrono::steady_clock::now() >= deadline) {
          return DataPacket<T>{};
        }
        backoff();
      }
      return ptr;
    }
    ring_->prod_notifier_.wait_for(timeout, [&] { return (ptr = ReadOne()).remain() > 0 || other_condition(); });
    return ptr;
  }

  template <typename Condition>
  DataPacket<T> ReadOneOrWait(Condition other_condition) {
    DataPacket<T> ptr;
    if (!ring_->enable_notify_) {
      spsc_detail::Backoff backoff;
      while (!((ptr = ReadOne()).remain() > 0)) {
        if (other_condition()) {
          return DataPacket<T>{};
        }
        backoff();
      }
      return ptr;
    }
    ring_->prod_notifier_.wait([&] { return (ptr = ReadOne()).remain() > 0 || other_condition(); });
    return ptr;
  }

  bool ConsumePacket(T& value, DataPacket<T> packet) {
    if (!packet) {
      return false;
    }

    auto chunk = packet.next();
    if (chunk.data == nullptr || chunk.size == 0) {
      Release(packet);
      return false;
    }

    value = chunk.data[0];
    Release(packet);
    return true;
  }

  std::shared_ptr<Mq<T>> ring_;
  uint32_t cached_in_;
  uint32_t cached_last_;
};

}  // namespace spsc
}  // namespace zeroring

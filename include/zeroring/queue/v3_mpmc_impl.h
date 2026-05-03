#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>

#include "mpmc_slot_ring.h"
#include "mpmc_varslot_ring.h"

namespace zeroring {
namespace v3 {

namespace detail {
inline std::chrono::milliseconds ToMillisCeil(std::chrono::nanoseconds ns) {
  if (ns <= std::chrono::nanoseconds::zero()) {
    return std::chrono::milliseconds::zero();
  }
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(ns);
  if (std::chrono::duration_cast<std::chrono::nanoseconds>(ms) < ns) {
    ms += std::chrono::milliseconds(1);
  }
  return ms;
}
}  // namespace detail

template <typename T>
class Queue<T, traits::mpmc_fixed> {
 private:
  struct ReservationState;
  struct BatchState;

 public:
  class Producer;
  class Consumer;

  struct RawBytes {
    std::byte* data{nullptr};
    size_t size{0};
  };

  struct Chunk {
    T* data{nullptr};
    size_t size{0};
    explicit operator bool() const noexcept { return data != nullptr && size > 0; }
  };

  class Reservation {
   public:
    Reservation() = default;
    Reservation(const Reservation&) = delete;
    Reservation& operator=(const Reservation&) = delete;
    Reservation(Reservation&& other) noexcept : opaque_state_(other.opaque_state_) { other.opaque_state_ = nullptr; }
    Reservation& operator=(Reservation&& other) noexcept {
      if (this != &other) {
        cancel();
        delete static_cast<ReservationState*>(opaque_state_);
        opaque_state_ = other.opaque_state_;
        other.opaque_state_ = nullptr;
      }
      return *this;
    }

    explicit operator bool() const noexcept {
      const auto* rs = static_cast<const ReservationState*>(opaque_state_);
      return rs != nullptr && rs->active;
    }

    size_t capacity() const noexcept {
      const auto* rs = static_cast<const ReservationState*>(opaque_state_);
      return rs == nullptr ? 0 : rs->capacity;
    }

    size_t committed() const noexcept {
      const auto* rs = static_cast<const ReservationState*>(opaque_state_);
      return rs == nullptr ? 0 : rs->committed_count;
    }

    bool contiguous() const noexcept { return static_cast<bool>(*this); }

    RawBytes raw_bytes() noexcept {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active || rs->reservation.data == nullptr) {
        return {};
      }
      rs->raw_accessed = true;
      return RawBytes{reinterpret_cast<std::byte*>(rs->reservation.data), rs->capacity * sizeof(T)};
    }

    T* raw_objects() noexcept {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active) {
        return nullptr;
      }
      rs->raw_accessed = true;
      return rs->reservation.data;
    }

    template <typename... Args>
    T& emplace_back(Args&&... args) {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active) {
        throw std::runtime_error("v3 mpmc_fixed Reservation is not active");
      }
      return construct_at(rs->constructed_prefix, std::forward<Args>(args)...);
    }

    template <typename... Args>
    T& construct_at(size_t index, Args&&... args) {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active) {
        throw std::runtime_error("v3 mpmc_fixed Reservation is not active");
      }
      if (index != rs->constructed_prefix) {
        throw std::logic_error("v3 mpmc_fixed Reservation only supports sequential construction");
      }
      if (index >= rs->capacity) {
        throw std::out_of_range("v3 mpmc_fixed Reservation index out of range");
      }
      rs->reservation.data[index] = T(std::forward<Args>(args)...);
      ++rs->constructed_prefix;
      return rs->reservation.data[index];
    }

    void commit(size_t count) noexcept {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active || rs->owner == nullptr) {
        return;
      }
      size_t committable = std::min(count, rs->capacity);
      typename mpmc::SlotMq<T>::Producer producer(rs->owner->ring_);
      producer.Commit(rs->reservation, committable);
      rs->committed_count = committable;
      rs->active = false;
    }

    void cancel() noexcept {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active || rs->owner == nullptr) {
        return;
      }
      typename mpmc::SlotMq<T>::Producer producer(rs->owner->ring_);
      producer.Commit(rs->reservation, 0);
      rs->active = false;
    }

    ~Reservation() {
      cancel();
      delete static_cast<ReservationState*>(opaque_state_);
      opaque_state_ = nullptr;
    }

   private:
    friend class Producer;
    explicit Reservation(void* opaque_state) noexcept : opaque_state_(opaque_state) {}
    void* opaque_state_{nullptr};
  };

  class Batch {
   public:
    Batch() = default;
    Batch(const Batch&) = delete;
    Batch& operator=(const Batch&) = delete;
    Batch(Batch&& other) noexcept : opaque_state_(other.opaque_state_) { other.opaque_state_ = nullptr; }
    Batch& operator=(Batch&& other) noexcept {
      if (this != &other) {
        release();
        delete static_cast<BatchState*>(opaque_state_);
        opaque_state_ = other.opaque_state_;
        other.opaque_state_ = nullptr;
      }
      return *this;
    }

    explicit operator bool() const noexcept {
      const auto* bs = static_cast<const BatchState*>(opaque_state_);
      return bs != nullptr && bs->active;
    }

    size_t size() const noexcept {
      const auto* bs = static_cast<const BatchState*>(opaque_state_);
      return bs == nullptr ? 0 : bs->size_hint;
    }

    Chunk next() noexcept {
      auto* bs = static_cast<BatchState*>(opaque_state_);
      if (bs == nullptr || !bs->active) {
        return {};
      }
      while (true) {
        auto packet = bs->packet.next();
        if (packet.size == 0) {
          return {};
        }
        return Chunk{packet.data, packet.size};
      }
    }

    void release() noexcept {
      auto* bs = static_cast<BatchState*>(opaque_state_);
      if (bs == nullptr || !bs->active || bs->owner == nullptr) {
        return;
      }
      typename mpmc::SlotMq<T>::Consumer consumer(bs->owner->ring_);
      consumer.Release(bs->packet);
      bs->active = false;
    }

    ~Batch() {
      release();
      delete static_cast<BatchState*>(opaque_state_);
      opaque_state_ = nullptr;
    }

   private:
    friend class Consumer;
    explicit Batch(void* opaque_state) noexcept : opaque_state_(opaque_state) {}
    void* opaque_state_{nullptr};
  };

  class Producer {
   public:
    explicit Producer(const std::shared_ptr<Queue>& queue) noexcept
        : queue_(queue), producer_(queue ? queue->ring_ : std::shared_ptr<mpmc::SlotMq<T>>{}) {}

    Reservation reserve(size_t count) noexcept {
      if (!queue_ || queue_->closed_.load(std::memory_order_relaxed) || count == 0) {
        return {};
      }
      auto r = producer_.Reserve(count);
      if (!r) {
        return {};
      }
      auto* rs = new ReservationState{};
      rs->owner = queue_;
      rs->reservation = r;
      rs->capacity = r.capacity;
      rs->active = true;
      return Reservation(rs);
    }

    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept {
      if (!queue_ || queue_->closed_.load(std::memory_order_relaxed) || count == 0) {
        return {};
      }
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      constexpr auto kPollSlice = std::chrono::milliseconds(1);
      while (true) {
        if (queue_->closed_.load(std::memory_order_relaxed)) {
          return {};
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
          return {};
        }
        const auto remain = std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now);
        const auto slice = std::min(remain, std::chrono::duration_cast<std::chrono::nanoseconds>(kPollSlice));
        auto r = producer_.ReserveOrWaitFor(count, detail::ToMillisCeil(slice));
        if (!r) {
          continue;
        }
        if (queue_->closed_.load(std::memory_order_relaxed)) {
          producer_.Commit(r, 0);
          return {};
        }
        auto* rs = new ReservationState{};
        rs->owner = queue_;
        rs->reservation = r;
        rs->capacity = r.capacity;
        rs->active = true;
        return Reservation(rs);
      }
    }

    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
      const auto now = std::chrono::steady_clock::now();
      if (deadline <= now) {
        return reserve(count);
      }
      return reserve_for(count, std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now));
    }

    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept {
      auto r = reserve(1);
      if (!r) {
        return false;
      }
      if constexpr (std::is_nothrow_constructible<T, Args...>::value) {
        r.emplace_back(std::forward<Args>(args)...);
      } else {
        try {
          r.emplace_back(std::forward<Args>(args)...);
        } catch (...) {
          r.cancel();
          return false;
        }
      }
      r.commit(1);
      return true;
    }

    template <typename... Args>
    void emplace(Args&&... args) {
      while (true) {
        auto r = reserve_for(1, std::chrono::milliseconds(1));
        if (!r) {
          if (queue_ && queue_->is_closed()) {
            return;
          }
          continue;
        }
        r.emplace_back(std::forward<Args>(args)...);
        r.commit(1);
        return;
      }
    }

    bool try_push(const T& value) noexcept {
      if (!queue_ || queue_->closed_.load(std::memory_order_relaxed)) {
        return false;
      }
      return producer_.TryPush(value);
    }

    bool try_push(T&& value) noexcept {
      if (!queue_ || queue_->closed_.load(std::memory_order_relaxed)) {
        return false;
      }
      return producer_.TryPush(std::move(value));
    }

    void push(const T& value) { emplace(value); }
    void push(T&& value) { emplace(std::move(value)); }

    void flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept {
      if (!queue_) {
        return;
      }
      producer_.Flush(detail::ToMillisCeil(timeout));
    }

   private:
    std::shared_ptr<Queue> queue_;
    typename mpmc::SlotMq<T>::Producer producer_;
  };

  class Consumer {
   public:
    explicit Consumer(const std::shared_ptr<Queue>& queue) noexcept
        : queue_(queue), consumer_(queue ? queue->ring_ : std::shared_ptr<mpmc::SlotMq<T>>{}) {}

    Batch read() noexcept {
      if (!queue_) {
        return {};
      }
      auto packet = consumer_.Read();
      if (!packet) {
        return {};
      }
      auto* bs = new BatchState{};
      bs->owner = queue_;
      bs->packet = packet;
      bs->size_hint = packet.remain();
      bs->active = true;
      return Batch(bs);
    }

    Batch read_for(std::chrono::nanoseconds timeout) noexcept {
      if (!queue_) {
        return {};
      }
      auto packet = consumer_.ReadOrWait(detail::ToMillisCeil(timeout),
                                         [this] { return queue_->closed_.load(std::memory_order_relaxed); });
      if (!packet) {
        return {};
      }
      auto* bs = new BatchState{};
      bs->owner = queue_;
      bs->packet = packet;
      bs->size_hint = packet.remain();
      bs->active = true;
      return Batch(bs);
    }

    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept {
      const auto now = std::chrono::steady_clock::now();
      if (deadline <= now) {
        return read();
      }
      return read_for(std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now));
    }

    bool try_pop(T& out) noexcept {
      if (!queue_) {
        return false;
      }
      return consumer_.TryPop(out);
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (std::chrono::steady_clock::now() < deadline) {
        if (try_pop(out)) {
          return true;
        }
        if (queue_ && queue_->closed_.load(std::memory_order_relaxed)) {
          return false;
        }
        std::this_thread::yield();
      }
      return false;
    }

    void pop(T& out) {
      while (!try_pop(out)) {
        if (queue_ && queue_->closed_.load(std::memory_order_relaxed)) {
          return;
        }
        std::this_thread::yield();
      }
    }

   private:
    std::shared_ptr<Queue> queue_;
    typename mpmc::SlotMq<T>::Consumer consumer_;
  };

  static std::shared_ptr<Queue> Create(const QueueOptions& options = QueueOptions{}) {
    return std::shared_ptr<Queue>(new Queue(options));
  }

  void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed && ring_) {
      ring_->Notify();
    }
  }
  bool is_closed() const noexcept { return closed_.load(std::memory_order_relaxed); }

 private:
  struct ReservationState {
    std::shared_ptr<Queue> owner;
    typename mpmc::SlotMq<T>::Reservation reservation;
    size_t capacity{0};
    size_t constructed_prefix{0};
    size_t committed_count{0};
    bool raw_accessed{false};
    bool active{false};
  };

  struct BatchState {
    std::shared_ptr<Queue> owner;
    typename mpmc::SlotMq<T>::DataPacket packet{};
    size_t size_hint{0};
    bool active{false};
  };

  std::shared_ptr<mpmc::SlotMq<T>> ring_;
  std::atomic<bool> closed_{false};

  explicit Queue(const QueueOptions& options)
      : ring_(mpmc::SlotMq<T>::CreateWithPayload(options.meta_capacity, options.payload_capacity,
                                                 true, options.enable_wrap)) {}
};

template <typename T>
class Queue<T, traits::mpmc_variable> {
 private:
  struct ReservationState;
  struct BatchState;

 public:
  class Producer;
  class Consumer;

  struct RawBytes {
    std::byte* data{nullptr};
    size_t size{0};
  };

  struct Chunk {
    T* data{nullptr};
    size_t size{0};
    explicit operator bool() const noexcept { return data != nullptr && size > 0; }
  };

  class Reservation {
   public:
    Reservation() = default;
    Reservation(const Reservation&) = delete;
    Reservation& operator=(const Reservation&) = delete;
    Reservation(Reservation&& other) noexcept : opaque_state_(other.opaque_state_) { other.opaque_state_ = nullptr; }
    Reservation& operator=(Reservation&& other) noexcept {
      if (this != &other) {
        cancel();
        delete static_cast<ReservationState*>(opaque_state_);
        opaque_state_ = other.opaque_state_;
        other.opaque_state_ = nullptr;
      }
      return *this;
    }

    explicit operator bool() const noexcept {
      const auto* rs = static_cast<const ReservationState*>(opaque_state_);
      return rs != nullptr && rs->active;
    }

    size_t capacity() const noexcept {
      const auto* rs = static_cast<const ReservationState*>(opaque_state_);
      return rs == nullptr ? 0 : rs->capacity;
    }

    size_t committed() const noexcept {
      const auto* rs = static_cast<const ReservationState*>(opaque_state_);
      return rs == nullptr ? 0 : rs->committed_count;
    }

    bool contiguous() const noexcept { return static_cast<bool>(*this); }

    RawBytes raw_bytes() noexcept {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active || rs->reservation.data == nullptr) {
        return {};
      }
      rs->raw_accessed = true;
      return RawBytes{reinterpret_cast<std::byte*>(rs->reservation.data), rs->capacity * sizeof(T)};
    }

    T* raw_objects() noexcept {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active) {
        return nullptr;
      }
      rs->raw_accessed = true;
      return rs->reservation.data;
    }

    template <typename... Args>
    T& emplace_back(Args&&... args) {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active) {
        throw std::runtime_error("v3 mpmc_variable Reservation is not active");
      }
      return construct_at(rs->constructed_prefix, std::forward<Args>(args)...);
    }

    template <typename... Args>
    T& construct_at(size_t index, Args&&... args) {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active) {
        throw std::runtime_error("v3 mpmc_variable Reservation is not active");
      }
      if (index != rs->constructed_prefix) {
        throw std::logic_error("v3 mpmc_variable Reservation only supports sequential construction");
      }
      if (index >= rs->capacity) {
        throw std::out_of_range("v3 mpmc_variable Reservation index out of range");
      }
      rs->reservation.data[index] = T(std::forward<Args>(args)...);
      ++rs->constructed_prefix;
      return rs->reservation.data[index];
    }

    void commit(size_t count) noexcept {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active || rs->owner == nullptr) {
        return;
      }
      size_t committable = std::min(count, rs->capacity);
      typename mpmc::VarSlotMq<T>::Producer producer(rs->owner->ring_);
      producer.Commit(rs->reservation, committable);
      rs->committed_count = committable;
      rs->active = false;
    }

    void cancel() noexcept {
      auto* rs = static_cast<ReservationState*>(opaque_state_);
      if (rs == nullptr || !rs->active || rs->owner == nullptr) {
        return;
      }
      typename mpmc::VarSlotMq<T>::Producer producer(rs->owner->ring_);
      producer.Commit(rs->reservation, 0);
      rs->active = false;
    }

    ~Reservation() {
      cancel();
      delete static_cast<ReservationState*>(opaque_state_);
      opaque_state_ = nullptr;
    }

   private:
    friend class Producer;
    explicit Reservation(void* opaque_state) noexcept : opaque_state_(opaque_state) {}
    void* opaque_state_{nullptr};
  };

  class Batch {
   public:
    Batch() = default;
    Batch(const Batch&) = delete;
    Batch& operator=(const Batch&) = delete;
    Batch(Batch&& other) noexcept : opaque_state_(other.opaque_state_) { other.opaque_state_ = nullptr; }
    Batch& operator=(Batch&& other) noexcept {
      if (this != &other) {
        release();
        delete static_cast<BatchState*>(opaque_state_);
        opaque_state_ = other.opaque_state_;
        other.opaque_state_ = nullptr;
      }
      return *this;
    }

    explicit operator bool() const noexcept {
      const auto* bs = static_cast<const BatchState*>(opaque_state_);
      return bs != nullptr && bs->active;
    }

    size_t size() const noexcept {
      const auto* bs = static_cast<const BatchState*>(opaque_state_);
      return bs == nullptr ? 0 : bs->size_hint;
    }

    Chunk next() noexcept {
      auto* bs = static_cast<BatchState*>(opaque_state_);
      if (bs == nullptr || !bs->active) {
        return {};
      }
      while (true) {
        auto packet = bs->packet.next();
        if (packet.size == 0) {
          return {};
        }
        return Chunk{packet.data, packet.size};
      }
    }

    void release() noexcept {
      auto* bs = static_cast<BatchState*>(opaque_state_);
      if (bs == nullptr || !bs->active || bs->owner == nullptr) {
        return;
      }
      typename mpmc::VarSlotMq<T>::Consumer consumer(bs->owner->ring_);
      consumer.Release(bs->packet);
      bs->active = false;
    }

    ~Batch() {
      release();
      delete static_cast<BatchState*>(opaque_state_);
      opaque_state_ = nullptr;
    }

   private:
    friend class Consumer;
    explicit Batch(void* opaque_state) noexcept : opaque_state_(opaque_state) {}
    void* opaque_state_{nullptr};
  };

  class Producer {
   public:
    explicit Producer(const std::shared_ptr<Queue>& queue) noexcept
        : queue_(queue), producer_(queue ? queue->ring_ : std::shared_ptr<mpmc::VarSlotMq<T>>{}) {}

    Reservation reserve(size_t count) noexcept {
      if (!queue_ || queue_->closed_.load(std::memory_order_relaxed) || count == 0) {
        return {};
      }
      auto r = producer_.Reserve(count);
      if (!r) {
        return {};
      }
      auto* rs = new ReservationState{};
      rs->owner = queue_;
      rs->reservation = r;
      rs->capacity = r.capacity;
      rs->active = true;
      return Reservation(rs);
    }

    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept {
      if (!queue_ || queue_->closed_.load(std::memory_order_relaxed) || count == 0) {
        return {};
      }
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      constexpr auto kPollSlice = std::chrono::milliseconds(1);
      while (true) {
        if (queue_->closed_.load(std::memory_order_relaxed)) {
          return {};
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
          return {};
        }
        const auto remain = std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now);
        const auto slice = std::min(remain, std::chrono::duration_cast<std::chrono::nanoseconds>(kPollSlice));
        auto r = producer_.ReserveOrWaitFor(count, detail::ToMillisCeil(slice));
        if (!r) {
          continue;
        }
        if (queue_->closed_.load(std::memory_order_relaxed)) {
          producer_.Commit(r, 0);
          return {};
        }
        auto* rs = new ReservationState{};
        rs->owner = queue_;
        rs->reservation = r;
        rs->capacity = r.capacity;
        rs->active = true;
        return Reservation(rs);
      }
    }

    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
      const auto now = std::chrono::steady_clock::now();
      if (deadline <= now) {
        return reserve(count);
      }
      return reserve_for(count, std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now));
    }

    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept {
      auto r = reserve(1);
      if (!r) {
        return false;
      }
      if constexpr (std::is_nothrow_constructible<T, Args...>::value) {
        r.emplace_back(std::forward<Args>(args)...);
      } else {
        try {
          r.emplace_back(std::forward<Args>(args)...);
        } catch (...) {
          r.cancel();
          return false;
        }
      }
      r.commit(1);
      return true;
    }

    template <typename... Args>
    void emplace(Args&&... args) {
      while (true) {
        auto r = reserve_for(1, std::chrono::milliseconds(1));
        if (!r) {
          if (queue_ && queue_->is_closed()) {
            return;
          }
          continue;
        }
        r.emplace_back(std::forward<Args>(args)...);
        r.commit(1);
        return;
      }
    }

    bool try_push(const T& value) noexcept {
      if (!queue_ || queue_->closed_.load(std::memory_order_relaxed)) {
        return false;
      }
      return producer_.TryPush(value);
    }

    bool try_push(T&& value) noexcept {
      if (!queue_ || queue_->closed_.load(std::memory_order_relaxed)) {
        return false;
      }
      return producer_.TryPush(std::move(value));
    }

    void push(const T& value) { emplace(value); }
    void push(T&& value) { emplace(std::move(value)); }

    void flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept {
      if (!queue_) {
        return;
      }
      producer_.Flush(detail::ToMillisCeil(timeout));
    }

   private:
    std::shared_ptr<Queue> queue_;
    typename mpmc::VarSlotMq<T>::Producer producer_;
  };

  class Consumer {
   public:
    explicit Consumer(const std::shared_ptr<Queue>& queue) noexcept
        : queue_(queue), consumer_(queue ? queue->ring_ : std::shared_ptr<mpmc::VarSlotMq<T>>{}) {}

    Batch read() noexcept {
      if (!queue_) {
        return {};
      }
      auto packet = consumer_.Read();
      if (!packet) {
        return {};
      }
      auto* bs = new BatchState{};
      bs->owner = queue_;
      bs->packet = packet;
      bs->size_hint = 0;
      bs->active = true;
      return Batch(bs);
    }

    Batch read_for(std::chrono::nanoseconds timeout) noexcept {
      if (!queue_) {
        return {};
      }
      auto packet = consumer_.ReadOrWait(detail::ToMillisCeil(timeout),
                                         [this] { return queue_->closed_.load(std::memory_order_relaxed); });
      if (!packet) {
        return {};
      }
      auto* bs = new BatchState{};
      bs->owner = queue_;
      bs->packet = packet;
      bs->size_hint = 0;
      bs->active = true;
      return Batch(bs);
    }

    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept {
      const auto now = std::chrono::steady_clock::now();
      if (deadline <= now) {
        return read();
      }
      return read_for(std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now));
    }

    bool try_pop(T& out) noexcept {
      if (!queue_) {
        return false;
      }
      return consumer_.TryPop(out);
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (std::chrono::steady_clock::now() < deadline) {
        if (try_pop(out)) {
          return true;
        }
        if (queue_ && queue_->closed_.load(std::memory_order_relaxed)) {
          return false;
        }
        std::this_thread::yield();
      }
      return false;
    }

    void pop(T& out) {
      while (!try_pop(out)) {
        if (queue_ && queue_->closed_.load(std::memory_order_relaxed)) {
          return;
        }
        std::this_thread::yield();
      }
    }

   private:
    std::shared_ptr<Queue> queue_;
    typename mpmc::VarSlotMq<T>::Consumer consumer_;
  };

  static std::shared_ptr<Queue> Create(const QueueOptions& options = QueueOptions{}) {
    return std::shared_ptr<Queue>(new Queue(options));
  }

  void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed && ring_) {
      ring_->Notify();
    }
  }
  bool is_closed() const noexcept { return closed_.load(std::memory_order_relaxed); }

 private:
  struct ReservationState {
    std::shared_ptr<Queue> owner;
    typename mpmc::VarSlotMq<T>::Reservation reservation;
    size_t capacity{0};
    size_t constructed_prefix{0};
    size_t committed_count{0};
    bool raw_accessed{false};
    bool active{false};
  };

  struct BatchState {
    std::shared_ptr<Queue> owner;
    typename mpmc::VarSlotMq<T>::DataPacket packet{};
    size_t size_hint{0};
    bool active{false};
  };

  std::shared_ptr<mpmc::VarSlotMq<T>> ring_;
  std::atomic<bool> closed_{false};

  explicit Queue(const QueueOptions& options)
      : ring_(mpmc::VarSlotMq<T>::CreateWithLayout(options.meta_capacity,
                                                   options.payload_capacity,
                                                   true,
                                                   options.enable_wrap)) {}
};

}  // namespace v3
}  // namespace zeroring


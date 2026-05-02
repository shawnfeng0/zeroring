#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <new>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace zeroring {
namespace v3 {

// Wait policy used by reserve/read blocking variants.
// kBusySpin and kYield are low-latency/high-CPU modes.
// kPark and kHybridSpinThenPark trade latency for lower CPU usage.
enum class WaitStrategy : uint8_t {
  kBusySpin,
  kYield,
  kPark,
  kHybridSpinThenPark,
};

// Controls how much internal metric data the queue should collect.
enum class TelemetryLevel : uint8_t {
  kOff,
  kBasic,
  kDetailed,
};

// Common error categories used by timeout/non-blocking operations.
enum class QueueErrc : uint8_t {
  kNone,
  kTimeout,
  kFull,
  kEmpty,
  kCancelled,
  kInvalidCommit,
  kOutOfMemory,
  kShutdown,
};

// Construction options for Queue<T, Traits>.
// meta_capacity and payload_capacity are interpreted by Traits:
// - fixed traits may use only meta_capacity
// - variable traits may consume both capacities
struct QueueOptions {
  size_t meta_capacity{1024};
  size_t payload_capacity{1024};
  bool enable_wrap{true};
  WaitStrategy wait_strategy{WaitStrategy::kHybridSpinThenPark};
  // Used by low-level wait loops in queue specializations.
  // `spin_limit` controls relax-iterations before yielding/parking in hybrid mode.
  size_t spin_limit{64};
  // Additional yields after spin_limit and before parking in hybrid mode.
  // 0 keeps the previous behavior (spin then park directly).
  size_t yield_after{0};
  std::chrono::nanoseconds park_duration{std::chrono::microseconds(50)};
  std::pmr::memory_resource* memory{std::pmr::get_default_resource()};
  TelemetryLevel telemetry{TelemetryLevel::kBasic};
};

namespace traits {

// Single producer, single consumer, fixed payload topology.
struct spsc_fixed {};
// Single producer, single consumer, variable payload topology.
struct spsc_variable {};
// Multi producer, multi consumer, fixed payload topology.
struct mpmc_fixed {};
// Multi producer, multi consumer, variable payload topology.
struct mpmc_variable {};

}  // namespace traits

template <typename T, typename Traits = traits::mpmc_variable>
class Queue {
 private:
  struct SharedState;
  struct ReservationState;
  struct BatchState;

 public:

  // Raw untyped writable bytes returned by Reservation::raw_bytes().
  // Size is in bytes and may be smaller than requested count depending on policy.
  struct RawBytes {
    std::byte* data{nullptr};
    size_t size{0};
  };

  // Typed chunk returned by Batch::next().
  // A batch may contain one or multiple chunks (for wrap/segmented payload).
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

    // True when this handle owns an active producer claim.
    explicit operator bool() const noexcept;
    // Maximum number of elements writable through this reservation.
    size_t capacity() const noexcept;
    // Number of elements currently marked for publish by commit().
    size_t committed() const noexcept;
    // Whether writable region is physically contiguous for typed/raw access.
    bool contiguous() const noexcept;

    // Returns writable raw bytes for zero-copy codecs/serialization.
    // No object construction is implied by this call.
    RawBytes raw_bytes() noexcept;
    // Returns writable typed storage. Caller must follow construction rules.
    // For non-trivial T, prefer emplace_back/construct_at.
    T* raw_objects() noexcept;

    // Constructs the next element at the tail of the reserved prefix.
    // Intended for sequential producer construction (vector-like emplace_back).
    template <typename... Args>
    T& emplace_back(Args&&... args);

    // Constructs element at an explicit reservation-local index.
    // Caller must avoid holes unless implementation explicitly supports sparse publish.
    template <typename... Args>
    T& construct_at(size_t index, Args&&... args);

    // Publishes the prefix [0, count). Published elements become visible to consumers.
    // count must be <= capacity and must not exceed constructed element count.
    void commit(size_t count) noexcept;
    // Drops this reservation and reclaims all uncommitted capacity.
    // Must destroy any already-constructed but unpublished elements.
    void cancel() noexcept;

    // RAII safety: if still active, behaves like cancel().
    ~Reservation();

   private:
    friend class Producer;
    friend class Queue;
    explicit Reservation(void* opaque_state) noexcept;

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

    // True when this handle owns consumer-visible data pending release.
    explicit operator bool() const noexcept;
    // Total element count claimed by this batch.
    size_t size() const noexcept;

    // Returns the next readable chunk; returns empty chunk when exhausted.
    Chunk next() noexcept;
    // Finalizes the batch: marks consumed elements reusable by producers.
    // For object payloads, this is where destruction is performed.
    void release() noexcept;

    // RAII safety: if still active, behaves like release().
    ~Batch();

   private:
    friend class Consumer;
    friend class Queue;
    explicit Batch(void* opaque_state) noexcept;

    void* opaque_state_{nullptr};
  };

  class Producer {
   public:
    // Producer view bound to a queue instance.
    explicit Producer(const std::shared_ptr<Queue>& queue) noexcept;

    // Non-blocking claim attempt. Returns invalid reservation on failure.
    Reservation reserve(size_t count) noexcept;
    // Waits up to timeout for capacity.
    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept;
    // Waits until deadline for capacity.
    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept;

    // Convenience API equivalent to reserve(1) + in-place construction + commit(1).
    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept;

    // Blocking/strategy-dependent variant of try_emplace.
    template <typename... Args>
    void emplace(Args&&... args);

    // Convenience push APIs (typically implemented via emplace).
    bool try_push(const T& value) noexcept;
    bool try_push(T&& value) noexcept;
    void push(const T& value);
    void push(T&& value);

    // Waits until currently published work is observable/consumable by queue policy.
    void flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept;

   private:
    std::shared_ptr<Queue> queue_;
  };

  class Consumer {
   public:
    // Consumer view bound to a queue instance.
    explicit Consumer(const std::shared_ptr<Queue>& queue) noexcept;

    // Non-blocking read claim.
    Batch read() noexcept;
    // Waits up to timeout for readable data.
    Batch read_for(std::chrono::nanoseconds timeout) noexcept;
    // Waits until deadline for readable data.
    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept;

    // Single-element convenience APIs, typically move out of queue storage.
    bool try_pop(T& out) noexcept;
    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept;
    void pop(T& out);

   private:
    std::shared_ptr<Queue> queue_;
  };

  // Creates a queue instance with the given options and trait topology.
  static std::shared_ptr<Queue> Create(const QueueOptions& options = QueueOptions{});

  // Transitions queue to shutdown state: new producer claims fail, consumers may drain remaining data.
  void close() noexcept;
  // Returns whether close() has been requested.
  bool is_closed() const noexcept;

 private:
  enum class SlotState : uint8_t {
    kEmpty,
    kClaimed,
    kReady,
  };

  using Storage = typename std::aligned_storage<sizeof(T), alignof(T)>::type;

  struct SharedState {
    explicit SharedState(size_t cap) : storage(cap), states(cap, SlotState::kEmpty), constructed(cap, 0), capacity(cap) {}

    std::mutex mu;
    std::condition_variable cv_not_full;
    std::condition_variable cv_not_empty;
    std::vector<Storage> storage;
    std::vector<SlotState> states;
    std::vector<uint8_t> constructed;
    size_t capacity{0};
    size_t head{0};
    size_t tail{0};
    size_t used{0};
    size_t claimed{0};
    bool read_claim_active{false};
    bool closed{false};
  };

  struct ReservationState {
    std::shared_ptr<SharedState> shared;
    size_t start{0};
    size_t capacity{0};
    size_t constructed_prefix{0};
    size_t committed_count{0};
    bool raw_accessed{false};
    bool active{false};
  };

  struct BatchState {
    std::shared_ptr<SharedState> shared;
    size_t start{0};
    size_t size{0};
    size_t next_offset{0};
    bool active{false};
  };

  static size_t Advance(const SharedState& state, size_t index, size_t count) {
    return (index + count) % state.capacity;
  }

  static T* SlotPtr(SharedState& state, size_t index) {
    return reinterpret_cast<T*>(&state.storage[index]);
  }

  static const T* SlotPtr(const SharedState& state, size_t index) {
    return reinterpret_cast<const T*>(&state.storage[index]);
  }

  static void DestroySlotValue(SharedState& state, size_t index) noexcept {
    if (state.constructed[index] == 0) {
      return;
    }
    if (!std::is_trivially_destructible<T>::value) {
      SlotPtr(state, index)->~T();
    }
    state.constructed[index] = 0;
  }

  static size_t FreeSlots(const SharedState& state) {
    return state.capacity - state.used - state.claimed;
  }

  static void FillStateRange(SharedState& state, size_t start, size_t count, SlotState value) {
    if (count == 0) {
      return;
    }
    if (count == 1) {
      state.states[start] = value;
      return;
    }
    const size_t first = std::min(count, state.capacity - start);
    std::fill(state.states.begin() + static_cast<std::ptrdiff_t>(start),
              state.states.begin() + static_cast<std::ptrdiff_t>(start + first), value);
    if (first < count) {
      const size_t second = count - first;
      std::fill(state.states.begin(), state.states.begin() + static_cast<std::ptrdiff_t>(second), value);
    }
  }

  static void ClearConstructedRange(SharedState& state, size_t start, size_t count) {
    if constexpr (std::is_trivially_copyable<T>::value) {
      return;
    }
    if (count == 0) {
      return;
    }
    if (count == 1) {
      state.constructed[start] = 0;
      return;
    }
    const size_t first = std::min(count, state.capacity - start);
    std::fill(state.constructed.begin() + static_cast<std::ptrdiff_t>(start),
              state.constructed.begin() + static_cast<std::ptrdiff_t>(start + first), 0);
    if (first < count) {
      const size_t second = count - first;
      std::fill(state.constructed.begin(), state.constructed.begin() + static_cast<std::ptrdiff_t>(second), 0);
    }
  }

  static void NotifyNotEmpty(SharedState& state) {
    if constexpr (std::is_same<Traits, traits::spsc_fixed>::value ||
                  std::is_same<Traits, traits::spsc_variable>::value) {
      state.cv_not_empty.notify_one();
    } else {
      state.cv_not_empty.notify_all();
    }
  }

  static void NotifyNotFull(SharedState& state) {
    if constexpr (std::is_same<Traits, traits::spsc_fixed>::value ||
                  std::is_same<Traits, traits::spsc_variable>::value) {
      state.cv_not_full.notify_one();
    } else {
      state.cv_not_full.notify_all();
    }
  }

  static void SkipHeadEmptyLocked(SharedState& state) {
    if (state.used == 0) {
      return;
    }
    while (state.states[state.head] == SlotState::kEmpty) {
      state.head = Advance(state, state.head, 1);
    }
  }

  static bool HasReadableLocked(SharedState& state) {
    if (state.read_claim_active || state.used == 0) {
      return false;
    }
    SkipHeadEmptyLocked(state);
    return state.used > 0 && state.states[state.head] == SlotState::kReady;
  }

  static size_t CountReadyPrefixLocked(const SharedState& state) {
    if (state.used == 0) {
      return 0;
    }
    size_t count = 0;
    const size_t first_limit = std::min(state.used, state.capacity - state.head);
    while (count < first_limit && state.states[state.head + count] == SlotState::kReady) {
      ++count;
    }
    if (count < first_limit) {
      return count;
    }
    const size_t remain = state.used - count;
    size_t tail_count = 0;
    while (tail_count < remain && state.states[tail_count] == SlotState::kReady) {
      ++tail_count;
    }
    return count + tail_count;
  }

  std::shared_ptr<SharedState> shared_;
  explicit Queue(const QueueOptions& options);
};

template <typename T, typename Traits>
inline Queue<T, Traits>::Reservation::Reservation(void* opaque_state) noexcept : opaque_state_(opaque_state) {}

template <typename T, typename Traits>
inline Queue<T, Traits>::Batch::Batch(void* opaque_state) noexcept : opaque_state_(opaque_state) {}

template <typename T, typename Traits>
inline Queue<T, Traits>::Reservation::operator bool() const noexcept {
  using QueueT = Queue<T, Traits>;
  const auto* rs = static_cast<const typename QueueT::ReservationState*>(opaque_state_);
  return rs != nullptr && rs->active;
}

template <typename T, typename Traits>
inline size_t Queue<T, Traits>::Reservation::capacity() const noexcept {
  using QueueT = Queue<T, Traits>;
  const auto* rs = static_cast<const typename QueueT::ReservationState*>(opaque_state_);
  return rs == nullptr ? 0 : rs->capacity;
}

template <typename T, typename Traits>
inline size_t Queue<T, Traits>::Reservation::committed() const noexcept {
  using QueueT = Queue<T, Traits>;
  const auto* rs = static_cast<const typename QueueT::ReservationState*>(opaque_state_);
  return rs == nullptr ? 0 : rs->committed_count;
}

template <typename T, typename Traits>
inline bool Queue<T, Traits>::Reservation::contiguous() const noexcept {
  using QueueT = Queue<T, Traits>;
  const auto* rs = static_cast<const typename QueueT::ReservationState*>(opaque_state_);
  if (rs == nullptr || rs->shared == nullptr || rs->capacity == 0) {
    return false;
  }
  return rs->start + rs->capacity <= rs->shared->capacity;
}

template <typename T, typename Traits>
inline typename Queue<T, Traits>::RawBytes Queue<T, Traits>::Reservation::raw_bytes() noexcept {
  using QueueT = Queue<T, Traits>;
  auto* rs = static_cast<typename QueueT::ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active || !contiguous()) {
    return RawBytes{};
  }
  rs->raw_accessed = true;
  return RawBytes{reinterpret_cast<std::byte*>(QueueT::SlotPtr(*rs->shared, rs->start)), rs->capacity * sizeof(T)};
}

template <typename T, typename Traits>
inline T* Queue<T, Traits>::Reservation::raw_objects() noexcept {
  using QueueT = Queue<T, Traits>;
  auto* rs = static_cast<typename QueueT::ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active || !contiguous()) {
    return nullptr;
  }
  rs->raw_accessed = true;
  return QueueT::SlotPtr(*rs->shared, rs->start);
}

template <typename T, typename Traits>
template <typename... Args>
inline T& Queue<T, Traits>::Reservation::emplace_back(Args&&... args) {
  using QueueT = Queue<T, Traits>;
  auto* rs = static_cast<typename QueueT::ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active) {
    throw std::runtime_error("v3 Reservation is not active");
  }
  if (rs->constructed_prefix >= rs->capacity) {
    throw std::out_of_range("v3 Reservation emplace_back exceeds capacity");
  }
  return construct_at(rs->constructed_prefix, std::forward<Args>(args)...);
}

template <typename T, typename Traits>
template <typename... Args>
inline T& Queue<T, Traits>::Reservation::construct_at(size_t index, Args&&... args) {
  using QueueT = Queue<T, Traits>;
  auto* rs = static_cast<typename QueueT::ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active) {
    throw std::runtime_error("v3 Reservation is not active");
  }
  if (index != rs->constructed_prefix) {
    throw std::logic_error("v3 Reservation only supports sequential construction");
  }
  if (index >= rs->capacity) {
    throw std::out_of_range("v3 Reservation construct_at index out of range");
  }

  auto& state = *rs->shared;
  const size_t slot_index = QueueT::Advance(state, rs->start, index);
  if constexpr (!std::is_trivially_copyable<T>::value) {
    if (state.states[slot_index] != QueueT::SlotState::kClaimed) {
      throw std::runtime_error("v3 Reservation construct_at on non-claimed slot");
    }
  } else if (state.states[slot_index] == QueueT::SlotState::kEmpty) {
    throw std::runtime_error("v3 Reservation construct_at on non-claimed slot");
  }

  T* ptr = QueueT::SlotPtr(state, slot_index);
  new (ptr) T(std::forward<Args>(args)...);
  if constexpr (!std::is_trivially_copyable<T>::value) {
    state.constructed[slot_index] = 1;
  }
  ++rs->constructed_prefix;
  return *ptr;
}

template <typename T, typename Traits>
inline void Queue<T, Traits>::Reservation::commit(size_t count) noexcept {
  using QueueT = Queue<T, Traits>;
  auto* rs = static_cast<typename QueueT::ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active || rs->shared == nullptr) {
    return;
  }

  auto& state = *rs->shared;
  std::unique_lock<std::mutex> lock(state.mu);

  const size_t bounded = std::min(count, rs->capacity);
  size_t committable = bounded;
  if (!std::is_trivially_copyable<T>::value) {
    committable = std::min(committable, rs->constructed_prefix);
  }
  const bool was_empty = (state.used == 0);
  const bool was_full = (QueueT::FreeSlots(state) == 0);

  QueueT::FillStateRange(state, rs->start, committable, QueueT::SlotState::kReady);
  if constexpr (!std::is_trivially_copyable<T>::value) {
    for (size_t i = 0; i < committable; ++i) {
      const size_t index = QueueT::Advance(state, rs->start, i);
      if (state.constructed[index] == 0) {
        state.constructed[index] = 1;
      }
    }
  }

  const size_t unpublished = rs->capacity - committable;
  if (unpublished > 0) {
    if constexpr (!std::is_trivially_destructible<T>::value) {
      for (size_t i = committable; i < rs->capacity; ++i) {
        const size_t index = QueueT::Advance(state, rs->start, i);
        QueueT::DestroySlotValue(state, index);
      }
    }
    QueueT::FillStateRange(state, QueueT::Advance(state, rs->start, committable), unpublished, QueueT::SlotState::kEmpty);
    QueueT::ClearConstructedRange(state, QueueT::Advance(state, rs->start, committable), unpublished);
  }

  rs->committed_count = committable;
  rs->active = false;
  state.claimed -= rs->capacity;
  state.used += committable;

  const bool notify_not_empty = (committable > 0 && was_empty);
  const bool notify_not_full = (was_full && QueueT::FreeSlots(state) > 0);
  lock.unlock();

  if (notify_not_empty) {
    QueueT::NotifyNotEmpty(state);
  }
  if (notify_not_full) {
    QueueT::NotifyNotFull(state);
  }
}

template <typename T, typename Traits>
inline void Queue<T, Traits>::Reservation::cancel() noexcept {
  using QueueT = Queue<T, Traits>;
  auto* rs = static_cast<typename QueueT::ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active || rs->shared == nullptr) {
    return;
  }

  auto& state = *rs->shared;
  std::unique_lock<std::mutex> lock(state.mu);
  const bool was_full = (QueueT::FreeSlots(state) == 0);
  if constexpr (!std::is_trivially_destructible<T>::value) {
    for (size_t i = 0; i < rs->capacity; ++i) {
      const size_t index = QueueT::Advance(state, rs->start, i);
      QueueT::DestroySlotValue(state, index);
    }
  }
  QueueT::FillStateRange(state, rs->start, rs->capacity, QueueT::SlotState::kEmpty);
  QueueT::ClearConstructedRange(state, rs->start, rs->capacity);
  state.claimed -= rs->capacity;
  rs->active = false;
  lock.unlock();
  if (was_full) {
    QueueT::NotifyNotFull(state);
  }
}

template <typename T, typename Traits>
inline Queue<T, Traits>::Reservation::~Reservation() {
  using QueueT = Queue<T, Traits>;
  cancel();
  delete static_cast<typename QueueT::ReservationState*>(opaque_state_);
  opaque_state_ = nullptr;
}

template <typename T, typename Traits>
inline Queue<T, Traits>::Batch::operator bool() const noexcept {
  using QueueT = Queue<T, Traits>;
  const auto* bs = static_cast<const typename QueueT::BatchState*>(opaque_state_);
  return bs != nullptr && bs->active;
}

template <typename T, typename Traits>
inline size_t Queue<T, Traits>::Batch::size() const noexcept {
  using QueueT = Queue<T, Traits>;
  const auto* bs = static_cast<const typename QueueT::BatchState*>(opaque_state_);
  return bs == nullptr ? 0 : bs->size;
}

template <typename T, typename Traits>
inline typename Queue<T, Traits>::Chunk Queue<T, Traits>::Batch::next() noexcept {
  using QueueT = Queue<T, Traits>;
  auto* bs = static_cast<typename QueueT::BatchState*>(opaque_state_);
  if (bs == nullptr || !bs->active || bs->shared == nullptr || bs->next_offset >= bs->size) {
    return Chunk{};
  }

  auto& state = *bs->shared;
  const size_t start = QueueT::Advance(state, bs->start, bs->next_offset);
  const size_t max_before_wrap = state.capacity - start;
  const size_t remaining = bs->size - bs->next_offset;
  const size_t chunk_size = std::min(max_before_wrap, remaining);
  bs->next_offset += chunk_size;
  return Chunk{QueueT::SlotPtr(state, start), chunk_size};
}

template <typename T, typename Traits>
inline void Queue<T, Traits>::Batch::release() noexcept {
  using QueueT = Queue<T, Traits>;
  auto* bs = static_cast<typename QueueT::BatchState*>(opaque_state_);
  if (bs == nullptr || !bs->active || bs->shared == nullptr) {
    return;
  }

  auto& state = *bs->shared;
  std::unique_lock<std::mutex> lock(state.mu);
  const bool was_full = (QueueT::FreeSlots(state) == 0);
  if constexpr (!std::is_trivially_destructible<T>::value) {
    for (size_t i = 0; i < bs->size; ++i) {
      const size_t index = QueueT::Advance(state, bs->start, i);
      QueueT::DestroySlotValue(state, index);
    }
  }
  QueueT::FillStateRange(state, bs->start, bs->size, QueueT::SlotState::kEmpty);
  QueueT::ClearConstructedRange(state, bs->start, bs->size);
  state.head = QueueT::Advance(state, bs->start, bs->size);
  state.used -= bs->size;
  state.read_claim_active = false;
  bs->active = false;
  lock.unlock();
  if (was_full) {
    QueueT::NotifyNotFull(state);
  }
}

template <typename T, typename Traits>
inline Queue<T, Traits>::Batch::~Batch() {
  using QueueT = Queue<T, Traits>;
  release();
  delete static_cast<typename QueueT::BatchState*>(opaque_state_);
  opaque_state_ = nullptr;
}

template <typename T, typename Traits>
inline Queue<T, Traits>::Producer::Producer(const std::shared_ptr<Queue>& queue) noexcept : queue_(queue) {}

template <typename T, typename Traits>
inline typename Queue<T, Traits>::Reservation Queue<T, Traits>::Producer::reserve(size_t count) noexcept {
  if (!queue_ || count == 0) {
    return Reservation{};
  }
  auto& state = *queue_->shared_;
  std::lock_guard<std::mutex> lock(state.mu);
  if (state.closed || count > state.capacity || Queue<T, Traits>::FreeSlots(state) < count) {
    return Reservation{};
  }

  const size_t start = state.tail;
  Queue<T, Traits>::FillStateRange(state, start, count, Queue<T, Traits>::SlotState::kClaimed);
  Queue<T, Traits>::ClearConstructedRange(state, start, count);
  state.tail = Queue<T, Traits>::Advance(state, state.tail, count);
  state.claimed += count;

  auto* rs = new typename Queue<T, Traits>::ReservationState{};
  rs->shared = queue_->shared_;
  rs->start = start;
  rs->capacity = count;
  rs->active = true;
  return Reservation(rs);
}

template <typename T, typename Traits>
inline typename Queue<T, Traits>::Reservation Queue<T, Traits>::Producer::reserve_for(
    size_t count, std::chrono::nanoseconds timeout) noexcept {
  if (!queue_ || count == 0) {
    return Reservation{};
  }
  auto& state = *queue_->shared_;
  std::unique_lock<std::mutex> lock(state.mu);
  const bool ready = state.cv_not_full.wait_for(lock, timeout, [&state, count]() {
    return state.closed || (count <= state.capacity && Queue<T, Traits>::FreeSlots(state) >= count);
  });
  if (!ready || state.closed || count > state.capacity || Queue<T, Traits>::FreeSlots(state) < count) {
    return Reservation{};
  }

  const size_t start = state.tail;
  Queue<T, Traits>::FillStateRange(state, start, count, Queue<T, Traits>::SlotState::kClaimed);
  Queue<T, Traits>::ClearConstructedRange(state, start, count);
  state.tail = Queue<T, Traits>::Advance(state, state.tail, count);
  state.claimed += count;

  auto* rs = new typename Queue<T, Traits>::ReservationState{};
  rs->shared = queue_->shared_;
  rs->start = start;
  rs->capacity = count;
  rs->active = true;
  return Reservation(rs);
}

template <typename T, typename Traits>
inline typename Queue<T, Traits>::Reservation Queue<T, Traits>::Producer::reserve_until(
    size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
  if (!queue_ || count == 0) {
    return Reservation{};
  }
  const auto now = std::chrono::steady_clock::now();
  if (deadline <= now) {
    return reserve(count);
  }
  return reserve_for(count, std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now));
}

template <typename T, typename Traits>
template <typename... Args>
inline bool Queue<T, Traits>::Producer::try_emplace(Args&&... args) noexcept {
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

template <typename T, typename Traits>
template <typename... Args>
inline void Queue<T, Traits>::Producer::emplace(Args&&... args) {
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

template <typename T, typename Traits>
inline bool Queue<T, Traits>::Producer::try_push(const T& value) noexcept {
  if constexpr (std::is_trivially_copyable<T>::value) {
    auto r = reserve(1);
    if (!r) {
      return false;
    }
    T* ptr = r.raw_objects();
    if (ptr == nullptr) {
      r.cancel();
      return false;
    }
    ptr[0] = value;
    r.commit(1);
    return true;
  }
  return try_emplace(value);
}

template <typename T, typename Traits>
inline bool Queue<T, Traits>::Producer::try_push(T&& value) noexcept {
  if constexpr (std::is_trivially_copyable<T>::value) {
    auto r = reserve(1);
    if (!r) {
      return false;
    }
    T* ptr = r.raw_objects();
    if (ptr == nullptr) {
      r.cancel();
      return false;
    }
    ptr[0] = std::move(value);
    r.commit(1);
    return true;
  }
  return try_emplace(std::move(value));
}


template <typename T, typename Traits>
inline void Queue<T, Traits>::Producer::flush(std::chrono::nanoseconds /*timeout*/) noexcept {}

template <typename T, typename Traits>
inline Queue<T, Traits>::Consumer::Consumer(const std::shared_ptr<Queue>& queue) noexcept : queue_(queue) {}

template <typename T, typename Traits>
inline typename Queue<T, Traits>::Batch Queue<T, Traits>::Consumer::read() noexcept {
  if (!queue_) {
    return Batch{};
  }
  auto& state = *queue_->shared_;
  std::lock_guard<std::mutex> lock(state.mu);
  if (!Queue<T, Traits>::HasReadableLocked(state)) {
    return Batch{};
  }

  const size_t start = state.head;
  const size_t count = Queue<T, Traits>::CountReadyPrefixLocked(state);
  if (count == 0) {
    return Batch{};
  }
  state.read_claim_active = true;

  auto* bs = new typename Queue<T, Traits>::BatchState{};
  bs->shared = queue_->shared_;
  bs->start = start;
  bs->size = count;
  bs->active = true;
  return Batch(bs);
}

template <typename T, typename Traits>
inline typename Queue<T, Traits>::Batch Queue<T, Traits>::Consumer::read_for(std::chrono::nanoseconds timeout) noexcept {
  if (!queue_) {
    return Batch{};
  }
  auto& state = *queue_->shared_;
  std::unique_lock<std::mutex> lock(state.mu);
  const bool ready = state.cv_not_empty.wait_for(lock, timeout, [&state]() {
    return Queue<T, Traits>::HasReadableLocked(state) || state.closed;
  });
  if (!ready || !Queue<T, Traits>::HasReadableLocked(state)) {
    return Batch{};
  }

  const size_t start = state.head;
  const size_t count = Queue<T, Traits>::CountReadyPrefixLocked(state);
  if (count == 0) {
    return Batch{};
  }
  state.read_claim_active = true;

  auto* bs = new typename Queue<T, Traits>::BatchState{};
  bs->shared = queue_->shared_;
  bs->start = start;
  bs->size = count;
  bs->active = true;
  return Batch(bs);
}

template <typename T, typename Traits>
inline typename Queue<T, Traits>::Batch Queue<T, Traits>::Consumer::read_until(
    std::chrono::steady_clock::time_point deadline) noexcept {
  const auto now = std::chrono::steady_clock::now();
  if (deadline <= now) {
    return read();
  }
  return read_for(std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now));
}

template <typename T, typename Traits>
inline bool Queue<T, Traits>::Consumer::try_pop(T& out) noexcept {
  if (!queue_) {
    return false;
  }
  auto& state = *queue_->shared_;
  std::unique_lock<std::mutex> lock(state.mu);
  if (!Queue<T, Traits>::HasReadableLocked(state)) {
    return false;
  }
  const bool was_full = (Queue<T, Traits>::FreeSlots(state) == 0);

  const size_t index = state.head;
  out = std::move(*Queue<T, Traits>::SlotPtr(state, index));
  Queue<T, Traits>::DestroySlotValue(state, index);
  state.states[index] = Queue<T, Traits>::SlotState::kEmpty;
  state.head = Queue<T, Traits>::Advance(state, state.head, 1);
  --state.used;
  lock.unlock();
  if (was_full) {
    Queue<T, Traits>::NotifyNotFull(state);
  }
  return true;
}

template <typename T, typename Traits>
inline bool Queue<T, Traits>::Consumer::pop_for(T& out, std::chrono::nanoseconds timeout) noexcept {
  if (!queue_) {
    return false;
  }

  auto& state = *queue_->shared_;
  std::unique_lock<std::mutex> lock(state.mu);
  const bool ready = state.cv_not_empty.wait_for(lock, timeout, [&state]() {
    return Queue<T, Traits>::HasReadableLocked(state) || state.closed;
  });
  if (!ready || !Queue<T, Traits>::HasReadableLocked(state)) {
    return false;
  }
  const bool was_full = (Queue<T, Traits>::FreeSlots(state) == 0);

  const size_t index = state.head;
  out = std::move(*Queue<T, Traits>::SlotPtr(state, index));
  Queue<T, Traits>::DestroySlotValue(state, index);
  state.states[index] = Queue<T, Traits>::SlotState::kEmpty;
  state.head = Queue<T, Traits>::Advance(state, state.head, 1);
  --state.used;
  lock.unlock();
  if (was_full) {
    Queue<T, Traits>::NotifyNotFull(state);
  }
  return true;
}

template <typename T, typename Traits>
inline void Queue<T, Traits>::Consumer::pop(T& out) {
  while (!pop_for(out, std::chrono::milliseconds(1))) {
    if (queue_ && queue_->is_closed()) {
      return;
    }
  }
}

template <typename T, typename Traits>
inline std::shared_ptr<Queue<T, Traits>> Queue<T, Traits>::Create(const QueueOptions& options) {
  return std::shared_ptr<Queue>(new Queue(options));
}

template <typename T, typename Traits>
inline void Queue<T, Traits>::close() noexcept {
  std::lock_guard<std::mutex> lock(shared_->mu);
  shared_->closed = true;
  shared_->cv_not_empty.notify_all();
  shared_->cv_not_full.notify_all();
}

template <typename T, typename Traits>
inline bool Queue<T, Traits>::is_closed() const noexcept {
  std::lock_guard<std::mutex> lock(shared_->mu);
  return shared_->closed;
}

template <typename T, typename Traits>
inline Queue<T, Traits>::Queue(const QueueOptions& options)
    : shared_(std::make_shared<SharedState>(std::max<size_t>(1, options.meta_capacity))) {}

}  // namespace v3
}  // namespace zeroring

#include "v3_spsc_lockfree_impl.h"
#include "v3_mpmc_impl.h"

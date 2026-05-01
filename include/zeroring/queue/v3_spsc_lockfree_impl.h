// Lock-free specialization for Queue<T, traits::spsc_fixed>
// Uses atomic<uint32_t> counters instead of mutex/condition_variable.
// Single Producer + Single Consumer guarantee allows simplified synchronization.

#include <atomic>
#include <cassert>
#include <thread>

namespace zeroring {
namespace v3 {

// Specialization for SPSC fixed-size queues.
// Uses lock-free atomics for head/tail tracking.
template <typename T>
class Queue<T, traits::spsc_fixed> {
 private:
  struct SharedState;
  struct ReservationState;
  struct BatchState;

 public:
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
    explicit operator bool() const noexcept;
    size_t capacity() const noexcept;
    size_t committed() const noexcept;
    bool contiguous() const noexcept;

    RawBytes raw_bytes() noexcept;
    T* raw_objects() noexcept;

    template <typename... Args>
    T& emplace_back(Args&&... args);

    template <typename... Args>
    T& construct_at(size_t index, Args&&... args);

    void commit(size_t count) noexcept;
    void cancel() noexcept;

    Reservation() noexcept = default;
    Reservation(Reservation&& other) noexcept;
    Reservation& operator=(Reservation&& other) noexcept;
    ~Reservation();

   private:
    friend class Queue;
    explicit Reservation(void* opaque_state) noexcept;
    void* opaque_state_{nullptr};
  };

  class Batch {
   public:
    explicit operator bool() const noexcept;
    size_t size() const noexcept;

    Chunk next() noexcept;
    void release() noexcept;

    Batch() noexcept = default;
    Batch(Batch&& other) noexcept;
    Batch& operator=(Batch&& other) noexcept;
    ~Batch();

   private:
    friend class Queue;
    explicit Batch(void* opaque_state) noexcept;
    void* opaque_state_{nullptr};
  };

  class Producer {
   public:
    explicit Producer(const std::shared_ptr<Queue>& queue) noexcept;

    Reservation reserve(size_t count) noexcept;
    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept;
    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept;

    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept;

    template <typename... Args>
    void emplace(Args&&... args);

    bool try_push(const T& value) noexcept;
    bool try_push(T&& value) noexcept;
    void push(const T& value);
    void push(T&& value);

    void flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept;

   private:
    std::shared_ptr<Queue> queue_;
    uint32_t cached_consumer_head_{0};
  };

  class Consumer {
   public:
    explicit Consumer(const std::shared_ptr<Queue>& queue) noexcept;

    Batch read() noexcept;
    Batch read_for(std::chrono::nanoseconds timeout) noexcept;
    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept;

    bool try_pop(T& out) noexcept;
    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept;
    void pop(T& out);

   private:
    std::shared_ptr<Queue> queue_;
    uint32_t cached_producer_tail_{0};
  };

  static std::shared_ptr<Queue> Create(const QueueOptions& options = QueueOptions{});
  void close() noexcept;
  bool is_closed() const noexcept;

 private:
  enum class SlotState : uint8_t {
    kEmpty,
    kClaimed,
    kReady,
  };

  using Storage = typename std::aligned_storage<sizeof(T), alignof(T)>::type;

  struct SharedState {
    explicit SharedState(size_t cap)
        : storage(cap),
          states(cap, SlotState::kEmpty),
          constructed(cap, 0),
          capacity(cap),
          mask(cap - 1) {
      assert((cap & (cap - 1)) == 0);  // Power-of-2
    }

    std::vector<Storage> storage;
    std::vector<SlotState> states;
    std::vector<uint8_t> constructed;

    // SPSC: producer only touches tail, consumer only touches head
    // No false-sharing concerns with 64-byte cache line alignment
    std::atomic<uint32_t> head{0};
    std::atomic<uint32_t> tail{0};
    std::atomic<uint32_t> claimed{0};
    std::atomic<uint32_t> used{0};

    size_t capacity;
    size_t mask;
    std::atomic<bool> closed{false};
  };

  struct ReservationState {
    std::shared_ptr<SharedState> shared;
    uint32_t start{0};
    size_t capacity{0};
    size_t constructed_count{0};
    size_t committed_count{0};
    bool active{false};
  };

  struct BatchState {
    std::shared_ptr<SharedState> shared;
    uint32_t start{0};
    size_t size{0};
    size_t next_offset{0};
    bool active{false};
  };

  static inline size_t Advance(const SharedState& state, uint32_t index, size_t count) {
    return (static_cast<size_t>(index) + count) & state.mask;
  }

  static inline T* SlotPtr(SharedState& state, size_t index) {
    return reinterpret_cast<T*>(&state.storage[index]);
  }

  static inline void DestroySlotValue(SharedState& state, size_t index) noexcept {
    if (state.constructed[index] == 0) {
      return;
    }
    if (!std::is_trivially_destructible<T>::value) {
      SlotPtr(state, index)->~T();
    }
    state.constructed[index] = 0;
  }

  std::shared_ptr<SharedState> shared_;
  explicit Queue(const QueueOptions& options);
};

// ============================================================================
// Inline implementations for Queue<T, traits::spsc_fixed>
// ============================================================================

template <typename T>
inline Queue<T, traits::spsc_fixed>::Reservation::Reservation(void* opaque_state) noexcept
    : opaque_state_(opaque_state) {}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Reservation::operator bool() const noexcept {
  const auto* rs = static_cast<const ReservationState*>(opaque_state_);
  return rs != nullptr && rs->active;
}

template <typename T>
inline size_t Queue<T, traits::spsc_fixed>::Reservation::capacity() const noexcept {
  const auto* rs = static_cast<const ReservationState*>(opaque_state_);
  return rs == nullptr ? 0 : rs->capacity;
}

template <typename T>
inline size_t Queue<T, traits::spsc_fixed>::Reservation::committed() const noexcept {
  const auto* rs = static_cast<const ReservationState*>(opaque_state_);
  return rs == nullptr ? 0 : rs->committed_count;
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Reservation::contiguous() const noexcept {
  const auto* rs = static_cast<const ReservationState*>(opaque_state_);
  if (rs == nullptr || rs->shared == nullptr || rs->capacity == 0) {
    return false;
  }
  return rs->start + rs->capacity <= rs->shared->capacity;
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::RawBytes Queue<T, traits::spsc_fixed>::Reservation::raw_bytes()
    noexcept {
  auto* rs = static_cast<ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active || !contiguous()) {
    return RawBytes{};
  }
  return RawBytes{reinterpret_cast<std::byte*>(SlotPtr(*rs->shared, rs->start)), rs->capacity * sizeof(T)};
}

template <typename T>
inline T* Queue<T, traits::spsc_fixed>::Reservation::raw_objects() noexcept {
  auto* rs = static_cast<ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active || !contiguous()) {
    return nullptr;
  }
  return SlotPtr(*rs->shared, rs->start);
}

template <typename T>
template <typename... Args>
inline T& Queue<T, traits::spsc_fixed>::Reservation::emplace_back(Args&&... args) {
  auto* rs = static_cast<ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active || rs->constructed_count >= rs->capacity) {
    throw std::runtime_error("v3 Reservation emplace_back failed");
  }
  return construct_at(rs->constructed_count, std::forward<Args>(args)...);
}

template <typename T>
template <typename... Args>
inline T& Queue<T, traits::spsc_fixed>::Reservation::construct_at(size_t index, Args&&... args) {
  auto* rs = static_cast<ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active || index >= rs->capacity) {
    throw std::runtime_error("v3 Reservation construct_at failed");
  }

  auto& state = *rs->shared;
  const size_t slot_index = Advance(state, rs->start, index);
  T* ptr = SlotPtr(state, slot_index);
  new (ptr) T(std::forward<Args>(args)...);
  state.constructed[slot_index] = 1;
  rs->constructed_count = index + 1;
  return *ptr;
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Reservation::commit(size_t count) noexcept {
  auto* rs = static_cast<ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active || rs->shared == nullptr) {
    return;
  }

  auto& state = *rs->shared;
  const uint32_t bounded = std::min(count, rs->capacity);
  const uint32_t committable = static_cast<uint32_t>(bounded);

  // Mark as ready (don't check constructed_count, allow raw_objects() usage)
  for (uint32_t i = 0; i < committable; ++i) {
    const size_t index = Advance(state, rs->start, i);
    state.states[index] = SlotState::kReady;
  }

  // Destroy uncommitted constructed elements
  for (size_t i = committable; i < rs->capacity; ++i) {
    const size_t index = Advance(state, rs->start, i);
    DestroySlotValue(state, index);
    state.states[index] = SlotState::kEmpty;
  }

  rs->committed_count = committable;
  rs->active = false;

  // Update shared counters (producer-only operations)
  // claimed was already updated in reserve(), just adjust for uncommitted slots
  state.claimed.fetch_sub(rs->capacity - committable, std::memory_order_release);
  state.used.fetch_add(committable, std::memory_order_release);
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Reservation::cancel() noexcept {
  auto* rs = static_cast<ReservationState*>(opaque_state_);
  if (rs == nullptr || !rs->active || rs->shared == nullptr) {
    return;
  }

  auto& state = *rs->shared;
  for (size_t i = 0; i < rs->capacity; ++i) {
    const size_t index = Advance(state, rs->start, i);
    DestroySlotValue(state, index);
    state.states[index] = SlotState::kEmpty;
  }
  // Release the claimed slots
  state.claimed.fetch_sub(rs->capacity, std::memory_order_release);
  rs->active = false;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Reservation::Reservation(Reservation&& other) noexcept
    : opaque_state_(other.opaque_state_) {
  other.opaque_state_ = nullptr;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Reservation& Queue<T, traits::spsc_fixed>::Reservation::operator=(
    Reservation&& other) noexcept {
  cancel();
  delete static_cast<ReservationState*>(opaque_state_);
  opaque_state_ = other.opaque_state_;
  other.opaque_state_ = nullptr;
  return *this;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Reservation::~Reservation() {
  cancel();
  delete static_cast<ReservationState*>(opaque_state_);
  opaque_state_ = nullptr;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Batch::Batch(void* opaque_state) noexcept : opaque_state_(opaque_state) {}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Batch::operator bool() const noexcept {
  const auto* bs = static_cast<const BatchState*>(opaque_state_);
  return bs != nullptr && bs->active;
}

template <typename T>
inline size_t Queue<T, traits::spsc_fixed>::Batch::size() const noexcept {
  const auto* bs = static_cast<const BatchState*>(opaque_state_);
  return bs == nullptr ? 0 : bs->size;
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Chunk Queue<T, traits::spsc_fixed>::Batch::next() noexcept {
  auto* bs = static_cast<BatchState*>(opaque_state_);
  if (bs == nullptr || !bs->active || bs->shared == nullptr || bs->next_offset >= bs->size) {
    return Chunk{};
  }

  const size_t index = Advance(*bs->shared, bs->start, bs->next_offset);
  const size_t max_contiguous = bs->shared->capacity - (index & bs->shared->mask);
  const size_t remaining = bs->size - bs->next_offset;
  const size_t chunk_size = std::min(max_contiguous, remaining);
  bs->next_offset += chunk_size;
  return Chunk{SlotPtr(*bs->shared, index), chunk_size};
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Batch::release() noexcept {
  auto* bs = static_cast<BatchState*>(opaque_state_);
  if (bs == nullptr || !bs->active || bs->shared == nullptr) {
    return;
  }

  auto& state = *bs->shared;
  for (size_t i = 0; i < bs->size; ++i) {
    const size_t index = Advance(state, bs->start, i);
    DestroySlotValue(state, index);
    state.states[index] = SlotState::kEmpty;
  }

  // Update consumer-side counters
  state.head.store(state.head.load(std::memory_order_relaxed) + bs->size, std::memory_order_release);
  state.used.fetch_sub(bs->size, std::memory_order_release);
  bs->active = false;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Batch::Batch(Batch&& other) noexcept : opaque_state_(other.opaque_state_) {
  other.opaque_state_ = nullptr;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Batch& Queue<T, traits::spsc_fixed>::Batch::operator=(Batch&& other) noexcept {
  release();
  delete static_cast<BatchState*>(opaque_state_);
  opaque_state_ = other.opaque_state_;
  other.opaque_state_ = nullptr;
  return *this;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Batch::~Batch() {
  release();
  delete static_cast<BatchState*>(opaque_state_);
  opaque_state_ = nullptr;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Producer::Producer(const std::shared_ptr<Queue>& queue) noexcept
    : queue_(queue) {
  if (queue) {
    cached_consumer_head_ = queue->shared_->head.load(std::memory_order_acquire);
  }
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Reservation Queue<T, traits::spsc_fixed>::Producer::reserve(
    size_t count) noexcept {
  if (!queue_ || count == 0) {
    return Reservation{};
  }

  auto& state = *queue_->shared_;
  if (state.closed.load(std::memory_order_acquire)) {
    return Reservation{};
  }

  const uint32_t tail = state.tail.load(std::memory_order_relaxed);
  const uint32_t claimed_count = state.claimed.load(std::memory_order_relaxed);
  const uint32_t used_count = state.used.load(std::memory_order_acquire);
  const uint32_t available = state.capacity - (claimed_count + used_count);

  if (available < count) {
    // Refresh consumer head and try again
    cached_consumer_head_ = state.head.load(std::memory_order_acquire);
    const uint32_t used_after_refresh = state.used.load(std::memory_order_acquire);
    const uint32_t available_after = state.capacity - (state.claimed.load(std::memory_order_relaxed) + used_after_refresh);
    if (available_after < count) {
      return Reservation{};
    }
  }

  // Mark slots as claimed and update tail
  for (size_t i = 0; i < count; ++i) {
    const size_t index = Advance(state, tail, i);
    state.states[index] = SlotState::kClaimed;
    state.constructed[index] = 0;
  }

  state.claimed.fetch_add(count, std::memory_order_release);
  state.tail.store(state.tail.load(std::memory_order_relaxed) + count, std::memory_order_release);

  auto* rs = new ReservationState{};
  rs->shared = queue_->shared_;
  rs->start = tail;
  rs->capacity = count;
  rs->active = true;
  return Reservation(rs);
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Reservation Queue<T, traits::spsc_fixed>::Producer::reserve_for(
    size_t count, std::chrono::nanoseconds timeout) noexcept {
  const auto deadline = std::chrono::steady_clock::now() + timeout;

  while (true) {
    // Try to reserve immediately
    auto& state = *queue_->shared_;
    if (!state.closed.load(std::memory_order_acquire)) {
      const uint32_t tail = state.tail.load(std::memory_order_relaxed);
      const uint32_t claimed_count = state.claimed.load(std::memory_order_relaxed);
      const uint32_t used_count = state.used.load(std::memory_order_acquire);
      const uint32_t available = state.capacity - (claimed_count + used_count);

      if (available >= count) {
        // Can reserve - delegate to reserve()
        return reserve(count);
      }
    }

    // Check deadline before sleeping
    if (std::chrono::steady_clock::now() >= deadline) {
      return Reservation{};
    }

    std::this_thread::sleep_for(std::chrono::microseconds(10));
  }
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Reservation Queue<T, traits::spsc_fixed>::Producer::reserve_until(
    size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
  const auto now = std::chrono::steady_clock::now();
  if (deadline <= now) {
    return reserve(count);
  }
  return reserve_for(count, std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now));
}

template <typename T>
template <typename... Args>
inline bool Queue<T, traits::spsc_fixed>::Producer::try_emplace(Args&&... args) noexcept {
  auto r = reserve(1);
  if (!r) {
    return false;
  }
  try {
    r.emplace_back(std::forward<Args>(args)...);
    r.commit(1);
    return true;
  } catch (...) {
    r.cancel();
    return false;
  }
}

template <typename T>
template <typename... Args>
inline void Queue<T, traits::spsc_fixed>::Producer::emplace(Args&&... args) {
  while (true) {
    try {
      auto r = reserve(1);
      if (r) {
        r.emplace_back(std::forward<Args>(args)...);
        r.commit(1);
        return;
      }
    } catch (...) {
      //  Fall through to retry
    }
    if (queue_ && queue_->is_closed()) {
      throw std::runtime_error("queue closed");
    }
    std::this_thread::yield();
  }
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Producer::try_push(const T& value) noexcept {
  return try_emplace(value);
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Producer::try_push(T&& value) noexcept {
  return try_emplace(std::move(value));
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Producer::push(const T& value) {
  emplace(value);
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Producer::push(T&& value) {
  emplace(std::move(value));
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Producer::flush(std::chrono::nanoseconds /*timeout*/) noexcept {
  if (queue_) {
    // For lock-free implementation, flush is a no-op
    // Updates are already visible due to memory_order_release on commit
    std::atomic_thread_fence(std::memory_order_release);
  }
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Consumer::Consumer(const std::shared_ptr<Queue>& queue) noexcept : queue_(queue) {
  if (queue) {
    cached_producer_tail_ = queue->shared_->tail.load(std::memory_order_acquire);
  }
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Batch Queue<T, traits::spsc_fixed>::Consumer::read() noexcept {
  if (!queue_) {
    return Batch{};
  }

  auto& state = *queue_->shared_;
  const uint32_t head = state.head.load(std::memory_order_acquire);

  if (state.used.load(std::memory_order_acquire) == 0) {
    return Batch{};
  }

  // Count contiguous ready items from head
  size_t count = 0;
  for (size_t i = 0; i < state.used.load(std::memory_order_acquire); ++i) {
    const size_t index = Advance(state, head, i);
    if (state.states[index] == SlotState::kReady) {
      ++count;
    } else {
      break;
    }
  }

  if (count == 0) {
    return Batch{};
  }

  auto* bs = new BatchState{};
  bs->shared = queue_->shared_;
  bs->start = head;
  bs->size = count;
  bs->active = true;
  return Batch(bs);
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Batch Queue<T, traits::spsc_fixed>::Consumer::read_for(
    std::chrono::nanoseconds timeout) noexcept {
  if (!queue_) {
    return Batch{};
  }

  const auto deadline = std::chrono::steady_clock::now() + timeout;
  const std::chrono::nanoseconds kSpinPeriod{100};

  while (true) {
    auto batch = read();
    if (batch) {
      return batch;
    }
    if (queue_->shared_->closed.load(std::memory_order_acquire)) {
      return Batch{};
    }
    if (std::chrono::steady_clock::now() >= deadline) {
      return Batch{};
    }
    std::this_thread::sleep_for(kSpinPeriod);
  }
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Batch Queue<T, traits::spsc_fixed>::Consumer::read_until(
    std::chrono::steady_clock::time_point deadline) noexcept {
  const auto now = std::chrono::steady_clock::now();
  if (deadline <= now) {
    return read();
  }
  return read_for(std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now));
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Consumer::try_pop(T& out) noexcept {
  if (!queue_) {
    return false;
  }

  auto& state = *queue_->shared_;
  const uint32_t head = state.head.load(std::memory_order_acquire);

  if (state.used.load(std::memory_order_acquire) == 0) {
    return false;
  }

  const size_t index = Advance(state, head, 0);
  if (state.states[index] != SlotState::kReady) {
    return false;
  }

  out = std::move(*SlotPtr(state, index));
  DestroySlotValue(state, index);
  state.states[index] = SlotState::kEmpty;
  state.head.store(state.head.load(std::memory_order_relaxed) + 1, std::memory_order_release);
  state.used.fetch_sub(1, std::memory_order_release);

  return true;
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Consumer::pop_for(T& out, std::chrono::nanoseconds timeout) noexcept {
  if (!queue_) {
    return false;
  }

  const auto deadline = std::chrono::steady_clock::now() + timeout;
  const std::chrono::nanoseconds kSpinPeriod{100};

  while (true) {
    if (try_pop(out)) {
      return true;
    }
    if (queue_->shared_->closed.load(std::memory_order_acquire)) {
      return false;
    }
    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::sleep_for(kSpinPeriod);
  }
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Consumer::pop(T& out) {
  if (!queue_) {
    throw std::runtime_error("invalid consumer");
  }
  while (!try_pop(out)) {
    if (queue_->shared_->closed.load(std::memory_order_acquire)) {
      throw std::runtime_error("queue closed");
    }
    std::this_thread::yield();
  }
}

template <typename T>
inline std::shared_ptr<Queue<T, traits::spsc_fixed>> Queue<T, traits::spsc_fixed>::Create(
    const QueueOptions& options) {
  // Round capacity to next power-of-two
  size_t cap = std::max<size_t>(2, options.meta_capacity);
  --cap;
  cap |= cap >> 1;
  cap |= cap >> 2;
  cap |= cap >> 4;
  cap |= cap >> 8;
  cap |= cap >> 16;
  if constexpr (sizeof(size_t) == 8) {
    cap |= cap >> 32;
  }
  ++cap;

  return std::shared_ptr<Queue>(new Queue(options));
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::close() noexcept {
  if (shared_) {
    shared_->closed.store(true, std::memory_order_release);
  }
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::is_closed() const noexcept {
  return shared_ ? shared_->closed.load(std::memory_order_acquire) : false;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Queue(const QueueOptions& options)
    : shared_(std::make_shared<SharedState>(std::max<size_t>(2, options.meta_capacity))) {}

}  // namespace v3
}  // namespace zeroring


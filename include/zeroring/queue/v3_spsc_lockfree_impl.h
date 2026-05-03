// Lock-free SPSC specialization for Queue<T, traits::spsc_fixed>.
//
// Algorithm: bipartite ring-buffer (bip-buffer) with in_/out_/last_ monotonic
// uint32_t counters – matching zeroring::spsc::Mq exactly.
// Extensions over legacy:
//   • non-trivial T:  construction tracked per-Reservation (local, not SharedState)
//   • Reservation / Batch RAII with partial-commit semantics
//
// Hot path overhead vs. legacy:
//   • trivial T:  identical algorithm; zero extra per-slot accesses
//   • non-trivial T:  destructor calls only for constructed-but-cancelled tail
//
// NO per-slot state array.  1 atomic store per commit, 1 per release.

#include <algorithm>
#include <atomic>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <thread>
#include <type_traits>

namespace zeroring {
namespace v3 {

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

  // -------------------------------------------------------------------------
  // Reservation
  // -------------------------------------------------------------------------
  class Reservation {
   public:
    Reservation() noexcept = default;
    Reservation(const Reservation&) = delete;
    Reservation& operator=(const Reservation&) = delete;
    Reservation(Reservation&& o) noexcept
        : opaque_(o.opaque_),
          cached_capacity_(o.cached_capacity_),
          cached_committed_(o.cached_committed_) {
      o.opaque_ = nullptr;
      o.cached_capacity_ = 0;
      o.cached_committed_ = 0;
    }
    Reservation& operator=(Reservation&& o) noexcept {
      if (this != &o) {
        cancel();
        Queue::ReleaseReservationState(static_cast<ReservationState*>(opaque_));
        opaque_ = o.opaque_;
        cached_capacity_ = o.cached_capacity_;
        cached_committed_ = o.cached_committed_;
        o.opaque_ = nullptr;
        o.cached_capacity_ = 0;
        o.cached_committed_ = 0;
      }
      return *this;
    }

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
    ~Reservation();

   private:
    friend class Queue;
    explicit Reservation(void* s) noexcept : opaque_(s) {
      auto* rs = static_cast<ReservationState*>(s);
      if (rs) {
        cached_capacity_ = rs->count;
        cached_committed_ = rs->committed_count;
      }
    }
    void* opaque_{nullptr};
    size_t cached_capacity_{0};
    size_t cached_committed_{0};
  };

  // -------------------------------------------------------------------------
  // Batch
  // -------------------------------------------------------------------------
  class Batch {
   public:
    Batch() noexcept = default;
    Batch(const Batch&) = delete;
    Batch& operator=(const Batch&) = delete;
    Batch(Batch&& o) noexcept : opaque_(o.opaque_) { o.opaque_ = nullptr; }
    Batch& operator=(Batch&& o) noexcept {
      if (this != &o) {
        release();
        Queue::ReleaseBatchState(static_cast<BatchState*>(opaque_));
        opaque_ = o.opaque_;
        o.opaque_ = nullptr;
      }
      return *this;
    }

    explicit operator bool() const noexcept;
    size_t size() const noexcept;
    Chunk next() noexcept;
    void release() noexcept;
    ~Batch();

   private:
    friend class Queue;
    explicit Batch(void* s) noexcept : opaque_(s) {}
    void* opaque_{nullptr};
  };

  // -------------------------------------------------------------------------
  // Producer
  // -------------------------------------------------------------------------
  class Producer {
   public:
    explicit Producer(const std::shared_ptr<Queue>& queue) noexcept;
    ~Producer();
    Producer(const Producer&) = delete;
    Producer& operator=(const Producer&) = delete;
    Producer(Producer&&) = delete;
    Producer& operator=(Producer&&) = delete;

    Reservation reserve(size_t count) noexcept;
    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept;
    Reservation reserve_until(size_t count,
                              std::chrono::steady_clock::time_point deadline) noexcept;

    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept;
    template <typename... Args>
    void emplace(Args&&... args);

    bool try_push(const T& value) noexcept;
    bool try_push(T&& value) noexcept;
    bool try_push_batch(const T* values, size_t count) noexcept;
    void push(const T& value);
    void push(T&& value);
    void flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept;

   private:
    friend class Queue;
    std::shared_ptr<Queue> queue_;
    uint32_t cached_out_{0};       // lazily refreshed from SharedState::out
    bool reserve_active_{false};   // SPSC: at most one outstanding reservation
    ReservationState* hot_reservation_{nullptr};
  };

  // -------------------------------------------------------------------------
  // Consumer
  // -------------------------------------------------------------------------
  class Consumer {
   public:
    explicit Consumer(const std::shared_ptr<Queue>& queue) noexcept;
    ~Consumer();
    Consumer(const Consumer&) = delete;
    Consumer& operator=(const Consumer&) = delete;
    Consumer(Consumer&&) = delete;
    Consumer& operator=(Consumer&&) = delete;

    Batch read() noexcept;
    Batch read_for(std::chrono::nanoseconds timeout) noexcept;
    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept;

    bool try_pop(T& out) noexcept;
    size_t try_pop_batch(T* out, size_t max_count) noexcept;
    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept;
    void pop(T& out);

   private:
    friend class Queue;
    std::shared_ptr<Queue> queue_;
    uint32_t cached_in_{0};        // lazily refreshed from SharedState::in
    uint32_t cached_last_{0};      // lazily refreshed from SharedState::last
    bool read_active_{false};      // SPSC: at most one outstanding batch
    BatchState* hot_batch_{nullptr};
  };

  static std::shared_ptr<Queue> Create(const QueueOptions& options = QueueOptions{});
  void close() noexcept;
  bool is_closed() const noexcept;

 private:
  using Storage = std::aligned_storage_t<sizeof(T), alignof(T)>;

  // -------------------------------------------------------------------------
  // SharedState – bip-buffer counters, cache-line isolated
  // -------------------------------------------------------------------------
  struct SharedState {
    Storage* storage{nullptr};
    uint32_t capacity{0};  // power of 2
    uint32_t mask{0};      // capacity - 1

    // Written by producer at commit; read by consumer to detect available data.
    alignas(64) std::atomic<uint32_t> in{0};
    // Written by consumer at release; read by producer to detect free space.
    alignas(64) std::atomic<uint32_t> out{0};
    // Wrap sentinel: the pre-wrap in_ value saved by the producer so the
    // consumer knows where the "old block" ends (matches legacy last_).
    alignas(64) std::atomic<uint32_t> last{0};
    alignas(64) std::atomic<bool> closed{false};

    WaitStrategy wait_strategy{WaitStrategy::kHybridSpinThenPark};
    uint32_t spin_limit{64};
    uint32_t yield_after{0};
    std::chrono::nanoseconds park_duration{std::chrono::microseconds(50)};

    explicit SharedState(size_t cap, const QueueOptions& options) {
      constexpr size_t kMaxCapacity = size_t{1} << 31;
      if (cap > kMaxCapacity) {
        throw std::overflow_error("zeroring::v3::spsc_fixed capacity exceeds 32-bit index space");
      }

      uint64_t rounded = 1;
      while (rounded < cap) {
        rounded <<= 1;
      }
      if (rounded > kMaxCapacity || rounded > static_cast<uint64_t>(std::numeric_limits<uint32_t>::max())) {
        throw std::overflow_error("zeroring::v3::spsc_fixed capacity exceeds supported range");
      }

      capacity = static_cast<uint32_t>(rounded);
      mask = capacity - 1;
      storage = new Storage[capacity];
      wait_strategy = options.wait_strategy;
      spin_limit = static_cast<uint32_t>(std::max<size_t>(1, options.spin_limit));
      yield_after = static_cast<uint32_t>(options.yield_after);
      park_duration = options.park_duration;
    }
    ~SharedState() noexcept {
      // Destroy live objects that were committed but never released.
      if constexpr (!std::is_trivially_destructible_v<T>) {
        const uint32_t co  = out.load(std::memory_order_relaxed);
        const uint32_t ci  = in.load(std::memory_order_relaxed);
        const uint32_t cl  = last.load(std::memory_order_relaxed);
        if (co != ci) {
          const uint32_t op = co & mask;
          const uint32_t ip = ci & mask;
          if (op < ip) {
            for (uint32_t i = op; i < ip; ++i) slot(i)->~T();
          } else if (co != cl) {
            const uint32_t lp = cl & mask;
            for (uint32_t i = op; i < lp; ++i) slot(i)->~T();
            for (uint32_t i = 0;  i < ip; ++i) slot(i)->~T();
          } else {
            for (uint32_t i = 0; i < ip; ++i) slot(i)->~T();
          }
        }
      }
      delete[] storage;
    }
    SharedState(const SharedState&) = delete;
    SharedState& operator=(const SharedState&) = delete;

    T* slot(uint32_t idx) const noexcept {
      return reinterpret_cast<T*>(&storage[idx]);
    }
  };

  // -------------------------------------------------------------------------
  // ReservationState – alive only during one reserve/commit pair
  // -------------------------------------------------------------------------
  struct ReservationState {
    SharedState* shared{nullptr};
    bool endpoint_owned{false};
    bool* producer_active_{nullptr};  // &Producer::reserve_active_
    uint32_t start_index{0};          // in_ captured at reserve time (for commit)
    uint32_t data_offset{0};          // ring index of first element
    uint32_t count{0};                // slots reserved
    bool wrapped{false};
    // For non-trivial T: how many emplace_back / construct_at calls completed.
    size_t constructed_prefix{0};
    size_t committed_count{0};
    bool active{false};
  };

  // -------------------------------------------------------------------------
  // BatchState – alive only during one read/release pair
  // -------------------------------------------------------------------------
  struct BatchState {
    SharedState* shared{nullptr};
    bool endpoint_owned{false};
    bool* consumer_active_{nullptr};  // &Consumer::read_active_
    uint32_t end_index{0};            // in_ at read time; out_.store(end_index) on release
    T* chunk0_ptr{nullptr};
    uint32_t chunk0_size{0};
    T* chunk1_ptr{nullptr};           // non-null only for wrap case
    uint32_t chunk1_size{0};
    uint8_t next_chunk{0};            // 0 / 1 / 2
    bool active{false};
  };

  // -------------------------------------------------------------------------
  // Internal helpers
  // -------------------------------------------------------------------------
  static T* SlotPtr(SharedState& s, uint32_t idx) noexcept {
    return reinterpret_cast<T*>(&s.storage[idx]);
  }
  // Round 'in' up to the start of the next buffer block (legacy next_buffer).
  static uint32_t NextBuffer(uint32_t in, uint32_t capacity) noexcept {
    return (in & ~(capacity - 1)) + capacity;
  }
  static void CpuRelax() noexcept {
#if defined(__aarch64__) || defined(__arm__)
    __asm__ __volatile__("yield" ::: "memory");
#elif defined(__x86_64__) || defined(__i386__)
    __asm__ __volatile__("pause" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
  }

  static void PauseBriefly(const SharedState& s, size_t& spins) noexcept {
    switch (s.wait_strategy) {
      case WaitStrategy::kBusySpin:
        ++spins;
        CpuRelax();
        return;
      case WaitStrategy::kYield:
        ++spins;
        std::this_thread::yield();
        return;
      case WaitStrategy::kPark:
        ++spins;
        std::this_thread::sleep_for(s.park_duration);
        return;
      case WaitStrategy::kHybridSpinThenPark:
      default:
        if (spins < s.spin_limit) {
          ++spins;
          CpuRelax();
          return;
        }
        if (spins < static_cast<size_t>(s.spin_limit) +
                        static_cast<size_t>(s.yield_after)) {
          ++spins;
          std::this_thread::yield();
          return;
        }
        ++spins;
        if (s.park_duration <= std::chrono::nanoseconds::zero()) {
          std::this_thread::yield();
        } else {
          std::this_thread::sleep_for(s.park_duration);
        }
        return;
    }
  }

  static void PauseBriefly(const std::shared_ptr<SharedState>& s, size_t& spins) noexcept {
    if (!s) {
      ++spins;
      std::this_thread::yield();
      return;
    }
    PauseBriefly(*s, spins);
  }

  static bool ShouldCheckDeadline(const SharedState& s, size_t spins) noexcept {
    if (spins == 0) {
      return true;
    }
    constexpr size_t kSpinDeadlineCheckMask = 31;  // every 32 spin/yield iterations
    switch (s.wait_strategy) {
      case WaitStrategy::kBusySpin:
      case WaitStrategy::kYield:
        return (spins & kSpinDeadlineCheckMask) == 0;
      case WaitStrategy::kPark:
        return true;
      case WaitStrategy::kHybridSpinThenPark:
      default: {
        const size_t hybrid_threshold =
            static_cast<size_t>(s.spin_limit) + static_cast<size_t>(s.yield_after);
        if (spins < hybrid_threshold) {
          return (spins & kSpinDeadlineCheckMask) == 0;
        }
        return true;
      }
    }
  }

  static bool DeadlineReached(const SharedState& s,
                              std::chrono::steady_clock::time_point deadline,
                              size_t spins) noexcept {
    if (!ShouldCheckDeadline(s, spins)) {
      return false;
    }
    return std::chrono::steady_clock::now() >= deadline;
  }

  // ---- TLS cached state (avoids heap allocation on the hot path) -----------
  static ReservationState* AcquireReservationState() noexcept {
    thread_local ReservationState* cached = nullptr;
    if (cached) {
      auto* s = cached;
      cached = nullptr;
      return s;
    }
    return new ReservationState{};
  }
  static void ReleaseReservationState(ReservationState* s) noexcept {
    if (!s) return;
    if (s->endpoint_owned) return;
    thread_local ReservationState* cached = nullptr;
    if (!cached) { cached = s; return; }
    delete s;
  }

  static BatchState* AcquireBatchState() noexcept {
    thread_local BatchState* cached = nullptr;
    if (cached) {
      auto* s = cached;
      cached = nullptr;
      return s;
    }
    return new BatchState{};
  }
  static void ReleaseBatchState(BatchState* s) noexcept {
    if (!s) return;
    if (s->endpoint_owned) return;
    thread_local BatchState* cached = nullptr;
    if (!cached) { cached = s; return; }
    delete s;
  }

  std::shared_ptr<SharedState> shared_;
  explicit Queue(const QueueOptions& options);
};

// =============================================================================
// Reservation
// =============================================================================

template <typename T>
inline Queue<T, traits::spsc_fixed>::Reservation::operator bool() const noexcept {
  const auto* rs = static_cast<const ReservationState*>(opaque_);
  return rs != nullptr && rs->active;
}
template <typename T>
inline size_t Queue<T, traits::spsc_fixed>::Reservation::capacity() const noexcept {
  const auto* rs = static_cast<const ReservationState*>(opaque_);
  return rs ? rs->count : cached_capacity_;
}
template <typename T>
inline size_t Queue<T, traits::spsc_fixed>::Reservation::committed() const noexcept {
  const auto* rs = static_cast<const ReservationState*>(opaque_);
  return rs ? rs->committed_count : cached_committed_;
}
template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Reservation::contiguous() const noexcept {
  const auto* rs = static_cast<const ReservationState*>(opaque_);
  return rs != nullptr && rs->active && !rs->wrapped;
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::RawBytes
Queue<T, traits::spsc_fixed>::Reservation::raw_bytes() noexcept {
  auto* rs = static_cast<ReservationState*>(opaque_);
  if (!rs || !rs->active) return {};
  return RawBytes{reinterpret_cast<std::byte*>(SlotPtr(*rs->shared, rs->data_offset)),
                  rs->count * sizeof(T)};
}
template <typename T>
inline T* Queue<T, traits::spsc_fixed>::Reservation::raw_objects() noexcept {
  auto* rs = static_cast<ReservationState*>(opaque_);
  if (!rs || !rs->active) return nullptr;
  return SlotPtr(*rs->shared, rs->data_offset);
}

template <typename T>
template <typename... Args>
inline T& Queue<T, traits::spsc_fixed>::Reservation::emplace_back(Args&&... args) {
  auto* rs = static_cast<ReservationState*>(opaque_);
  if (!rs || !rs->active) {
    throw std::runtime_error("v3 Reservation is not active");
  }
  return construct_at(rs->constructed_prefix, std::forward<Args>(args)...);
}

template <typename T>
template <typename... Args>
inline T& Queue<T, traits::spsc_fixed>::Reservation::construct_at(size_t index,
                                                                    Args&&... args) {
  auto* rs = static_cast<ReservationState*>(opaque_);
  if (!rs || !rs->active) throw std::runtime_error("v3 Reservation is not active");
  if (index != rs->constructed_prefix)
    throw std::logic_error("v3 Reservation only supports sequential construction");
  if (index >= rs->count)
    throw std::out_of_range("v3 Reservation index out of range");
  const uint32_t ring_idx =
      (rs->data_offset + static_cast<uint32_t>(index)) & rs->shared->mask;
  T* ptr = SlotPtr(*rs->shared, ring_idx);
  new (ptr) T(std::forward<Args>(args)...);
  ++rs->constructed_prefix;
  return *ptr;
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Reservation::commit(size_t count) noexcept {
  auto* rs = static_cast<ReservationState*>(opaque_);
  if (!rs || !rs->active) return;
  auto& s = *rs->shared;

  size_t committable = std::min(count, static_cast<size_t>(rs->count));
  if constexpr (!std::is_trivially_copyable_v<T>) {
    committable = std::min(committable, rs->constructed_prefix);
  }

  // Destroy constructed-but-cancelled tail (non-trivial T only).
  if constexpr (!std::is_trivially_destructible_v<T>) {
    for (size_t i = committable; i < rs->constructed_prefix; ++i) {
      const uint32_t idx =
          (rs->data_offset + static_cast<uint32_t>(i)) & s.mask;
      SlotPtr(s, idx)->~T();
    }
  }

  rs->committed_count = committable;
  cached_committed_ = committable;
  rs->active = false;
  if (rs->producer_active_) *rs->producer_active_ = false;

  // Advance in_ – single release store, matching legacy Commit().
  const auto n = static_cast<uint32_t>(committable);
  if (rs->wrapped) {
    // Wrap commit: publish sentinel then jump to new block.
    s.last.store(rs->start_index, std::memory_order_relaxed);
    s.in.store(NextBuffer(rs->start_index, s.capacity) + n,
               std::memory_order_release);
  } else {
    const uint32_t new_in = rs->start_index + n;
    // When new_in lands exactly at a block boundary, update last_ so the
    // consumer handles the "full block committed" edge case correctly.
    if ((new_in & s.mask) == 0) {
      s.last.store(new_in, std::memory_order_relaxed);
    }
    s.in.store(new_in, std::memory_order_release);
  }

  if (!rs->endpoint_owned) {
    Queue<T, traits::spsc_fixed>::ReleaseReservationState(rs);
  }
  opaque_ = nullptr;
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Reservation::cancel() noexcept {
  auto* rs = static_cast<ReservationState*>(opaque_);
  if (!rs || !rs->active) return;
  auto& s = *rs->shared;

  if constexpr (!std::is_trivially_destructible_v<T>) {
    for (size_t i = 0; i < rs->constructed_prefix; ++i) {
      const uint32_t idx =
          (rs->data_offset + static_cast<uint32_t>(i)) & s.mask;
      SlotPtr(s, idx)->~T();
    }
  }
  // in_ is NOT advanced: cancelled slots remain invisible to consumer.
  rs->active = false;
  if (rs->producer_active_) *rs->producer_active_ = false;
  if (!rs->endpoint_owned) {
    Queue<T, traits::spsc_fixed>::ReleaseReservationState(rs);
  }
  opaque_ = nullptr;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Reservation::~Reservation() {
  cancel();
  Queue<T, traits::spsc_fixed>::ReleaseReservationState(
      static_cast<ReservationState*>(opaque_));
  opaque_ = nullptr;
}

// =============================================================================
// Batch
// =============================================================================

template <typename T>
inline Queue<T, traits::spsc_fixed>::Batch::operator bool() const noexcept {
  const auto* bs = static_cast<const BatchState*>(opaque_);
  return bs != nullptr && bs->active;
}
template <typename T>
inline size_t Queue<T, traits::spsc_fixed>::Batch::size() const noexcept {
  const auto* bs = static_cast<const BatchState*>(opaque_);
  return bs ? static_cast<size_t>(bs->chunk0_size) + bs->chunk1_size : 0;
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Chunk
Queue<T, traits::spsc_fixed>::Batch::next() noexcept {
  auto* bs = static_cast<BatchState*>(opaque_);
  if (!bs || !bs->active) return {};
  if (bs->next_chunk == 0) {
    bs->next_chunk = 1;
    if (bs->chunk0_size > 0) return Chunk{bs->chunk0_ptr, bs->chunk0_size};
  }
  if (bs->next_chunk == 1) {
    bs->next_chunk = 2;
    if (bs->chunk1_ptr && bs->chunk1_size > 0)
      return Chunk{bs->chunk1_ptr, bs->chunk1_size};
  }
  return {};
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Batch::release() noexcept {
  auto* bs = static_cast<BatchState*>(opaque_);
  if (!bs || !bs->active) return;
  auto& s = *bs->shared;

  if constexpr (!std::is_trivially_destructible_v<T>) {
    for (uint32_t i = 0; i < bs->chunk0_size; ++i) (bs->chunk0_ptr + i)->~T();
    if (bs->chunk1_ptr)
      for (uint32_t i = 0; i < bs->chunk1_size; ++i) (bs->chunk1_ptr + i)->~T();
  }

  // Single release store to reclaim all slots (including any wasted tail).
  s.out.store(bs->end_index, std::memory_order_release);
  bs->active = false;
  if (bs->consumer_active_) *bs->consumer_active_ = false;
  if (!bs->endpoint_owned) {
    Queue<T, traits::spsc_fixed>::ReleaseBatchState(bs);
  }
  opaque_ = nullptr;
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Batch::~Batch() {
  release();
  Queue<T, traits::spsc_fixed>::ReleaseBatchState(static_cast<BatchState*>(opaque_));
  opaque_ = nullptr;
}

// =============================================================================
// Producer
// =============================================================================

template <typename T>
inline Queue<T, traits::spsc_fixed>::Producer::Producer(
    const std::shared_ptr<Queue>& queue) noexcept
    : queue_(queue),
      cached_out_(queue ? queue->shared_->out.load(std::memory_order_acquire) : 0),
      hot_reservation_(AcquireReservationState()) {
  if (hot_reservation_) {
    hot_reservation_->endpoint_owned = true;
  }
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Producer::~Producer() {
  if (!hot_reservation_) return;
  hot_reservation_->endpoint_owned = false;
  ReleaseReservationState(hot_reservation_);
  hot_reservation_ = nullptr;
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Reservation
Queue<T, traits::spsc_fixed>::Producer::reserve(size_t count) noexcept {
  if (!queue_ || count == 0 || reserve_active_) return {};
  auto& s = *queue_->shared_;
  if (s.closed.load(std::memory_order_relaxed) ||
      count > static_cast<size_t>(s.capacity))
    return {};

  // Load in_ relaxed: only the (single) producer ever writes it.
  const uint32_t in = s.in.load(std::memory_order_relaxed);
  uint32_t out = cached_out_;

  // Fast free-space check with cached out_.
  uint32_t free_slots = s.capacity - (in - out);
  if (free_slots < static_cast<uint32_t>(count)) {
    out = s.out.load(std::memory_order_acquire);
    cached_out_ = out;
    free_slots = s.capacity - (in - out);
    if (free_slots < static_cast<uint32_t>(count)) return {};
  }

  const uint32_t pos = in & s.mask;

  // Case 1: enough contiguous space at the current tail.
  if (s.capacity - pos >= static_cast<uint32_t>(count)) {
    auto* rs = hot_reservation_;
    if (!rs) return {};
    rs->shared = queue_->shared_.get();
    rs->producer_active_ = &reserve_active_;
    rs->start_index = in;
    rs->data_offset = pos;
    rs->count = static_cast<uint32_t>(count);
    rs->wrapped = false;
    rs->constructed_prefix = 0;
    rs->committed_count = 0;
    rs->active = true;
    reserve_active_ = true;
    return Reservation(rs);
  }

  // Case 2: not enough tail space – try wrapping to ring position 0.
  // Sufficient condition (proven identical to legacy): out_pos >= count,
  // i.e., the consumer is at least 'count' positions into the ring so
  // the wrapped range [0, count) is entirely free.
  uint32_t out_pos = out & s.mask;
  if (out_pos < static_cast<uint32_t>(count)) {
    out = s.out.load(std::memory_order_acquire);
    cached_out_ = out;
    out_pos = out & s.mask;
    if (out_pos < static_cast<uint32_t>(count)) return {};
  }

  auto* rs = hot_reservation_;
  if (!rs) return {};
  rs->shared = queue_->shared_.get();
  rs->producer_active_ = &reserve_active_;
  rs->start_index = in;   // pre-wrap in_ (used for last_.store in commit)
  rs->data_offset = 0;    // data starts at ring position 0
  rs->count = static_cast<uint32_t>(count);
  rs->wrapped = true;
  rs->constructed_prefix = 0;
  rs->committed_count = 0;
  rs->active = true;
  reserve_active_ = true;
  return Reservation(rs);
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Reservation
Queue<T, traits::spsc_fixed>::Producer::reserve_for(
    size_t count, std::chrono::nanoseconds timeout) noexcept {
  if (!queue_ || count == 0) return {};
  auto shared = queue_->shared_;
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  size_t spins = 0;
  while (true) {
    auto r = reserve(count);
    if (r) return r;
    if (shared->closed.load(std::memory_order_acquire) ||
        DeadlineReached(*shared, deadline, spins))
      return {};
    PauseBriefly(shared, spins);
  }
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Reservation
Queue<T, traits::spsc_fixed>::Producer::reserve_until(
    size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
  const auto now = std::chrono::steady_clock::now();
  if (deadline <= now) return reserve(count);
  return reserve_for(count,
                     std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now));
}

template <typename T>
template <typename... Args>
inline bool Queue<T, traits::spsc_fixed>::Producer::try_emplace(
    Args&&... args) noexcept {
  auto r = reserve(1);
  if (!r) return false;
  if constexpr (std::is_nothrow_constructible_v<T, Args...>) {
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

template <typename T>
template <typename... Args>
inline void Queue<T, traits::spsc_fixed>::Producer::emplace(Args&&... args) {
  while (true) {
    auto r = reserve_for(1, std::chrono::milliseconds(1));
    if (!r) {
      if (queue_ && queue_->is_closed()) return;
      continue;
    }
    r.emplace_back(std::forward<Args>(args)...);
    r.commit(1);
    return;
  }
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Producer::try_push(
    const T& value) noexcept {
  if constexpr (std::is_trivially_copyable_v<T>) {
    if (!queue_ || reserve_active_) return false;
    auto& s = *queue_->shared_;
    if (s.closed.load(std::memory_order_relaxed)) return false;

    const uint32_t in = s.in.load(std::memory_order_relaxed);
    uint32_t out = cached_out_;
    if (s.capacity - (in - out) < 1u) {
      out = s.out.load(std::memory_order_acquire);
      cached_out_ = out;
      if (s.capacity - (in - out) < 1u) return false;
    }

    const uint32_t pos = in & s.mask;
    *SlotPtr(s, pos) = value;

    const uint32_t new_in = in + 1;
    if ((new_in & s.mask) == 0u) {
      s.last.store(new_in, std::memory_order_relaxed);
    }
    s.in.store(new_in, std::memory_order_release);
    return true;
  }
  return try_emplace(value);
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Producer::try_push(T&& value) noexcept {
  if constexpr (std::is_trivially_copyable_v<T>) {
    if (!queue_ || reserve_active_) return false;
    auto& s = *queue_->shared_;
    if (s.closed.load(std::memory_order_relaxed)) return false;

    const uint32_t in = s.in.load(std::memory_order_relaxed);
    uint32_t out = cached_out_;
    if (s.capacity - (in - out) < 1u) {
      out = s.out.load(std::memory_order_acquire);
      cached_out_ = out;
      if (s.capacity - (in - out) < 1u) return false;
    }

    const uint32_t pos = in & s.mask;
    *SlotPtr(s, pos) = std::move(value);

    const uint32_t new_in = in + 1;
    if ((new_in & s.mask) == 0u) {
      s.last.store(new_in, std::memory_order_relaxed);
    }
    s.in.store(new_in, std::memory_order_release);
    return true;
  }
  return try_emplace(std::move(value));
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Producer::try_push_batch(
    const T* values, size_t count) noexcept {
  if constexpr (!std::is_trivially_copyable_v<T>) {
    (void)values;
    (void)count;
    return false;
  } else {
    if (!queue_ || reserve_active_ || values == nullptr || count == 0) return false;
    auto& s = *queue_->shared_;
    if (count > static_cast<size_t>(s.capacity) ||
        s.closed.load(std::memory_order_relaxed)) {
      return false;
    }

    const uint32_t need = static_cast<uint32_t>(count);
    const uint32_t in = s.in.load(std::memory_order_relaxed);
    uint32_t out = cached_out_;
    uint32_t free_slots = s.capacity - (in - out);
    // Track whether we already paid the cost of a fresh acquire load of s.out.
    // If true, the wrap-path check below can skip a second acquire barrier.
    bool out_is_fresh = false;
    if (free_slots < need) {
      out = s.out.load(std::memory_order_acquire);
      cached_out_ = out;
      out_is_fresh = true;
      free_slots = s.capacity - (in - out);
      if (free_slots < need) return false;
    }

    const uint32_t pos = in & s.mask;
    if (s.capacity - pos >= need) {
      __builtin_memcpy(SlotPtr(s, pos), values, sizeof(T) * count);
      const uint32_t new_in = in + need;
      if ((new_in & s.mask) == 0u) {
        s.last.store(new_in, std::memory_order_relaxed);
      }
      s.in.store(new_in, std::memory_order_release);
      return true;
    }

    // Wrap path: reuse the already-acquired out value if available to avoid a
    // second acquire barrier. out_is_fresh is true iff we loaded s.out with
    // acquire above (line 877), in which case the value is already coherent.
    uint32_t out_pos = out & s.mask;
    if (out_pos < need) {
      if (!out_is_fresh) {
        out = s.out.load(std::memory_order_acquire);
        cached_out_ = out;
        out_pos = out & s.mask;
      }
      if (out_pos < need) return false;
    }

    __builtin_memcpy(SlotPtr(s, 0), values, sizeof(T) * count);
    s.last.store(in, std::memory_order_relaxed);
    s.in.store(NextBuffer(in, s.capacity) + need, std::memory_order_release);
    return true;
  }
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
inline void Queue<T, traits::spsc_fixed>::Producer::flush(
    std::chrono::nanoseconds /*timeout*/) noexcept {
  std::atomic_thread_fence(std::memory_order_release);
}

// =============================================================================
// Consumer
// =============================================================================

template <typename T>
inline Queue<T, traits::spsc_fixed>::Consumer::Consumer(
    const std::shared_ptr<Queue>& queue) noexcept
    : queue_(queue),
      cached_in_(queue ? queue->shared_->in.load(std::memory_order_acquire) : 0),
      cached_last_(
          queue ? queue->shared_->last.load(std::memory_order_relaxed) : 0),
      hot_batch_(AcquireBatchState()) {
  if (hot_batch_) {
    hot_batch_->endpoint_owned = true;
  }
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Consumer::~Consumer() {
  if (!hot_batch_) return;
  hot_batch_->endpoint_owned = false;
  ReleaseBatchState(hot_batch_);
  hot_batch_ = nullptr;
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Batch
Queue<T, traits::spsc_fixed>::Consumer::read() noexcept {
  if (!queue_ || read_active_) return {};
  auto& s = *queue_->shared_;

  // out_ is consumer-local: only the consumer writes it -> relaxed load is safe.
  const uint32_t cur = s.out.load(std::memory_order_relaxed);
  uint32_t in = cached_in_;

  if (cur == in) {
    in = s.in.load(std::memory_order_acquire);
    cached_in_ = in;
    if (cur == in) return {};  // empty
  }

  const uint32_t ip = in & s.mask;   // in_  ring position
  const uint32_t cp = cur & s.mask;  // out_ ring position

  auto* bs = hot_batch_;
  if (!bs) return {};
  bs->shared = queue_->shared_.get();
  bs->consumer_active_ = &read_active_;
  bs->end_index = in;   // out_.store(end_index) on release frees all slots
  bs->next_chunk = 0;

  if (cp < ip) {
    // Common case: same block, single contiguous chunk.
    bs->chunk0_ptr = SlotPtr(s, cp);
    bs->chunk0_size = ip - cp;
    bs->chunk1_ptr = nullptr;
    bs->chunk1_size = 0;
  } else {
    const uint32_t last = s.last.load(std::memory_order_relaxed);
    cached_last_ = last;
    if (cur != last) {
      // Wrap slow path with two chunks.
      bs->chunk0_ptr = SlotPtr(s, cp);
      bs->chunk0_size = last - cur;
      bs->chunk1_ptr = (ip != 0) ? SlotPtr(s, 0) : nullptr;
      bs->chunk1_size = ip;
    } else {
      // At wrap sentinel: data starts at ring position 0 of the new block.
      if (ip == 0) {
        ReleaseBatchState(bs);
        return {};
      }
      bs->chunk0_ptr = SlotPtr(s, 0);
      bs->chunk0_size = ip;
      bs->chunk1_ptr = nullptr;
      bs->chunk1_size = 0;
    }
  }

  bs->active = true;
  read_active_ = true;
  return Batch(bs);
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Batch
Queue<T, traits::spsc_fixed>::Consumer::read_for(
    std::chrono::nanoseconds timeout) noexcept {
  if (!queue_) return {};
  auto shared = queue_->shared_;
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  size_t spins = 0;
  while (true) {
    auto b = read();
    if (b) return b;
    auto& s = *shared;
    if ((s.closed.load(std::memory_order_acquire) &&
         s.in.load(std::memory_order_acquire) ==
             s.out.load(std::memory_order_acquire)) ||
        DeadlineReached(s, deadline, spins))
      return {};
    PauseBriefly(shared, spins);
  }
}

template <typename T>
inline typename Queue<T, traits::spsc_fixed>::Batch
Queue<T, traits::spsc_fixed>::Consumer::read_until(
    std::chrono::steady_clock::time_point deadline) noexcept {
  const auto now = std::chrono::steady_clock::now();
  if (deadline <= now) return read();
  return read_for(std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now));
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Consumer::try_pop(T& out) noexcept {
  if (!queue_ || read_active_) return false;
  auto& s = *queue_->shared_;

  const uint32_t cur = s.out.load(std::memory_order_relaxed);
  uint32_t in = cached_in_;

  if (cur == in) {
    in = s.in.load(std::memory_order_acquire);
    cached_in_ = in;
    if (cur == in) return false;
  }

  const uint32_t ip = in & s.mask;
  const uint32_t cp = cur & s.mask;

  T* elem = nullptr;
  uint32_t new_out = 0;

  if (cp < ip) {
    elem = SlotPtr(s, cp);
    new_out = cur + 1;
  } else {
    const uint32_t last = s.last.load(std::memory_order_relaxed);
    cached_last_ = last;
    if (cur != last) {
      elem = SlotPtr(s, cp);
      new_out = cur + 1;
    } else {
      if (ip == 0) return false;
      elem = SlotPtr(s, 0);
      new_out = NextBuffer(cur, s.capacity) + 1;
    }
  }

  if constexpr (std::is_trivially_copyable_v<T>) {
    out = *elem;
  } else {
    out = std::move(*elem);
    elem->~T();
  }
  s.out.store(new_out, std::memory_order_release);
  return true;
}

template <typename T>
inline size_t Queue<T, traits::spsc_fixed>::Consumer::try_pop_batch(
    T* out, size_t max_count) noexcept {
  if constexpr (!std::is_trivially_copyable_v<T>) {
    (void)out;
    (void)max_count;
    return 0;
  } else {
    if (!queue_ || read_active_ || out == nullptr || max_count == 0) return 0;
    auto& s = *queue_->shared_;

    const uint32_t cur = s.out.load(std::memory_order_relaxed);
    uint32_t in = cached_in_;
    if (cur == in) {
      in = s.in.load(std::memory_order_acquire);
      cached_in_ = in;
      if (cur == in) return 0;
      // Prefetch the ring slot data written by the producer on another core.
      // This hides the cross-core cache-line transfer latency before memcpy.
      __builtin_prefetch(SlotPtr(s, cur & s.mask), 0, 1);
    }

    const uint32_t ip = in & s.mask;
    const uint32_t cp = cur & s.mask;

    if (cp < ip) {
      const size_t n = std::min<size_t>(max_count, static_cast<size_t>(ip - cp));
      __builtin_memcpy(out, SlotPtr(s, cp), sizeof(T) * n);
      s.out.store(cur + static_cast<uint32_t>(n), std::memory_order_release);
      return n;
    }

    const uint32_t last = s.last.load(std::memory_order_relaxed);
    cached_last_ = last;
    if (cur != last) {
      const size_t n = std::min<size_t>(max_count, static_cast<size_t>(last - cur));
      __builtin_memcpy(out, SlotPtr(s, cp), sizeof(T) * n);
      s.out.store(cur + static_cast<uint32_t>(n), std::memory_order_release);
      return n;
    }

    if (ip == 0) return 0;
    const size_t n = std::min<size_t>(max_count, static_cast<size_t>(ip));
    __builtin_memcpy(out, SlotPtr(s, 0), sizeof(T) * n);
    s.out.store(NextBuffer(cur, s.capacity) + static_cast<uint32_t>(n),
                std::memory_order_release);
    return n;
  }
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::Consumer::pop_for(
    T& out, std::chrono::nanoseconds timeout) noexcept {
  if (!queue_) return false;
  auto shared = queue_->shared_;
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  size_t spins = 0;
  while (true) {
    if (try_pop(out)) return true;
    auto& s = *shared;
    if ((s.closed.load(std::memory_order_acquire) &&
         s.in.load(std::memory_order_acquire) ==
             s.out.load(std::memory_order_acquire)) ||
        DeadlineReached(s, deadline, spins))
      return false;
    PauseBriefly(shared, spins);
  }
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::Consumer::pop(T& out) {
  while (!pop_for(out, std::chrono::milliseconds(1))) {
    if (queue_ && queue_->is_closed()) return;
  }
}

// =============================================================================
// Queue – factory / lifecycle
// =============================================================================

template <typename T>
inline std::shared_ptr<Queue<T, traits::spsc_fixed>>
Queue<T, traits::spsc_fixed>::Create(const QueueOptions& options) {
  return std::shared_ptr<Queue>(new Queue(options));
}

template <typename T>
inline void Queue<T, traits::spsc_fixed>::close() noexcept {
  if (shared_) shared_->closed.store(true, std::memory_order_release);
}

template <typename T>
inline bool Queue<T, traits::spsc_fixed>::is_closed() const noexcept {
  return shared_ && shared_->closed.load(std::memory_order_acquire);
}

template <typename T>
inline Queue<T, traits::spsc_fixed>::Queue(const QueueOptions& options)
    : shared_(std::make_shared<SharedState>(
          std::max<size_t>(1, options.meta_capacity), options)) {}

}  // namespace v3
}  // namespace zeroring


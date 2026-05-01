#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <memory_resource>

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
    Reservation(Reservation&&) noexcept = default;
    Reservation& operator=(Reservation&&) noexcept = default;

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
    Batch(Batch&&) noexcept = default;
    Batch& operator=(Batch&&) noexcept = default;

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
  explicit Queue(const QueueOptions& options);
};

}  // namespace v3
}  // namespace zeroring


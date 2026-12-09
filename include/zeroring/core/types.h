#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>

#include "config.h"
#if ZERORING_HAS_PMR
#include <memory_resource>
#endif

namespace zeroring {

#if ZERORING_HAS_PMR
using MemoryResource = std::pmr::memory_resource;
inline MemoryResource* DefaultMemoryResource() noexcept { return std::pmr::get_default_resource(); }
#else
struct MemoryResource {};
inline MemoryResource* DefaultMemoryResource() noexcept { return nullptr; }
#endif

// Wait policy used by reserve_for/read_for/pop_for/emplace/pop blocking variants.
enum class WaitStrategy : uint8_t {
  kPark,          // Default: zero-spin immediate OS Eventcount sleep (embedded/RTOS/power-friendly)
  kSpinThenPark,  // Optional SMP low-latency: bounded CpuRelax() spin up to `spin_limit`, then OS park
};

// Controls internal runtime metric collection.
enum class TelemetryLevel : uint8_t {
  kOff,
  kBasic,
  kDetailed,
};

// Raw untyped writable bytes returned by Reservation::raw_bytes().
struct RawBytes {
  std::byte* data{nullptr};
  size_t size{0};

  explicit operator bool() const noexcept { return data != nullptr && size > 0; }
  bool empty() const noexcept { return data == nullptr || size == 0; }
  std::byte* begin() const noexcept { return data; }
  std::byte* end() const noexcept { return data != nullptr ? (data + size) : nullptr; }
#if ZERORING_HAS_SPAN
  std::span<std::byte> span() const noexcept { return {data, size}; }
#endif
};

// Typed readable slice returned by Batch::next().
template <typename T>
struct Chunk {
  T* data{nullptr};
  size_t size{0};

  explicit operator bool() const noexcept { return data != nullptr && size > 0; }
  bool empty() const noexcept { return data == nullptr || size == 0; }
  T* begin() const noexcept { return data; }
  T* end() const noexcept { return data != nullptr ? (data + size) : nullptr; }
#if ZERORING_HAS_SPAN
  std::span<T> span() const noexcept { return {data, size}; }
#endif
};

// Snapshot of runtime queue telemetry counters.
struct QueueStats {
  uint64_t reserve_ok{0};
  uint64_t reserve_fail{0};
  uint64_t commit_count{0};
  uint64_t commit_items{0};
  uint64_t cancel_count{0};
  uint64_t read_ok{0};
  uint64_t read_empty{0};
  uint64_t read_items{0};
  uint64_t release_count{0};
  uint64_t wait_parks{0};
};

namespace detail {

#if !ZERORING_ENABLE_TELEMETRY

// Zero-overhead empty telemetry stub: avoids 64-bit atomics and saves SRAM on MCUs.
struct AtomicStats {
  explicit AtomicStats(TelemetryLevel = TelemetryLevel::kOff) noexcept {}

  static constexpr bool enabled() noexcept { return false; }
  static constexpr bool detailed() noexcept { return false; }

  void on_reserve_ok() noexcept {}
  void on_reserve_fail() noexcept {}
  void on_commit(uint64_t) noexcept {}
  void on_cancel() noexcept {}
  void on_read_ok(uint64_t) noexcept {}
  void on_read_empty() noexcept {}
  void on_release() noexcept {}
  void on_wait_park() noexcept {}

  void spsc_on_reserve_ok() noexcept {}
  void spsc_on_reserve_fail() noexcept {}
  void spsc_on_commit(uint64_t) noexcept {}
  void spsc_on_cancel() noexcept {}
  void spsc_on_read_ok(uint64_t) noexcept {}
  void spsc_on_read_empty() noexcept {}
  void spsc_on_release() noexcept {}

  QueueStats snapshot() const noexcept { return {}; }
};

#else

struct AtomicStats {
  TelemetryLevel level{TelemetryLevel::kOff};

  ZERORING_CACHELINE_ALIGN std::atomic<uint64_t> reserve_ok{0};
  std::atomic<uint64_t> reserve_fail{0};
  std::atomic<uint64_t> commit_count{0};
  std::atomic<uint64_t> commit_items{0};
  std::atomic<uint64_t> cancel_count{0};

  ZERORING_CACHELINE_ALIGN std::atomic<uint64_t> read_ok{0};
  std::atomic<uint64_t> read_empty{0};
  std::atomic<uint64_t> read_items{0};
  std::atomic<uint64_t> release_count{0};
  std::atomic<uint64_t> wait_parks{0};

  explicit AtomicStats(TelemetryLevel lvl = TelemetryLevel::kOff) noexcept : level(lvl) {}

  bool enabled() const noexcept { return level != TelemetryLevel::kOff; }
  bool detailed() const noexcept { return level == TelemetryLevel::kDetailed; }

  void on_reserve_ok() noexcept {
    if (ZERORING_UNLIKELY(enabled())) {
      reserve_ok.fetch_add(1, std::memory_order_relaxed);
    }
  }
  void on_reserve_fail() noexcept {
    if (ZERORING_UNLIKELY(detailed())) {
      reserve_fail.fetch_add(1, std::memory_order_relaxed);
    }
  }
  void on_commit(uint64_t items) noexcept {
    if (ZERORING_UNLIKELY(enabled())) {
      commit_count.fetch_add(1, std::memory_order_relaxed);
      commit_items.fetch_add(items, std::memory_order_relaxed);
    }
  }
  void on_cancel() noexcept {
    if (ZERORING_UNLIKELY(enabled())) {
      cancel_count.fetch_add(1, std::memory_order_relaxed);
    }
  }
  void on_read_ok(uint64_t items) noexcept {
    if (ZERORING_UNLIKELY(enabled())) {
      read_ok.fetch_add(1, std::memory_order_relaxed);
      read_items.fetch_add(items, std::memory_order_relaxed);
    }
  }
  void on_read_empty() noexcept {
    if (ZERORING_UNLIKELY(detailed())) {
      read_empty.fetch_add(1, std::memory_order_relaxed);
    }
  }
  void on_release() noexcept {
    if (ZERORING_UNLIKELY(enabled())) {
      release_count.fetch_add(1, std::memory_order_relaxed);
    }
  }
  void on_wait_park() noexcept {
    if (ZERORING_UNLIKELY(detailed())) {
      wait_parks.fetch_add(1, std::memory_order_relaxed);
    }
  }

  // Single-writer relaxed increment helpers (for SPSC: avoids atomic RMW ldadd/lock xadd).
  void spsc_on_reserve_ok() noexcept {
    if (ZERORING_UNLIKELY(enabled())) {
      reserve_ok.store(reserve_ok.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }
  }
  void spsc_on_reserve_fail() noexcept {
    if (ZERORING_UNLIKELY(detailed())) {
      reserve_fail.store(reserve_fail.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }
  }
  void spsc_on_commit(uint64_t items) noexcept {
    if (ZERORING_UNLIKELY(enabled())) {
      commit_count.store(commit_count.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
      commit_items.store(commit_items.load(std::memory_order_relaxed) + items, std::memory_order_relaxed);
    }
  }
  void spsc_on_cancel() noexcept {
    if (ZERORING_UNLIKELY(enabled())) {
      cancel_count.store(cancel_count.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }
  }
  void spsc_on_read_ok(uint64_t items) noexcept {
    if (ZERORING_UNLIKELY(enabled())) {
      read_ok.store(read_ok.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
      read_items.store(read_items.load(std::memory_order_relaxed) + items, std::memory_order_relaxed);
    }
  }
  void spsc_on_read_empty() noexcept {
    if (ZERORING_UNLIKELY(detailed())) {
      read_empty.store(read_empty.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }
  }
  void spsc_on_release() noexcept {
    if (ZERORING_UNLIKELY(enabled())) {
      release_count.store(release_count.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }
  }

  QueueStats snapshot() const noexcept {
    QueueStats s;
    s.reserve_ok = reserve_ok.load(std::memory_order_relaxed);
    s.reserve_fail = reserve_fail.load(std::memory_order_relaxed);
    s.commit_count = commit_count.load(std::memory_order_relaxed);
    s.commit_items = commit_items.load(std::memory_order_relaxed);
    s.cancel_count = cancel_count.load(std::memory_order_relaxed);
    s.read_ok = read_ok.load(std::memory_order_relaxed);
    s.read_empty = read_empty.load(std::memory_order_relaxed);
    s.read_items = read_items.load(std::memory_order_relaxed);
    s.release_count = release_count.load(std::memory_order_relaxed);
    s.wait_parks = wait_parks.load(std::memory_order_relaxed);
    return s;
  }
};

#endif  // !ZERORING_ENABLE_TELEMETRY

}  // namespace detail

// Reserved notification hook interface for all lock-free rings.
// Queues do NOT own any OS notifier, semaphore, futex, or condvar;
// upper layers (e.g. umx::EventLoop, RTOS semaphore, or RingNotifyBinding) attach
// callbacks externally via `options.notify_hooks` or `ring.set_notify_hooks(...)`.
struct NotifyHooks {
  using WaitPredFn = bool (*)(void* pred_ctx) noexcept;

  void (*on_publish)(void* ctx) noexcept = nullptr;  // invoked after frame commit / close
  void (*on_space)(void* ctx) noexcept = nullptr;    // invoked after space reclaim / pin release / close
  // Optional external blocking wait hooks (timeout_ns < 0 means wait forever; returns true if pred became true).
  bool (*wait_data)(void* ctx, WaitPredFn pred, void* pred_ctx, int64_t timeout_ns) = nullptr;
  bool (*wait_space)(void* ctx, WaitPredFn pred, void* pred_ctx, int64_t timeout_ns) = nullptr;
  void* ctx = nullptr;
};

// Shared options inherited by all concrete ring option structs.
struct CommonOptions {
  WaitStrategy wait_strategy{WaitStrategy::kPark};
#if ZERORING_SINGLE_CORE
  size_t spin_limit{0};  // Used only when wait_strategy == WaitStrategy::kSpinThenPark
#else
  size_t spin_limit{16};  // Used only when wait_strategy == WaitStrategy::kSpinThenPark
#endif
  std::chrono::nanoseconds park_duration{std::chrono::microseconds(50)};
  bool enable_notify{true};
  // Optional high-watermark batch wakeup threshold in bytes (0 = notify on every publish).
  size_t notify_watermark_bytes{0};
  const NotifyHooks* notify_hooks{nullptr};  // Optional external notification hooks (queues own no notifier)
  MemoryResource* memory{DefaultMemoryResource()};
  void* external_buffer{nullptr};
  size_t external_bytes{0};
  TelemetryLevel telemetry{TelemetryLevel::kOff};
};

// Options for zeroring::SpscRing<T>.
// Inherits `enable_notify = true` from CommonOptions for consistent blocking wakeups;
// set `enable_notify = false` for peak syscall-free spin/yield throughput.
struct SpscOptions : CommonOptions {
  size_t capacity{1024};
};

// Options for zeroring::MpscRing<T>.
// If `capacity_bytes > 0`, it specifies the contiguous byte arena size (rounded up to power of 2).
// Else if `capacity > 0`, the arena is sized to `capacity * FrameBytes(1)` (rounded up to power of 2).
// If both are 0 (default), defaults to 64 KiB (or at least 1024 single-element frames of T).
struct MpscOptions : CommonOptions {
  size_t capacity_bytes{0};
  size_t capacity{0};
  // When true (default), partial Reservation::commit(actual < reserved) and cancel() rewind
  // write_pos_ in O(1) when uncontended (requiring acquire CAS in claim_frame()).
  // Set false for fixed/exact-length producers (e.g. write_bytes) to emit SKIP on cancel/shrink
  // and unlock pure relaxed CAS on write_pos_ under heavy multi-producer contention.
  bool enable_shrink_on_commit{true};
};

// Options for zeroring::ShardedMpscRing<T, MaxProducers>.
// `shard_capacity` is the per-producer SPSC capacity in elements of T (rounded up to power of 2).
// `num_shards == 0` uses all `MaxProducers` shards; otherwise caps active shard count to `num_shards`.
struct ShardedMpscOptions : CommonOptions {
  size_t shard_capacity{1024};
  size_t num_shards{0};
};

// Overflow policy for zeroring::MpmcRing and SHM MPMC rings.
enum class OverflowPolicy : uint8_t {
  kDropOldest,      // Evict / overwrite oldest unread frames when full
  kWaitAllReaders,  // Backpressure: waits/fails until all active readers release space
};

// Initial cursor placement when a new Consumer Group or Subscriber attaches.
enum class SubscribeStart : uint8_t {
  kTail,             // Default: start at current tail; receive only frames published after attach
  kOldestAvailable,  // Replay buffered history currently still resident in the ring
  kLatestSample,     // TransientLocal: start at the most recently committed frame (if any), else tail
};

// Per-group / per-subscriber delivery reliability mode on MpmcRing and SHM MPMC rings.
enum class DeliveryMode : uint8_t {
  kAuto = 0,        // Inherit ring OverflowPolicy (kWaitAllReaders -> kStrict, kDropOldest -> kBestEffort)
  kStrict = 1,      // Backpressure-protected: producers never evict unread frames of this group/subscriber
  kBestEffort = 2,  // Never blocks producers: lagging unread frames may be evicted & tallied in dropped_*
};

// Frame retention policy on MpmcRing and SHM MPMC rings.
enum class RetentionPolicy : uint8_t {
  kDefault = 0,             // Reclaim/evict per OverflowPolicy + per-group DeliveryMode
  kAtLeastOneConsumed = 1,  // Protect every committed frame until consumed by >= 1 reader (even with 0 readers)
};

// Per-reader consumption ordering mode on MpmcRing and SHM MPMC rings.
enum class ConsumePolicy : uint8_t {
  kSequential = 0,  // Deliver every available frame in FIFO order
  kLatest = 1,      // Skip older unread frames and jump to the most recently committed frame (kBestEffort only)
};

// Options for attaching a competing MpmcRing::Consumer to a consumer group.
struct ConsumerOptions {
  uint32_t group_id{0u};
  SubscribeStart start{SubscribeStart::kOldestAvailable};
  DeliveryMode delivery{DeliveryMode::kAuto};
  ConsumePolicy consume{ConsumePolicy::kSequential};
};

// Options for attaching an exclusive broadcast MpmcRing::Subscriber.
struct SubscriberOptions {
  SubscribeStart start{SubscribeStart::kTail};
  DeliveryMode delivery{DeliveryMode::kAuto};
  ConsumePolicy consume{ConsumePolicy::kSequential};
};

// Result returned by Subscriber::try_read / read_for copy-out APIs.
struct ZERORING_NODISCARD PubSubReadResult {
  size_t count{0};            // Elements copied into caller buffer (0 if empty or truncated)
  size_t required{0};         // Element count of the frame (useful when truncated == true)
  uint64_t dropped_bytes{0};  // Arena bytes skipped due to kDropOldest overwrite/eviction prior to this read
  bool truncated{false};      // True if caller buffer was smaller than `required` (cursor not advanced)

  explicit operator bool() const noexcept { return count > 0; }
};

// Options for zeroring::PubSubRing<T> (0-RMW Seqlock drop-oldest broadcast).
struct PubSubOptions : CommonOptions {
  size_t capacity_bytes{0};
  size_t capacity{0};
};

// Options for zeroring::SlotPubSubRing<T> and zeroring::ByteSlotPubSubRing
// (zero-lock, zero-spin, unlimited multi-producer & zero-registration multi-subscriber).
struct SlotPubSubOptions : CommonOptions {
  size_t capacity{8};        // Slot count (rounded up to power of 2, minimum 2)
  size_t granule_bytes{32};  // Per-slot granule bytes for ByteSlotPubSubRing (rounded up to multiple of 4, min 8)
};

// Options for zeroring::MpmcRing<T, InlineGroups>.
// Single contiguous byte arena with 4B inline headers (zero separate SlotMeta[] array).
// Supports Kafka-style multiple competing Consumer Groups (`Consumer(ring, group_id)`),
// dynamic unbounded independent Subscribers (`Subscriber(ring)`), or hybrid coexistence
// on the same ring, with both `kWaitAllReaders` and `kDropOldest` overflow policies.
struct MpmcOptions : CommonOptions {
  size_t capacity_bytes{0};
  size_t capacity{0};
  OverflowPolicy overflow_policy{OverflowPolicy::kWaitAllReaders};
  RetentionPolicy retention_policy{RetentionPolicy::kDefault};
  size_t max_subscribers{0};         // 0 = dynamic unbounded (via `memory` PMR); >0 caps active Subscribers
  bool drop_when_no_readers{false};  // kWaitAllReaders: reclaim unread frames when 0 groups & 0 subscribers
};

}  // namespace zeroring

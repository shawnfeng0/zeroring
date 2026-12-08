#pragma once

#include <stddef.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>

#include "core/config.h"
#if ZERORING_HAS_EXCEPTIONS
#include <stdexcept>
#endif
#include <type_traits>
#include <utility>

#include "core/math.h"
#include "core/notifier.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"
#include "core/waiter.h"

namespace zeroring {

/**
 * @brief Trivially-copyable 8-byte weak descriptor for a pooled chunk.
 *
 * Safe to transmit through Seqlock / overwrite rings (`PubSubRing<ChunkToken>`).
 * Readers upgrade a `ChunkToken` into a pinned RAII `SharedChunk<T>` via
 * `ChunkPool<T>::try_acquire_shared(token)`, which validates `generation` and
 * atomically increments `refcount` only if non-zero (`inc_not_zero`).
 */
struct ChunkToken {
  static constexpr uint32_t kInvalidIndex = 0xFFFFu;

  uint32_t index{kInvalidIndex};
  uint32_t generation{0};

  constexpr bool valid() const noexcept { return index != kInvalidIndex; }
  explicit constexpr operator bool() const noexcept { return valid(); }
};
static_assert(sizeof(ChunkToken) == 8 && std::is_trivially_copyable_v<ChunkToken>,
              "ChunkToken must be an 8-byte trivially copyable POD");

struct ChunkPoolOptions {
  size_t chunk_count{64};       // Number of chunks in pool (1 .. 65534)
  size_t chunk_elements{1};     // Elements of T per chunk (e.g. 65536 for 64 KiB byte chunks, or 1 for LargeStruct)
  size_t payload_alignment{0};  // 0 uses max(kCacheLineSize, alignof(T))
  MemoryResource* memory{DefaultMemoryResource()};
  void* external_buffer{nullptr};
  size_t external_bytes{0};
};

/**
 * @brief Lock-free reference-counted zero-copy chunk pool (Eclipse Iceoryx inspired).
 *
 * Designed for sharing large payloads (camera frames, point clouds, audio buffers,
 * large structs) across threads or shared memory without copying bytes:
 *  - **Strictly 32-bit lock-free free-list**: `free_head_` packs `(aba_tag_16 << 16) | idx_16`
 *    (up to 65,534 chunks; native single-instruction `LDREX`/`STREX` on ARM Cortex-M3/M4,
 *    zero `__atomic_*_8`).
 *  - **Automatic reader-pinned skipping**: chunks held by active `SharedChunk` handles keep
 *    `refcount >= 1` and remain off the free-list until the last reader releases them.
 *  - **Single contiguous `ArenaBuffer`**: supports static SRAM or `mmap` SHM via
 *    `RequiredBufferBytes` + `external_buffer`.
 */
template <typename T = std::byte>
class ChunkPool {
 public:
  static_assert(std::is_destructible_v<T>, "zeroring::ChunkPool<T> requires destructible T");

  using value_type = T;
  using Options = ChunkPoolOptions;

  static constexpr uint16_t kInvalidIdx16 = 0xFFFFu;
  static constexpr size_t kMaxChunks = 65534u;

 private:
  struct ZERORING_CACHELINE_ALIGN ChunkHeader {
    std::atomic<uint32_t> refcount{0};
    std::atomic<uint32_t> generation{0};
    std::atomic<uint32_t> next_free{kInvalidIdx16};
    std::atomic<uint32_t> used_elements{0};
  };

 public:
  class SharedChunk;

  // ---------------------------------------------------------------------------
  // ChunkLease (Unique mutable producer handle prior to publication)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD ChunkLease {
   public:
    ChunkLease() noexcept = default;
    ChunkLease(const ChunkLease&) = delete;
    ChunkLease& operator=(const ChunkLease&) = delete;

    ChunkLease(ChunkLease&& other) noexcept
        : pool_(other.pool_), index_(other.index_), constructed_(other.constructed_) {
      other.pool_ = nullptr;
      other.index_ = kInvalidIdx16;
      other.constructed_ = 0;
    }

    ChunkLease& operator=(ChunkLease&& other) noexcept {
      if (this != &other) {
        reset();
        pool_ = other.pool_;
        index_ = other.index_;
        constructed_ = other.constructed_;
        other.pool_ = nullptr;
        other.index_ = kInvalidIdx16;
        other.constructed_ = 0;
      }
      return *this;
    }

    ~ChunkLease() noexcept { reset(); }

    explicit operator bool() const noexcept { return pool_ != nullptr; }
    size_t capacity() const noexcept { return pool_ != nullptr ? pool_->chunk_elements_ : 0u; }
    size_t size() const noexcept { return constructed_; }

    T* data() noexcept { return pool_ != nullptr ? pool_->chunk_payload(index_) : nullptr; }
    const T* data() const noexcept { return pool_ != nullptr ? pool_->chunk_payload(index_) : nullptr; }

    RawBytes raw_bytes() noexcept {
      if (pool_ == nullptr) return {};
      return RawBytes{reinterpret_cast<std::byte*>(pool_->chunk_payload(index_)), pool_->chunk_elements_ * sizeof(T)};
    }

    T* begin() noexcept { return pool_ != nullptr ? pool_->chunk_payload(index_) : nullptr; }
    T* end() noexcept { return pool_ != nullptr ? (pool_->chunk_payload(index_) + constructed_) : nullptr; }
    const T* begin() const noexcept { return pool_ != nullptr ? pool_->chunk_payload(index_) : nullptr; }
    const T* end() const noexcept { return pool_ != nullptr ? (pool_->chunk_payload(index_) + constructed_) : nullptr; }
#if ZERORING_HAS_SPAN
    std::span<T> span() noexcept { return {begin(), constructed_}; }
    std::span<const T> span() const noexcept { return {begin(), constructed_}; }
#endif

    // For trivially copyable T (e.g. std::byte, uint8_t, POD), sets the logical payload count directly.
    void set_size(size_t count) noexcept {
      static_assert(std::is_trivially_copyable_v<T>,
                    "ChunkLease::set_size requires trivially copyable T (use emplace_back for non-trivial T)");
      if (pool_ == nullptr) return;
      constructed_ = std::min<size_t>(count, pool_->chunk_elements_);
    }

    template <typename... Args>
    T& emplace_back(Args&&... args) {
      if (ZERORING_UNLIKELY(pool_ == nullptr)) {
        ZERORING_THROW(std::runtime_error, "zeroring::ChunkPool::ChunkLease is empty");
      }
      if (ZERORING_UNLIKELY(constructed_ >= pool_->chunk_elements_)) {
        ZERORING_THROW(std::out_of_range, "zeroring::ChunkPool::ChunkLease capacity exceeded");
      }
      T* ptr = pool_->chunk_payload(index_) + constructed_;
      T& ref = detail::ConstructAt(ptr, std::forward<Args>(args)...);
      ++constructed_;
      return ref;
    }

    // Freezes mutable access and converts this unique lease into a shareable read-only `SharedChunk`.
    SharedChunk share() && noexcept {
      if (pool_ == nullptr) return SharedChunk{};
      ChunkPool* p = pool_;
      const uint16_t idx = index_;
      const uint32_t used = static_cast<uint32_t>(constructed_);
      pool_ = nullptr;
      index_ = kInvalidIdx16;
      constructed_ = 0;

      ChunkHeader& hdr = p->header_at(idx);
      hdr.used_elements.store(used, std::memory_order_release);
      const uint32_t gen = hdr.generation.load(std::memory_order_relaxed);
      return SharedChunk(p, idx, gen);
    }

    bool belongs_to(const ChunkPool& pool) const noexcept { return pool_ == &pool; }

    void reset() noexcept {
      if (pool_ == nullptr) return;
      ChunkPool* p = pool_;
      const uint16_t idx = index_;
      const size_t n = constructed_;
      pool_ = nullptr;
      index_ = kInvalidIdx16;
      constructed_ = 0;

      ChunkHeader& hdr = p->header_at(idx);
      hdr.used_elements.store(static_cast<uint32_t>(n), std::memory_order_relaxed);
      p->release_ref(idx);
    }

   private:
    friend class ChunkPool;

    ChunkLease(ChunkPool* pool, uint16_t index) noexcept : pool_(pool), index_(index), constructed_(0) {}

    ChunkPool* pool_{nullptr};
    uint16_t index_{kInvalidIdx16};
    size_t constructed_{0};
  };

  // ---------------------------------------------------------------------------
  // SharedChunk (Copyable & Movable RAII Read-Only Zero-Copy Handle)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD SharedChunk {
   public:
    SharedChunk() noexcept = default;

    SharedChunk(const SharedChunk& other) noexcept
        : pool_(other.pool_), index_(other.index_), generation_(other.generation_) {
      if (pool_ != nullptr) {
        pool_->header_at(index_).refcount.fetch_add(1u, std::memory_order_relaxed);
      }
    }

    SharedChunk& operator=(const SharedChunk& other) noexcept {
      if (this != &other) {
        reset();
        pool_ = other.pool_;
        index_ = other.index_;
        generation_ = other.generation_;
        if (pool_ != nullptr) {
          pool_->header_at(index_).refcount.fetch_add(1u, std::memory_order_relaxed);
        }
      }
      return *this;
    }

    SharedChunk(SharedChunk&& other) noexcept
        : pool_(other.pool_), index_(other.index_), generation_(other.generation_) {
      other.pool_ = nullptr;
      other.index_ = kInvalidIdx16;
      other.generation_ = 0;
    }

    SharedChunk& operator=(SharedChunk&& other) noexcept {
      if (this != &other) {
        reset();
        pool_ = other.pool_;
        index_ = other.index_;
        generation_ = other.generation_;
        other.pool_ = nullptr;
        other.index_ = kInvalidIdx16;
        other.generation_ = 0;
      }
      return *this;
    }

    ~SharedChunk() noexcept { reset(); }

    explicit operator bool() const noexcept { return pool_ != nullptr; }

    const T* data() const noexcept { return pool_ != nullptr ? pool_->chunk_payload(index_) : nullptr; }

    size_t size() const noexcept {
      if (pool_ == nullptr) return 0u;
      return pool_->header_at(index_).used_elements.load(std::memory_order_acquire);
    }

    bool empty() const noexcept { return size() == 0u; }
    const T* begin() const noexcept { return data(); }
    const T* end() const noexcept {
      const T* p = data();
      return p != nullptr ? (p + size()) : nullptr;
    }
    const T* cbegin() const noexcept { return begin(); }
    const T* cend() const noexcept { return end(); }
#if ZERORING_HAS_SPAN
    std::span<const T> span() const noexcept { return {data(), size()}; }
#endif

    const T& operator*() const noexcept { return *data(); }
    const T* operator->() const noexcept { return data(); }

    uint32_t use_count() const noexcept {
      if (pool_ == nullptr) return 0u;
      return pool_->header_at(index_).refcount.load(std::memory_order_acquire);
    }

    ChunkToken token() const noexcept {
      if (pool_ == nullptr) return ChunkToken{};
      return ChunkToken{index_, generation_};
    }

    bool belongs_to(const ChunkPool& pool) const noexcept { return pool_ == &pool; }

    void reset() noexcept {
      if (pool_ == nullptr) return;
      ChunkPool* p = pool_;
      const uint16_t idx = index_;
      pool_ = nullptr;
      index_ = kInvalidIdx16;
      generation_ = 0;
      p->release_ref(idx);
    }

   private:
    friend class ChunkPool;
    friend class ChunkLease;

    SharedChunk(ChunkPool* pool, uint16_t index, uint32_t generation) noexcept
        : pool_(pool), index_(index), generation_(generation) {}

    ChunkPool* pool_{nullptr};
    uint16_t index_{kInvalidIdx16};
    uint32_t generation_{0};
  };

  // ---------------------------------------------------------------------------
  // Pool Lifecycle & Lock-Free Operations
  // ---------------------------------------------------------------------------
  static constexpr size_t StaticRequiredBytes(size_t chunk_count, size_t chunk_elements = 1,
                                              size_t payload_alignment = 0) noexcept {
    const size_t elems = chunk_elements == 0 ? size_t{1} : chunk_elements;
    const size_t min_align = alignof(T) > kCacheLineSize ? alignof(T) : kCacheLineSize;
    size_t palign = payload_alignment == 0 ? min_align : payload_alignment;
    if (palign < alignof(T)) palign = alignof(T);
    const size_t hdr_bytes = sizeof(ChunkHeader) * chunk_count;
    const size_t pay_off = (hdr_bytes + (palign - 1u)) & ~(palign - 1u);
    const size_t raw_chunk = sizeof(T) * elems;
    const size_t stride = (raw_chunk + (palign - 1u)) & ~(palign - 1u);
    const size_t all_payloads = stride * chunk_count;
    const size_t arena_align = alignof(ChunkHeader) > palign ? alignof(ChunkHeader) : palign;
    const size_t align_slack = arena_align > alignof(max_align_t) ? (arena_align - alignof(max_align_t)) : 0u;
    return pay_off + all_payloads + align_slack;
  }

  static size_t RequiredBufferBytes(const ChunkPoolOptions& options = ChunkPoolOptions{}) {
    return ComputeLayout(options).total_bytes;
  }

  static std::shared_ptr<ChunkPool> Create(const ChunkPoolOptions& options = ChunkPoolOptions{}) {
    return std::shared_ptr<ChunkPool>(new ChunkPool(options));
  }

  explicit ChunkPool(const ChunkPoolOptions& options = ChunkPoolOptions{})
      : ChunkPool(options, ComputeLayout(options)) {}

  ~ChunkPool() noexcept {
    for (uint32_t i = 0; i < chunk_count_; ++i) {
      ChunkHeader& hdr = header_at(static_cast<uint16_t>(i));
      if constexpr (!std::is_trivially_destructible_v<T>) {
        if (hdr.refcount.load(std::memory_order_relaxed) > 0u) {
          const uint32_t used = hdr.used_elements.load(std::memory_order_relaxed);
          detail::DestroyRange(chunk_payload(static_cast<uint16_t>(i)), used);
        }
      }
      hdr.~ChunkHeader();
    }
  }

  ChunkPool(const ChunkPool&) = delete;
  ChunkPool& operator=(const ChunkPool&) = delete;

  // Lock-free O(1) allocation: pops an unpinned chunk from the 32-bit ABA-tagged Treiber stack.
  ChunkLease allocate() noexcept {
    uint32_t head = free_head_.load(std::memory_order_acquire);
    while (true) {
      const uint16_t idx = static_cast<uint16_t>(head & 0xFFFFu);
      if (ZERORING_UNLIKELY(idx == kInvalidIdx16)) {
        return ChunkLease{};  // Pool exhausted (all chunks currently pinned/in-use)
      }
      const uint16_t tag = static_cast<uint16_t>(head >> 16u);
      const uint16_t next = static_cast<uint16_t>(header_at(idx).next_free.load(std::memory_order_relaxed));
      const uint32_t desired = (static_cast<uint32_t>(static_cast<uint16_t>(tag + 1u)) << 16u) | next;

      if (ZERORING_LIKELY(
              free_head_.compare_exchange_weak(head, desired, std::memory_order_acq_rel, std::memory_order_acquire))) {
        ChunkHeader& hdr = header_at(idx);
        hdr.used_elements.store(0u, std::memory_order_relaxed);
        const uint32_t new_gen = hdr.generation.fetch_add(1u, std::memory_order_relaxed) + 1u;
        (void)new_gen;
        hdr.refcount.store(1u, std::memory_order_release);
        free_count_.fetch_sub(1u, std::memory_order_relaxed);
        return ChunkLease(this, idx);
      }
    }
  }

  // Safely upgrades a weak `ChunkToken` (e.g. read from a DropOldest ring) into a pinned `SharedChunk`.
  // Returns an empty `SharedChunk` if the chunk was already recycled onto a newer generation.
  SharedChunk try_acquire_shared(ChunkToken tok) noexcept {
    if (ZERORING_UNLIKELY(!tok.valid() || tok.index >= chunk_count_)) {
      return SharedChunk{};
    }
    const uint16_t idx = static_cast<uint16_t>(tok.index);
    ChunkHeader& hdr = header_at(idx);

    if (hdr.generation.load(std::memory_order_acquire) != tok.generation) {
      return SharedChunk{};
    }

    // Lock-free `atomic_inc_not_zero` on 32-bit refcount.
    if (!detail::AtomicIncIfPositive(hdr.refcount)) {
      return SharedChunk{};
    }
    // Re-verify generation AFTER pinning refcount to defeat ABA recycling races!
    if (ZERORING_LIKELY(hdr.generation.load(std::memory_order_acquire) == tok.generation)) {
      return SharedChunk(this, idx, tok.generation);
    }
    release_ref(idx);
    return SharedChunk{};
  }

  size_t chunk_count() const noexcept { return chunk_count_; }
  size_t chunk_elements() const noexcept { return chunk_elements_; }
  size_t chunk_bytes() const noexcept { return chunk_stride_; }
  size_t available_chunks() const noexcept { return free_count_.load(std::memory_order_acquire); }

 private:
  ZERORING_TEST_HOOK_FRIEND
  struct Layout {
    uint32_t chunk_count;
    size_t chunk_elements;
    size_t payload_align;
    size_t headers_bytes;
    size_t payload_offset;
    size_t chunk_stride;
    size_t total_bytes;
  };

  static Layout ComputeLayout(const ChunkPoolOptions& opt) {
    if (opt.chunk_count == 0 || opt.chunk_count > kMaxChunks) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ChunkPool chunk_count must be in [1, 65534]");
    }
    const size_t elems = opt.chunk_elements == 0 ? size_t{1} : opt.chunk_elements;
    if (elems > static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ChunkPool chunk_elements exceeds uint32_t max");
    }
    const size_t min_align = alignof(T) > kCacheLineSize ? alignof(T) : kCacheLineSize;
    size_t palign = opt.payload_alignment == 0 ? min_align : opt.payload_alignment;
    if (!core::IsPowerOfTwo(palign)) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ChunkPool payload_alignment must be power of two");
    }
    if (palign < alignof(T)) palign = alignof(T);

    const uint32_t count = static_cast<uint32_t>(opt.chunk_count);
    const size_t hdr_bytes = core::CheckedSizeMul(sizeof(ChunkHeader), count, "zeroring::ChunkPool headers overflow");
    const size_t pay_off = core::CheckedAlignUp(hdr_bytes, palign, "zeroring::ChunkPool payload offset overflow");
    const size_t raw_chunk = core::CheckedSizeMul(sizeof(T), elems, "zeroring::ChunkPool chunk size overflow");
    const size_t stride = core::CheckedAlignUp(raw_chunk, palign, "zeroring::ChunkPool chunk stride overflow");
    const size_t all_payloads = core::CheckedSizeMul(stride, count, "zeroring::ChunkPool total payload overflow");
    const size_t arena_align = std::max<size_t>(alignof(ChunkHeader), palign);
    const size_t align_slack = arena_align > alignof(max_align_t) ? (arena_align - alignof(max_align_t)) : 0u;
    const size_t raw_total = core::CheckedSizeAdd(pay_off, all_payloads, "zeroring::ChunkPool total arena overflow");
    const size_t total = core::CheckedSizeAdd(raw_total, align_slack, "zeroring::ChunkPool aligned total overflow");
    return Layout{count, elems, arena_align, hdr_bytes, pay_off, stride, total};
  }

  ChunkPool(const ChunkPoolOptions& options, const Layout& lay)
      : chunk_count_(lay.chunk_count),
        chunk_elements_(lay.chunk_elements),
        payload_offset_(lay.payload_offset),
        chunk_stride_(lay.chunk_stride),
        arena_(options.memory, lay.total_bytes, alignof(max_align_t), options.external_buffer, options.external_bytes),
        headers_(reinterpret_cast<ChunkHeader*>(core::AlignUpPtr(arena_.data(), lay.payload_align))),
        payload_base_(core::AlignUpPtr(arena_.data(), lay.payload_align) + lay.payload_offset),
        free_count_(lay.chunk_count) {
    for (uint32_t i = 0; i < chunk_count_; ++i) {
      auto* h = ::new (static_cast<void*>(headers_ + i)) ChunkHeader();
      const uint32_t next = (i + 1u < chunk_count_) ? (i + 1u) : static_cast<uint32_t>(kInvalidIdx16);
      h->next_free.store(next, std::memory_order_relaxed);
    }
    free_head_.store(0u, std::memory_order_release);
  }

  ChunkHeader& header_at(uint16_t idx) noexcept { return headers_[idx]; }
  const ChunkHeader& header_at(uint16_t idx) const noexcept { return headers_[idx]; }

  T* chunk_payload(uint16_t idx) noexcept {
    return reinterpret_cast<T*>(payload_base_ + static_cast<size_t>(idx) * chunk_stride_);
  }

  const T* chunk_payload(uint16_t idx) const noexcept {
    return reinterpret_cast<const T*>(payload_base_ + static_cast<size_t>(idx) * chunk_stride_);
  }

  void release_ref(uint16_t idx) noexcept {
    ChunkHeader& hdr = header_at(idx);
    if (hdr.refcount.fetch_sub(1u, std::memory_order_acq_rel) != 1u) {
      return;
    }

    // Last reference dropped: destroy live non-trivial T objects BEFORE returning chunk to free-list!
    if constexpr (!std::is_trivially_destructible_v<T>) {
      const uint32_t used = hdr.used_elements.load(std::memory_order_relaxed);
      detail::DestroyRange(chunk_payload(idx), used);
    }
    hdr.used_elements.store(0u, std::memory_order_relaxed);
    // Bump generation on recycle as well so any stale ChunkToken fails immediately even before re-alloc!
    hdr.generation.fetch_add(1u, std::memory_order_release);

    uint32_t head = free_head_.load(std::memory_order_acquire);
    while (true) {
      const uint16_t old_idx = static_cast<uint16_t>(head & 0xFFFFu);
      const uint16_t tag = static_cast<uint16_t>(head >> 16u);
      hdr.next_free.store(old_idx, std::memory_order_relaxed);
      const uint32_t desired = (static_cast<uint32_t>(static_cast<uint16_t>(tag + 1u)) << 16u) | idx;
      if (ZERORING_LIKELY(
              free_head_.compare_exchange_weak(head, desired, std::memory_order_acq_rel, std::memory_order_acquire))) {
        free_count_.fetch_add(1u, std::memory_order_relaxed);
        return;
      }
    }
  }

  const uint32_t chunk_count_;
  const size_t chunk_elements_;
  const size_t payload_offset_;
  const size_t chunk_stride_;

  detail::ArenaBuffer arena_;
  ChunkHeader* const headers_;
  std::byte* const payload_base_;

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> free_head_{kInvalidIdx16};
  std::atomic<uint32_t> free_count_{0};
};

/**
 * @brief Zero-copy large-payload DropOldest broadcast ring (`ChunkPool` + ring retention).
 *
 * Directly solves zero-copy large-frame Pub/Sub with automatic skipping of reader-pinned chunks:
 *  - Publishers allocate a `ChunkLease` from the internal `ChunkPool<T>` (automatically
 *    skipping any chunk still pinned by slow subscribers!), fill it in-place with zero copies,
 *    and call `publish(std::move(lease))`.
 *  - Ring holds `ring_capacity` retained chunks; when full, the oldest ring slot drops its
 *    ring reference (`kDropOldest`), immediately recycling the chunk if unpinned OR letting
 *    slow subscribers keep reading their pinned `SharedChunk` with zero blocking or corruption!
 *  - Supports BOTH trivially copyable bytes AND non-trivial C++ objects `T`, using strictly
 *    32-bit atomics.
 */
// Options for zeroring::ZeroCopyBroadcast<T>.
struct ZeroCopyBroadcastOptions {
  size_t ring_capacity{16};     // History depth retained in the ring (power of 2)
  size_t extra_chunks{16};      // Headroom chunks for active writers + slow pinned readers
  size_t chunk_elements{4096};  // Elements of T per chunk
  size_t payload_alignment{0};
  WaitStrategy wait_strategy{WaitStrategy::kPark};
#if ZERORING_SINGLE_CORE
  size_t spin_limit{0};
#else
  size_t spin_limit{16};
#endif
  std::chrono::nanoseconds park_duration{std::chrono::microseconds(50)};
  bool enable_notify{true};
  MemoryResource* memory{DefaultMemoryResource()};
  void* external_buffer{nullptr};
  size_t external_bytes{0};
};

template <typename T = std::byte>
class ZeroCopyBroadcast {
 public:
  using value_type = T;
  using Pool = ChunkPool<T>;
  using ChunkLease = typename Pool::ChunkLease;
  using SharedChunk = typename Pool::SharedChunk;
  using Options = ZeroCopyBroadcastOptions;

  class Subscriber {
   public:
    explicit Subscriber(ZeroCopyBroadcast& topic, SubscribeStart start = SubscribeStart::kTail) noexcept
        : topic_(&topic) {
      init_cursor(start);
    }

    explicit Subscriber(const std::shared_ptr<ZeroCopyBroadcast>& topic,
                        SubscribeStart start = SubscribeStart::kTail) noexcept
        : holder_(topic), topic_(topic.get()) {
      init_cursor(start);
    }

    ~Subscriber() = default;
    Subscriber(const Subscriber&) = delete;
    Subscriber& operator=(const Subscriber&) = delete;

    Subscriber(Subscriber&& other) noexcept
        : holder_(std::move(other.holder_)),
          topic_(other.topic_),
          next_seq_(other.next_seq_),
          dropped_(other.dropped_) {
      other.topic_ = nullptr;
      other.next_seq_ = 0u;
      other.dropped_ = 0u;
    }

    Subscriber& operator=(Subscriber&& other) noexcept {
      if (this != &other) {
        holder_ = std::move(other.holder_);
        topic_ = other.topic_;
        next_seq_ = other.next_seq_;
        dropped_ = other.dropped_;
        other.topic_ = nullptr;
        other.next_seq_ = 0u;
        other.dropped_ = 0u;
      }
      return *this;
    }

    bool valid() const noexcept { return topic_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }
    uint64_t dropped_frames() const noexcept { return dropped_; }

    SharedChunk try_read(uint64_t* out_dropped = nullptr) noexcept {
      if (topic_ == nullptr) {
        if (out_dropped != nullptr) *out_dropped = 0u;
        return SharedChunk{};
      }
      uint64_t local_dropped = 0;

      while (true) {
        const uint64_t head = topic_->load_pub_seq_64();
        if (next_seq_ >= head) {
          dropped_ += local_dropped;
          if (out_dropped != nullptr) *out_dropped = local_dropped;
          return SharedChunk{};
        }

        const uint64_t behind = head - next_seq_;
        if (behind > topic_->ring_cap_) {
          const uint64_t jump = behind - topic_->ring_cap_;
          local_dropped += jump;
          next_seq_ += jump;
        }

        const uint32_t seq32 = static_cast<uint32_t>(next_seq_);
        const Slot& slot = topic_->slots_[seq32 & topic_->ring_mask_];
        const uint32_t s_seq = slot.seq.load(std::memory_order_acquire);
        if (s_seq != seq32) {
          // Overwritten concurrently right as we inspected `slot`; advance and retry!
          ++local_dropped;
          ++next_seq_;
          continue;
        }

        const uint64_t packed = LoadToken32Pair(slot);
        const ChunkToken tok{static_cast<uint32_t>(packed & 0xFFFFFFFFULL), static_cast<uint32_t>(packed >> 32ULL)};
        auto shared = topic_->pool_.try_acquire_shared(tok);
        if (!shared) {
          // Evicted between loading token and inc_not_zero; advance!
          ++local_dropped;
          ++next_seq_;
          continue;
        }

        // Seqlock reader fence: order token loads strictly before post-check of `slot.seq`.
        std::atomic_thread_fence(std::memory_order_acquire);
        if (slot.seq.load(std::memory_order_acquire) != seq32) {
          shared.reset();
          ++local_dropped;
          ++next_seq_;
          continue;
        }

        ++next_seq_;
        dropped_ += local_dropped;
        if (out_dropped != nullptr) *out_dropped = local_dropped;
        return shared;
      }
    }

    bool has_data() const noexcept {
      if (topic_ == nullptr) return false;
      return next_seq_ < topic_->load_pub_seq_64();
    }

    SharedChunk read_for(std::chrono::nanoseconds timeout, uint64_t* out_dropped = nullptr) noexcept {
      if (topic_ == nullptr) {
        if (out_dropped != nullptr) *out_dropped = 0u;
        return SharedChunk{};
      }
      uint64_t total_dropped = 0u;
      auto res = topic_->waiter_.template wait_for<SharedChunk>(
          topic_->pub_notifier_, timeout,
          [&]() noexcept {
            uint64_t d = 0u;
            auto sc = try_read(&d);
            total_dropped += d;
            return sc;
          },
          [&]() noexcept { return is_drained_and_closed(); });
      if (out_dropped != nullptr) *out_dropped = total_dropped;
      return res;
    }

    SharedChunk read_until(std::chrono::steady_clock::time_point deadline, uint64_t* out_dropped = nullptr) noexcept {
      if (topic_ == nullptr) {
        if (out_dropped != nullptr) *out_dropped = 0u;
        return SharedChunk{};
      }
      uint64_t total_dropped = 0u;
      auto res = topic_->waiter_.template wait_until<SharedChunk>(
          topic_->pub_notifier_, deadline,
          [&]() noexcept {
            uint64_t d = 0u;
            auto sc = try_read(&d);
            total_dropped += d;
            return sc;
          },
          [&]() noexcept { return is_drained_and_closed(); });
      if (out_dropped != nullptr) *out_dropped = total_dropped;
      return res;
    }

    SharedChunk read(uint64_t* out_dropped = nullptr) noexcept {
      if (topic_ == nullptr) {
        if (out_dropped != nullptr) *out_dropped = 0u;
        return SharedChunk{};
      }
      uint64_t total_dropped = 0u;
      auto res = topic_->waiter_.template wait_forever<SharedChunk>(
          topic_->pub_notifier_,
          [&]() noexcept {
            uint64_t d = 0u;
            auto sc = try_read(&d);
            total_dropped += d;
            return sc;
          },
          [&]() noexcept { return is_drained_and_closed(); });
      if (out_dropped != nullptr) *out_dropped = total_dropped;
      return res;
    }

   private:
    bool is_drained_and_closed() const noexcept { return topic_ == nullptr || (topic_->is_closed() && !has_data()); }

    void init_cursor(SubscribeStart start) noexcept {
      if (topic_ == nullptr) return;
      const uint64_t head = topic_->load_pub_seq_64();
      if (start == SubscribeStart::kTail) {
        next_seq_ = head;
      } else if (start == SubscribeStart::kLatestSample) {
        next_seq_ = (head > 0u) ? (head - 1u) : 0u;
      } else {
        next_seq_ = (head > topic_->ring_cap_) ? (head - topic_->ring_cap_) : 0u;
      }
    }

    std::shared_ptr<ZeroCopyBroadcast> holder_;
    ZeroCopyBroadcast* topic_{nullptr};
    uint64_t next_seq_{0};
    uint64_t dropped_{0};
  };

  static constexpr size_t StaticRequiredBytes(size_t ring_capacity, size_t extra_chunks = 16,
                                              size_t chunk_elements = 4096, size_t payload_alignment = 0) noexcept {
    const uint32_t rcap = core::RoundUpPowOfTwo(static_cast<uint32_t>(ring_capacity < 2u ? 2u : ring_capacity));
    const size_t slots_bytes = sizeof(Slot) * rcap;
    const size_t pool_offset = (slots_bytes + (alignof(max_align_t) - 1u)) & ~(alignof(max_align_t) - 1u);
    const size_t total_chunks = static_cast<size_t>(rcap) + (extra_chunks < 2u ? 2u : extra_chunks);
    const size_t pool_bytes = Pool::StaticRequiredBytes(total_chunks, chunk_elements, payload_alignment);
    const size_t arena_align = alignof(Slot) > alignof(max_align_t) ? alignof(Slot) : alignof(max_align_t);
    const size_t align_slack = arena_align > alignof(max_align_t) ? (arena_align - alignof(max_align_t)) : 0u;
    return pool_offset + pool_bytes + align_slack;
  }

  static size_t RequiredBufferBytes(const Options& opt = Options{}) { return ComputeLayout(opt).total_bytes; }

  static std::shared_ptr<ZeroCopyBroadcast> Create(const Options& opt = Options{}) {
    return std::shared_ptr<ZeroCopyBroadcast>(new ZeroCopyBroadcast(opt));
  }

  explicit ZeroCopyBroadcast(const Options& opt = Options{}) : ZeroCopyBroadcast(opt, ComputeLayout(opt)) {}

  ~ZeroCopyBroadcast() noexcept {
    for (uint32_t i = 0; i < ring_cap_; ++i) {
      slots_[i].~Slot();
    }
  }

  ZeroCopyBroadcast(const ZeroCopyBroadcast&) = delete;
  ZeroCopyBroadcast& operator=(const ZeroCopyBroadcast&) = delete;

  ChunkLease allocate() noexcept { return pool_.allocate(); }

  bool publish(ChunkLease&& lease) noexcept {
    if (!lease) return false;
    SharedChunk sc = std::move(lease).share();
    return publish_shared(std::move(sc));
  }

  bool publish_shared(SharedChunk sc) noexcept {
    if (!sc || !sc.belongs_to(pool_) || ZERORING_UNLIKELY(closed_.load(std::memory_order_acquire))) {
      return false;
    }

    // Single-writer / lightweight-CAS ticket for ring slot eviction + publication.
    const uint32_t seq = claim_seq_.fetch_add(1u, std::memory_order_acq_rel);
    Slot& slot = slots_[seq & ring_mask_];

    // Wait briefly only if >ring_cap_ concurrent writers collided on the exact same slot.
    uint32_t busy_spins = 0u;
    while (slot.busy.exchange(1u, std::memory_order_acquire) != 0u) {
      detail::SpinBackoffStep(busy_spins);
    }

    // Guard against multi-writer stale overwrite when >ring_cap_ writers lap the same physical slot.
    const uint32_t cur_seq = slot.seq.load(std::memory_order_relaxed);
    if (ZERORING_UNLIKELY(slot.published && (cur_seq == seq || core::IsPosBehind(seq, cur_seq)))) {
      slot.busy.store(0u, std::memory_order_release);
    } else {
      // Invalidate `slot.seq` during replacement, fence strictly before overwriting token/retained
      // chunk so concurrent Seqlock readers cannot observe torn `(new_idx, old_gen)` with old `seq`.
      slot.seq.store(seq ^ 0x80000000u, std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_release);
      const ChunkToken tok = sc.token();
      slot.retained = std::move(sc);
      slot.tok_idx.store(tok.index, std::memory_order_relaxed);
      slot.tok_gen.store(tok.generation, std::memory_order_release);
      slot.published = true;
      slot.seq.store(seq, std::memory_order_release);
      slot.busy.store(0u, std::memory_order_release);
    }

    // Advance contiguous/monotonic `pub_seq_` horizon with yield backoff (RTOS-safe).
    const uint32_t next_pub = seq + 1u;
    uint32_t expected = seq;
    uint32_t pub_spins = 0u;
    while (!pub_seq_.compare_exchange_weak(expected, next_pub, std::memory_order_release, std::memory_order_relaxed)) {
      if (core::IsPassed(next_pub, expected)) break;
      expected = seq;
      detail::SpinBackoffStep(pub_spins);
    }
    if (ZERORING_UNLIKELY(expected == seq && ((seq ^ next_pub) & 0x80000000u) != 0u)) {
      pub_half_epochs_.fetch_add(1u, std::memory_order_acq_rel);
    }
    if (ZERORING_LIKELY(enable_notify_)) {
      pub_notifier_.notify_all();
    }
    return true;
  }

  void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed && enable_notify_) {
      pub_notifier_.notify_all();
    }
  }

  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }

  void notify_subscribers() noexcept {
    if (enable_notify_) {
      pub_notifier_.notify_all();
    }
  }

  size_t available_chunks() const noexcept { return pool_.available_chunks(); }
  Pool& pool() noexcept { return pool_; }

 private:
  ZERORING_TEST_HOOK_FRIEND
  struct ZERORING_CACHELINE_ALIGN Slot {
    std::atomic<uint32_t> busy{0};
    std::atomic<uint32_t> seq{0xFFFFFFFFu};
    std::atomic<uint32_t> tok_idx{ChunkToken::kInvalidIndex};
    std::atomic<uint32_t> tok_gen{0};
    SharedChunk retained{};
    bool published{false};
  };

  static uint64_t LoadToken32Pair(const Slot& slot) noexcept {
    const uint32_t g = slot.tok_gen.load(std::memory_order_acquire);
    const uint32_t i = slot.tok_idx.load(std::memory_order_relaxed);
    return (static_cast<uint64_t>(g) << 32ULL) | i;
  }

  struct Layout {
    uint32_t ring_cap;
    size_t slots_bytes;
    size_t pool_offset;
    size_t pool_bytes;
    size_t arena_align;
    size_t total_bytes;
  };

  struct ExternalSlices {
    void* slots_ptr{nullptr};
    size_t slots_bytes{0};
    void* pool_ptr{nullptr};
    size_t pool_bytes{0};
  };

  static Layout ComputeLayout(const Options& opt) {
    const uint32_t rcap = core::CheckedRoundUpPowOfTwo(std::max<size_t>(2, opt.ring_capacity), uint32_t{1} << 15,
                                                       "ZeroCopyBroadcast ring_capacity too large");
    const size_t slots_bytes = core::CheckedSizeMul(sizeof(Slot), rcap, "ZeroCopyBroadcast slots overflow");
    const size_t pool_offset =
        core::CheckedAlignUp(slots_bytes, alignof(max_align_t), "ZeroCopyBroadcast pool offset overflow");
    const size_t pool_bytes = Pool::RequiredBufferBytes(MakePoolOptions(opt, rcap, nullptr, 0u));
    const size_t arena_align = alignof(Slot) > alignof(max_align_t) ? alignof(Slot) : alignof(max_align_t);
    const size_t align_slack = arena_align > alignof(max_align_t) ? (arena_align - alignof(max_align_t)) : 0u;
    const size_t raw_total = core::CheckedSizeAdd(pool_offset, pool_bytes, "ZeroCopyBroadcast total bytes overflow");
    const size_t total = core::CheckedSizeAdd(raw_total, align_slack, "ZeroCopyBroadcast aligned total overflow");
    return Layout{rcap, slots_bytes, pool_offset, pool_bytes, arena_align, total};
  }

  static ExternalSlices SliceExternal(const Options& opt, const Layout& lay) {
    if (opt.external_buffer == nullptr) {
      return {};
    }
    void* p = opt.external_buffer;
    size_t space = opt.external_bytes;
    const size_t need = lay.pool_offset + lay.pool_bytes;
    if (std::align(lay.arena_align, need, p, space) == nullptr) {
      ZERORING_THROW(std::invalid_argument, "zeroring::ZeroCopyBroadcast external buffer too small or misaligned");
    }
    auto* base = static_cast<std::byte*>(p);
    return ExternalSlices{base, lay.slots_bytes, base + lay.pool_offset, lay.pool_bytes};
  }

  ZeroCopyBroadcast(const Options& opt, const Layout& lay) : ZeroCopyBroadcast(opt, lay, SliceExternal(opt, lay)) {}

  static CommonOptions MakeWaiterOptions(const Options& opt) noexcept {
    CommonOptions co;
    co.wait_strategy = opt.wait_strategy;
    co.spin_limit = opt.spin_limit;
    co.park_duration = opt.park_duration;
    co.enable_notify = opt.enable_notify;
    return co;
  }

  ZeroCopyBroadcast(const Options& opt, const Layout& lay, const ExternalSlices& ext)
      : ring_cap_(lay.ring_cap),
        ring_mask_(lay.ring_cap - 1u),
        enable_notify_(opt.enable_notify),
        pool_(MakePoolOptions(opt, lay.ring_cap, ext.pool_ptr, ext.pool_bytes)),
        slots_arena_(opt.memory, lay.slots_bytes, alignof(Slot), ext.slots_ptr, ext.slots_bytes),
        slots_(reinterpret_cast<Slot*>(slots_arena_.data())),
        waiter_(MakeWaiterOptions(opt)) {
    for (uint32_t i = 0; i < ring_cap_; ++i) {
      ::new (static_cast<void*>(slots_ + i)) Slot();
    }
  }

  static ChunkPoolOptions MakePoolOptions(const Options& opt, uint32_t rcap, void* ext_buf, size_t ext_bytes) {
    ChunkPoolOptions po;
    po.chunk_count = static_cast<size_t>(rcap) + std::max<size_t>(2, opt.extra_chunks);
    po.chunk_elements = opt.chunk_elements;
    po.payload_alignment = opt.payload_alignment;
    po.memory = opt.memory;
    po.external_buffer = ext_buf;
    po.external_bytes = ext_bytes;
    return po;
  }

  uint64_t load_pub_seq_64() const noexcept {
    for (;;) {
      const uint32_t h1 = pub_half_epochs_.load(std::memory_order_acquire);
      const uint32_t u = pub_seq_.load(std::memory_order_acquire);
      const uint32_t h2 = pub_half_epochs_.load(std::memory_order_acquire);
      if (ZERORING_LIKELY(h1 == h2)) {
        uint64_t adj_h = h1;
        const uint32_t u_top = u >> 31u;
        if (ZERORING_UNLIKELY((h1 & 1u) != u_top)) {
          if ((u & 0x7FFFFFFFu) < 0x40000000u) {
            adj_h = static_cast<uint64_t>(h1) + 1ULL;
          } else if (h1 > 0u) {
            adj_h = static_cast<uint64_t>(h1) - 1ULL;
          }
        }
        return (adj_h << 31u) | static_cast<uint64_t>(u & 0x7FFFFFFFu);
      }
    }
  }

  const uint32_t ring_cap_;
  const uint32_t ring_mask_;
  const bool enable_notify_;
  std::atomic<bool> closed_{false};
  Pool pool_;
  detail::ArenaBuffer slots_arena_;
  Slot* const slots_;

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> claim_seq_{0};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> pub_seq_{0};
  std::atomic<uint32_t> pub_half_epochs_{0};

  detail::Waiter waiter_;
  ZERORING_CACHELINE_ALIGN LiteNotifier pub_notifier_;
};

}  // namespace zeroring

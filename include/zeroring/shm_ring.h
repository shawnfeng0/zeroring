#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>
#include <type_traits>
#include <utility>

#include "core/config.h"
#include "core/frame_common.h"
#include "core/inline_atomic.h"
#include "core/math.h"
#include "core/sync.h"
#include "core/types.h"
#include "detail/shm_common.h"

namespace zeroring {

// =============================================================================
// 1. ShmSpscRing: 0-CAS Single-Block Shared-Memory BipBuffer SPSC Ring
// =============================================================================

/**
 * @brief Pointer-free, 0-CAS, single-block shared-memory SPSC BipBuffer ring.
 *
 * Designed for BOTH:
 *  - Heterogeneous multi-core MCU shared SRAM (e.g. BES2800/2810 M55 <-> BTH/STAR-MC1/DSP,
 *    STM32H7 M7 <-> M4): uses ONLY `load(acquire)` and `store(release)` (0 `LDREX`/`STREX`,
 *    no cross-core Global Exclusive Monitor required), with pluggable `ShmDoorbell` Mailbox hook.
 *  - Linux / POSIX multi-process zero-copy `mmap` / `shm_open` IPC: zero pointers in SHM,
 *    32/64-bit ABI-identical layout, strict `AttachExisting()` validation, and 0-CAS Dekker
 *    doorbell wakeup (`eventfd` / semaphore / futex).
 */
template <typename T, size_t LineBytes = kDefaultShmLineSize>
class ZERORING_NODISCARD ShmSpscRing {
  static_assert(std::is_trivially_copyable_v<T>,
                "zeroring::ShmSpscRing<T> requires trivially copyable T for cross-core / cross-process SHM");
  static_assert(core::IsPowerOfTwo(LineBytes) && LineBytes >= 32u,
                "zeroring::ShmSpscRing LineBytes must be power of two >= 32");

  struct ProdLine {
    std::atomic<uint32_t> in;
    std::atomic<uint32_t> last;
    std::atomic<uint32_t> prod_waiting;
    std::atomic<uint32_t> closed;
    std::atomic<uint32_t> cons_bell;
  };

  struct ConsLine {
    std::atomic<uint32_t> out;
    std::atomic<uint32_t> cons_waiting;
    std::atomic<uint32_t> prod_bell;
  };

  static constexpr size_t kProdOffset = detail::ShmAlignUp(sizeof(detail::ShmHeader), LineBytes);
  static constexpr size_t kConsOffset = kProdOffset + detail::ShmAlignUp(sizeof(ProdLine), LineBytes);
  static constexpr size_t kDataAlign = detail::ShmMax(LineBytes, alignof(T));
  static constexpr size_t kDataOffset = detail::ShmAlignUp(kConsOffset + sizeof(ConsLine), kDataAlign);

 public:
  using value_type = T;
  using Chunk = zeroring::Chunk<T>;
  using RawBytes = zeroring::RawBytes;

  static constexpr size_t kLineBytes = LineBytes;
  static constexpr uint32_t kMaxCapacity = uint32_t{1} << 30;  // Safe power-of-two bound

  static constexpr size_t RequiredBufferBytes(size_t requested_capacity) noexcept {
    if (requested_capacity > kMaxCapacity) return 0u;
    const size_t min_cap = requested_capacity == 0u ? size_t{1} : requested_capacity;
    const uint32_t cap = core::RoundUpPowOfTwo(static_cast<uint32_t>(min_cap));
    if (cap == 0u || cap > kMaxCapacity) return 0u;
    const size_t payload = static_cast<size_t>(cap) * sizeof(T);
    if (payload / sizeof(T) != static_cast<size_t>(cap)) return 0u;
    constexpr size_t kMaxTotal = static_cast<size_t>(std::numeric_limits<uint32_t>::max());
    if (payload > kMaxTotal - kDataOffset) return 0u;
    const size_t raw_total = kDataOffset + payload;
    const size_t total = detail::ShmAlignUp(raw_total, LineBytes);
    if (total < raw_total || total > kMaxTotal) return 0u;
    return total;
  }

  ShmSpscRing() noexcept = default;
  ShmSpscRing(const ShmSpscRing&) = delete;
  ShmSpscRing& operator=(const ShmSpscRing&) = delete;

  ShmSpscRing(ShmSpscRing&& other) noexcept
      : base_(other.base_), capacity_(other.capacity_), mask_(other.mask_), total_bytes_(other.total_bytes_) {
    other.reset_local();
  }

  ShmSpscRing& operator=(ShmSpscRing&& other) noexcept {
    if (this != &other) {
      base_ = other.base_;
      capacity_ = other.capacity_;
      mask_ = other.mask_;
      total_bytes_ = other.total_bytes_;
      other.reset_local();
    }
    return *this;
  }

  ~ShmSpscRing() noexcept = default;

  static ShmSpscRing CreateInPlace(void* mem, size_t bytes, size_t requested_capacity) noexcept {
    if (mem == nullptr || requested_capacity == 0u || requested_capacity > kMaxCapacity) {
      return {};
    }
    if ((reinterpret_cast<uintptr_t>(mem) & (kDataAlign - 1u)) != 0u) {
      return {};
    }
    const uint32_t cap = core::RoundUpPowOfTwo(static_cast<uint32_t>(requested_capacity));
    if (cap == 0u || cap > kMaxCapacity) {
      return {};
    }
    const size_t total = RequiredBufferBytes(cap);
    if (total == 0u || total > bytes) {
      return {};
    }

    auto* base = static_cast<std::byte*>(mem);
#ifndef ZERORING_RELACY_MODE
    auto* prev_hdr = reinterpret_cast<detail::ShmHeader*>(base);
    if (prev_hdr->magic == detail::kShmMagic && prev_hdr->version == detail::kShmVersion) {
      prev_hdr->ready.store(detail::kShmStateInit, std::memory_order_release);
    }
#endif
    std::memset(base, 0, total);
    auto* hdr = ::new (static_cast<void*>(base)) detail::ShmHeader();
    hdr->ready.store(detail::kShmStateInit, std::memory_order_relaxed);

    hdr->magic = detail::kShmMagic;
    hdr->version = detail::kShmVersion;
    hdr->kind = static_cast<uint32_t>(ShmEngineKind::kSpsc);
    hdr->line_bytes = static_cast<uint32_t>(LineBytes);
    hdr->elem_size = static_cast<uint32_t>(sizeof(T));
    hdr->elem_align = static_cast<uint32_t>(alignof(T));
    hdr->capacity = cap;
    hdr->data_offset = static_cast<uint32_t>(kDataOffset);
    hdr->aux_offset = 0u;
    hdr->aux_count = 0u;
    hdr->total_bytes = static_cast<uint32_t>(total);
    hdr->checksum = hdr->expected_checksum();

    auto* prod = ::new (static_cast<void*>(base + kProdOffset)) ProdLine();
    auto* cons = ::new (static_cast<void*>(base + kConsOffset)) ConsLine();
    prod->in.store(0u, std::memory_order_relaxed);
    prod->last.store(0u, std::memory_order_relaxed);
    prod->prod_waiting.store(0u, std::memory_order_relaxed);
    prod->closed.store(0u, std::memory_order_relaxed);
    prod->cons_bell.store(0u, std::memory_order_relaxed);
    cons->out.store(0u, std::memory_order_relaxed);
    cons->cons_waiting.store(0u, std::memory_order_relaxed);
    cons->prod_bell.store(0u, std::memory_order_relaxed);

    hdr->ready.store(detail::kShmStateReady, std::memory_order_release);
    return ShmSpscRing(base, cap, total);
  }

  static ShmSpscRing AttachExisting(void* mem, size_t bytes) noexcept {
    if (mem == nullptr || bytes < kDataOffset) {
      return {};
    }
    if ((reinterpret_cast<uintptr_t>(mem) & (kDataAlign - 1u)) != 0u) {
      return {};
    }
    auto* base = static_cast<std::byte*>(mem);
    detail::ShmHeaderSnapshot hs{};
    if (!detail::ShmReadReadyHeaderSnapshot(base, hs)) {
      return {};
    }
    if (hs.magic != detail::kShmMagic || hs.version != detail::kShmVersion ||
        hs.kind != static_cast<uint32_t>(ShmEngineKind::kSpsc) || hs.line_bytes != static_cast<uint32_t>(LineBytes) ||
        hs.elem_size != static_cast<uint32_t>(sizeof(T)) || hs.elem_align != static_cast<uint32_t>(alignof(T)) ||
        hs.data_offset != static_cast<uint32_t>(kDataOffset) || hs.aux_offset != 0u || hs.aux_count != 0u ||
        hs.capacity == 0u || hs.capacity > kMaxCapacity || !core::IsPowerOfTwo(hs.capacity) || hs.total_bytes > bytes) {
      return {};
    }
    const size_t expected_total = RequiredBufferBytes(hs.capacity);
    if (expected_total == 0u || expected_total > bytes ||
        expected_total > static_cast<size_t>(std::numeric_limits<uint32_t>::max()) ||
        hs.total_bytes != static_cast<uint32_t>(expected_total)) {
      return {};
    }
    return ShmSpscRing(base, hs.capacity, expected_total);
  }

  explicit operator bool() const noexcept { return base_ != nullptr; }
  bool valid() const noexcept { return base_ != nullptr; }

#ifdef ZERORING_RELACY_MODE
  void destroy_relacy_atomics() noexcept {
    if (base_ == nullptr) return;
    cons_line()->~ConsLine();
    prod_line()->~ProdLine();
    reinterpret_cast<detail::ShmHeader*>(base_)->~ShmHeader();
    reset_local();
  }
#endif
  size_t capacity() const noexcept { return capacity_; }
  size_t total_bytes() const noexcept { return total_bytes_; }

  bool empty() const noexcept {
    if (base_ == nullptr) return true;
    return prod_line()->in.load(std::memory_order_acquire) == cons_line()->out.load(std::memory_order_acquire);
  }

  size_t readable() const noexcept {
    if (base_ == nullptr) return 0u;
    const uint32_t out = cons_line()->out.load(std::memory_order_acquire);
    const uint32_t in = prod_line()->in.load(std::memory_order_acquire);
    if (out == in) return 0u;
    const uint32_t cp = out & mask_;
    if (ZERORING_LIKELY(((out ^ in) & ~mask_) == 0u || in == next_buffer(out))) {
      const uint32_t diff = in - out;
      return diff <= (capacity_ - cp) ? static_cast<size_t>(diff) : 0u;
    }
    const uint32_t last = prod_line()->last.load(std::memory_order_relaxed);
    const uint32_t head_len = in - next_buffer(out);
    if (ZERORING_UNLIKELY(head_len > capacity_)) return 0u;
    if (out != last) {
      const uint32_t tail_len = last - out;
      if (ZERORING_UNLIKELY(tail_len > (capacity_ - cp))) return 0u;
      const uint32_t total = tail_len + head_len;
      return total <= capacity_ ? static_cast<size_t>(total) : static_cast<size_t>(capacity_);
    }
    return static_cast<size_t>(head_len);
  }

  void close() noexcept {
    if (base_ != nullptr) {
      ProdLine* const pl = prod_line();
      ConsLine* const cl = cons_line();
      pl->closed.store(1u, std::memory_order_release);
      pl->cons_bell.fetch_add(1u, std::memory_order_release);
      cl->prod_bell.fetch_add(1u, std::memory_order_release);
    }
  }

  bool is_closed() const noexcept {
    return base_ != nullptr && prod_line()->closed.load(std::memory_order_acquire) != 0u;
  }

  // 0-CAS 32-bit wake bells inside SHM for external Linux futex / Mailbox integration.
  std::atomic<uint32_t>* cons_wake_bell() noexcept { return base_ != nullptr ? &prod_line()->cons_bell : nullptr; }
  std::atomic<uint32_t>* prod_wake_bell() noexcept { return base_ != nullptr ? &cons_line()->prod_bell : nullptr; }

  struct Snapshot {
    bool valid{false};
    bool closed{false};
    size_t capacity{0u};
    size_t readable{0u};
    size_t free_approx{0u};
    uint32_t cons_waiting{0u};
    uint32_t prod_waiting{0u};
    uint32_t cons_bell{0u};
    uint32_t prod_bell{0u};
  };

  ZERORING_NODISCARD Snapshot inspect() const noexcept {
    Snapshot s{};
    if (base_ == nullptr) return s;
    const ProdLine* const pl = prod_line();
    const ConsLine* const cl = cons_line();
    s.valid = true;
    s.closed = pl->closed.load(std::memory_order_acquire) != 0u;
    s.capacity = capacity_;
    s.readable = readable();
    s.free_approx = (s.readable <= capacity_) ? (capacity_ - s.readable) : 0u;
    s.cons_waiting = cl->cons_waiting.load(std::memory_order_acquire);
    s.prod_waiting = pl->prod_waiting.load(std::memory_order_acquire);
    s.cons_bell = pl->cons_bell.load(std::memory_order_acquire);
    s.prod_bell = cl->prod_bell.load(std::memory_order_acquire);
    return s;
  }

  class Producer;
  class Consumer;

  // ---------------------------------------------------------------------------
  // Reservation (move-only zero-copy RAII writer handle)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD Reservation {
   public:
    Reservation() noexcept = default;
    Reservation(const Reservation&) = delete;
    Reservation& operator=(const Reservation&) = delete;

    Reservation(Reservation&& other) noexcept
        : owner_(other.owner_),
          start_index_(other.start_index_),
          data_offset_(other.data_offset_),
          count_(other.count_),
          committed_(other.committed_),
          wrapped_(other.wrapped_) {
      other.owner_ = nullptr;
      other.count_ = 0u;
      other.committed_ = 0u;
    }

    Reservation& operator=(Reservation&& other) noexcept {
      if (this != &other) {
        cancel();
        owner_ = other.owner_;
        start_index_ = other.start_index_;
        data_offset_ = other.data_offset_;
        count_ = other.count_;
        committed_ = other.committed_;
        wrapped_ = other.wrapped_;
        other.owner_ = nullptr;
        other.count_ = 0u;
        other.committed_ = 0u;
      }
      return *this;
    }

    ~Reservation() noexcept { cancel(); }

    explicit operator bool() const noexcept { return owner_ != nullptr && count_ > 0u; }
    size_t capacity() const noexcept { return count_; }
    size_t committed() const noexcept { return committed_; }

    T* data() noexcept { return owner_ != nullptr ? owner_->ring_->storage() + data_offset_ : nullptr; }
    const T* data() const noexcept { return owner_ != nullptr ? owner_->ring_->storage() + data_offset_ : nullptr; }
    T* begin() noexcept { return data(); }
    T* end() noexcept { return owner_ != nullptr ? (data() + count_) : nullptr; }
    const T* begin() const noexcept { return data(); }
    const T* end() const noexcept { return owner_ != nullptr ? (data() + count_) : nullptr; }
#if ZERORING_HAS_SPAN
    std::span<T> span() noexcept { return {data(), count_}; }
    std::span<const T> span() const noexcept { return {data(), count_}; }
#endif

    RawBytes raw_bytes() noexcept {
      if (owner_ == nullptr || count_ == 0u) return {};
      return RawBytes{reinterpret_cast<std::byte*>(data()), static_cast<size_t>(count_) * sizeof(T)};
    }

    template <typename... Args>
    T& emplace_back(Args&&... args) noexcept {
      assert(owner_ != nullptr && committed_ < count_);
      T* ptr = data() + committed_;
      ::new (static_cast<void*>(ptr)) T(std::forward<Args>(args)...);
      ++committed_;
      return *ptr;
    }

    ZERORING_NODISCARD bool commit(size_t n) noexcept {
      if (owner_ == nullptr || n > count_) return false;
      Producer* p = owner_;
      owner_ = nullptr;
      const uint32_t s = start_index_;
      const bool w = wrapped_;
      count_ = 0u;
      committed_ = 0u;
      p->finish_commit(s, static_cast<uint32_t>(n), w);
      return true;
    }

    ZERORING_NODISCARD bool commit() noexcept { return commit(committed_); }

    void cancel() noexcept {
      if (owner_ == nullptr) return;
      Producer* p = owner_;
      owner_ = nullptr;
      count_ = 0u;
      committed_ = 0u;
      p->reserve_active_ = false;
    }

   private:
    friend class Producer;

    Reservation(Producer* owner, uint32_t start_index, uint32_t data_offset, uint32_t count, bool wrapped) noexcept
        : owner_(owner), start_index_(start_index), data_offset_(data_offset), count_(count), wrapped_(wrapped) {}

    Producer* owner_{nullptr};
    uint32_t start_index_{0u};
    uint32_t data_offset_{0u};
    uint32_t count_{0u};
    uint32_t committed_{0u};
    bool wrapped_{false};
  };

  // ---------------------------------------------------------------------------
  // Batch (move-only zero-copy RAII reader handle, 1 or 2 contiguous chunks)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD Batch {
   public:
    Batch() noexcept = default;
    Batch(const Batch&) = delete;
    Batch& operator=(const Batch&) = delete;

    Batch(Batch&& other) noexcept
        : owner_(other.owner_),
          end_index_(other.end_index_),
          c0_ptr_(other.c0_ptr_),
          c0_size_(other.c0_size_),
          c1_ptr_(other.c1_ptr_),
          c1_size_(other.c1_size_),
          cursor_(other.cursor_) {
      other.owner_ = nullptr;
      other.c0_ptr_ = nullptr;
      other.c0_size_ = 0u;
      other.c1_ptr_ = nullptr;
      other.c1_size_ = 0u;
      other.cursor_ = 2u;
    }

    Batch& operator=(Batch&& other) noexcept {
      if (this != &other) {
        release();
        owner_ = other.owner_;
        end_index_ = other.end_index_;
        c0_ptr_ = other.c0_ptr_;
        c0_size_ = other.c0_size_;
        c1_ptr_ = other.c1_ptr_;
        c1_size_ = other.c1_size_;
        cursor_ = other.cursor_;
        other.owner_ = nullptr;
        other.c0_ptr_ = nullptr;
        other.c0_size_ = 0u;
        other.c1_ptr_ = nullptr;
        other.c1_size_ = 0u;
        other.cursor_ = 2u;
      }
      return *this;
    }

    ~Batch() noexcept { release(); }

    explicit operator bool() const noexcept { return owner_ != nullptr && (c0_size_ + c1_size_) > 0u; }
    size_t size() const noexcept { return static_cast<size_t>(c0_size_) + static_cast<size_t>(c1_size_); }

    Chunk next() noexcept {
      if (cursor_ == 0u && c0_size_ > 0u) {
        cursor_ = 1u;
        return Chunk{c0_ptr_, c0_size_};
      }
      if (cursor_ <= 1u && c1_size_ > 0u) {
        cursor_ = 2u;
        return Chunk{c1_ptr_, c1_size_};
      }
      cursor_ = 2u;
      return Chunk{};
    }

    template <typename Fn>
    void for_each(Fn&& fn) {
      while (auto ch = next()) {
        for (T& elem : ch) {
          fn(elem);
        }
      }
    }

    template <typename Fn>
    void consume_all(Fn&& fn) {
      for_each(static_cast<Fn&&>(fn));
      release();
    }

    void release() noexcept {
      if (owner_ == nullptr) return;
      Consumer* c = owner_;
      const uint32_t end = end_index_;
      owner_ = nullptr;
      c0_ptr_ = nullptr;
      c0_size_ = 0u;
      c1_ptr_ = nullptr;
      c1_size_ = 0u;
      cursor_ = 2u;
      c->finish_release(end);
    }

   private:
    friend class Consumer;

    Batch(Consumer* owner, uint32_t end_index, T* c0_ptr, uint32_t c0_size, T* c1_ptr, uint32_t c1_size) noexcept
        : owner_(owner),
          end_index_(end_index),
          c0_ptr_(c0_ptr),
          c0_size_(c0_size),
          c1_ptr_(c1_ptr),
          c1_size_(c1_size) {}

    Consumer* owner_{nullptr};
    uint32_t end_index_{0u};
    T* c0_ptr_{nullptr};
    uint32_t c0_size_{0u};
    T* c1_ptr_{nullptr};
    uint32_t c1_size_{0u};
    uint8_t cursor_{0u};
  };

  // ---------------------------------------------------------------------------
  // Producer (0-CAS writer handle with optional Dekker Doorbell)
  // ---------------------------------------------------------------------------
  class Producer {
   public:
    explicit Producer(ShmSpscRing& ring, ShmDoorbell doorbell = {},
                      ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept
        : ring_(ring.valid() ? &ring : nullptr),
          cached_out_(ring.valid() ? ring.cons_line()->out.load(std::memory_order_acquire) : 0u),
          doorbell_(doorbell),
          doorbell_mode_(mode) {}

    Producer(const Producer&) = delete;
    Producer& operator=(const Producer&) = delete;

    bool valid() const noexcept { return ring_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    void set_doorbell(ShmDoorbell db, ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      doorbell_ = db;
      doorbell_mode_ = mode;
    }

    Reservation try_reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->base_ == nullptr || count == 0u || reserve_active_)) {
        return {};
      }
      if (ZERORING_UNLIKELY(ring_->is_closed() || count > ring_->capacity_)) {
        return {};
      }
      ReservePlan plan{};
      if (ZERORING_UNLIKELY(!ring_->plan_reserve(static_cast<uint32_t>(count), cached_out_, plan))) {
        return {};
      }
      reserve_active_ = true;
      return Reservation(this, plan.start_index, plan.data_offset, static_cast<uint32_t>(count), plan.wrapped);
    }

    ZERORING_NODISCARD bool try_push(const T& value) noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->base_ == nullptr || reserve_active_ || ring_->is_closed())) {
        return false;
      }
      auto& r = *ring_;
      ProdLine* const pl = r.prod_line();
      const uint32_t in = pl->in.load(std::memory_order_relaxed);
      const uint32_t pos = in & r.mask_;
      if (ZERORING_LIKELY(((in ^ cached_out_) & ~r.mask_) == 0u)) {
        r.storage()[pos] = value;
        if (ZERORING_UNLIKELY(pos == 0u)) {
          pl->last.store(in, std::memory_order_relaxed);
        }
        pl->in.store(in + 1u, std::memory_order_release);
        notify_consumer();
        return true;
      }

      ReservePlan plan{};
      if (ZERORING_UNLIKELY(!r.plan_reserve(1u, cached_out_, plan))) {
        return false;
      }
      r.storage()[plan.data_offset] = value;
      r.publish_commit(plan.start_index, 1u, plan.wrapped);
      notify_consumer();
      return true;
    }

    ZERORING_NODISCARD bool try_write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1u, "try_write_bytes requires byte-sized element type T");
      if (bytes == 0u) return true;
      if (src == nullptr) return false;
      auto res = try_reserve(bytes);
      if (!res) return false;
      std::memcpy(res.data(), src, bytes);
      return res.commit(bytes);
    }

    // 2-pass stream push: writes as many elements as currently fit across physical wraparound (0 CAS).
    ZERORING_NODISCARD size_t try_push_stream(const T* values, size_t count) noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->base_ == nullptr || reserve_active_ || values == nullptr ||
                            count == 0u || ring_->is_closed())) {
        return 0u;
      }
      auto& r = *ring_;
      ProdLine* const pl = r.prod_line();
      ConsLine* const cl = r.cons_line();
      size_t written = 0u;
      for (int pass = 0; pass < 2 && written < count; ++pass) {
        const uint32_t in = pl->in.load(std::memory_order_relaxed);
        const size_t rem = count - written;
        uint32_t avail = r.contiguous_writable_with_out(in, cached_out_);
        if (avail < rem) {
          cached_out_ = cl->out.load(std::memory_order_acquire);
          avail = r.contiguous_writable_with_out(in, cached_out_);
        }
        if (avail == 0u) {
          break;
        }
        const uint32_t chunk = static_cast<uint32_t>(std::min<size_t>(rem, static_cast<size_t>(avail)));
        const uint32_t data_offset = in & r.mask_;
        std::memcpy(r.storage() + data_offset, values + written, sizeof(T) * static_cast<size_t>(chunk));
        r.publish_commit(in, chunk, /*wrapped=*/false);
        written += chunk;
      }
      if (written > 0u) {
        notify_consumer();
      }
      return written;
    }

    ZERORING_NODISCARD size_t try_write_stream(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1u, "try_write_stream requires byte-sized element type T");
      return try_push_stream(static_cast<const T*>(src), bytes);
    }

    template <typename Pod>
    ZERORING_NODISCARD bool try_write_pod(const Pod& pod) noexcept {
      static_assert(std::is_trivially_copyable_v<Pod>, "try_write_pod requires trivially copyable Pod");
      return try_write_bytes(&pod, sizeof(Pod));
    }

    // 0-CAS Fence-Fence Dekker backpressure waiter: publishes `prod_waiting = 1`, re-checks space,
    // and only calls `wait_fn()` or `wait_fn(prod_wake_bell, expected_bell)` if still unable to reserve.
    template <typename WaitFn>
    ZERORING_NODISCARD bool wait_for_space(size_t need, WaitFn&& wait_fn) noexcept {
      if (ring_ == nullptr || ring_->base_ == nullptr || reserve_active_ || need == 0u || need > ring_->capacity_) {
        return false;
      }
      auto& r = *ring_;
      ProdLine* const pl = r.prod_line();
      ConsLine* const cl = r.cons_line();
      const uint32_t bell = cl->prod_bell.load(std::memory_order_acquire);
      ReservePlan plan{};
      if (r.is_closed() || r.plan_reserve(static_cast<uint32_t>(need), cached_out_, plan)) {
        return !r.is_closed();
      }
      ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kShmSpscBeforeWaitFlag);
      pl->prod_waiting.store(1u, std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (r.is_closed() || r.plan_reserve(static_cast<uint32_t>(need), cached_out_, plan)) {
        pl->prod_waiting.store(0u, std::memory_order_relaxed);
        return !r.is_closed();
      }
      ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kShmSpscBeforeWaitFn);
      bool woke = false;
      if constexpr (std::is_invocable_v<WaitFn&, std::atomic<uint32_t>*, uint32_t>) {
        woke = static_cast<bool>(wait_fn(&cl->prod_bell, bell));
      } else {
        woke = static_cast<bool>(wait_fn());
      }
      pl->prod_waiting.store(0u, std::memory_order_relaxed);
      if (r.is_closed()) return false;
      return woke || r.plan_reserve(static_cast<uint32_t>(need), cached_out_, plan);
    }

    void notify_close() noexcept {
      if (ring_ != nullptr && ring_->base_ != nullptr) {
        ring_->close();
        notify_consumer();
      }
    }

   private:
    friend class Reservation;

    void finish_commit(uint32_t start_index, uint32_t committable, bool wrapped) noexcept {
      reserve_active_ = false;
      if (ZERORING_LIKELY(committable > 0u)) {
        ring_->publish_commit(start_index, committable, wrapped);
        notify_consumer();
      }
    }

    void notify_consumer() noexcept {
      if (!doorbell_) return;
      ProdLine* const pl = ring_->prod_line();
      if (doorbell_mode_ == ShmDoorbellMode::kAlways) {
        pl->cons_bell.store(pl->cons_bell.load(std::memory_order_relaxed) + 1u, std::memory_order_release);
        doorbell_.ring();
        return;
      }
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (ZERORING_UNLIKELY(ring_->cons_line()->cons_waiting.load(std::memory_order_relaxed) != 0u)) {
        pl->cons_bell.store(pl->cons_bell.load(std::memory_order_relaxed) + 1u, std::memory_order_release);
        doorbell_.ring();
      }
    }

    ShmSpscRing* ring_{nullptr};
    uint32_t cached_out_{0u};
    bool reserve_active_{false};
    ShmDoorbell doorbell_{};
    ShmDoorbellMode doorbell_mode_{ShmDoorbellMode::kOnWaiter};
  };

  // ---------------------------------------------------------------------------
  // Consumer (0-CAS reader handle with optional Dekker Doorbell)
  // ---------------------------------------------------------------------------
  class Consumer {
   public:
    explicit Consumer(ShmSpscRing& ring, ShmDoorbell doorbell = {},
                      ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept
        : ring_(ring.valid() ? &ring : nullptr),
          cached_in_(ring.valid() ? ring.prod_line()->in.load(std::memory_order_acquire) : 0u),
          cached_last_(ring.valid() ? ring.prod_line()->last.load(std::memory_order_relaxed) : 0u),
          doorbell_(doorbell),
          doorbell_mode_(mode) {}

    Consumer(const Consumer&) = delete;
    Consumer& operator=(const Consumer&) = delete;

    bool valid() const noexcept { return ring_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    void set_doorbell(ShmDoorbell db, ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      doorbell_ = db;
      doorbell_mode_ = mode;
    }

    Batch try_read() noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->base_ == nullptr || read_active_)) return {};
      ReadPlan plan{};
      if (ZERORING_UNLIKELY(!ring_->plan_read(cached_in_, cached_last_, plan))) {
        return {};
      }
      read_active_ = true;
      return Batch(this, plan.end_index, plan.c0_ptr, plan.c0_size, plan.c1_ptr, plan.c1_size);
    }

    ZERORING_NODISCARD bool try_pop(T& out) noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->base_ == nullptr || read_active_)) return false;
      auto& r = *ring_;
      ProdLine* const pl = r.prod_line();
      ConsLine* const cl = r.cons_line();
      const uint32_t cur = cl->out.load(std::memory_order_relaxed);
      uint32_t in = cached_in_;
      uint32_t last = cached_last_;
      if (cur == in) {
        in = pl->in.load(std::memory_order_acquire);
        cached_in_ = in;
        if (cur == in) return false;
        last = pl->last.load(std::memory_order_relaxed);
        cached_last_ = last;
      }

      const uint32_t cp = cur & r.mask_;
      if (ZERORING_LIKELY(((cur ^ in) & ~r.mask_) == 0u || in == r.next_buffer(cur))) {
        out = r.storage()[cp];
        cl->out.store(cur + 1u, std::memory_order_release);
        notify_producer();
        return true;
      }
      if (cur != last) {
        out = r.storage()[cp];
        cl->out.store(cur + 1u, std::memory_order_release);
        notify_producer();
        return true;
      }
      const uint32_t next_lap = r.next_buffer(cur);
      if (ZERORING_UNLIKELY(in == next_lap)) return false;
      out = r.storage()[0];
      cl->out.store(next_lap + 1u, std::memory_order_release);
      notify_producer();
      return true;
    }

    ZERORING_NODISCARD size_t try_pop_batch(T* dst, size_t max_count) noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->base_ == nullptr || read_active_ || dst == nullptr ||
                            max_count == 0u)) {
        return 0u;
      }
      auto& r = *ring_;
      ProdLine* const pl = r.prod_line();
      ConsLine* const cl = r.cons_line();
      const uint32_t cur = cl->out.load(std::memory_order_relaxed);
      auto compute_slice = [&](uint32_t in_v, uint32_t last_v, T*& out_src, uint32_t& out_avail,
                               uint32_t& out_base) noexcept {
        if (cur == in_v) {
          out_src = nullptr;
          out_avail = 0u;
          out_base = cur;
          return;
        }
        const uint32_t cp = cur & r.mask_;
        const uint32_t max_tail = r.capacity_ - cp;
        if (ZERORING_LIKELY(((cur ^ in_v) & ~r.mask_) == 0u || in_v == r.next_buffer(cur))) {
          const uint32_t diff = in_v - cur;
          if (ZERORING_UNLIKELY(diff > max_tail)) {
            out_src = nullptr;
            out_avail = 0u;
            out_base = cur;
            return;
          }
          out_src = r.storage() + cp;
          out_avail = diff;
          out_base = cur;
        } else if (cur != last_v) {
          const uint32_t diff = last_v - cur;
          if (ZERORING_UNLIKELY(diff > max_tail)) {
            out_src = nullptr;
            out_avail = 0u;
            out_base = cur;
            return;
          }
          out_src = r.storage() + cp;
          out_avail = diff;
          out_base = cur;
        } else {
          const uint32_t next_lap = r.next_buffer(cur);
          const uint32_t diff = in_v - next_lap;
          if (ZERORING_UNLIKELY(diff > r.capacity_)) {
            out_src = nullptr;
            out_avail = 0u;
            out_base = cur;
            return;
          }
          out_src = r.storage();
          out_avail = diff;
          out_base = next_lap;
        }
      };

      T* src_ptr = nullptr;
      uint32_t avail = 0u;
      uint32_t base_out = cur;
      compute_slice(cached_in_, cached_last_, src_ptr, avail, base_out);
      if (static_cast<size_t>(avail) < max_count) {
        const uint32_t prev_in = cached_in_;
        cached_in_ = pl->in.load(std::memory_order_acquire);
        if (cached_in_ != prev_in) {
          cached_last_ = pl->last.load(std::memory_order_relaxed);
          compute_slice(cached_in_, cached_last_, src_ptr, avail, base_out);
        }
      }
      if (ZERORING_UNLIKELY(avail == 0u)) {
        return 0u;
      }
      const size_t n = std::min<size_t>(max_count, static_cast<size_t>(avail));
      std::memcpy(dst, src_ptr, sizeof(T) * n);
      cl->out.store(base_out + static_cast<uint32_t>(n), std::memory_order_release);
      notify_producer();
      return n;
    }

    // 2-pass stream pop across physical wraparound boundary (0 CAS).
    ZERORING_NODISCARD size_t try_pop_stream(T* dst, size_t max_count) noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->base_ == nullptr || read_active_ || dst == nullptr ||
                            max_count == 0u)) {
        return 0u;
      }
      size_t total = 0u;
      for (int pass = 0; pass < 2 && total < max_count; ++pass) {
        const size_t n = try_pop_batch(dst + total, max_count - total);
        if (n == 0u) {
          break;
        }
        total += n;
      }
      return total;
    }

    size_t try_read_stream(void* dst, size_t max_bytes) noexcept {
      static_assert(sizeof(T) == 1u, "try_read_stream requires byte-sized element type T");
      return try_pop_stream(static_cast<T*>(dst), max_bytes);
    }

    // 0-CAS Fence-Fence Dekker consumer waiter: publishes `cons_waiting = 1`, re-checks data,
    // and only calls `wait_fn()` or `wait_fn(cons_wake_bell, expected_bell)` if still empty!
    template <typename WaitFn>
    ZERORING_NODISCARD bool wait_for_data(WaitFn&& wait_fn) noexcept {
      if (ring_ == nullptr || ring_->base_ == nullptr || read_active_) return false;
      auto& r = *ring_;
      ProdLine* const pl = r.prod_line();
      ConsLine* const cl = r.cons_line();
      const uint32_t bell = pl->cons_bell.load(std::memory_order_acquire);
      if (!r.empty() || r.is_closed()) return !r.empty();
      ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kShmSpscBeforeWaitFlag);
      cl->cons_waiting.store(1u, std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (!r.empty() || r.is_closed()) {
        cl->cons_waiting.store(0u, std::memory_order_relaxed);
        return !r.empty();
      }
      ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kShmSpscBeforeWaitFn);
      bool woke = false;
      if constexpr (std::is_invocable_v<WaitFn&, std::atomic<uint32_t>*, uint32_t>) {
        woke = static_cast<bool>(wait_fn(&pl->cons_bell, bell));
      } else {
        woke = static_cast<bool>(wait_fn());
      }
      cl->cons_waiting.store(0u, std::memory_order_relaxed);
      if (r.empty() && r.is_closed()) return false;
      return woke || !r.empty();
    }

    void notify_close() noexcept {
      if (ring_ != nullptr && ring_->base_ != nullptr) {
        ring_->close();
        notify_producer();
      }
    }

   private:
    friend class Batch;

    void finish_release(uint32_t end_index) noexcept {
      read_active_ = false;
      ring_->cons_line()->out.store(end_index, std::memory_order_release);
      notify_producer();
    }

    void notify_producer() noexcept {
      if (!doorbell_) return;
      ConsLine* const cl = ring_->cons_line();
      if (doorbell_mode_ == ShmDoorbellMode::kAlways) {
        cl->prod_bell.store(cl->prod_bell.load(std::memory_order_relaxed) + 1u, std::memory_order_release);
        doorbell_.ring();
        return;
      }
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (ZERORING_UNLIKELY(ring_->prod_line()->prod_waiting.load(std::memory_order_relaxed) != 0u)) {
        cl->prod_bell.store(cl->prod_bell.load(std::memory_order_relaxed) + 1u, std::memory_order_release);
        doorbell_.ring();
      }
    }

    ShmSpscRing* ring_{nullptr};
    uint32_t cached_in_{0u};
    uint32_t cached_last_{0u};
    bool read_active_{false};
    ShmDoorbell doorbell_{};
    ShmDoorbellMode doorbell_mode_{ShmDoorbellMode::kOnWaiter};
  };

 private:
  ZERORING_TEST_HOOK_FRIEND

  struct ReservePlan {
    uint32_t start_index{0u};
    uint32_t data_offset{0u};
    bool wrapped{false};
  };

  struct ReadPlan {
    uint32_t end_index{0u};
    T* c0_ptr{nullptr};
    uint32_t c0_size{0u};
    T* c1_ptr{nullptr};
    uint32_t c1_size{0u};
  };

  ShmSpscRing(std::byte* base, uint32_t cap, size_t total_bytes) noexcept
      : base_(base), capacity_(cap), mask_(cap - 1u), total_bytes_(total_bytes) {}

  void reset_local() noexcept {
    base_ = nullptr;
    capacity_ = 0u;
    mask_ = 0u;
    total_bytes_ = 0u;
  }

  detail::ShmHeader* hdr() const noexcept { return reinterpret_cast<detail::ShmHeader*>(base_); }
  ProdLine* prod_line() const noexcept { return reinterpret_cast<ProdLine*>(base_ + kProdOffset); }
  ConsLine* cons_line() const noexcept { return reinterpret_cast<ConsLine*>(base_ + kConsOffset); }
  T* storage() const noexcept { return reinterpret_cast<T*>(base_ + kDataOffset); }

  uint32_t next_buffer(uint32_t idx) const noexcept { return (idx & ~mask_) + capacity_; }

  uint32_t contiguous_writable_with_out(uint32_t in, uint32_t out) const noexcept {
    const uint32_t pos = in & mask_;
    if (in == out || ZERORING_LIKELY(((in ^ out) & ~mask_) == 0u)) {
      return capacity_ - pos;
    }
    const uint32_t next_lap = next_buffer(out);
    const uint32_t out_pos = out & mask_;
    if (in == next_lap) {
      return out_pos;
    }
    const uint32_t head_used = in - next_lap;
    if (ZERORING_UNLIKELY(head_used >= capacity_)) {
      return 0u;
    }
    return (out == prod_line()->last.load(std::memory_order_relaxed))
               ? (capacity_ - head_used)
               : (out_pos > head_used ? (out_pos - head_used) : 0u);
  }

  bool try_plan_reserve_with_out(uint32_t in, uint32_t out, uint32_t need, ReservePlan& plan) const noexcept {
    const uint32_t pos = in & mask_;
    if (in == out) {
      if (ZERORING_LIKELY(capacity_ - pos >= need)) {
        plan = ReservePlan{in, pos, false};
        return true;
      }
      plan = ReservePlan{in, 0u, true};
      return true;
    }
    if (ZERORING_LIKELY(((in ^ out) & ~mask_) == 0u)) {
      if (ZERORING_LIKELY(capacity_ - pos >= need)) {
        plan = ReservePlan{in, pos, false};
        return true;
      }
      const uint32_t out_pos = out & mask_;
      if (out_pos >= need) {
        plan = ReservePlan{in, 0u, true};
        return true;
      }
      return false;
    }
    const uint32_t next_lap = next_buffer(out);
    const uint32_t out_pos = out & mask_;
    if (in == next_lap) {
      if (out_pos >= need) {
        plan = ReservePlan{in, 0u, false};
        return true;
      }
      return false;
    }
    const uint32_t head_used = in - next_lap;
    if (ZERORING_UNLIKELY(head_used >= capacity_)) return false;
    const uint32_t avail = (out == prod_line()->last.load(std::memory_order_relaxed))
                               ? (capacity_ - head_used)
                               : (out_pos > head_used ? (out_pos - head_used) : 0u);
    if (avail >= need) {
      plan = ReservePlan{in, head_used, false};
      return true;
    }
    return false;
  }

  bool plan_reserve(uint32_t need, uint32_t& cached_out, ReservePlan& plan) const noexcept {
    const uint32_t in = prod_line()->in.load(std::memory_order_relaxed);
    if (try_plan_reserve_with_out(in, cached_out, need, plan)) {
      return true;
    }
    cached_out = cons_line()->out.load(std::memory_order_acquire);
    return try_plan_reserve_with_out(in, cached_out, need, plan);
  }

  void publish_commit(uint32_t start_index, uint32_t committable, bool wrapped) noexcept {
    ProdLine* const pl = prod_line();
    if (ZERORING_UNLIKELY(wrapped)) {
      pl->last.store(start_index, std::memory_order_relaxed);
      pl->in.store(next_buffer(start_index) + committable, std::memory_order_release);
    } else {
      if (ZERORING_UNLIKELY((start_index & mask_) == 0u)) {
        pl->last.store(start_index, std::memory_order_relaxed);
      }
      pl->in.store(start_index + committable, std::memory_order_release);
    }
  }

  bool plan_read(uint32_t& cached_in, uint32_t& cached_last, ReadPlan& plan) const noexcept {
    ProdLine* const pl = prod_line();
    const uint32_t cur = cons_line()->out.load(std::memory_order_relaxed);
    uint32_t in = cached_in;
    uint32_t last = cached_last;
    if (cur == in) {
      in = pl->in.load(std::memory_order_acquire);
      cached_in = in;
      if (cur == in) return false;
      last = pl->last.load(std::memory_order_relaxed);
      cached_last = last;
    }
    T* const buf = storage();
    const uint32_t cp = cur & mask_;
    const uint32_t max_tail = capacity_ - cp;
    if (ZERORING_LIKELY(((cur ^ in) & ~mask_) == 0u || in == next_buffer(cur))) {
      const uint32_t diff = in - cur;
      if (ZERORING_UNLIKELY(diff == 0u || diff > max_tail)) return false;
      plan = ReadPlan{in, buf + cp, diff, nullptr, 0u};
      return true;
    }
    const uint32_t head_len = in - next_buffer(cur);
    if (ZERORING_UNLIKELY(head_len > capacity_)) return false;
    if (cur != last) {
      const uint32_t sz0 = last - cur;
      if (ZERORING_UNLIKELY(sz0 == 0u || sz0 > max_tail)) return false;
      T* const c1_ptr = (head_len != 0u) ? buf : nullptr;
      plan = ReadPlan{in, buf + cp, sz0, c1_ptr, head_len};
      return true;
    }
    if (ZERORING_UNLIKELY(head_len == 0u)) return false;
    plan = ReadPlan{in, buf, head_len, nullptr, 0u};
    return true;
  }

  std::byte* base_{nullptr};
  uint32_t capacity_{0u};
  uint32_t mask_{0u};
  size_t total_bytes_{0u};
};

// =============================================================================
// 2. ShmPubSubRing: 0-CAS 1W-NR Seqlock Broadcast in Single-Block SHM
// =============================================================================

/**
 * @brief Pointer-free, 0-CAS, reader-crash-immune 1W-NR broadcast ring (`kDropOldest`) in SHM.
 *
 * - Single Publisher performs ZERO CAS / `LDREX`/`STREX` instructions (plain atomic stores).
 * - Unlimited Subscribers across processes or MCU cores perform ZERO writes to SHM:
 *   a crashed (`SIGKILL`ed) or hung reader process can NEVER stall the publisher or other readers.
 * - Uses 2-bit per-granule lap-parity bitmap + 3-bit `lap_mod_8` inline headers + 8-slice anchors
 *   + 2x32-bit synthesized 64-bit monotonic cursor (0 `__atomic_*_8`, 32/64-bit ABI-identical).
 */
template <typename T = std::byte, size_t LineBytes = kDefaultShmLineSize>
class ZERORING_NODISCARD ShmPubSubRing {
  static_assert(std::is_trivially_copyable_v<T>, "zeroring::ShmPubSubRing<T> requires trivially copyable T");
  static_assert(core::IsPowerOfTwo(LineBytes) && LineBytes >= 32u,
                "zeroring::ShmPubSubRing LineBytes must be power of two >= 32");

  using Geo = detail::FrameGeometry<T, 8u>;

  static constexpr size_t kFrameAlign = Geo::kFrameAlign;
  static constexpr uint32_t kUnitShift = core::Log2Pow2(static_cast<uint32_t>(kFrameAlign));
  static constexpr size_t kPayloadOffset = Geo::kPayloadOffset;
  static constexpr uint32_t kMaxBufferBytes = uint32_t{1} << 27;
  static constexpr size_t kNumAnchors = 8u;
  static constexpr uint32_t kGranulesPerWord = 16u;

  static constexpr uint32_t kSkipBit = 0x80000000u;
  static constexpr uint32_t kLapShift = 28u;
  static constexpr uint32_t kLapMask = 0x7u;
  static constexpr uint32_t kPayloadMask = 0x0FFFFFFFu;

  struct StateBlock {
    std::atomic<uint32_t> claim_units;
    std::atomic<uint32_t> half_epochs;
    std::atomic<uint32_t> closed;
    std::atomic<uint32_t> anchor_valid_mask;
    std::atomic<uint32_t> anchors[kNumAnchors];
    std::atomic<uint32_t> wake_bell;
    std::atomic<uint32_t> wake_waiters;
    std::atomic<uint32_t> wrap_skip_from;
    std::atomic<uint32_t> wrap_skip_to;
  };

  static constexpr size_t kStateOffset = detail::ShmAlignUp(sizeof(detail::ShmHeader), LineBytes);
  static constexpr size_t kDataAlign = detail::ShmMax(LineBytes, kFrameAlign);
  static constexpr size_t kDataOffset = detail::ShmAlignUp(kStateOffset + sizeof(StateBlock), kDataAlign);

 public:
  using value_type = T;
  using ReadResult = PubSubReadResult;

  static constexpr size_t kLineBytes = LineBytes;

  static constexpr uint32_t FrameBytesConst(uint32_t elem_count) noexcept { return Geo::FrameBytesConst(elem_count); }

  static constexpr uint32_t NormalizeCapacityBytes(size_t requested_bytes) noexcept {
    if (requested_bytes > kMaxBufferBytes) return 0u;
    const size_t min_frame = static_cast<size_t>(FrameBytesConst(1u));
    const size_t min_gran = static_cast<size_t>(kGranulesPerWord) * kFrameAlign;
    const size_t min_arena = min_gran > (min_frame * 2u) ? min_gran : (min_frame * 2u);
    const size_t req = requested_bytes > min_arena ? requested_bytes : min_arena;
    if (req > kMaxBufferBytes) return 0u;
    const uint32_t cap = core::RoundUpPowOfTwo(static_cast<uint32_t>(req));
    return (cap == 0u || cap > kMaxBufferBytes) ? 0u : cap;
  }

  static constexpr size_t RequiredBufferBytes(size_t requested_capacity_bytes) noexcept {
    const uint32_t cap_bytes = NormalizeCapacityBytes(requested_capacity_bytes);
    if (cap_bytes == 0u) return 0u;
    const uint32_t cap_units = cap_bytes >> kUnitShift;
    const uint32_t tag_words = cap_units / kGranulesPerWord;
    const size_t arena_storage = detail::ShmPayloadStorageBytes(cap_bytes);
    const size_t tag_off = detail::ShmAlignUp(kDataOffset + arena_storage, LineBytes);
    const size_t tag_bytes = static_cast<size_t>(tag_words) * sizeof(std::atomic<uint32_t>);
    const size_t total = detail::ShmAlignUp(tag_off + tag_bytes, LineBytes);
    return total <= static_cast<size_t>(std::numeric_limits<uint32_t>::max()) ? total : 0u;
  }

  ShmPubSubRing() noexcept = default;
  ShmPubSubRing(const ShmPubSubRing&) = delete;
  ShmPubSubRing& operator=(const ShmPubSubRing&) = delete;

  ShmPubSubRing(ShmPubSubRing&& other) noexcept
      : base_(other.base_),
        hdr_(other.hdr_),
        state_(other.state_),
        buf_(other.buf_),
        tag_words_(other.tag_words_),
        capacity_bytes_(other.capacity_bytes_),
        capacity_units_(other.capacity_units_),
        unit_mask_(other.unit_mask_),
        cap_unit_shift_(other.cap_unit_shift_),
        seg_unit_shift_(other.seg_unit_shift_),
        tag_word_count_(other.tag_word_count_),
        max_frame_elements_(other.max_frame_elements_),
        total_bytes_(other.total_bytes_),
        read_only_(other.read_only_) {
    other.reset_local();
  }

  ShmPubSubRing& operator=(ShmPubSubRing&& other) noexcept {
    if (this != &other) {
      base_ = other.base_;
      hdr_ = other.hdr_;
      state_ = other.state_;
      buf_ = other.buf_;
      tag_words_ = other.tag_words_;
      capacity_bytes_ = other.capacity_bytes_;
      capacity_units_ = other.capacity_units_;
      unit_mask_ = other.unit_mask_;
      cap_unit_shift_ = other.cap_unit_shift_;
      seg_unit_shift_ = other.seg_unit_shift_;
      tag_word_count_ = other.tag_word_count_;
      max_frame_elements_ = other.max_frame_elements_;
      total_bytes_ = other.total_bytes_;
      read_only_ = other.read_only_;
      other.reset_local();
    }
    return *this;
  }

  ~ShmPubSubRing() noexcept = default;

  static ShmPubSubRing CreateInPlace(void* mem, size_t bytes, size_t requested_capacity_bytes) noexcept {
    if (mem == nullptr || requested_capacity_bytes > kMaxBufferBytes) {
      return {};
    }
    if ((reinterpret_cast<uintptr_t>(mem) & (kDataAlign - 1u)) != 0u) {
      return {};
    }
    const uint32_t cap_bytes = NormalizeCapacityBytes(requested_capacity_bytes);
    if (cap_bytes == 0u || cap_bytes > kMaxBufferBytes) {
      return {};
    }
    const uint32_t cap_units = cap_bytes >> kUnitShift;
    const uint32_t tag_words = cap_units / kGranulesPerWord;
    const size_t arena_storage = detail::ShmPayloadStorageBytes(cap_bytes);
    const size_t tag_off = detail::ShmAlignUp(kDataOffset + arena_storage, LineBytes);
    const size_t total =
        detail::ShmAlignUp(tag_off + static_cast<size_t>(tag_words) * sizeof(std::atomic<uint32_t>), LineBytes);
    if (total > bytes || total > static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
      return {};
    }

    auto* base = static_cast<std::byte*>(mem);
#ifndef ZERORING_RELACY_MODE
    auto* prev_hdr = reinterpret_cast<detail::ShmHeader*>(base);
    if (prev_hdr->magic == detail::kShmMagic && prev_hdr->version == detail::kShmVersion) {
      prev_hdr->ready.store(detail::kShmStateInit, std::memory_order_release);
    }
#endif
    std::memset(base, 0, total);
    auto* hdr = ::new (static_cast<void*>(base)) detail::ShmHeader();
    hdr->ready.store(detail::kShmStateInit, std::memory_order_relaxed);

    hdr->magic = detail::kShmMagic;
    hdr->version = detail::kShmVersion;
    hdr->kind = static_cast<uint32_t>(ShmEngineKind::kPubSubDropOldest);
    hdr->line_bytes = static_cast<uint32_t>(LineBytes);
    hdr->elem_size = static_cast<uint32_t>(sizeof(T));
    hdr->elem_align = static_cast<uint32_t>(alignof(T));
    hdr->capacity = cap_bytes;
    hdr->data_offset = static_cast<uint32_t>(kDataOffset);
    hdr->aux_offset = static_cast<uint32_t>(tag_off);
    hdr->aux_count = tag_words;
    hdr->total_bytes = static_cast<uint32_t>(total);
    hdr->checksum = hdr->expected_checksum();

    auto* st = ::new (static_cast<void*>(base + kStateOffset)) StateBlock();
    st->claim_units.store(0u, std::memory_order_relaxed);
    st->half_epochs.store(0u, std::memory_order_relaxed);
    st->closed.store(0u, std::memory_order_relaxed);
    st->anchor_valid_mask.store(0u, std::memory_order_relaxed);
    for (size_t i = 0; i < kNumAnchors; ++i) {
      st->anchors[i].store(0u, std::memory_order_relaxed);
    }
    st->wake_bell.store(0u, std::memory_order_relaxed);
    st->wake_waiters.store(0u, std::memory_order_relaxed);
    st->wrap_skip_from.store(0u, std::memory_order_relaxed);
    st->wrap_skip_to.store(0u, std::memory_order_relaxed);

    detail::ShmInitPayloadAtomicWords(base + kDataOffset, cap_bytes);
    auto* tw = reinterpret_cast<std::atomic<uint32_t>*>(base + tag_off);
    for (uint32_t i = 0; i < tag_words; ++i) {
      ::new (static_cast<void*>(tw + i)) std::atomic<uint32_t>(0u);
    }

    hdr->ready.store(detail::kShmStateReady, std::memory_order_release);
    return ShmPubSubRing(base, hdr, st, base + kDataOffset, tw, cap_bytes, total);
  }

  static ShmPubSubRing AttachExisting(void* mem, size_t bytes) noexcept {
    return attach_impl(mem, bytes, /*read_only=*/false);
  }

  static ShmPubSubRing AttachReadOnly(const void* mem, size_t bytes) noexcept {
    return attach_impl(const_cast<void*>(mem), bytes, /*read_only=*/true);
  }

  explicit operator bool() const noexcept { return base_ != nullptr; }
  bool valid() const noexcept { return base_ != nullptr; }
  bool is_read_only() const noexcept { return read_only_; }
  size_t capacity_bytes() const noexcept { return capacity_bytes_; }
  size_t total_bytes() const noexcept { return total_bytes_; }
  size_t max_frame_elements() const noexcept { return max_frame_elements_; }

#ifdef ZERORING_RELACY_MODE
  void destroy_relacy_atomics() noexcept {
    if (base_ == nullptr) return;
    for (uint32_t i = 0u; i < tag_word_count_; ++i) {
      tag_words_[i].~atomic();
    }
    detail::ShmDestroyPayloadAtomicWords(buf_, capacity_bytes_);
    state_->~StateBlock();
    hdr_->~ShmHeader();
    reset_local();
  }
#endif

  void close() noexcept {
    if (state_ != nullptr && !read_only_) {
      state_->closed.store(1u, std::memory_order_release);
      state_->wake_bell.store(state_->wake_bell.load(std::memory_order_relaxed) + 1u, std::memory_order_release);
    }
  }

  bool is_closed() const noexcept { return state_ != nullptr && state_->closed.load(std::memory_order_acquire) != 0u; }

  std::atomic<uint32_t>* wake_bell() noexcept {
    return (state_ != nullptr && !read_only_) ? &state_->wake_bell : nullptr;
  }
  const std::atomic<uint32_t>* wake_bell() const noexcept { return state_ != nullptr ? &state_->wake_bell : nullptr; }
  std::atomic<uint32_t>* wake_waiters() noexcept {
    return (state_ != nullptr && !read_only_) ? &state_->wake_waiters : nullptr;
  }
  const std::atomic<uint32_t>* wake_waiters() const noexcept {
    return state_ != nullptr ? &state_->wake_waiters : nullptr;
  }

  struct Snapshot {
    bool valid{false};
    bool closed{false};
    bool read_only{false};
    uint32_t capacity_bytes{0u};
    uint64_t claim_units{0u};
    uint32_t wake_bell{0u};
    uint32_t wake_waiters{0u};
  };

  ZERORING_NODISCARD Snapshot inspect() const noexcept {
    Snapshot s{};
    if (state_ == nullptr) return s;
    s.valid = true;
    s.closed = state_->closed.load(std::memory_order_acquire) != 0u;
    s.read_only = read_only_;
    s.capacity_bytes = capacity_bytes_;
    s.claim_units = load_claim_units_64();
    s.wake_bell = state_->wake_bell.load(std::memory_order_acquire);
    s.wake_waiters = state_->wake_waiters.load(std::memory_order_acquire);
    return s;
  }

  // ---------------------------------------------------------------------------
  // Publisher (Single-Writer, 0-CAS, Never Blocks)
  // ---------------------------------------------------------------------------
  class Publisher {
   public:
    explicit Publisher(ShmPubSubRing& ring, ShmDoorbell doorbell = {},
                       ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept
        : ring_((ring.valid() && !ring.is_read_only()) ? &ring : nullptr), doorbell_(doorbell), doorbell_mode_(mode) {}

    Publisher(const Publisher&) = delete;
    Publisher& operator=(const Publisher&) = delete;

    explicit operator bool() const noexcept { return ring_ != nullptr && ring_->state_ != nullptr; }
    bool valid() const noexcept { return ring_ != nullptr && ring_->state_ != nullptr; }

    void set_doorbell(ShmDoorbell db, ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
      doorbell_ = db;
      doorbell_mode_ = mode;
    }

    void notify_close() noexcept {
      if (ring_ == nullptr || ring_->state_ == nullptr) return;
      ring_->close();
      detail::ShmSignalDoorbell(doorbell_, doorbell_mode_, ring_->state_->wake_waiters);
    }

    bool publish(const T& value) noexcept { return try_publish_batch(&value, 1u); }

    bool try_publish_batch(const T* values, size_t count) noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->state_ == nullptr || values == nullptr || count == 0u ||
                            count > ring_->max_frame_elements_ || ring_->is_closed())) {
        return false;
      }
      auto& r = *ring_;
      const uint32_t elem_count = static_cast<uint32_t>(count);
      const uint32_t fb_bytes = FrameBytesConst(elem_count);
      const uint32_t fb_units = fb_bytes >> kUnitShift;

      // Single-publisher 0-CAS claim!
      const uint32_t old_u = r.state_->claim_units.load(std::memory_order_relaxed);
      const uint32_t off_u = old_u & r.unit_mask_;
      const uint32_t to_end_u = r.capacity_units_ - off_u;

      uint32_t wrap_u = 0u;
      uint32_t total_u = fb_units;
      uint32_t frame_u = old_u;
      if (fb_units > to_end_u) {
        wrap_u = to_end_u;
        total_u = to_end_u + fb_units;
        frame_u = old_u + to_end_u;
      }
      const uint32_t new_u = old_u + total_u;
      r.state_->claim_units.store(new_u, std::memory_order_seq_cst);
      if (ZERORING_UNLIKELY(((old_u ^ new_u) & 0x80000000u) != 0u)) {
        const uint32_t cur_h = r.state_->half_epochs.load(std::memory_order_relaxed);
        r.state_->half_epochs.store(cur_h + 1u, std::memory_order_release);
      }

      // Seqlock writer fence: order claim_units publication strictly before clearing tags / writing bytes.
      std::atomic_thread_fence(std::memory_order_release);

      if (ZERORING_UNLIKELY(wrap_u > 0u)) {
        if (total_u <= r.capacity_units_) {
          r.clear_granules_0cas(off_u, wrap_u);
          r.clear_granules_0cas(0u, fb_units);
          const uint32_t wrap_bytes = wrap_u << kUnitShift;
          const uint32_t wrap_lap8 = (old_u >> r.cap_unit_shift_) & kLapMask;
          const uint32_t wrap_tag = (((old_u >> r.cap_unit_shift_) & 1u) == 0u) ? 1u : 2u;
          r.store_arena_header(off_u << kUnitShift, kSkipBit | (wrap_lap8 << kLapShift) | wrap_bytes);
          r.set_granule_tag_0cas(off_u, wrap_tag);
        } else {
          r.state_->wrap_skip_from.store(old_u, std::memory_order_relaxed);
          r.state_->wrap_skip_to.store(frame_u, std::memory_order_release);
          r.clear_granules_0cas(0u, r.capacity_units_);
        }
      } else {
        r.clear_granules_0cas(frame_u & r.unit_mask_, fb_units);
      }

      const uint32_t frame_off_u = frame_u & r.unit_mask_;
      const uint32_t frame_off_bytes = frame_off_u << kUnitShift;
      r.write_arena_payload(frame_off_bytes + static_cast<uint32_t>(kPayloadOffset), values,
                            static_cast<uint32_t>(count * sizeof(T)));

      const uint32_t lap8 = (frame_u >> r.cap_unit_shift_) & kLapMask;
      const uint32_t lap_tag = (((frame_u >> r.cap_unit_shift_) & 1u) == 0u) ? 1u : 2u;
      r.store_arena_header(frame_off_bytes, (lap8 << kLapShift) | elem_count);
      r.set_granule_tag_0cas(frame_off_u, lap_tag);
      r.record_anchor_0cas(frame_u, frame_off_u);

      r.state_->wake_bell.store(r.state_->wake_bell.load(std::memory_order_relaxed) + 1u, std::memory_order_release);
      detail::ShmSignalDoorbell(doorbell_, doorbell_mode_, r.state_->wake_waiters);
      return true;
    }

    ZERORING_NODISCARD bool try_write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1u, "try_write_bytes requires byte-sized element type T");
      return try_publish_batch(static_cast<const T*>(src), bytes);
    }

    template <typename Pod>
    ZERORING_NODISCARD bool try_write_pod(const Pod& pod) noexcept {
      static_assert(std::is_trivially_copyable_v<Pod>, "try_write_pod requires trivially copyable Pod");
      return try_write_bytes(&pod, sizeof(Pod));
    }

   private:
    ShmPubSubRing* ring_{nullptr};
    ShmDoorbell doorbell_{};
    ShmDoorbellMode doorbell_mode_{ShmDoorbellMode::kOnWaiter};
  };

  // ---------------------------------------------------------------------------
  // Subscriber (Zero Writes to SHM on non-blocking reads — Reader-Crash Immune)
  // ---------------------------------------------------------------------------
  class Subscriber {
   public:
    explicit Subscriber(ShmPubSubRing& ring, SubscribeStart start = SubscribeStart::kTail) noexcept
        : ring_(ring.valid() ? &ring : nullptr) {
      init_cursor(start);
    }

    Subscriber(const Subscriber&) = delete;
    Subscriber& operator=(const Subscriber&) = delete;

    bool valid() const noexcept { return ring_ != nullptr && ring_->state_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    uint64_t dropped_bytes() const noexcept { return total_dropped_bytes_ + pending_dropped_bytes_; }

    bool has_data() const noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->state_ == nullptr)) return false;
      const auto& r = *ring_;
      uint64_t cur = cursor_units_;
      for (uint32_t hop = 0u; hop < 2u; ++hop) {
        const uint64_t claim1 = r.load_claim_units_64();
        if (cur >= claim1) return false;
        if ((claim1 - cur) > r.capacity_units_) {
          return has_live_anchor_ahead(r, claim1, cur);
        }
        const uint32_t off_u = static_cast<uint32_t>(cur) & r.unit_mask_;
        const uint32_t expected_tag = (((cur >> r.cap_unit_shift_) & 1ULL) == 0ULL) ? 1u : 2u;
        const uint32_t actual_tag = r.load_granule_tag(off_u, std::memory_order_acquire);
        if (actual_tag != expected_tag) {
          const uint64_t claim2 = r.load_claim_units_64();
          return (claim2 - cur) > r.capacity_units_ && has_live_anchor_ahead(r, claim2, cur);
        }
        const uint32_t off_bytes = off_u << kUnitShift;
        const uint32_t hdr = r.load_arena_header(off_bytes);
        if ((hdr & kSkipBit) == 0u) {
          return true;
        }
        const uint32_t skip_bytes = hdr & kPayloadMask;
        if (skip_bytes < kFrameAlign || skip_bytes > (r.capacity_bytes_ - off_bytes) ||
            (skip_bytes & (kFrameAlign - 1u)) != 0u) {
          return has_live_anchor_ahead(r, claim1, cur);
        }
        cur += (skip_bytes >> kUnitShift);
      }
      return false;
    }

    // Dekker zero-spin blocking waiter: invokes `wait_fn()` or `wait_fn(wake_bell, expected_bell)`.
    // On read-only mappings, skips writing `wake_waiters` (use `ShmDoorbellMode::kAlways` on publisher).
    template <typename WaitFn>
    ZERORING_NODISCARD bool wait_for_data(WaitFn&& wait_fn) noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->state_ == nullptr)) return false;
      auto& r = *ring_;
      return detail::ShmDekkerWait(
          r.state_->wake_bell, r.state_->wake_waiters, [this]() noexcept { return has_data(); },
          [&r]() noexcept { return r.is_closed(); }, static_cast<WaitFn&&>(wait_fn), r.is_read_only());
    }

    ReadResult try_read(T* dst, size_t max_count) noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr || ring_->state_ == nullptr)) return {};
      const auto& r = *ring_;

      constexpr uint32_t kMaxReadAttempts = 1024u;
      for (uint32_t attempt = 0u; attempt < kMaxReadAttempts; ++attempt) {
        const uint64_t claim1 = r.load_claim_units_64();
        if (cursor_units_ >= claim1) {
          return {};
        }

        if (ZERORING_UNLIKELY((claim1 - cursor_units_) > r.capacity_units_)) {
          if (!resync_cursor(r, claim1)) {
            return {};
          }
          continue;
        }

        const uint32_t off_u = static_cast<uint32_t>(cursor_units_) & r.unit_mask_;
        const uint32_t expected_tag = (((cursor_units_ >> r.cap_unit_shift_) & 1ULL) == 0ULL) ? 1u : 2u;
        const uint32_t actual_tag = r.load_granule_tag(off_u, std::memory_order_acquire);

        if (ZERORING_UNLIKELY(actual_tag != expected_tag)) {
          const uint64_t claim2 = r.load_claim_units_64();
          if ((claim2 - cursor_units_) > r.capacity_units_) {
            continue;
          }
          return {};
        }

        const uint32_t off_bytes = off_u << kUnitShift;
        const uint32_t hdr = r.load_arena_header(off_bytes);
        const uint32_t hdr_lap8 = (hdr >> kLapShift) & kLapMask;
        const uint32_t expected_lap8 = static_cast<uint32_t>((cursor_units_ >> r.cap_unit_shift_) & kLapMask);
        if (ZERORING_UNLIKELY(hdr_lap8 != expected_lap8)) {
          continue;
        }

        if (ZERORING_UNLIKELY((hdr & kSkipBit) != 0u)) {
          const uint32_t skip_bytes = hdr & kPayloadMask;
          if (ZERORING_UNLIKELY(skip_bytes < kFrameAlign || skip_bytes > (r.capacity_bytes_ - off_bytes) ||
                                (skip_bytes & (kFrameAlign - 1u)) != 0u)) {
            continue;
          }
          std::atomic_thread_fence(std::memory_order_acquire);
          if (ZERORING_UNLIKELY((r.load_claim_units_64() - cursor_units_) > r.capacity_units_)) {
            continue;
          }
          cursor_units_ += (skip_bytes >> kUnitShift);
          continue;
        }

        const uint32_t elem_count = hdr & kPayloadMask;
        if (ZERORING_UNLIKELY(elem_count == 0u || elem_count > r.max_frame_elements_)) {
          continue;
        }
        const uint32_t fb_bytes = FrameBytesConst(elem_count);
        if (ZERORING_UNLIKELY(fb_bytes > (r.capacity_bytes_ - off_bytes))) {
          continue;
        }

        std::atomic_thread_fence(std::memory_order_acquire);
        if (ZERORING_UNLIKELY((r.load_claim_units_64() - cursor_units_) > r.capacity_units_)) {
          continue;
        }

        if (ZERORING_UNLIKELY(dst == nullptr || max_count < elem_count)) {
          std::atomic_thread_fence(std::memory_order_acquire);
          if ((r.load_claim_units_64() - cursor_units_) > r.capacity_units_) {
            continue;
          }
          return ReadResult{0u, elem_count, 0u, true};
        }

        r.read_arena_payload(dst, off_bytes + static_cast<uint32_t>(kPayloadOffset),
                             static_cast<uint32_t>(elem_count * sizeof(T)));

        // Seqlock reader fence: order relaxed payload reads strictly before post-check of claim_units_.
        std::atomic_thread_fence(std::memory_order_acquire);
        const uint64_t claim_post = r.load_claim_units_64();
        if (ZERORING_UNLIKELY((claim_post - cursor_units_) > r.capacity_units_)) {
          continue;
        }

        const uint32_t fb_units = fb_bytes >> kUnitShift;
        cursor_units_ += fb_units;
        const uint64_t dropped = pending_dropped_bytes_;
        pending_dropped_bytes_ = 0u;
        total_dropped_bytes_ += dropped;
        return ReadResult{elem_count, elem_count, dropped, false};
      }
      return {};
    }

    ZERORING_NODISCARD bool try_pop(T& out, uint64_t* out_dropped_bytes = nullptr) noexcept {
      auto res = try_read(&out, 1u);
      if (out_dropped_bytes != nullptr) {
        *out_dropped_bytes = res.dropped_bytes;
      }
      return static_cast<bool>(res);
    }

   private:
    static bool has_live_anchor_ahead(const ShmPubSubRing& r, uint64_t claim_64, uint64_t cur) noexcept {
      const uint32_t valid_mask = r.state_->anchor_valid_mask.load(std::memory_order_acquire);
      if (valid_mask == 0u) return false;
      for (size_t i = 0; i < kNumAnchors; ++i) {
        if ((valid_mask & (1u << i)) == 0u) continue;
        const uint32_t alo = r.state_->anchors[i].load(std::memory_order_acquire);
        const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
        if (diff <= r.capacity_units_) {
          const uint64_t a64 = claim_64 - diff;
          if (a64 > cur) return true;
        }
      }
      return false;
    }

    void init_cursor(SubscribeStart start) noexcept {
      if (ring_ == nullptr) return;
      const uint64_t claim = ring_->load_claim_units_64();
      if (start == SubscribeStart::kTail) {
        cursor_units_ = claim;
      } else if (start == SubscribeStart::kLatestSample) {
        cursor_units_ = find_latest_anchor(*ring_, claim);
      } else {
        if (claim <= ring_->capacity_units_) {
          cursor_units_ = 0u;
        } else {
          cursor_units_ = 0u;
          if (!resync_cursor(*ring_, claim)) {
            cursor_units_ = claim;
          }
          pending_dropped_bytes_ = 0u;
        }
      }
    }

    static uint64_t find_latest_anchor(const ShmPubSubRing& r, uint64_t claim_64) noexcept {
      if (claim_64 == 0u) return 0u;
      const uint32_t valid_mask = r.state_->anchor_valid_mask.load(std::memory_order_acquire);
      if (valid_mask == 0u) return claim_64;
      uint64_t latest = 0u;
      bool found = false;
      for (size_t i = 0; i < kNumAnchors; ++i) {
        if ((valid_mask & (1u << i)) == 0u) continue;
        const uint32_t alo = r.state_->anchors[i].load(std::memory_order_acquire);
        const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
        if (diff > 0u && diff <= r.capacity_units_) {
          const uint64_t a64 = claim_64 - diff;
          if (!found || a64 > latest) {
            latest = a64;
            found = true;
          }
        }
      }
      return found ? latest : claim_64;
    }

    bool resync_cursor(const ShmPubSubRing& r, uint64_t claim_64) noexcept {
      const uint32_t valid_mask = r.state_->anchor_valid_mask.load(std::memory_order_acquire);
      if (valid_mask == 0u) return false;

      const uint64_t safe_window = r.capacity_units_ - (r.capacity_units_ >> 2u);
      uint64_t best = std::numeric_limits<uint64_t>::max();

      for (size_t i = 0; i < kNumAnchors; ++i) {
        if ((valid_mask & (1u << i)) == 0u) continue;
        const uint32_t alo = r.state_->anchors[i].load(std::memory_order_acquire);
        const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
        if (diff <= safe_window) {
          const uint64_t a64 = claim_64 - diff;
          if (a64 > cursor_units_ && a64 < best) {
            best = a64;
          }
        }
      }

      if (best == std::numeric_limits<uint64_t>::max()) {
        for (size_t i = 0; i < kNumAnchors; ++i) {
          if ((valid_mask & (1u << i)) == 0u) continue;
          const uint32_t alo = r.state_->anchors[i].load(std::memory_order_acquire);
          const uint32_t diff = static_cast<uint32_t>(claim_64) - alo;
          if (diff <= r.capacity_units_) {
            const uint64_t a64 = claim_64 - diff;
            if (a64 > cursor_units_ && a64 < best) {
              best = a64;
            }
          }
        }
      }

      if (best == std::numeric_limits<uint64_t>::max()) {
        return false;
      }

      // If the subscriber was caught up at `wrap_skip_from` and a single huge frame wrapped
      // straight to `wrap_skip_to` without dropping any data frames, do not charge wrap padding
      // into `dropped_bytes`.
      const uint32_t ws_to = r.state_->wrap_skip_to.load(std::memory_order_acquire);
      const uint32_t ws_from = r.state_->wrap_skip_from.load(std::memory_order_relaxed);
      const bool is_pure_huge_wrap = ((best - cursor_units_) < r.capacity_units_) &&
                                     (static_cast<uint32_t>(best) == ws_to) &&
                                     (static_cast<uint32_t>(cursor_units_) == ws_from);
      if (!is_pure_huge_wrap) {
        pending_dropped_bytes_ += (best - cursor_units_) << kUnitShift;
      }
      cursor_units_ = best;
      return true;
    }

    ShmPubSubRing* ring_{nullptr};
    uint64_t cursor_units_{0u};
    uint64_t pending_dropped_bytes_{0u};
    uint64_t total_dropped_bytes_{0u};
  };

 private:
  ZERORING_TEST_HOOK_FRIEND

  static ShmPubSubRing attach_impl(void* mem, size_t bytes, bool read_only) noexcept {
    if (mem == nullptr || bytes < kDataOffset) {
      return {};
    }
    if ((reinterpret_cast<uintptr_t>(mem) & (kDataAlign - 1u)) != 0u) {
      return {};
    }
    auto* base = static_cast<std::byte*>(mem);
    detail::ShmHeaderSnapshot hs{};
    if (!detail::ShmReadReadyHeaderSnapshot(base, hs)) {
      return {};
    }
    const uint32_t min_cap_bytes = NormalizeCapacityBytes(0u);
    if (hs.magic != detail::kShmMagic || hs.version != detail::kShmVersion ||
        hs.kind != static_cast<uint32_t>(ShmEngineKind::kPubSubDropOldest) ||
        hs.line_bytes != static_cast<uint32_t>(LineBytes) || hs.elem_size != static_cast<uint32_t>(sizeof(T)) ||
        hs.elem_align != static_cast<uint32_t>(alignof(T)) || hs.data_offset != static_cast<uint32_t>(kDataOffset) ||
        hs.capacity < min_cap_bytes || hs.capacity > kMaxBufferBytes || !core::IsPowerOfTwo(hs.capacity) ||
        hs.total_bytes > bytes) {
      return {};
    }
    const size_t expected_total = RequiredBufferBytes(hs.capacity);
    const size_t expected_tag_off =
        detail::ShmAlignUp(kDataOffset + detail::ShmPayloadStorageBytes(hs.capacity), LineBytes);
    const uint32_t expected_tag_words = (hs.capacity >> kUnitShift) / kGranulesPerWord;
    if (hs.total_bytes != static_cast<uint32_t>(expected_total) ||
        hs.aux_offset != static_cast<uint32_t>(expected_tag_off) || hs.aux_count != expected_tag_words ||
        expected_tag_words == 0u) {
      return {};
    }

    auto* hdr = reinterpret_cast<detail::ShmHeader*>(base);
    auto* st = reinterpret_cast<StateBlock*>(base + kStateOffset);
    auto* tw = reinterpret_cast<std::atomic<uint32_t>*>(base + expected_tag_off);
    return ShmPubSubRing(base, hdr, st, base + kDataOffset, tw, hs.capacity, expected_total, read_only);
  }

  ShmPubSubRing(std::byte* base, detail::ShmHeader* hdr, StateBlock* st, std::byte* buf, std::atomic<uint32_t>* tw,
                uint32_t cap_bytes, size_t total_bytes, bool read_only = false) noexcept
      : base_(base),
        hdr_(hdr),
        state_(st),
        buf_(buf),
        tag_words_(tw),
        capacity_bytes_(cap_bytes),
        capacity_units_(cap_bytes >> kUnitShift),
        unit_mask_(capacity_units_ - 1u),
        cap_unit_shift_(core::Log2Pow2(capacity_units_)),
        seg_unit_shift_(capacity_units_ >= kNumAnchors ? core::Log2Pow2(capacity_units_ / kNumAnchors) : 0u),
        tag_word_count_(capacity_units_ / kGranulesPerWord),
        max_frame_elements_(Geo::ComputeMaxFrameElements(cap_bytes, kPayloadMask)),
        total_bytes_(total_bytes),
        read_only_(read_only) {}

  void reset_local() noexcept {
    base_ = nullptr;
    hdr_ = nullptr;
    state_ = nullptr;
    buf_ = nullptr;
    tag_words_ = nullptr;
    capacity_bytes_ = 0u;
    capacity_units_ = 0u;
    unit_mask_ = 0u;
    cap_unit_shift_ = 0u;
    seg_unit_shift_ = 0u;
    tag_word_count_ = 0u;
    max_frame_elements_ = 0u;
    total_bytes_ = 0u;
    read_only_ = false;
  }

  uint64_t load_claim_units_64() const noexcept {
    uint32_t h1 = state_->half_epochs.load(std::memory_order_acquire);
    ZERORING_TEST_SYNC_POINT(detail::SyncPointId::kPubSubHalfEpochSplitRead);
    uint32_t u = 0u;
    for (uint32_t retry = 0u; retry < 8u; ++retry) {
      u = state_->claim_units.load(std::memory_order_acquire);
      const uint32_t h2 = state_->half_epochs.load(std::memory_order_acquire);
      if (ZERORING_LIKELY(h1 == h2)) {
        break;
      }
      h1 = h2;
    }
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

  uint32_t load_arena_header(uint32_t byte_offset) const noexcept {
#ifdef ZERORING_RELACY_MODE
    return reinterpret_cast<const std::atomic<uint32_t>*>(buf_)[byte_offset >> 2u].load(std::memory_order_acquire);
#else
    return detail::InlineHeaderTable<kFrameAlign>::load(buf_, byte_offset, std::memory_order_acquire);
#endif
  }

  void store_arena_header(uint32_t byte_offset, uint32_t value) noexcept {
#ifdef ZERORING_RELACY_MODE
    reinterpret_cast<std::atomic<uint32_t>*>(buf_)[byte_offset >> 2u].store(value, std::memory_order_release);
#else
    detail::InlineHeaderTable<kFrameAlign>::store(buf_, byte_offset, value, std::memory_order_release);
#endif
  }

  void write_arena_payload(uint32_t byte_offset, const void* src, uint32_t len) noexcept {
#ifdef ZERORING_RELACY_MODE
    auto* words = reinterpret_cast<std::atomic<uint32_t>*>(buf_) + (byte_offset >> 2u);
    detail::ShmWritePayloadAtomic(reinterpret_cast<std::byte*>(words), src, len);
#else
    detail::InlineHeaderTable<kFrameAlign>::copy_to_arena_relaxed(buf_, byte_offset, src, len);
#endif
  }

  void read_arena_payload(void* dst, uint32_t byte_offset, uint32_t len) const noexcept {
#ifdef ZERORING_RELACY_MODE
    const auto* words = reinterpret_cast<const std::atomic<uint32_t>*>(buf_) + (byte_offset >> 2u);
    detail::ShmReadPayloadAtomic(dst, reinterpret_cast<const std::byte*>(words), len);
#else
    detail::InlineHeaderTable<kFrameAlign>::copy_from_arena_relaxed(dst, buf_, byte_offset, len);
#endif
  }

  uint32_t load_granule_tag(uint32_t unit_idx, std::memory_order order) const noexcept {
    const uint32_t w_idx = unit_idx / kGranulesPerWord;
    const uint32_t shift = (unit_idx % kGranulesPerWord) * 2u;
    return (tag_words_[w_idx].load(order) >> shift) & 3u;
  }

  // Single-publisher 0-CAS granule bitmap updates (no LDREX/STREX required!).
  void set_granule_tag_0cas(uint32_t unit_idx, uint32_t tag2) noexcept {
    const uint32_t w_idx = unit_idx / kGranulesPerWord;
    const uint32_t shift = (unit_idx % kGranulesPerWord) * 2u;
    const uint32_t cur = tag_words_[w_idx].load(std::memory_order_relaxed);
    const uint32_t cleared = cur & ~(3u << shift);
    tag_words_[w_idx].store(cleared | ((tag2 & 3u) << shift), std::memory_order_release);
  }

  void clear_granules_0cas(uint32_t start_unit, uint32_t count_units) noexcept {
    uint32_t u = start_unit;
    uint32_t rem = count_units;
    while (rem > 0u) {
      const uint32_t w_idx = u / kGranulesPerWord;
      const uint32_t in_word = u % kGranulesPerWord;
      const uint32_t take = std::min<uint32_t>(rem, kGranulesPerWord - in_word);
      uint32_t clear_mask = 0u;
      if (take == kGranulesPerWord) {
        clear_mask = 0xFFFFFFFFu;
      } else {
        clear_mask = ((uint32_t{1} << (take * 2u)) - 1u) << (in_word * 2u);
      }
      const uint32_t cur = tag_words_[w_idx].load(std::memory_order_relaxed);
      tag_words_[w_idx].store(cur & ~clear_mask, std::memory_order_release);
      u += take;
      rem -= take;
    }
  }

  void record_anchor_0cas(uint32_t frame_u, uint32_t frame_off_u) noexcept {
    const size_t slot = (frame_off_u >> seg_unit_shift_) & (kNumAnchors - 1u);
    state_->anchors[slot].store(frame_u, std::memory_order_release);
    const uint32_t bit = uint32_t{1} << slot;
    const uint32_t cur = state_->anchor_valid_mask.load(std::memory_order_relaxed);
    if (ZERORING_UNLIKELY((cur & bit) == 0u)) {
      state_->anchor_valid_mask.store(cur | bit, std::memory_order_release);
    }
  }

  std::byte* base_{nullptr};
  detail::ShmHeader* hdr_{nullptr};
  StateBlock* state_{nullptr};
  std::byte* buf_{nullptr};
  std::atomic<uint32_t>* tag_words_{nullptr};
  uint32_t capacity_bytes_{0u};
  uint32_t capacity_units_{0u};
  uint32_t unit_mask_{0u};
  uint32_t cap_unit_shift_{0u};
  uint32_t seg_unit_shift_{0u};
  uint32_t tag_word_count_{0u};
  size_t max_frame_elements_{0u};
  size_t total_bytes_{0u};
  bool read_only_{false};
};

// =============================================================================
// 3. ShmLatestSlot: 0-CAS Seqlock `keep_last(1)` Snapshot in Single-Block SHM
// =============================================================================

/**
 * @brief Pointer-free, 0-CAS, wait-free writer, reader-crash-immune `keep_last(1)` SHM slot.
 *
 * Uses relaxed 32-bit atomic word copies fenced by a 32-bit even/odd Seqlock counter so
 * concurrent multi-process / multi-core readers observe strictly tear-free snapshots with
 * ZERO writes to shared memory and ZERO TSan data races.
 */
template <typename T, size_t LineBytes = kDefaultShmLineSize>
class ZERORING_NODISCARD ShmLatestSlot {
  static_assert(std::is_trivially_copyable_v<T>, "zeroring::ShmLatestSlot<T> requires trivially copyable T");
  static_assert(core::IsPowerOfTwo(LineBytes) && LineBytes >= 32u,
                "zeroring::ShmLatestSlot LineBytes must be power of two >= 32");

  struct StateBlock {
    std::atomic<uint32_t> seq;
    std::atomic<uint32_t> has_value;
    std::atomic<uint32_t> wake_bell;
    std::atomic<uint32_t> wake_waiters;
    std::atomic<uint32_t> closed;
  };

  static constexpr size_t kStateOffset = detail::ShmAlignUp(sizeof(detail::ShmHeader), LineBytes);
  static constexpr size_t kDataAlign = detail::ShmMax(LineBytes, detail::ShmMax(alignof(T), sizeof(uint32_t)));
  static constexpr size_t kDataOffset = detail::ShmAlignUp(kStateOffset + sizeof(StateBlock), kDataAlign);
  static constexpr size_t kPaddedPayload = detail::ShmPayloadStorageBytes(sizeof(T));
  static constexpr size_t kTotalBytes = detail::ShmAlignUp(kDataOffset + kPaddedPayload, LineBytes);

 public:
  using value_type = T;
  static constexpr size_t kLineBytes = LineBytes;

  static constexpr size_t RequiredBufferBytes() noexcept { return kTotalBytes; }

  ShmLatestSlot() noexcept = default;
  ShmLatestSlot(const ShmLatestSlot&) = delete;
  ShmLatestSlot& operator=(const ShmLatestSlot&) = delete;

  ShmLatestSlot(ShmLatestSlot&& other) noexcept
      : base_(other.base_),
        hdr_(other.hdr_),
        state_(other.state_),
        payload_(other.payload_),
        read_only_(other.read_only_) {
    other.reset_local();
  }

  ShmLatestSlot& operator=(ShmLatestSlot&& other) noexcept {
    if (this != &other) {
      base_ = other.base_;
      hdr_ = other.hdr_;
      state_ = other.state_;
      payload_ = other.payload_;
      read_only_ = other.read_only_;
      other.reset_local();
    }
    return *this;
  }

  ~ShmLatestSlot() noexcept = default;

  static ShmLatestSlot CreateInPlace(void* mem, size_t bytes) noexcept {
    if (mem == nullptr || bytes < kTotalBytes || (reinterpret_cast<uintptr_t>(mem) & (kDataAlign - 1u)) != 0u) {
      return {};
    }
    auto* base = static_cast<std::byte*>(mem);
#ifndef ZERORING_RELACY_MODE
    auto* prev_hdr = reinterpret_cast<detail::ShmHeader*>(base);
    if (prev_hdr->magic == detail::kShmMagic && prev_hdr->version == detail::kShmVersion) {
      prev_hdr->ready.store(detail::kShmStateInit, std::memory_order_relaxed);
    }
#endif
    std::memset(base, 0, kTotalBytes);
    auto* hdr = ::new (static_cast<void*>(base)) detail::ShmHeader();
    hdr->ready.store(detail::kShmStateInit, std::memory_order_relaxed);

    hdr->magic = detail::kShmMagic;
    hdr->version = detail::kShmVersion;
    hdr->kind = static_cast<uint32_t>(ShmEngineKind::kLatestSlot);
    hdr->line_bytes = static_cast<uint32_t>(LineBytes);
    hdr->elem_size = static_cast<uint32_t>(sizeof(T));
    hdr->elem_align = static_cast<uint32_t>(alignof(T));
    hdr->capacity = 1u;
    hdr->data_offset = static_cast<uint32_t>(kDataOffset);
    hdr->aux_offset = 0u;
    hdr->aux_count = 0u;
    hdr->total_bytes = static_cast<uint32_t>(kTotalBytes);
    hdr->checksum = hdr->expected_checksum();

    auto* st = ::new (static_cast<void*>(base + kStateOffset)) StateBlock();
    st->seq.store(0u, std::memory_order_relaxed);
    st->has_value.store(0u, std::memory_order_relaxed);
    st->wake_bell.store(0u, std::memory_order_relaxed);
    st->wake_waiters.store(0u, std::memory_order_relaxed);
    st->closed.store(0u, std::memory_order_relaxed);
    detail::ShmInitPayloadAtomicWords(base + kDataOffset, static_cast<uint32_t>(sizeof(T)));

    hdr->ready.store(detail::kShmStateReady, std::memory_order_release);
    return ShmLatestSlot(base, hdr, st, base + kDataOffset);
  }

  static ShmLatestSlot AttachExisting(void* mem, size_t bytes) noexcept {
    return attach_impl(mem, bytes, /*read_only=*/false);
  }

  static ShmLatestSlot AttachReadOnly(const void* mem, size_t bytes) noexcept {
    return attach_impl(const_cast<void*>(mem), bytes, /*read_only=*/true);
  }

  explicit operator bool() const noexcept { return base_ != nullptr; }
  bool valid() const noexcept { return base_ != nullptr; }

#ifdef ZERORING_RELACY_MODE
  void destroy_relacy_atomics() noexcept {
    if (base_ == nullptr) return;
    detail::ShmDestroyPayloadAtomicWords(payload_, static_cast<uint32_t>(sizeof(T)));
    state_->~StateBlock();
    hdr_->~ShmHeader();
    reset_local();
  }
#endif
  bool is_read_only() const noexcept { return read_only_; }
  size_t total_bytes() const noexcept { return kTotalBytes; }

  void close(ShmDoorbell doorbell = {}, ShmDoorbellMode mode = ShmDoorbellMode::kAlways) noexcept {
    if (state_ != nullptr && !read_only_) {
      state_->closed.store(1u, std::memory_order_release);
      state_->wake_bell.fetch_add(1u, std::memory_order_release);
      detail::ShmSignalDoorbell(doorbell, mode, state_->wake_waiters);
    }
  }

  bool is_closed() const noexcept { return state_ != nullptr && state_->closed.load(std::memory_order_acquire) != 0u; }

  bool has_value() const noexcept {
    return state_ != nullptr && state_->has_value.load(std::memory_order_acquire) != 0u;
  }

  std::atomic<uint32_t>* wake_bell() noexcept {
    return (state_ != nullptr && !read_only_) ? &state_->wake_bell : nullptr;
  }
  const std::atomic<uint32_t>* wake_bell() const noexcept { return state_ != nullptr ? &state_->wake_bell : nullptr; }
  std::atomic<uint32_t>* wake_waiters() noexcept {
    return (state_ != nullptr && !read_only_) ? &state_->wake_waiters : nullptr;
  }
  const std::atomic<uint32_t>* wake_waiters() const noexcept {
    return state_ != nullptr ? &state_->wake_waiters : nullptr;
  }

  struct Snapshot {
    bool valid{false};
    bool read_only{false};
    bool has_value{false};
    uint32_t published_seq{0u};
    uint32_t wake_bell{0u};
    uint32_t wake_waiters{0u};
  };

  ZERORING_NODISCARD Snapshot inspect() const noexcept {
    Snapshot s{};
    if (state_ == nullptr) return s;
    s.valid = true;
    s.read_only = read_only_;
    s.has_value = state_->has_value.load(std::memory_order_acquire) != 0u;
    s.published_seq = state_->seq.load(std::memory_order_acquire) >> 1u;
    s.wake_bell = state_->wake_bell.load(std::memory_order_acquire);
    s.wake_waiters = state_->wake_waiters.load(std::memory_order_acquire);
    return s;
  }

  // Single-writer 0-CAS wait-free snapshot publish.
  // Self-heals odd seqlock parity if a previous writer was SIGKILLed mid-write, and skips
  // `even_seq == 0` on 32-bit wrap so `(seq >> 1)` never collides with sentinel `last_seen_seq == 0`.
  void write(const T& value, ShmDoorbell doorbell = {}, ShmDoorbellMode mode = ShmDoorbellMode::kOnWaiter) noexcept {
    if (ZERORING_UNLIKELY(state_ == nullptr || read_only_)) return;
    const uint32_t cur = state_->seq.load(std::memory_order_relaxed);
    const uint32_t odd_seq = (cur + 1u) | 1u;
    state_->seq.store(odd_seq, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_release);
    detail::ShmWritePayloadAtomic(payload_, &value, static_cast<uint32_t>(sizeof(T)));
    if (ZERORING_UNLIKELY(state_->has_value.load(std::memory_order_relaxed) == 0u)) {
      state_->has_value.store(1u, std::memory_order_relaxed);
    }
    uint32_t even_seq = odd_seq + 1u;
    if (ZERORING_UNLIKELY(even_seq == 0u)) {
      even_seq = 2u;
    }
    state_->seq.store(even_seq, std::memory_order_release);
    state_->wake_bell.store(state_->wake_bell.load(std::memory_order_relaxed) + 1u, std::memory_order_release);
    detail::ShmSignalDoorbell(doorbell, mode, state_->wake_waiters);
  }

  // Dekker zero-spin waiter for a snapshot strictly newer than `last_seen_seq` (pass 0 before first read).
  template <typename WaitFn>
  bool wait_for_update(uint32_t last_seen_seq, WaitFn&& wait_fn) noexcept {
    if (ZERORING_UNLIKELY(state_ == nullptr)) return false;
    auto has_newer = [this, last_seen_seq]() noexcept -> bool {
      if (state_->has_value.load(std::memory_order_acquire) == 0u) return false;
      const uint32_t s = state_->seq.load(std::memory_order_acquire);
      return ((s & 1u) == 0u) && ((s >> 1u) != last_seen_seq);
    };
    return detail::ShmDekkerWait(
        state_->wake_bell, state_->wake_waiters, has_newer, [this]() noexcept { return is_closed(); },
        static_cast<WaitFn&&>(wait_fn), read_only_);
  }

  // Single-attempt non-blocking tear-free read (returns false if unwritten or writer active).
  ZERORING_NODISCARD bool try_read(T& out, uint32_t* out_seq = nullptr) const noexcept {
    if (ZERORING_UNLIKELY(state_ == nullptr)) return false;
    const uint32_t s1 = state_->seq.load(std::memory_order_acquire);
    if ((s1 & 1u) != 0u) return false;
    if (state_->has_value.load(std::memory_order_acquire) == 0u) return false;

    alignas(T) std::byte raw[sizeof(T)];
    detail::ShmReadPayloadAtomic(raw, payload_, static_cast<uint32_t>(sizeof(T)));
    std::atomic_thread_fence(std::memory_order_acquire);
    const uint32_t s2 = state_->seq.load(std::memory_order_acquire);
    if (s1 != s2) return false;
    std::memcpy(static_cast<void*>(&out), raw, sizeof(T));
    if (out_seq != nullptr) {
      *out_seq = s2 >> 1u;
    }
    return true;
  }

  // Retries until a consistent snapshot is observed (returns false only if never written).
  bool read(T& out, uint32_t* out_seq = nullptr, uint32_t max_retries = 1024u) const noexcept {
    if (ZERORING_UNLIKELY(state_ == nullptr)) return false;
    if (state_->has_value.load(std::memory_order_acquire) == 0u) return false;
    uint32_t spins = 0u;
    for (uint32_t attempt = 0u; attempt < max_retries; ++attempt) {
      if (try_read(out, out_seq)) return true;
      detail::SpinBackoffStep(spins);
    }
    return false;
  }

 private:
  ZERORING_TEST_HOOK_FRIEND

  static ShmLatestSlot attach_impl(void* mem, size_t bytes, bool read_only) noexcept {
    if (mem == nullptr || bytes < kTotalBytes || (reinterpret_cast<uintptr_t>(mem) & (kDataAlign - 1u)) != 0u) {
      return {};
    }
    auto* base = static_cast<std::byte*>(mem);
    detail::ShmHeaderSnapshot hs{};
    if (!detail::ShmReadReadyHeaderSnapshot(base, hs)) {
      return {};
    }
    if (hs.magic != detail::kShmMagic || hs.version != detail::kShmVersion ||
        hs.kind != static_cast<uint32_t>(ShmEngineKind::kLatestSlot) ||
        hs.line_bytes != static_cast<uint32_t>(LineBytes) || hs.elem_size != static_cast<uint32_t>(sizeof(T)) ||
        hs.elem_align != static_cast<uint32_t>(alignof(T)) || hs.capacity != 1u ||
        hs.data_offset != static_cast<uint32_t>(kDataOffset) || hs.aux_offset != 0u || hs.aux_count != 0u ||
        hs.total_bytes != static_cast<uint32_t>(kTotalBytes)) {
      return {};
    }
    auto* hdr = reinterpret_cast<detail::ShmHeader*>(base);
    auto* st = reinterpret_cast<StateBlock*>(base + kStateOffset);
    return ShmLatestSlot(base, hdr, st, base + kDataOffset, read_only);
  }

  ShmLatestSlot(std::byte* base, detail::ShmHeader* hdr, StateBlock* st, std::byte* payload,
                bool read_only = false) noexcept
      : base_(base), hdr_(hdr), state_(st), payload_(payload), read_only_(read_only) {}

  void reset_local() noexcept {
    base_ = nullptr;
    hdr_ = nullptr;
    state_ = nullptr;
    payload_ = nullptr;
    read_only_ = false;
  }

  std::byte* base_{nullptr};
  detail::ShmHeader* hdr_{nullptr};
  StateBlock* state_{nullptr};
  std::byte* payload_{nullptr};
  bool read_only_{false};
};

}  // namespace zeroring

#include "shm_frame_pool.h"
#include "shm_mpmc_slot_ring.h"
#include "shm_mpmc_var_ring.h"

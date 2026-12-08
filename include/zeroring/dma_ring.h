#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "core/config.h"

namespace zeroring {

// =============================================================================
// Pluggable Zero-Overhead DMA D-Cache Maintenance Policies
// =============================================================================
//
// Any custom policy type (e.g. BES `hal_cache_sync`/`hal_cache_invalidate`,
// vendor HAL, or host D-Cache simulator) only needs three static methods:
//   static void clean(void* addr, size_t bytes) noexcept;
//   static void invalidate(void* addr, size_t bytes) noexcept;
//   static void clean_invalidate(void* addr, size_t bytes) noexcept;

struct NoOpCacheOps {
  static void clean(void*, size_t) noexcept {}
  static void invalidate(void*, size_t) noexcept {}
  static void clean_invalidate(void*, size_t) noexcept {}
};

struct CmsisDCacheOps {
  static void clean(void* addr, size_t bytes) noexcept {
#if defined(__DCACHE_PRESENT) && (__DCACHE_PRESENT == 1U)
    SCB_CleanDCache_by_Addr(static_cast<uint32_t*>(addr), static_cast<int32_t>(bytes));
#else
    (void)addr;
    (void)bytes;
#endif
  }

  static void invalidate(void* addr, size_t bytes) noexcept {
#if defined(__DCACHE_PRESENT) && (__DCACHE_PRESENT == 1U)
    SCB_InvalidateDCache_by_Addr(static_cast<uint32_t*>(addr), static_cast<int32_t>(bytes));
#else
    (void)addr;
    (void)bytes;
#endif
  }

  static void clean_invalidate(void* addr, size_t bytes) noexcept {
#if defined(__DCACHE_PRESENT) && (__DCACHE_PRESENT == 1U)
    SCB_CleanInvalidateDCache_by_Addr(static_cast<uint32_t*>(addr), static_cast<int32_t>(bytes));
#else
    (void)addr;
    (void)bytes;
#endif
  }
};

// =============================================================================
// StaticDmaArena<FrameT, Capacity, DmaLineBytes>
// =============================================================================
// Compile-time D-Cache-line-aligned DMA frame buffer arena (zero heap).
// Guarantees start address, end address, and every individual frame stride are
// multiples of `DmaLineBytes` so adjacent frames never share a D-Cache line.
template <typename FrameT, size_t Capacity, size_t DmaLineBytes = kDmaCacheLineSize>
class StaticDmaArena {
 public:
  static_assert(std::is_trivially_copyable_v<FrameT>, "DMA frame type must be trivially copyable");
  static_assert(Capacity >= 2u && ((Capacity & (Capacity - 1u)) == 0u),
                "StaticDmaArena Capacity must be a power of two >= 2");
  static_assert(DmaLineBytes >= 4u && ((DmaLineBytes & (DmaLineBytes - 1u)) == 0u),
                "DmaLineBytes must be a power of two >= 4");
  static_assert(sizeof(FrameT) >= DmaLineBytes && (sizeof(FrameT) % DmaLineBytes) == 0u,
                "sizeof(FrameT) must be a positive multiple of DmaLineBytes to prevent D-Cache line sharing");

  static constexpr size_t kStorageAlign = (DmaLineBytes > alignof(FrameT)) ? DmaLineBytes : alignof(FrameT);
  static constexpr size_t kCapacity = Capacity;
  static constexpr size_t kDmaLineBytes = DmaLineBytes;
  static constexpr size_t kTotalBytes = Capacity * sizeof(FrameT);

  FrameT* data() noexcept { return frames_; }
  const FrameT* data() const noexcept { return frames_; }
  static constexpr size_t capacity() noexcept { return Capacity; }
  static constexpr size_t total_bytes() noexcept { return kTotalBytes; }

 private:
  alignas(kStorageAlign) FrameT frames_[Capacity]{};
};

// =============================================================================
// DmaSpscRing<FrameT, CacheOps, DmaLineBytes>
// =============================================================================
// Lock-free 32-bit SPSC ring tailored for Write-Back D-Cache DMA engines
// (Cortex-M7 / M55 / M85 / SoC DMA peripherals).
//
// Cache maintenance contract enforced automatically by RAII leases:
//   RX DMA (Peripheral -> CPU):
//     1. `try_acquire_rx_dma()` -> `CacheOps::clean_invalidate(slot, sizeof(FrameT))`
//        Prevents dirty CPU cache lines from lazily evicting over incoming DMA bytes.
//     2. `RxDmaLease::commit()` (ISR-safe) -> release-publishes `head_`.
//     3. `try_read_rx()` -> `CacheOps::invalidate(slot, sizeof(FrameT))`
//        Discards any speculatively prefetched pre-DMA cache lines before CPU reads.
//     4. `RxCpuLease::release()` -> release-publishes `tail_`.
//
//   TX DMA (CPU -> Peripheral):
//     1. `try_reserve_tx()` -> returns writable CPU slot.
//     2. `TxCpuLease::commit()` -> `CacheOps::clean(slot, sizeof(FrameT))` BEFORE
//        release-publishing `head_`, ensuring DMA reads freshly written RAM.
//     3. `try_acquire_tx_dma()` (ISR-safe) -> returns DMA-ready buffer pointer.
//     4. `TxDmaLease::release()` (ISR-safe) -> release-publishes `tail_`.
template <typename FrameT, typename CacheOps = NoOpCacheOps, size_t DmaLineBytes = kDmaCacheLineSize>
class alignas(DmaLineBytes) DmaSpscRing {
 public:
  static_assert(std::is_trivially_copyable_v<FrameT>, "DmaSpscRing requires trivially copyable FrameT");
  static_assert(DmaLineBytes >= 4u && ((DmaLineBytes & (DmaLineBytes - 1u)) == 0u),
                "DmaLineBytes must be a power of two >= 4");
  static_assert(sizeof(FrameT) >= DmaLineBytes && (sizeof(FrameT) % DmaLineBytes) == 0u,
                "sizeof(FrameT) must be a positive multiple of DmaLineBytes to prevent D-Cache line sharing");

  static constexpr size_t kDmaLineBytes = DmaLineBytes;

  DmaSpscRing() noexcept = default;

  DmaSpscRing(FrameT* frames, size_t capacity) noexcept { (void)attach(frames, capacity); }

  DmaSpscRing(const DmaSpscRing&) = delete;
  DmaSpscRing& operator=(const DmaSpscRing&) = delete;

  ZERORING_NODISCARD bool attach(FrameT* frames, size_t capacity) noexcept {
    frames_ = nullptr;
    capacity_ = 0u;
    mask_ = 0u;
    head_.store(0u, std::memory_order_relaxed);
    tail_.store(0u, std::memory_order_relaxed);
    closed_.store(false, std::memory_order_relaxed);
    prod_active_.store(false, std::memory_order_relaxed);
    cons_active_.store(false, std::memory_order_relaxed);

    if (frames == nullptr || capacity < 2u || (capacity & (capacity - 1u)) != 0u || capacity > 0x40000000u) {
      return false;
    }
    if ((reinterpret_cast<uintptr_t>(frames) & (DmaLineBytes - 1u)) != 0u) {
      return false;
    }
    frames_ = frames;
    capacity_ = static_cast<uint32_t>(capacity);
    mask_ = capacity_ - 1u;
    return true;
  }

  bool valid() const noexcept { return frames_ != nullptr && capacity_ >= 2u; }
  explicit operator bool() const noexcept { return valid(); }

  uint32_t capacity() const noexcept { return capacity_; }
  const FrameT* frames_base() const noexcept { return frames_; }
  const void* control_address() const noexcept { return static_cast<const void*>(&head_); }

  uint32_t size_approx() const noexcept {
    if (!valid()) return 0u;
    const uint32_t t = tail_.load(std::memory_order_acquire);
    const uint32_t h = head_.load(std::memory_order_acquire);
    const uint32_t diff = h - t;
    return (diff > capacity_) ? capacity_ : diff;
  }

  bool empty() const noexcept { return size_approx() == 0u; }
  bool full() const noexcept { return valid() && size_approx() >= capacity_; }

  void close() noexcept { closed_.store(true, std::memory_order_release); }
  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }

  // ---------------------------------------------------------------------------
  // RX DMA Leases (Peripheral DMA -> CPU)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD RxDmaLease {
   public:
    RxDmaLease() noexcept = default;
    RxDmaLease(const RxDmaLease&) = delete;
    RxDmaLease& operator=(const RxDmaLease&) = delete;

    RxDmaLease(RxDmaLease&& other) noexcept : ring_(other.ring_), slot_(other.slot_), next_head_(other.next_head_) {
      other.ring_ = nullptr;
      other.slot_ = nullptr;
    }

    RxDmaLease& operator=(RxDmaLease&& other) noexcept {
      if (this != &other) {
        cancel();
        ring_ = other.ring_;
        slot_ = other.slot_;
        next_head_ = other.next_head_;
        other.ring_ = nullptr;
        other.slot_ = nullptr;
      }
      return *this;
    }

    ~RxDmaLease() noexcept { cancel(); }

    bool valid() const noexcept { return ring_ != nullptr && slot_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    FrameT* data() noexcept { return slot_; }
    void* raw_ptr() noexcept { return static_cast<void*>(slot_); }
    static constexpr size_t byte_size() noexcept { return sizeof(FrameT); }

    // ISR-safe: commits the completed RX DMA transfer to the CPU consumer.
    void commit() noexcept {
      if (!valid()) return;
      DmaSpscRing* r = ring_;
      const uint32_t nh = next_head_;
      ring_ = nullptr;
      slot_ = nullptr;
      r->head_.store(nh, std::memory_order_release);
      r->prod_active_.store(false, std::memory_order_release);
    }

    void cancel() noexcept {
      if (ring_ != nullptr) {
        ring_->prod_active_.store(false, std::memory_order_release);
      }
      ring_ = nullptr;
      slot_ = nullptr;
    }

   private:
    friend class DmaSpscRing;
    RxDmaLease(DmaSpscRing* ring, FrameT* slot, uint32_t next_head) noexcept
        : ring_(ring), slot_(slot), next_head_(next_head) {}

    DmaSpscRing* ring_{nullptr};
    FrameT* slot_{nullptr};
    uint32_t next_head_{0u};
  };

  class ZERORING_NODISCARD RxCpuLease {
   public:
    RxCpuLease() noexcept = default;
    RxCpuLease(const RxCpuLease&) = delete;
    RxCpuLease& operator=(const RxCpuLease&) = delete;

    RxCpuLease(RxCpuLease&& other) noexcept : ring_(other.ring_), slot_(other.slot_), next_tail_(other.next_tail_) {
      other.ring_ = nullptr;
      other.slot_ = nullptr;
    }

    RxCpuLease& operator=(RxCpuLease&& other) noexcept {
      if (this != &other) {
        release();
        ring_ = other.ring_;
        slot_ = other.slot_;
        next_tail_ = other.next_tail_;
        other.ring_ = nullptr;
        other.slot_ = nullptr;
      }
      return *this;
    }

    ~RxCpuLease() noexcept { release(); }

    bool valid() const noexcept { return ring_ != nullptr && slot_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    const FrameT* data() const noexcept { return slot_; }
    FrameT* mutable_data() noexcept { return slot_; }
    const FrameT& operator*() const noexcept { return *slot_; }
    const FrameT* operator->() const noexcept { return slot_; }
    static constexpr size_t byte_size() noexcept { return sizeof(FrameT); }

    void release() noexcept {
      if (!valid()) return;
      DmaSpscRing* r = ring_;
      const uint32_t nt = next_tail_;
      ring_ = nullptr;
      slot_ = nullptr;
      r->tail_.store(nt, std::memory_order_release);
      r->cons_active_.store(false, std::memory_order_release);
    }

   private:
    friend class DmaSpscRing;
    RxCpuLease(DmaSpscRing* ring, FrameT* slot, uint32_t next_tail) noexcept
        : ring_(ring), slot_(slot), next_tail_(next_tail) {}

    DmaSpscRing* ring_{nullptr};
    FrameT* slot_{nullptr};
    uint32_t next_tail_{0u};
  };

  // Prepares next free slot for RX DMA: issues `clean_invalidate` BEFORE DMA writes.
  // Enforces single-in-flight producer lease (returns empty lease if another is active).
  RxDmaLease try_acquire_rx_dma() noexcept {
    if (!valid() || closed_.load(std::memory_order_acquire)) return {};
    bool expected = false;
    if (!prod_active_.compare_exchange_strong(expected, true, std::memory_order_acq_rel, std::memory_order_acquire)) {
      return {};
    }
    if (closed_.load(std::memory_order_acquire)) {
      prod_active_.store(false, std::memory_order_release);
      return {};
    }
    const uint32_t h = head_.load(std::memory_order_relaxed);
    const uint32_t t = tail_.load(std::memory_order_acquire);
    if (static_cast<uint32_t>(h - t) >= capacity_) {
      prod_active_.store(false, std::memory_order_release);
      return {};
    }
    FrameT* slot = &frames_[h & mask_];
    CacheOps::clean_invalidate(static_cast<void*>(slot), sizeof(FrameT));
    return RxDmaLease(this, slot, h + 1u);
  }

  // Claims next completed RX frame for CPU: issues `invalidate` AFTER DMA commit, BEFORE CPU reads.
  // Enforces single-in-flight consumer lease (returns empty lease if another is active).
  RxCpuLease try_read_rx() noexcept {
    if (!valid()) return {};
    bool expected = false;
    if (!cons_active_.compare_exchange_strong(expected, true, std::memory_order_acq_rel, std::memory_order_acquire)) {
      return {};
    }
    const uint32_t t = tail_.load(std::memory_order_relaxed);
    const uint32_t h = head_.load(std::memory_order_acquire);
    if (h == t) {
      cons_active_.store(false, std::memory_order_release);
      return {};
    }
    FrameT* slot = &frames_[t & mask_];
    CacheOps::invalidate(static_cast<void*>(slot), sizeof(FrameT));
    return RxCpuLease(this, slot, t + 1u);
  }

  // ---------------------------------------------------------------------------
  // TX DMA Leases (CPU -> Peripheral DMA)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD TxCpuLease {
   public:
    TxCpuLease() noexcept = default;
    TxCpuLease(const TxCpuLease&) = delete;
    TxCpuLease& operator=(const TxCpuLease&) = delete;

    TxCpuLease(TxCpuLease&& other) noexcept : ring_(other.ring_), slot_(other.slot_), next_head_(other.next_head_) {
      other.ring_ = nullptr;
      other.slot_ = nullptr;
    }

    TxCpuLease& operator=(TxCpuLease&& other) noexcept {
      if (this != &other) {
        cancel();
        ring_ = other.ring_;
        slot_ = other.slot_;
        next_head_ = other.next_head_;
        other.ring_ = nullptr;
        other.slot_ = nullptr;
      }
      return *this;
    }

    ~TxCpuLease() noexcept { cancel(); }

    bool valid() const noexcept { return ring_ != nullptr && slot_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    FrameT* data() noexcept { return slot_; }
    FrameT& operator*() noexcept { return *slot_; }
    FrameT* operator->() noexcept { return slot_; }
    static constexpr size_t byte_size() noexcept { return sizeof(FrameT); }

    // Flushes dirty CPU D-Cache lines to RAM (`clean`) BEFORE publishing to TX DMA.
    void commit() noexcept {
      if (!valid()) return;
      DmaSpscRing* r = ring_;
      FrameT* s = slot_;
      const uint32_t nh = next_head_;
      ring_ = nullptr;
      slot_ = nullptr;
      CacheOps::clean(static_cast<void*>(s), sizeof(FrameT));
      r->head_.store(nh, std::memory_order_release);
      r->prod_active_.store(false, std::memory_order_release);
    }

    void cancel() noexcept {
      if (ring_ != nullptr) {
        ring_->prod_active_.store(false, std::memory_order_release);
      }
      ring_ = nullptr;
      slot_ = nullptr;
    }

   private:
    friend class DmaSpscRing;
    TxCpuLease(DmaSpscRing* ring, FrameT* slot, uint32_t next_head) noexcept
        : ring_(ring), slot_(slot), next_head_(next_head) {}

    DmaSpscRing* ring_{nullptr};
    FrameT* slot_{nullptr};
    uint32_t next_head_{0u};
  };

  class ZERORING_NODISCARD TxDmaLease {
   public:
    TxDmaLease() noexcept = default;
    TxDmaLease(const TxDmaLease&) = delete;
    TxDmaLease& operator=(const TxDmaLease&) = delete;

    TxDmaLease(TxDmaLease&& other) noexcept : ring_(other.ring_), slot_(other.slot_), next_tail_(other.next_tail_) {
      other.ring_ = nullptr;
      other.slot_ = nullptr;
    }

    TxDmaLease& operator=(TxDmaLease&& other) noexcept {
      if (this != &other) {
        release();
        ring_ = other.ring_;
        slot_ = other.slot_;
        next_tail_ = other.next_tail_;
        other.ring_ = nullptr;
        other.slot_ = nullptr;
      }
      return *this;
    }

    ~TxDmaLease() noexcept { release(); }

    bool valid() const noexcept { return ring_ != nullptr && slot_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    const FrameT* data() const noexcept { return slot_; }
    const void* raw_ptr() const noexcept { return static_cast<const void*>(slot_); }
    static constexpr size_t byte_size() noexcept { return sizeof(FrameT); }

    // ISR-safe: releases the slot after TX DMA finishes transmitting from RAM.
    void release() noexcept {
      if (!valid()) return;
      DmaSpscRing* r = ring_;
      const uint32_t nt = next_tail_;
      ring_ = nullptr;
      slot_ = nullptr;
      r->tail_.store(nt, std::memory_order_release);
      r->cons_active_.store(false, std::memory_order_release);
    }

   private:
    friend class DmaSpscRing;
    TxDmaLease(DmaSpscRing* ring, FrameT* slot, uint32_t next_tail) noexcept
        : ring_(ring), slot_(slot), next_tail_(next_tail) {}

    DmaSpscRing* ring_{nullptr};
    FrameT* slot_{nullptr};
    uint32_t next_tail_{0u};
  };

  // Reserves next free slot for CPU to write TX frame payload (single-in-flight).
  TxCpuLease try_reserve_tx() noexcept {
    if (!valid() || closed_.load(std::memory_order_acquire)) return {};
    bool expected = false;
    if (!prod_active_.compare_exchange_strong(expected, true, std::memory_order_acq_rel, std::memory_order_acquire)) {
      return {};
    }
    if (closed_.load(std::memory_order_acquire)) {
      prod_active_.store(false, std::memory_order_release);
      return {};
    }
    const uint32_t h = head_.load(std::memory_order_relaxed);
    const uint32_t t = tail_.load(std::memory_order_acquire);
    if (static_cast<uint32_t>(h - t) >= capacity_) {
      prod_active_.store(false, std::memory_order_release);
      return {};
    }
    return TxCpuLease(this, &frames_[h & mask_], h + 1u);
  }

  // ISR-safe: obtains next cleaned TX frame for peripheral DMA transmission (single-in-flight).
  TxDmaLease try_acquire_tx_dma() noexcept {
    if (!valid()) return {};
    bool expected = false;
    if (!cons_active_.compare_exchange_strong(expected, true, std::memory_order_acq_rel, std::memory_order_acquire)) {
      return {};
    }
    const uint32_t t = tail_.load(std::memory_order_relaxed);
    const uint32_t h = head_.load(std::memory_order_acquire);
    if (h == t) {
      cons_active_.store(false, std::memory_order_release);
      return {};
    }
    return TxDmaLease(this, &frames_[t & mask_], t + 1u);
  }

 private:
  ZERORING_TEST_HOOK_FRIEND
  // Control fields sit on their own DmaLineBytes-aligned block, isolated from the DMA frame arena.
  std::atomic<uint32_t> head_{0u};
  std::atomic<uint32_t> tail_{0u};
  std::atomic<bool> closed_{false};
  std::atomic<bool> prod_active_{false};
  std::atomic<bool> cons_active_{false};
  FrameT* frames_{nullptr};
  uint32_t capacity_{0u};
  uint32_t mask_{0u};
};

// =============================================================================
// StaticDmaSpscRing<FrameT, Capacity, CacheOps, DmaLineBytes>
// =============================================================================
// Zero-heap self-contained static SRAM DMA ring with strict D-Cache line isolation
// between the DMA frame buffer and the ring control block.
template <typename FrameT, size_t Capacity, typename CacheOps = NoOpCacheOps, size_t DmaLineBytes = kDmaCacheLineSize>
class StaticDmaSpscRing {
 public:
  using Arena = StaticDmaArena<FrameT, Capacity, DmaLineBytes>;
  using Ring = DmaSpscRing<FrameT, CacheOps, DmaLineBytes>;

  StaticDmaSpscRing() noexcept : ring_(arena_.data(), Capacity) {}

  StaticDmaSpscRing(const StaticDmaSpscRing&) = delete;
  StaticDmaSpscRing& operator=(const StaticDmaSpscRing&) = delete;

  Ring& ring() noexcept { return ring_; }
  const Ring& ring() const noexcept { return ring_; }
  Ring* operator->() noexcept { return &ring_; }
  const Ring* operator->() const noexcept { return &ring_; }
  Ring& operator*() noexcept { return ring_; }
  const Ring& operator*() const noexcept { return ring_; }

  Arena& arena() noexcept { return arena_; }
  const Arena& arena() const noexcept { return arena_; }

 private:
  alignas(Arena::kStorageAlign) Arena arena_{};
  alignas(DmaLineBytes) Ring ring_;
};

}  // namespace zeroring

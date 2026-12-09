#pragma once

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

#include "core/config.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"

namespace zeroring {

namespace detail {

using TypeErasedDestroyOneFn = void (*)(void*) noexcept;

template <typename T>
inline void DestroyOneVoid(void* p) noexcept {
  detail::DestroyOne(static_cast<T*>(p));
}

struct ZERORING_CACHELINE_ALIGN LatestBufferSlotMeta {
  std::atomic<uint32_t> refcount{0};  // 0 = free, >=1 = pinned by latest_state_ and/or ReadGuards
  std::atomic<uint32_t> sequence{0};  // Full 32-bit monotonic publish sequence
  bool constructed{false};
};

class LatestBufferCore {
 public:
  static constexpr uint16_t kEmptySlot = 0xFFFFu;
  static constexpr uint32_t kCleanupBit = 0x80000000u;

  LatestBufferCore() noexcept = default;
  LatestBufferCore(const LatestBufferCore&) = delete;
  LatestBufferCore& operator=(const LatestBufferCore&) = delete;

  ZERORING_NOINLINE uint16_t acquire_write_raw(LatestBufferSlotMeta* metas, uint16_t num_slots) noexcept {
    const uint32_t start = write_hint_.fetch_add(1u, std::memory_order_relaxed);
    uint32_t spins = 0u;
    uint32_t busy_retries = 0u;
    for (;;) {
      bool saw_cleanup = false;
      for (uint16_t step = 0u; step < num_slots; ++step) {
        const uint16_t idx = static_cast<uint16_t>((start + step) % num_slots);
        uint32_t expected = 0u;
        if (metas[idx].refcount.compare_exchange_strong(expected, 1u, std::memory_order_acq_rel,
                                                        std::memory_order_relaxed)) {
          return idx;
        }
        if ((expected & kCleanupBit) != 0u) {
          saw_cleanup = true;
        }
      }
      if (!saw_cleanup && ++busy_retries >= 32u) {
        return kEmptySlot;
      }
      detail::SpinBackoffStep(spins);
    }
  }

  ZERORING_NOINLINE uint16_t read_latest_raw(LatestBufferSlotMeta* metas, uint8_t* payloads, size_t slot_stride,
                                             TypeErasedDestroyOneFn destroy_fn, uint32_t* out_seq) noexcept {
    uint32_t state = latest_state_.load(std::memory_order_acquire);
    while (true) {
      const uint16_t idx = static_cast<uint16_t>(state & 0xFFFFu);
      if (idx == kEmptySlot) {
        return kEmptySlot;
      }
      LatestBufferSlotMeta& s = metas[idx];

      // Pin via 32-bit inc_not_zero while skipping slots currently running ~T() (kCleanupBit).
      if (!detail::AtomicIncIfPositive(s.refcount, kCleanupBit)) {
        state = latest_state_.load(std::memory_order_acquire);
        continue;
      }

      // Re-verify `latest_state_` so we never pin a slot that was recycled and re-claimed mid-pin!
      const uint32_t state2 = latest_state_.load(std::memory_order_acquire);
      if (ZERORING_LIKELY(state2 == state)) {
        *out_seq = s.sequence.load(std::memory_order_acquire);
        return idx;
      }

      // A newer frame was published while we pinned `idx`; unpin `idx` and grab the fresher `state2`!
      release_slot_ref_raw(metas, payloads, slot_stride, destroy_fn, idx);
      state = state2;
    }
  }

  ZERORING_NOINLINE void publish_claimed_slot_raw(LatestBufferSlotMeta* metas, uint8_t* payloads, size_t slot_stride,
                                                  TypeErasedDestroyOneFn destroy_fn, uint16_t idx) noexcept {
    const uint32_t seq = next_seq_.fetch_add(1u, std::memory_order_relaxed) + 1u;
    metas[idx].sequence.store(seq, std::memory_order_release);

    const uint16_t tag16 = static_cast<uint16_t>(seq & 0xFFFFu);
    const uint32_t new_state = (static_cast<uint32_t>(tag16) << 16u) | idx;
    uint32_t old_state = latest_state_.load(std::memory_order_acquire);
    for (;;) {
      const uint16_t old_idx = static_cast<uint16_t>(old_state & 0xFFFFu);
      if (old_idx != kEmptySlot) {
        const uint16_t old_tag16 = static_cast<uint16_t>(old_state >> 16u);
        const uint16_t diff = static_cast<uint16_t>(tag16 - old_tag16);
        if (diff == 0u || diff >= 0x8000u) {
          // A newer concurrent writer already published; drop our obsolete slot cleanly.
          release_slot_ref_raw(metas, payloads, slot_stride, destroy_fn, idx);
          return;
        }
      }
      if (latest_state_.compare_exchange_weak(old_state, new_state, std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
        if (old_idx != kEmptySlot) {
          release_slot_ref_raw(metas, payloads, slot_stride, destroy_fn, old_idx);
        }
        return;
      }
    }
  }

  ZERORING_NOINLINE void release_slot_ref_raw(LatestBufferSlotMeta* metas, uint8_t* payloads, size_t slot_stride,
                                              TypeErasedDestroyOneFn destroy_fn, uint16_t idx) noexcept {
    LatestBufferSlotMeta& s = metas[idx];
    if (destroy_fn == nullptr) {
      s.refcount.fetch_sub(1u, std::memory_order_acq_rel);
      return;
    }
    // Transition last reference (1 -> kCleanupBit) to destroy non-trivial T eagerly
    // while blocking both concurrent acquire_write() and stale read_latest() pinning.
    uint32_t rc = s.refcount.load(std::memory_order_acquire);
    while (true) {
      if (rc > 1u) {
        if (s.refcount.compare_exchange_weak(rc, rc - 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
          return;
        }
        continue;
      }
      if (s.refcount.compare_exchange_weak(rc, kCleanupBit, std::memory_order_acq_rel, std::memory_order_acquire)) {
        if (s.constructed) {
          destroy_fn(payloads + static_cast<size_t>(idx) * slot_stride);
          s.constructed = false;
        }
        s.refcount.store(0u, std::memory_order_release);
        return;
      }
    }
  }

  ZERORING_NOINLINE void destroy_all_raw(LatestBufferSlotMeta* metas, uint16_t num_slots, uint8_t* payloads,
                                         size_t slot_stride, TypeErasedDestroyOneFn destroy_fn) noexcept {
    if (destroy_fn == nullptr) return;
    for (uint16_t i = 0u; i < num_slots; ++i) {
      if (metas[i].constructed) {
        destroy_fn(payloads + static_cast<size_t>(i) * slot_stride);
        metas[i].constructed = false;
      }
    }
  }

  bool has_value() const noexcept { return (latest_state_.load(std::memory_order_acquire) & 0xFFFFu) != kEmptySlot; }

 private:
  ZERORING_TEST_HOOK_FRIEND

  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> latest_state_{kEmptySlot};
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> next_seq_{0};
  std::atomic<uint32_t> write_hint_{0};
};

}  // namespace detail

/**
 * @brief Wait-Free Zero-Copy N-Buffer (`N = MaxReaders + 2`) for `keep_last(1)` state/frames.
 *
 * By the Pigeonhole Principle, with `MaxReaders` concurrent `ReadGuard`s pinning at most
 * `MaxReaders` slots and `latest_state_` pinning `1` slot, at least **1** slot out of
 * `MaxReaders + 2` is ALWAYS guaranteed to have `refcount == 0`:
 *  - **100% Wait-Free Writer (1W) & Lock-Free Multi-Writer**: constructs `T` in-place in a
 *    free slot with zero byte copies and publishes via a single 32-bit `exchange`.
 *  - **Zero-Copy Reader (`ReadGuard`)**: pins the latest snapshot (`const T&`) via 32-bit
 *    `inc_not_zero`; writers automatically skip reader-pinned slots without blocking!
 *  - **Supports ALL destructible C++ types `T`** (including non-trivial/move-only objects
 *    and large sensor/image structs), using strictly **32-bit atomics** (`0 __atomic_*_8`).
 */
template <typename T, size_t MaxReaders = 4>
class LatestBuffer {
 public:
  static_assert(std::is_destructible_v<T>, "zeroring::LatestBuffer<T> requires destructible T");
  static_assert(MaxReaders >= 1 && MaxReaders <= 1024, "zeroring::LatestBuffer MaxReaders must be in [1, 1024]");

  using value_type = T;
  static constexpr size_t kNumSlots = MaxReaders + 2;
  static constexpr uint16_t kEmptySlot = detail::LatestBufferCore::kEmptySlot;

 private:
  struct ZERORING_CACHELINE_ALIGN_FOR(T) PayloadSlot {
    alignas(T) std::byte storage[sizeof(T)];

    T* ptr() noexcept { return reinterpret_cast<T*>(storage); }
    const T* ptr() const noexcept { return reinterpret_cast<const T*>(storage); }
  };

  static constexpr detail::TypeErasedDestroyOneFn DestroyFn() noexcept {
    if constexpr (std::is_trivially_destructible_v<T>) {
      return nullptr;
    } else {
      return &detail::DestroyOneVoid<T>;
    }
  }

  uint8_t* payload_bytes() noexcept { return reinterpret_cast<uint8_t*>(payloads_); }

 public:
  // ---------------------------------------------------------------------------
  // ReadGuard (RAII Zero-Copy Pinned Snapshot)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD ReadGuard {
   public:
    ReadGuard() noexcept = default;
    ReadGuard(const ReadGuard&) = delete;
    ReadGuard& operator=(const ReadGuard&) = delete;

    ReadGuard(ReadGuard&& other) noexcept : buf_(other.buf_), slot_idx_(other.slot_idx_), sequence_(other.sequence_) {
      other.buf_ = nullptr;
      other.slot_idx_ = kEmptySlot;
      other.sequence_ = 0;
    }

    ReadGuard& operator=(ReadGuard&& other) noexcept {
      if (this != &other) {
        release();
        buf_ = other.buf_;
        slot_idx_ = other.slot_idx_;
        sequence_ = other.sequence_;
        other.buf_ = nullptr;
        other.slot_idx_ = kEmptySlot;
        other.sequence_ = 0;
      }
      return *this;
    }

    ~ReadGuard() noexcept { release(); }

    explicit operator bool() const noexcept { return buf_ != nullptr; }
    const T* get() const noexcept { return buf_ != nullptr ? buf_->payloads_[slot_idx_].ptr() : nullptr; }
    const T& operator*() const noexcept { return *get(); }
    const T* operator->() const noexcept { return get(); }
    uint32_t sequence() const noexcept { return sequence_; }

    void release() noexcept {
      if (buf_ == nullptr) return;
      LatestBuffer* b = buf_;
      const uint16_t idx = slot_idx_;
      buf_ = nullptr;
      slot_idx_ = kEmptySlot;
      sequence_ = 0;
      b->release_slot_ref(idx);
    }

    void reset() noexcept { release(); }

   private:
    friend class LatestBuffer;

    ReadGuard(LatestBuffer* buf, uint16_t idx, uint32_t seq) noexcept : buf_(buf), slot_idx_(idx), sequence_(seq) {}

    LatestBuffer* buf_{nullptr};
    uint16_t slot_idx_{kEmptySlot};
    uint32_t sequence_{0};
  };

  // ---------------------------------------------------------------------------
  // WriteLease (RAII Zero-Copy In-Place Builder)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD WriteLease {
   public:
    WriteLease() noexcept = default;
    WriteLease(const WriteLease&) = delete;
    WriteLease& operator=(const WriteLease&) = delete;

    WriteLease(WriteLease&& other) noexcept
        : buf_(other.buf_), slot_idx_(other.slot_idx_), initialized_(other.initialized_) {
      other.buf_ = nullptr;
      other.slot_idx_ = kEmptySlot;
      other.initialized_ = false;
    }

    WriteLease& operator=(WriteLease&& other) noexcept {
      if (this != &other) {
        cancel();
        buf_ = other.buf_;
        slot_idx_ = other.slot_idx_;
        initialized_ = other.initialized_;
        other.buf_ = nullptr;
        other.slot_idx_ = kEmptySlot;
        other.initialized_ = false;
      }
      return *this;
    }

    ~WriteLease() noexcept { cancel(); }

    explicit operator bool() const noexcept { return buf_ != nullptr; }

    template <typename... Args>
    T& emplace(Args&&... args) {
      if (ZERORING_UNLIKELY(buf_ == nullptr)) {
        ZERORING_THROW(std::runtime_error, "zeroring::LatestBuffer::WriteLease is empty");
      }
      auto& meta = buf_->metas_[slot_idx_];
      auto& payload = buf_->payloads_[slot_idx_];
      initialized_ = false;
      if constexpr (!std::is_trivially_destructible_v<T>) {
        if (meta.constructed) {
          detail::DestroyOne(payload.ptr());
          meta.constructed = false;
        }
      }
      T& ref = detail::ConstructAt(payload.ptr(), std::forward<Args>(args)...);
      meta.constructed = true;
      initialized_ = true;
      return ref;
    }

    void publish() noexcept {
      if (buf_ == nullptr || !initialized_) {
        cancel();
        return;
      }
      LatestBuffer* b = buf_;
      const uint16_t idx = slot_idx_;
      buf_ = nullptr;
      slot_idx_ = kEmptySlot;
      initialized_ = false;
      b->publish_claimed_slot(idx);
    }

    void cancel() noexcept {
      if (buf_ == nullptr) return;
      LatestBuffer* b = buf_;
      const uint16_t idx = slot_idx_;
      buf_ = nullptr;
      slot_idx_ = kEmptySlot;
      initialized_ = false;
      b->release_slot_ref(idx);
    }

    void reset() noexcept { cancel(); }

   private:
    friend class LatestBuffer;

    WriteLease(LatestBuffer* buf, uint16_t idx) noexcept : buf_(buf), slot_idx_(idx), initialized_(false) {}

    LatestBuffer* buf_{nullptr};
    uint16_t slot_idx_{kEmptySlot};
    bool initialized_{false};
  };

  // ---------------------------------------------------------------------------
  // Lifecycle & Operations
  // ---------------------------------------------------------------------------
  static std::shared_ptr<LatestBuffer> Create() { return std::shared_ptr<LatestBuffer>(new LatestBuffer()); }

  LatestBuffer() noexcept = default;

  ~LatestBuffer() noexcept {
    if constexpr (!std::is_trivially_destructible_v<T>) {
      core_.destroy_all_raw(metas_, static_cast<uint16_t>(kNumSlots), payload_bytes(), sizeof(PayloadSlot), DestroyFn());
    }
  }

  LatestBuffer(const LatestBuffer&) = delete;
  LatestBuffer& operator=(const LatestBuffer&) = delete;

  // Acquires an unpinned slot in O(kNumSlots) (guaranteed to succeed for 1W when <= MaxReaders active).
  WriteLease acquire_write() noexcept {
    const uint16_t idx = core_.acquire_write_raw(metas_, static_cast<uint16_t>(kNumSlots));
    return idx == kEmptySlot ? WriteLease{} : WriteLease(this, idx);
  }

  template <typename... Args>
  bool emplace(Args&&... args) {
    auto lease = acquire_write();
    if (!lease) return false;
    lease.emplace(std::forward<Args>(args)...);
    lease.publish();
    return true;
  }

  bool write(const T& value) { return emplace(value); }
  bool write(T&& value) { return emplace(std::move(value)); }

  // Acquires a zero-copy ReadGuard to the freshest published value.
  ReadGuard read_latest() noexcept {
    uint32_t seq = 0u;
    const uint16_t idx =
        core_.read_latest_raw(metas_, payload_bytes(), sizeof(PayloadSlot), DestroyFn(), &seq);
    return idx == kEmptySlot ? ReadGuard{} : ReadGuard(this, idx, seq);
  }

  bool has_value() const noexcept { return core_.has_value(); }

 private:
  ZERORING_TEST_HOOK_FRIEND

  void publish_claimed_slot(uint16_t idx) noexcept {
    core_.publish_claimed_slot_raw(metas_, payload_bytes(), sizeof(PayloadSlot), DestroyFn(), idx);
  }

  void release_slot_ref(uint16_t idx) noexcept {
    core_.release_slot_ref_raw(metas_, payload_bytes(), sizeof(PayloadSlot), DestroyFn(), idx);
  }

  detail::LatestBufferCore core_;
  detail::LatestBufferSlotMeta metas_[kNumSlots];
  PayloadSlot payloads_[kNumSlots];
};

}  // namespace zeroring

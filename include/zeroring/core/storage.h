#pragma once

#include <stddef.h>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <new>

#include "config.h"
#include "math.h"
#include "types.h"
#if ZERORING_HAS_EXCEPTIONS
#include <stdexcept>
#endif
#include <type_traits>
#include <utility>

namespace zeroring {
namespace detail {

#if !ZERORING_HAS_PMR && !defined(ZERORING_RELACY_MODE) && !ZERORING_NO_HEAP
// Portable over-aligned heap allocation using standard C malloc/free (avoids C++17
// aligned operator new symbols that may be absent on minimal RTOS C++ runtimes).
inline std::byte* PortableAlignedAlloc(size_t bytes, size_t alignment) {
  const size_t align = alignment < alignof(void*) ? alignof(void*) : alignment;
  const size_t extra = align - 1 + sizeof(void*);
  if (bytes > (static_cast<size_t>(-1) - extra)) {
#if ZERORING_HAS_EXCEPTIONS
    throw std::bad_alloc();
#else
    assert(false && "zeroring::ArenaBuffer allocation overflow");
    std::abort();
#endif
  }
  void* raw = std::malloc(bytes + extra);
  if (raw == nullptr) {
#if ZERORING_HAS_EXCEPTIONS
    throw std::bad_alloc();
#else
    assert(false && "zeroring::ArenaBuffer out of memory");
    std::abort();
#endif
  }
  std::byte* aligned = core::AlignUpPtr(static_cast<std::byte*>(raw) + sizeof(void*), align);
  reinterpret_cast<void**>(aligned)[-1] = raw;
  return aligned;
}

inline void PortableAlignedFree(std::byte* ptr) noexcept {
  if (ptr != nullptr) {
    void* raw = reinterpret_cast<void**>(ptr)[-1];
    std::free(raw);
  }
}
#endif

// Portable aligned allocation/deallocation honoring ZERORING_NO_HEAP, Relacy, PMR, and bare-metal fallbacks.
inline void* AllocateAligned(MemoryResource* mr, size_t bytes, size_t alignment) {
  const size_t align = alignment < alignof(max_align_t) ? alignof(max_align_t) : alignment;
#if ZERORING_NO_HEAP
  (void)mr;
  (void)bytes;
  (void)align;
#if ZERORING_HAS_EXCEPTIONS
  throw std::bad_alloc();
#else
  assert(false && "zeroring heap allocation disabled by ZERORING_NO_HEAP (provide external_buffer or StaticRing)");
  std::abort();
#endif
#elif defined(ZERORING_RELACY_MODE)
  (void)mr;
  return ::operator new(bytes, std::align_val_t(align));
#elif ZERORING_HAS_PMR
  MemoryResource* res = (mr != nullptr) ? mr : DefaultMemoryResource();
  return res->allocate(bytes, align);
#else
  (void)mr;
  return PortableAlignedAlloc(bytes, align);
#endif
}

inline void DeallocateAligned(MemoryResource* mr, void* ptr, size_t bytes, size_t alignment) noexcept {
  if (ptr == nullptr) return;
#if ZERORING_NO_HEAP
  (void)mr;
  (void)bytes;
  (void)alignment;
#elif defined(ZERORING_RELACY_MODE)
  const size_t align = alignment < alignof(max_align_t) ? alignof(max_align_t) : alignment;
  (void)mr;
  (void)bytes;
  ::operator delete(ptr, std::align_val_t(align));
#elif ZERORING_HAS_PMR
  const size_t align = alignment < alignof(max_align_t) ? alignof(max_align_t) : alignment;
  MemoryResource* res = (mr != nullptr) ? mr : DefaultMemoryResource();
  if (res != nullptr) {
    res->deallocate(ptr, bytes, align);
  }
#else
  (void)mr;
  (void)bytes;
  (void)alignment;
  PortableAlignedFree(static_cast<std::byte*>(ptr));
#endif
}

// RAII wrapper for aligned raw memory:
//   - Non-owning external static buffer (zero heap allocation, ideal for MCUs)
//   - std::pmr::memory_resource when ZERORING_HAS_PMR == 1
//   - Aligned operator new/delete under ZERORING_RELACY_MODE
//   - Portable aligned malloc/free fallback when ZERORING_HAS_PMR == 0
class ArenaBuffer {
 public:
  ArenaBuffer() noexcept = default;

#if ZERORING_NO_HEAP && !defined(ZERORING_RELACY_MODE)
  ArenaBuffer(MemoryResource* /*mr*/, size_t bytes, size_t alignment, void* external_buf = nullptr,
              size_t external_bytes = 0) {
    if (bytes == 0u) {
      return;
    }
    const size_t eff_align = alignment < alignof(max_align_t) ? alignof(max_align_t) : alignment;
    if (external_buf != nullptr) {
      void* p = external_buf;
      size_t space = external_bytes;
      if (std::align(eff_align, bytes, p, space) == nullptr) {
        ZERORING_THROW(std::invalid_argument, "zeroring::ArenaBuffer external buffer too small or misaligned");
      }
      ptr_ = static_cast<std::byte*>(p);
      return;
    }
    (void)AllocateAligned(nullptr, bytes, eff_align);
  }

  ArenaBuffer(const ArenaBuffer&) = delete;
  ArenaBuffer& operator=(const ArenaBuffer&) = delete;

  ArenaBuffer(ArenaBuffer&& other) noexcept : ptr_(other.ptr_) { other.ptr_ = nullptr; }

  ArenaBuffer& operator=(ArenaBuffer&& other) noexcept {
    if (this != &other) {
      reset();
      ptr_ = other.ptr_;
      other.ptr_ = nullptr;
    }
    return *this;
  }

  ~ArenaBuffer() noexcept { reset(); }

  void reset() noexcept { ptr_ = nullptr; }
  std::byte* data() noexcept { return ptr_; }
  const std::byte* data() const noexcept { return ptr_; }
  size_t bytes() const noexcept { return 0u; }
  size_t alignment() const noexcept { return alignof(max_align_t); }
  MemoryResource* resource() const noexcept { return nullptr; }
  bool owns_memory() const noexcept { return false; }

 private:
  std::byte* ptr_{nullptr};

#elif !ZERORING_HAS_PMR && !defined(ZERORING_RELACY_MODE)
  ArenaBuffer(MemoryResource* /*mr*/, size_t bytes, size_t alignment, void* external_buf = nullptr,
              size_t external_bytes = 0) {
    if (bytes == 0u) {
      return;
    }
    const size_t eff_align = alignment < alignof(max_align_t) ? alignof(max_align_t) : alignment;
    if (external_buf != nullptr) {
      void* p = external_buf;
      size_t space = external_bytes;
      if (std::align(eff_align, bytes, p, space) == nullptr) {
        ZERORING_THROW(std::invalid_argument, "zeroring::ArenaBuffer external buffer too small or misaligned");
      }
      ptr_ = static_cast<std::byte*>(p);
      owns_memory_ = false;
      return;
    }
    owns_memory_ = true;
    ptr_ = static_cast<std::byte*>(AllocateAligned(nullptr, bytes, eff_align));
  }

  ArenaBuffer(const ArenaBuffer&) = delete;
  ArenaBuffer& operator=(const ArenaBuffer&) = delete;

  ArenaBuffer(ArenaBuffer&& other) noexcept : ptr_(other.ptr_), owns_memory_(other.owns_memory_) {
    other.ptr_ = nullptr;
    other.owns_memory_ = false;
  }

  ArenaBuffer& operator=(ArenaBuffer&& other) noexcept {
    if (this != &other) {
      reset();
      ptr_ = other.ptr_;
      owns_memory_ = other.owns_memory_;
      other.ptr_ = nullptr;
      other.owns_memory_ = false;
    }
    return *this;
  }

  ~ArenaBuffer() noexcept { reset(); }

  void reset() noexcept {
    if (ptr_ != nullptr && owns_memory_) {
      DeallocateAligned(nullptr, ptr_, 0u, 0u);
    }
    ptr_ = nullptr;
    owns_memory_ = false;
  }

  std::byte* data() noexcept { return ptr_; }
  const std::byte* data() const noexcept { return ptr_; }
  size_t bytes() const noexcept { return 0u; }
  size_t alignment() const noexcept { return alignof(max_align_t); }
  MemoryResource* resource() const noexcept { return DefaultMemoryResource(); }
  bool owns_memory() const noexcept { return owns_memory_; }

 private:
  std::byte* ptr_{nullptr};
  bool owns_memory_{false};

#else
  ArenaBuffer(MemoryResource* mr, size_t bytes, size_t alignment, void* external_buf = nullptr,
              size_t external_bytes = 0)
      : mr_(mr != nullptr ? mr : DefaultMemoryResource()),
        bytes_(bytes),
        alignment_(static_cast<uint32_t>(alignment < alignof(max_align_t) ? alignof(max_align_t) : alignment)) {
    if (bytes_ == 0) {
      return;
    }

    if (external_buf != nullptr) {
      void* p = external_buf;
      size_t space = external_bytes;
      if (std::align(alignment_, bytes_, p, space) == nullptr) {
        ZERORING_THROW(std::invalid_argument, "zeroring::ArenaBuffer external buffer too small or misaligned");
      }
      ptr_ = static_cast<std::byte*>(p);
      owns_memory_ = false;
      return;
    }

    owns_memory_ = true;
    ptr_ = static_cast<std::byte*>(AllocateAligned(mr_, bytes_, alignment_));
  }

  ArenaBuffer(const ArenaBuffer&) = delete;
  ArenaBuffer& operator=(const ArenaBuffer&) = delete;

  ArenaBuffer(ArenaBuffer&& other) noexcept
      : mr_(other.mr_),
        ptr_(other.ptr_),
        bytes_(other.bytes_),
        alignment_(other.alignment_),
        owns_memory_(other.owns_memory_) {
    other.ptr_ = nullptr;
    other.bytes_ = 0;
    other.owns_memory_ = false;
  }

  ArenaBuffer& operator=(ArenaBuffer&& other) noexcept {
    if (this != &other) {
      reset();
      mr_ = other.mr_;
      ptr_ = other.ptr_;
      bytes_ = other.bytes_;
      alignment_ = other.alignment_;
      owns_memory_ = other.owns_memory_;
      other.ptr_ = nullptr;
      other.bytes_ = 0;
      other.owns_memory_ = false;
    }
    return *this;
  }

  ~ArenaBuffer() noexcept { reset(); }

  void reset() noexcept {
    if (ptr_ != nullptr && owns_memory_) {
      DeallocateAligned(mr_, ptr_, bytes_, alignment_);
    }
    ptr_ = nullptr;
    bytes_ = 0;
    owns_memory_ = false;
  }

  std::byte* data() noexcept { return ptr_; }
  const std::byte* data() const noexcept { return ptr_; }
  size_t bytes() const noexcept { return bytes_; }
  size_t alignment() const noexcept { return alignment_; }
  MemoryResource* resource() const noexcept { return mr_; }
  bool owns_memory() const noexcept { return owns_memory_; }

 private:
  MemoryResource* mr_{nullptr};
  std::byte* ptr_{nullptr};
  size_t bytes_{0};
  uint32_t alignment_{static_cast<uint32_t>(alignof(max_align_t))};
  bool owns_memory_{false};
#endif
};

template <typename T, typename... Args>
inline T& ConstructAt(T* ptr, Args&&... args) {
  return *::new (static_cast<void*>(ptr)) T(std::forward<Args>(args)...);
}

template <typename T>
inline void DestroyOne(T* ptr) noexcept {
  if constexpr (!std::is_trivially_destructible_v<T>) {
    ptr->~T();
  } else {
    (void)ptr;
  }
}

template <typename T>
inline void DestroyRange(T* ptr, size_t count) noexcept {
  if constexpr (!std::is_trivially_destructible_v<T>) {
    for (size_t i = 0; i < count; ++i) {
      ptr[i].~T();
    }
  } else {
    (void)ptr;
    (void)count;
  }
}

// Exception-safe single-element emplace + commit into an active Reservation.
// Cancels the reservation and rethrows if `T`'s constructor throws.
template <typename T, typename ReservationT, typename... Args>
inline void EmplaceAndCommitReservation(ReservationT& res,
                                        Args&&... args) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                 std::is_nothrow_constructible_v<T, Args...>) {
#if ZERORING_HAS_EXCEPTIONS
  if constexpr (std::is_nothrow_constructible_v<T, Args...>) {
    res.emplace_back(std::forward<Args>(args)...);
  } else {
    try {
      res.emplace_back(std::forward<Args>(args)...);
    } catch (...) {
      res.cancel();
      throw;
    }
  }
#else
  res.emplace_back(std::forward<Args>(args)...);
#endif
  res.commit(1);
}

// Exception-safe bulk copy construction into uninitialized storage.
// On constructor exception, destroys constructed prefix, invokes `on_error()`, and rethrows.
template <typename T, typename OnErrorFn>
inline void CopyConstructRange(T* dst, const T* values, size_t count,
                               OnErrorFn&& on_error) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                              std::is_nothrow_copy_constructible_v<T>) {
  if constexpr (std::is_trivially_copyable_v<T>) {
    (void)on_error;
    if (count > 0u) {
      std::memcpy(dst, values, count * sizeof(T));
    }
  } else {
    size_t built = 0;
#if ZERORING_HAS_EXCEPTIONS
    if constexpr (std::is_nothrow_copy_constructible_v<T>) {
      (void)on_error;
      for (; built < count; ++built) {
        ConstructAt(dst + built, values[built]);
      }
    } else {
      try {
        for (; built < count; ++built) {
          ConstructAt(dst + built, values[built]);
        }
      } catch (...) {
        DestroyRange(dst, built);
        on_error();
        throw;
      }
    }
#else
    (void)on_error;
    for (; built < count; ++built) {
      ConstructAt(dst + built, values[built]);
    }
#endif
  }
}

// Zero-overhead cursor holding a partially-consumed multi-element Batch for `try_pop()`.
template <typename BatchT, typename ChunkT>
class PendingBatchCursor {
 public:
  PendingBatchCursor() noexcept = default;
  ~PendingBatchCursor() noexcept { release(); }

  PendingBatchCursor(const PendingBatchCursor&) = delete;
  PendingBatchCursor& operator=(const PendingBatchCursor&) = delete;

  explicit operator bool() const noexcept { return static_cast<bool>(batch_); }
  void release() noexcept {
    chunk_ = {};
    index_ = 0;
    batch_.release();
  }

  BatchT& batch() noexcept { return batch_; }
  const ChunkT& chunk() const noexcept { return chunk_; }
  size_t index() const noexcept { return index_; }

  void reset_fields_without_release() noexcept {
    chunk_ = {};
    index_ = 0;
  }

  void stash(BatchT&& batch, ChunkT chunk, size_t next_index) noexcept {
    batch_ = std::move(batch);
    chunk_ = chunk;
    index_ = next_index;
  }

  template <typename T, typename AssignFn>
  bool try_consume(T& out, AssignFn&& assign_fn) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                          noexcept(assign_fn(out, chunk_.data[index_]))) {
    if (!batch_) return false;
    assign_fn(out, chunk_.data[index_]);
    ++index_;
    if (index_ == chunk_.size) {
      advance_chunk_or_release();
    }
    return true;
  }

  template <typename T, typename AssignFn>
  bool consume_first_or_stash(BatchT& batch, T& out, AssignFn&& assign_fn) noexcept(
      ZERORING_HAS_EXCEPTIONS == 0 || noexcept(assign_fn(out, std::declval<ChunkT&>().data[0]))) {
    while (auto ch = batch.next()) {
      assign_fn(out, ch.data[0]);
      if (ch.size == 1u) {
        // Check if batch has another chunk (e.g. wrap-split 2-chunk batch in Spsc/MpmcSlot).
        auto next_ch = batch.next();
        if (!next_ch) {
          batch.release();
        } else {
          batch_ = std::move(batch);
          chunk_ = next_ch;
          index_ = 0u;
        }
      } else {
        batch_ = std::move(batch);
        chunk_ = ch;
        index_ = 1u;
      }
      return true;
    }
    batch.release();
    return false;
  }

  void advance_chunk_or_release() noexcept {
    auto next_ch = batch_.next();
    if (next_ch) {
      chunk_ = next_ch;
      index_ = 0u;
    } else {
      chunk_ = {};
      index_ = 0u;
      batch_.release();
    }
  }

 private:
  BatchT batch_{};
  ChunkT chunk_{};
  size_t index_{0};
};

}  // namespace detail
}  // namespace zeroring

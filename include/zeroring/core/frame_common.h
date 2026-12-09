#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>

#include "config.h"
#include "inline_atomic.h"
#include "math.h"
#include "storage.h"
#include "types.h"
#if ZERORING_HAS_EXCEPTIONS
#include <stdexcept>
#endif
#include <type_traits>
#include <utility>

namespace zeroring {
namespace detail {

// Shared 2-bit inline 4-byte frame header encoding used across MpscRing and MpmcRing:
//   bits 30..31:
//     00 = FREE (zeroed / uncommitted)
//     01 = DATA (committed, payload = elem_count, not yet consumed)
//     10 = SKIP (wrap padding or cancelled reservation, payload = skip_bytes)
//     11 = DATA_CONSUMED (committed DATA consumed by >= 1 reader under kAtLeastOneConsumed)
//   bits  0..29: payload (max 2^30 - 1; supports up to 512 MiB power-of-two arenas)
// Bit 30 (`kFrameKindData`) uniquely identifies DATA frames (01 & 11).
// Bit 31 (`kFrameConsumedOrSkipBit`) uniquely identifies frames safe to advance consumed_pos_ past (10 & 11).
inline constexpr uint32_t kFrameKindMask = 0xC0000000u;
inline constexpr uint32_t kFramePayloadMask = 0x3FFFFFFFu;
inline constexpr uint32_t kFrameKindFree = 0x00000000u;
inline constexpr uint32_t kFrameKindData = 0x40000000u;
inline constexpr uint32_t kFrameKindSkip = 0x80000000u;
inline constexpr uint32_t kFrameKindDataConsumed = 0xC0000000u;
inline constexpr uint32_t kFrameConsumedOrSkipBit = 0x80000000u;

inline constexpr bool IsFrameDataKind(uint32_t kind) noexcept { return (kind & kFrameKindData) != 0u; }

/**
 * @brief Pure compile-time & sizing geometry shared by all inline-framed rings
 *        (`MpscRing`, `MpmcRing`, `PubSubRing`).
 */
template <typename T, size_t MinAlign = kDefaultFrameAlign>
struct FrameGeometry {
  static_assert(MinAlign >= sizeof(uint32_t) && (MinAlign & (MinAlign - 1u)) == 0u,
                "FrameGeometry requires power-of-two MinAlign >= 4");

  static constexpr size_t kHeaderBytes = sizeof(uint32_t);
  static constexpr size_t kFrameAlign = alignof(T) > MinAlign ? alignof(T) : MinAlign;
  static constexpr size_t kPayloadOffset = kFrameAlign;

  static constexpr uint32_t FrameBytesConst(uint32_t elem_count) noexcept {
    const size_t raw = kPayloadOffset + static_cast<size_t>(elem_count) * sizeof(T);
    return static_cast<uint32_t>((raw + (kFrameAlign - 1u)) & ~(kFrameAlign - 1u));
  }

  static constexpr uint32_t HeaderStep(uint32_t hdr) noexcept {
    const uint32_t kind = hdr & kFrameKindMask;
    if (IsFrameDataKind(kind)) return FrameBytesConst(hdr & kFramePayloadMask);
    if (kind == kFrameKindSkip) return hdr & kFramePayloadMask;
    return 0u;
  }

  static constexpr size_t ComputeMaxFrameElements(uint32_t cap_bytes,
                                                  uint32_t payload_mask = kFramePayloadMask) noexcept {
    if (cap_bytes <= kPayloadOffset) return 0u;
    const size_t max_by_bytes = (static_cast<size_t>(cap_bytes) - kPayloadOffset) / sizeof(T);
    return max_by_bytes < static_cast<size_t>(payload_mask) ? max_by_bytes : static_cast<size_t>(payload_mask);
  }

  static uint32_t NormalizeCapacityBytes(size_t opt_capacity_bytes, size_t opt_capacity_elems, size_t min_arena,
                                         uint32_t max_bytes, const char* cap_overflow_msg,
                                         const char* default_overflow_msg, const char* limit_msg) {
    const size_t min_frame = static_cast<size_t>(FrameBytesConst(1u));
    size_t requested = opt_capacity_bytes;
    if (requested == 0u) {
      if (opt_capacity_elems > 0u) {
        requested = core::CheckedSizeMul(opt_capacity_elems, min_frame, cap_overflow_msg);
      } else {
        const size_t def_elems = min_frame <= (65536u / 1024u)
                                     ? size_t{65536}
                                     : core::CheckedSizeMul(size_t{1024}, min_frame, default_overflow_msg);
        requested = std::max<size_t>(65536u, def_elems);
      }
    }
    return core::CheckedRoundUpPowOfTwo(std::max<size_t>(requested, min_arena), max_bytes, limit_msg);
  }
};

/**
 * @brief Contiguous power-of-two byte arena paired with inline 32-bit atomic headers,
 *        wrapped release-zeroing, and non-trivial frame span destruction.
 */
template <typename T>
class FrameArena {
 public:
  using Geo = FrameGeometry<T>;
  static constexpr size_t kFrameAlign = Geo::kFrameAlign;
  static constexpr size_t kPayloadOffset = Geo::kPayloadOffset;

  FrameArena(MemoryResource* mr, uint32_t capacity_bytes, void* external_buf = nullptr, size_t external_bytes = 0)
      : arena_(mr, capacity_bytes, kFrameAlign, external_buf, external_bytes),
        buf_(arena_.data()),
        headers_(buf_, capacity_bytes) {}

  FrameArena(const FrameArena&) = delete;
  FrameArena& operator=(const FrameArena&) = delete;

  std::byte* data() const noexcept { return buf_; }

  T* payload_at(uint32_t frame_offset) const noexcept {
    return reinterpret_cast<T*>(buf_ + frame_offset + kPayloadOffset);
  }

  uint32_t load_header(uint32_t byte_offset, std::memory_order order) const noexcept {
    return headers_.load(buf_, byte_offset, order);
  }

  void store_header(uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    headers_.store(buf_, byte_offset, value, order);
  }

  void zero_bytes(uint32_t byte_offset, uint32_t byte_len) noexcept {
    headers_.zero_bytes(buf_, byte_offset, byte_len);
  }

  void zero_wrapped_range(uint32_t start_pos, uint32_t len, uint32_t capacity_bytes, uint32_t mask) noexcept {
    if (len == 0u) return;
    const uint32_t off = start_pos & mask;
    const uint32_t first = std::min(len, capacity_bytes - off);
    headers_.zero_bytes(buf_, off, first);
    if (len > first) {
      headers_.zero_bytes(buf_, 0u, len - first);
    }
  }

  void destroy_frames_in_span(uint32_t start_pos, uint32_t end_pos, uint32_t capacity_bytes, uint32_t mask) noexcept {
    if constexpr (!std::is_trivially_destructible_v<T>) {
      uint32_t p = start_pos;
      while (p != end_pos && static_cast<uint32_t>(end_pos - p) <= capacity_bytes) {
        const uint32_t off = p & mask;
        const uint32_t hdr = load_header(off, std::memory_order_relaxed);
        const uint32_t kind = hdr & kFrameKindMask;
        if (IsFrameDataKind(kind)) {
          const uint32_t count = hdr & kFramePayloadMask;
          DestroyRange(payload_at(off), count);
          p += Geo::FrameBytesConst(count);
        } else if (kind == kFrameKindSkip) {
          p += (hdr & kFramePayloadMask);
        } else {
          break;
        }
      }
    } else {
      (void)start_pos;
      (void)end_pos;
      (void)capacity_bytes;
      (void)mask;
    }
  }

  uint32_t count_data_frames_in_span(uint32_t start_pos, uint32_t end_pos, uint32_t capacity_bytes,
                                     uint32_t mask) const noexcept {
    uint32_t frames = 0u;
    uint32_t p = start_pos;
    while (p != end_pos && static_cast<uint32_t>(end_pos - p) <= capacity_bytes) {
      const uint32_t off = p & mask;
      const uint32_t hdr = load_header(off, std::memory_order_relaxed);
      const uint32_t step = Geo::HeaderStep(hdr);
      if (step == 0u) break;
      if (IsFrameDataKind(hdr & kFrameKindMask)) {
        ++frames;
      }
      p += step;
    }
    return frames;
  }

  template <typename ChunkT>
  ChunkT next_chunk(uint32_t& cursor_pos, uint32_t end_pos, uint32_t mask,
                    uint32_t* first_skip_elems = nullptr) const noexcept {
    while (cursor_pos != end_pos) {
      const uint32_t off = cursor_pos & mask;
      const uint32_t hdr = load_header(off, std::memory_order_relaxed);
      const uint32_t kind = hdr & kFrameKindMask;
      if (ZERORING_LIKELY(IsFrameDataKind(kind))) {
        const uint32_t count = hdr & kFramePayloadMask;
        auto* data = payload_at(off);
        cursor_pos += Geo::FrameBytesConst(count);
        if (first_skip_elems != nullptr) {
          const uint32_t skip = *first_skip_elems;
          *first_skip_elems = 0u;
          if (ZERORING_LIKELY(count > skip)) {
            return ChunkT{data + skip, static_cast<size_t>(count - skip)};
          }
          continue;
        }
        return ChunkT{data, count};
      }
      cursor_pos += (hdr & kFramePayloadMask);
    }
    return {};
  }

 private:
  ArenaBuffer arena_;
  std::byte* const buf_;
  InlineHeaderTable<kFrameAlign> headers_;
};

using TypeErasedDestroyRangeFn = void (*)(void* ptr, size_t n) noexcept;

template <typename T>
inline void FrameDestroyRangeVoid(void* ptr, size_t n) noexcept {
  DestroyRange(static_cast<T*>(ptr), n);
}

inline uint32_t FrameBytesRuntime(uint32_t elem_count, uint32_t elem_size, uint32_t frame_align,
                                  uint32_t payload_offset) noexcept {
  const size_t raw = static_cast<size_t>(payload_offset) + static_cast<size_t>(elem_count) * elem_size;
  return static_cast<uint32_t>((raw + (frame_align - 1u)) & ~static_cast<size_t>(frame_align - 1u));
}

inline size_t ComputeMaxFrameElementsRuntime(uint32_t cap_bytes, uint32_t elem_size, uint32_t payload_offset,
                                             uint32_t payload_mask = kFramePayloadMask) noexcept {
  if (cap_bytes <= payload_offset) return 0u;
  const size_t max_by_bytes = (static_cast<size_t>(cap_bytes) - payload_offset) / elem_size;
  return max_by_bytes < static_cast<size_t>(payload_mask) ? max_by_bytes : static_cast<size_t>(payload_mask);
}

ZERORING_NOINLINE inline uint32_t NormalizeFrameCapacityBytesRuntime(
    size_t opt_capacity_bytes, size_t opt_capacity_elems, size_t min_frame, size_t min_arena, uint32_t max_bytes,
    const char* cap_overflow_msg, const char* default_overflow_msg, const char* limit_msg) {
  size_t requested = opt_capacity_bytes;
  if (requested == 0u) {
    if (opt_capacity_elems > 0u) {
      requested = core::CheckedSizeMul(opt_capacity_elems, min_frame, cap_overflow_msg);
    } else {
      const size_t def_elems = min_frame <= (65536u / 1024u)
                                   ? size_t{65536}
                                   : core::CheckedSizeMul(size_t{1024}, min_frame, default_overflow_msg);
      requested = std::max<size_t>(65536u, def_elems);
    }
  }
  return core::CheckedRoundUpPowOfTwo(std::max<size_t>(requested, min_arena), max_bytes, limit_msg);
}

/**
 * @brief Non-template byte-level frame arena shared by `MpscRingCore` and `MpmcRingCore`.
 */
class RawFrameArena : private InlineHeaderTable<4u> {
 public:
  RawFrameArena(MemoryResource* mr, uint32_t capacity_bytes, uint32_t elem_size, uint32_t frame_align,
                uint32_t payload_offset, void* external_buf = nullptr, size_t external_bytes = 0)
      : InlineHeaderTable<4u>(nullptr, 0u),
        arena_(mr, capacity_bytes, frame_align, external_buf, external_bytes),
        elem_size_(elem_size),
        frame_align_(static_cast<uint16_t>(frame_align)),
        payload_offset_(static_cast<uint16_t>(payload_offset)) {
#ifdef ZERORING_RELACY_MODE
    InlineHeaderTable<4u>::~InlineHeaderTable();
    ::new (static_cast<InlineHeaderTable<4u>*>(this)) InlineHeaderTable<4u>(arena_.data(), capacity_bytes);
#else
    if (arena_.data() != nullptr && capacity_bytes > 0u) {
      std::memset(arena_.data(), 0, capacity_bytes);
    }
#endif
  }

  RawFrameArena(const RawFrameArena&) = delete;
  RawFrameArena& operator=(const RawFrameArena&) = delete;

  std::byte* data() const noexcept { return const_cast<std::byte*>(arena_.data()); }
  MemoryResource* resource() const noexcept { return arena_.resource(); }
  uint32_t elem_size() const noexcept { return elem_size_; }
  uint32_t frame_align() const noexcept { return frame_align_; }
  uint32_t payload_offset() const noexcept { return payload_offset_; }

  uint32_t frame_bytes(uint32_t elem_count) const noexcept {
    return FrameBytesRuntime(elem_count, elem_size_, frame_align_, payload_offset_);
  }

  uint32_t header_step(uint32_t hdr) const noexcept {
    const uint32_t kind = hdr & kFrameKindMask;
    if (IsFrameDataKind(kind)) return frame_bytes(hdr & kFramePayloadMask);
    if (kind == kFrameKindSkip) return hdr & kFramePayloadMask;
    return 0u;
  }

  void* payload_ptr(uint32_t frame_offset) const noexcept { return data() + frame_offset + payload_offset_; }

  uint32_t load_header(uint32_t byte_offset, std::memory_order order) const noexcept {
    return InlineHeaderTable<4u>::load(arena_.data(), byte_offset, order);
  }

  void store_header(uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    InlineHeaderTable<4u>::store(arena_.data(), byte_offset, value, order);
  }

  bool compare_exchange_header_weak(uint32_t byte_offset, uint32_t& expected, uint32_t desired,
                                    std::memory_order success, std::memory_order failure) noexcept {
    return InlineHeaderTable<4u>::compare_exchange_weak(arena_.data(), byte_offset, expected, desired, success,
                                                        failure);
  }

  void zero_bytes(uint32_t byte_offset, uint32_t byte_len) noexcept {
    InlineHeaderTable<4u>::zero_bytes(arena_.data(), byte_offset, byte_len);
  }

  ZERORING_NOINLINE void zero_wrapped_range(uint32_t start_pos, uint32_t len, uint32_t capacity_bytes,
                                            uint32_t mask) noexcept {
    if (len == 0u) return;
    const uint32_t off = start_pos & mask;
    const uint32_t first = std::min(len, capacity_bytes - off);
    InlineHeaderTable<4u>::zero_bytes(arena_.data(), off, first);
    if (len > first) {
      InlineHeaderTable<4u>::zero_bytes(arena_.data(), 0u, len - first);
    }
  }

  ZERORING_NOINLINE void destroy_frames_in_span(uint32_t start_pos, uint32_t end_pos, uint32_t capacity_bytes,
                                                uint32_t mask, TypeErasedDestroyRangeFn destroy_fn) noexcept {
    if (destroy_fn == nullptr) return;
    uint32_t p = start_pos;
    while (p != end_pos && static_cast<uint32_t>(end_pos - p) <= capacity_bytes) {
      const uint32_t off = p & mask;
      const uint32_t hdr = load_header(off, std::memory_order_relaxed);
      const uint32_t kind = hdr & kFrameKindMask;
      if (IsFrameDataKind(kind)) {
        const uint32_t count = hdr & kFramePayloadMask;
        destroy_fn(payload_ptr(off), count);
        p += frame_bytes(count);
      } else if (kind == kFrameKindSkip) {
        p += (hdr & kFramePayloadMask);
      } else {
        break;
      }
    }
  }

  ZERORING_NOINLINE uint32_t count_data_frames_in_span(uint32_t start_pos, uint32_t end_pos, uint32_t capacity_bytes,
                                                       uint32_t mask) const noexcept {
    uint32_t frames = 0u;
    uint32_t p = start_pos;
    while (p != end_pos && static_cast<uint32_t>(end_pos - p) <= capacity_bytes) {
      const uint32_t off = p & mask;
      const uint32_t hdr = load_header(off, std::memory_order_relaxed);
      const uint32_t step = header_step(hdr);
      if (step == 0u) break;
      if (IsFrameDataKind(hdr & kFrameKindMask)) {
        ++frames;
      }
      p += step;
    }
    return frames;
  }

  ZERORING_NOINLINE bool next_chunk_raw(uint32_t& cursor_pos, uint32_t end_pos, uint32_t mask,
                                        uint32_t* first_skip_elems, void*& out_ptr, size_t& out_count) const noexcept {
    while (cursor_pos != end_pos) {
      const uint32_t off = cursor_pos & mask;
      const uint32_t hdr = load_header(off, std::memory_order_relaxed);
      const uint32_t kind = hdr & kFrameKindMask;
      if (ZERORING_LIKELY(IsFrameDataKind(kind))) {
        const uint32_t count = hdr & kFramePayloadMask;
        auto* payload = static_cast<uint8_t*>(payload_ptr(off));
        cursor_pos += frame_bytes(count);
        if (first_skip_elems != nullptr) {
          const uint32_t skip = *first_skip_elems;
          *first_skip_elems = 0u;
          if (ZERORING_LIKELY(count > skip)) {
            out_ptr = payload + static_cast<size_t>(skip) * elem_size_;
            out_count = static_cast<size_t>(count - skip);
            return true;
          }
          continue;
        }
        out_ptr = payload;
        out_count = count;
        return true;
      }
      cursor_pos += (hdr & kFramePayloadMask);
    }
    out_ptr = nullptr;
    out_count = 0u;
    return false;
  }

 private:
  ArenaBuffer arena_;
  const uint32_t elem_size_;
  const uint16_t frame_align_;
  const uint16_t payload_offset_;
};

// -----------------------------------------------------------------------------
// Shared value-type RAII FrameReservation for MpscRing and MpmcRing
// -----------------------------------------------------------------------------
template <typename RingT, typename T>
class ZERORING_NODISCARD FrameReservation {
 public:
  FrameReservation() noexcept = default;
  FrameReservation(const FrameReservation&) = delete;
  FrameReservation& operator=(const FrameReservation&) = delete;

  FrameReservation(FrameReservation&& other) noexcept
      : ring_(other.ring_),
        frame_pos_(other.frame_pos_),
        capacity_(other.capacity_),
        reserved_bytes_(other.reserved_bytes_),
        constructed_(other.constructed_),
        committed_(other.committed_) {
    other.ring_ = nullptr;
    other.capacity_ = 0u;
    other.reserved_bytes_ = 0u;
    other.constructed_ = 0u;
    other.committed_ = 0u;
  }

  FrameReservation& operator=(FrameReservation&& other) noexcept {
    if (this != &other) {
      cancel();
      ring_ = other.ring_;
      frame_pos_ = other.frame_pos_;
      capacity_ = other.capacity_;
      reserved_bytes_ = other.reserved_bytes_;
      constructed_ = other.constructed_;
      committed_ = other.committed_;
      other.ring_ = nullptr;
      other.capacity_ = 0u;
      other.reserved_bytes_ = 0u;
      other.constructed_ = 0u;
      other.committed_ = 0u;
    }
    return *this;
  }

  ~FrameReservation() noexcept { cancel(); }

  explicit operator bool() const noexcept { return ring_ != nullptr; }
  size_t capacity() const noexcept { return capacity_; }
  size_t committed() const noexcept { return committed_; }
  bool contiguous() const noexcept { return ring_ != nullptr; }

  RawBytes raw_bytes() noexcept {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) return {};
    return RawBytes{reinterpret_cast<std::byte*>(ring_->payload_at(frame_pos_ & ring_->arena_mask())),
                    static_cast<size_t>(capacity_) * sizeof(T)};
  }

  T* raw_objects() noexcept {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) return nullptr;
    return ring_->payload_at(frame_pos_ & ring_->arena_mask());
  }

  template <typename... Args>
  T& emplace_back(Args&&... args) {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) {
      ZERORING_THROW(std::runtime_error, "zeroring::FrameReservation is not active");
    }
    return construct_at(constructed_, std::forward<Args>(args)...);
  }

  template <typename... Args>
  T& construct_at(size_t index, Args&&... args) {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) {
      ZERORING_THROW(std::runtime_error, "zeroring::FrameReservation is not active");
    }
    if (ZERORING_UNLIKELY(index != constructed_)) {
      ZERORING_THROW(std::logic_error, "zeroring::FrameReservation only supports sequential construction");
    }
    if (ZERORING_UNLIKELY(index >= capacity_)) {
      ZERORING_THROW(std::out_of_range, "zeroring::FrameReservation index out of range");
    }
    T* ptr = ring_->payload_at(frame_pos_ & ring_->arena_mask()) + index;
    T& ref = ConstructAt(ptr, std::forward<Args>(args)...);
    ++constructed_;
    return ref;
  }

  void commit(size_t count) noexcept {
    if (ZERORING_UNLIKELY(ring_ == nullptr)) return;
    RingT* const r = ring_;
    const uint32_t frame_off = frame_pos_ & r->arena_mask();

    uint32_t committable = static_cast<uint32_t>(std::min<size_t>(count, capacity_));
    if constexpr (!std::is_trivially_copyable_v<T>) {
      committable = std::min(committable, constructed_);
    }

    // Destroy excess constructed elements BEFORE zeroing or writing a trailing SKIP header.
    if constexpr (!std::is_trivially_destructible_v<T>) {
      if (committable < constructed_) {
        DestroyRange(r->payload_at(frame_off) + committable, constructed_ - committable);
      }
    }

    committed_ = committable;
    ring_ = nullptr;

    if (ZERORING_UNLIKELY(committable == 0u)) {
      if (!r->try_shrink_frame_tail(frame_pos_, reserved_bytes_, 0u)) {
        r->store_header(frame_off, kFrameKindSkip | reserved_bytes_, std::memory_order_release);
      }
    } else {
      const uint32_t used_bytes = FrameGeometry<T>::FrameBytesConst(committable);
      const uint32_t tail_bytes = reserved_bytes_ - used_bytes;
      if (ZERORING_UNLIKELY(tail_bytes > 0u)) {
        if (!r->try_shrink_frame_tail(frame_pos_, reserved_bytes_, used_bytes)) {
          r->store_header(frame_off + used_bytes, kFrameKindSkip | tail_bytes, std::memory_order_release);
        }
      }
      r->store_header(frame_off, kFrameKindData | committable, std::memory_order_release);
    }
    r->on_frame_committed(committable);
  }

  void cancel() noexcept {
    if (ring_ == nullptr) return;
    RingT* const r = ring_;
    const uint32_t frame_off = frame_pos_ & r->arena_mask();

    if constexpr (!std::is_trivially_destructible_v<T>) {
      if (constructed_ > 0u) {
        DestroyRange(r->payload_at(frame_off), constructed_);
      }
    }

    ring_ = nullptr;
    if (!r->try_shrink_frame_tail(frame_pos_, reserved_bytes_, 0u)) {
      r->store_header(frame_off, kFrameKindSkip | reserved_bytes_, std::memory_order_release);
    }
    r->on_frame_cancelled();
  }

 private:
  friend RingT;

  FrameReservation(RingT* ring, uint32_t frame_pos, uint32_t capacity, uint32_t reserved_bytes) noexcept
      : ring_(ring), frame_pos_(frame_pos), capacity_(capacity), reserved_bytes_(reserved_bytes) {}

  RingT* ring_{nullptr};
  uint32_t frame_pos_{0};
  uint32_t capacity_{0};
  uint32_t reserved_bytes_{0};
  uint32_t constructed_{0};
  uint32_t committed_{0};
};

}  // namespace detail
}  // namespace zeroring

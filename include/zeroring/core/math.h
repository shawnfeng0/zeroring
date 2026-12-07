#pragma once

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "config.h"
#if ZERORING_HAS_EXCEPTIONS
#include <stdexcept>
#endif
#include <type_traits>

namespace zeroring {
namespace core {

template <typename T>
constexpr bool IsPowerOfTwo(T x) noexcept {
  return x != 0 && ((x & (x - 1)) == 0);
}

template <typename T>
constexpr T RoundPowOfTwo(T n) noexcept {
  using UnsignedT = std::make_unsigned_t<T>;
  UnsignedT value = static_cast<UnsignedT>(n);

  value |= value >> 1U;
  value |= value >> 2U;
  value |= value >> 4U;
  value |= value >> 8U;
  if constexpr (std::numeric_limits<UnsignedT>::digits > 16) {
    value |= value >> 16U;
  }
  if constexpr (std::numeric_limits<UnsignedT>::digits > 32) {
    value |= value >> 32U;
  }

  if (static_cast<UnsignedT>(value + 1) == 0) {
    value >>= 1U;
  }

  return static_cast<T>(value + 1);
}

constexpr uint32_t RoundUpPowOfTwo(uint32_t n) noexcept {
  if (n == 0) return 1;
  return RoundPowOfTwo<uint32_t>(n - 1);
}

constexpr uint32_t RoundDownPowOfTwo(uint32_t n) noexcept { return RoundPowOfTwo<uint32_t>(n >> 1U); }

inline uint32_t CheckedRoundUpPowOfTwo(size_t n, uint32_t max_input, const char* what) {
  if (n == 0) return 1;
  if (n > static_cast<size_t>(max_input)) {
    ZERORING_THROW(std::overflow_error, what);
  }
  return RoundUpPowOfTwo(static_cast<uint32_t>(n));
}

inline size_t CheckedSizeMul(size_t lhs, size_t rhs, const char* what) {
  if (lhs != 0 && rhs > (std::numeric_limits<size_t>::max() / lhs)) {
    ZERORING_THROW(std::overflow_error, what);
  }
  return lhs * rhs;
}

inline size_t CheckedSizeAdd(size_t lhs, size_t rhs, const char* what) {
  if (rhs > (std::numeric_limits<size_t>::max() - lhs)) {
    ZERORING_THROW(std::overflow_error, what);
  }
  return lhs + rhs;
}

// Modular 32-bit position comparisons (valid whenever positions stay within 2^31 bytes/slots):
//   - IsPassed(a, b)   : a <= b (mod 2^32)
//   - IsPosBehind(a, b): a <  b (mod 2^32)
constexpr bool IsPassed(uint32_t head, uint32_t tail) noexcept {
  return static_cast<uint32_t>(tail - head) < (uint32_t{1} << 31);
}

constexpr bool IsPosBehind(uint32_t a, uint32_t b) noexcept {
  return a != b && static_cast<uint32_t>(b - a) < (uint32_t{1} << 31);
}

constexpr size_t AlignDown(size_t value, size_t alignment) noexcept { return value & ~(alignment - 1); }

inline size_t CheckedAlignUp(size_t value, size_t alignment, const char* what) {
  const size_t rounded = CheckedSizeAdd(value, alignment - 1, what);
  return rounded & ~(alignment - 1);
}

inline std::byte* AlignUpPtr(std::byte* raw, size_t alignment) noexcept {
  const uintptr_t addr = reinterpret_cast<uintptr_t>(raw);
  const uintptr_t aligned = (addr + (alignment - 1u)) & ~(static_cast<uintptr_t>(alignment) - 1u);
  return reinterpret_cast<std::byte*>(aligned);
}

constexpr uint32_t Log2Pow2(uint32_t capacity) noexcept {
  uint32_t shift = 0;
  while (capacity > 1) {
    capacity >>= 1;
    ++shift;
  }
  return shift;
}

}  // namespace core
}  // namespace zeroring

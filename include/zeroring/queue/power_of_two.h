//
// Created by shawnfeng on 23-6-25.
//

#pragma once
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <type_traits>

namespace zeroring {
namespace queue {

/**
 * Data structure used when reading data externally
 */
template <typename T = uint8_t>
struct Packet {
  explicit Packet(const size_t s = 0, T* d = nullptr) : size(s), data(d) {}
  Packet(const Packet& other) = default;
  Packet& operator=(const Packet& other) = default;

  Packet(Packet&& other) noexcept : size(other.size), data(other.data) {
    other.data = nullptr;
    other.size = 0;
  }

  explicit operator bool() const noexcept { return data != nullptr; }
  size_t size = 0;
  T* data = nullptr;
};

template <typename T>
static inline constexpr bool is_power_of_2(T x) {
  return ((x) != 0 && (((x) & ((x)-1)) == 0));
}

template <typename T>
static inline auto RoundPowOfTwo(T n) -> decltype(n) {
  using UnsignedT = std::make_unsigned_t<T>;
  UnsignedT value = static_cast<UnsignedT>(n);

  // Fill 1
  value |= value >> 1U;
  value |= value >> 2U;
  value |= value >> 4U;
  value |= value >> 8U;
  value |= value >> 16U;
  if constexpr (std::numeric_limits<UnsignedT>::digits > 32) {
    value |= value >> 32U;
  }

  // Unable to round-up, take the value of round-down
  if (static_cast<UnsignedT>(value + 1) == 0) {
    value >>= 1U;
  }

  return static_cast<T>(value + 1);
}

static inline auto RoundUpPowOfTwo(uint32_t n) -> decltype(n) {
  if (n == 0) return 1;

  // Avoid is already a power of 2
  return RoundPowOfTwo<decltype(n)>(n - 1);
}

static inline auto RoundDownPowOfTwo(uint32_t n) -> decltype(n) { return RoundPowOfTwo<decltype(n)>(n >> 1U); }

static inline uint32_t CheckedRoundUpPowOfTwo(size_t n, uint32_t max_input, const char* what) {
  if (n == 0) return 1;
  if (n > static_cast<size_t>(max_input)) {
    throw std::overflow_error(what);
  }
  return RoundUpPowOfTwo(static_cast<uint32_t>(n));
}

static inline size_t CheckedSizeMul(size_t lhs, size_t rhs, const char* what) {
  if (lhs != 0 && rhs > (std::numeric_limits<size_t>::max() / lhs)) {
    throw std::overflow_error(what);
  }
  return lhs * rhs;
}

static inline size_t CheckedSizeAdd(size_t lhs, size_t rhs, const char* what) {
  if (rhs > (std::numeric_limits<size_t>::max() - lhs)) {
    throw std::overflow_error(what);
  }
  return lhs + rhs;
}

/**
 * @brief Check if the tail has passed the head, considering the wraparound case when tail < head (overflow)
 */
static bool inline IsPassed(const uint32_t head, const uint32_t tail) { return tail - head < (1U << 31); }

static bool inline IsAllZero(const void* buffer, const size_t size) {
  assert(reinterpret_cast<uintptr_t>(buffer) % 8 == 0);
  assert(size % 8 == 0);
  const auto ptr_uint32_start = static_cast<const uint32_t*>(buffer);
  const auto ptr_uint32_end = ptr_uint32_start + (size / sizeof(*ptr_uint32_start));
  for (auto i = ptr_uint32_start; i < ptr_uint32_end; i++)
    if (*i != 0) return false;
  return true;
}

}  // namespace queue
}  // namespace zeroring

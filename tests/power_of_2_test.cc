#include <gtest/gtest.h>

#include <cstdint>
#include <stdexcept>

#include "zeroring/core/math.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/spsc_ring.h"

TEST(PowOfTwo, IsPassed) {
  ASSERT_TRUE(zeroring::core::IsPassed(1, 1));

  ASSERT_FALSE(zeroring::core::IsPassed(2, 1));
  ASSERT_TRUE(zeroring::core::IsPassed(1, 2));

  ASSERT_FALSE(zeroring::core::IsPassed(1, 0xFF000000));
  ASSERT_TRUE(zeroring::core::IsPassed(0xFF000000, 1));

  ASSERT_FALSE(zeroring::core::IsPassed(1, 0xFFFFFFFF));
  ASSERT_TRUE(zeroring::core::IsPassed(0xFFFFFFFF, 1));
}

TEST(PowOfTwo, RoundingAndAlignmentHelpers) {
  ASSERT_FALSE(zeroring::core::IsPowerOfTwo(0u));
  ASSERT_TRUE(zeroring::core::IsPowerOfTwo(1u));
  ASSERT_TRUE(zeroring::core::IsPowerOfTwo(64u));
  ASSERT_FALSE(zeroring::core::IsPowerOfTwo(65u));

  ASSERT_EQ(zeroring::core::RoundUpPowOfTwo(0u), 1u);
  ASSERT_EQ(zeroring::core::RoundUpPowOfTwo(1u), 1u);
  ASSERT_EQ(zeroring::core::RoundUpPowOfTwo(5u), 8u);
  ASSERT_EQ(zeroring::core::RoundUpPowOfTwo(64u), 64u);
  ASSERT_EQ(zeroring::core::Log2Pow2(1u), 0u);
  ASSERT_EQ(zeroring::core::Log2Pow2(64u), 6u);
  ASSERT_EQ(zeroring::core::AlignDown(27u, 8u), 24u);
  ASSERT_EQ(zeroring::core::CheckedAlignUp(25u, 8u, "overflow"), 32u);
}

TEST(PowOfTwo, RejectsOversizedQueueCapacities) {
  zeroring::SpscOptions spsc_opt;
  spsc_opt.capacity = (size_t{1} << 31) + 1;
  ASSERT_THROW((void)zeroring::SpscRing<uint8_t>::Create(spsc_opt), std::overflow_error);

  zeroring::MpscOptions mpsc_opt;
  mpsc_opt.capacity_bytes = (size_t{1} << 30) + 1;
  ASSERT_THROW((void)zeroring::MpscRing<uint8_t>::Create(mpsc_opt), std::overflow_error);

  zeroring::MpmcOptions frame_opt;
  frame_opt.capacity_bytes = (size_t{1} << 29) + 1;
  ASSERT_THROW((void)zeroring::MpmcRing<uint8_t>::Create(frame_opt), std::overflow_error);
}

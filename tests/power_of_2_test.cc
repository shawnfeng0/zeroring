#include <gtest/gtest.h>

#include <cinttypes>
#include <stdexcept>

#include "zeroring/queue/mpmc_slot_ring.h"
#include "zeroring/queue/mpmc_varslot_ring.h"
#include "zeroring/queue/power_of_two.h"
#include "zeroring/queue/spsc_ring.h"

TEST(PowOfTwo, IsPassed) {
  ASSERT_EQ(zeroring::queue::IsPassed(1, 1), true);

  ASSERT_EQ(zeroring::queue::IsPassed(2, 1), false);
  ASSERT_EQ(zeroring::queue::IsPassed(1, 2), true);

  ASSERT_EQ(zeroring::queue::IsPassed(1, 0xFF000000), false);
  ASSERT_EQ(zeroring::queue::IsPassed(0xFF000000, 1), true);

  ASSERT_EQ(zeroring::queue::IsPassed(1, 0xFFFFFFFF), false);
  ASSERT_EQ(zeroring::queue::IsPassed(0xFFFFFFFF, 1), true);
}

TEST(IsAllZero, IsAllZero) {
  {
    alignas(8) const char data[8] = {};
    ASSERT_TRUE(zeroring::queue::IsAllZero(data, sizeof(data)));
  }

  {
    alignas(8) char data[8] = {};
    data[7] = 5;
    ASSERT_FALSE(zeroring::queue::IsAllZero(data, sizeof(data)));
  }

  {
    alignas(8) char data[8] = {};
    data[0] = 1;
    ASSERT_FALSE(zeroring::queue::IsAllZero(data, sizeof(data)));
  }

  {
    alignas(8) char data[1024];
    memset(data, 0, sizeof(data));
    data[224] = 17;
    data[228] = 17;
    ASSERT_FALSE(zeroring::queue::IsAllZero(data, 232));
  }
}

TEST(PowOfTwo, RejectsOversizedQueueCapacities) {
  ASSERT_THROW((void)zeroring::spsc::Mq<uint8_t>::Create((size_t{1} << 31) + 1), std::overflow_error);
  ASSERT_THROW((void)zeroring::mpmc::SlotMq<uint8_t>::Create((size_t{1} << 30) + 1), std::overflow_error);
  ASSERT_THROW((void)zeroring::mpmc::VarSlotMq<uint8_t>::CreateWithLayout((size_t{1} << 31) + 1, 8), std::overflow_error);
  ASSERT_THROW((void)zeroring::mpmc::VarSlotMq<uint8_t>::CreateWithLayout(8, (size_t{1} << 31) + 1), std::overflow_error);
}


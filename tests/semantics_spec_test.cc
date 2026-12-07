#include <gtest/gtest.h>

#include <chrono>
#include <type_traits>

#include "zeroring/mpmc_ring.h"

namespace {

TEST(V3SemanticsSpecTest, reservation_and_batch_contract_surface_is_stable) {
  using Ring = zeroring::MpmcRing<int>;
  using Reservation = Ring::Reservation;
  using Batch = Ring::Batch;

  static_assert(std::is_same<decltype(&Reservation::commit), void (Reservation::*)(size_t) noexcept>::value,
                "Reservation::commit must stay noexcept");
  static_assert(std::is_same<decltype(&Reservation::cancel), void (Reservation::*)() noexcept>::value,
                "Reservation::cancel must stay noexcept");

  static_assert(std::is_same<decltype(&Batch::release), void (Batch::*)() noexcept>::value,
                "Batch::release must stay noexcept");

  static_assert(std::is_same<decltype(&Batch::next), typename Ring::Chunk (Batch::*)() noexcept>::value,
                "Batch::next signature changed unexpectedly");

  ASSERT_TRUE(true);
}

TEST(V3SemanticsSpecTest, producer_consumer_time_bound_surface_is_stable) {
  using Ring = zeroring::MpmcRing<int>;
  using Producer = Ring::Producer;
  using Consumer = Ring::Consumer;

  static_assert(std::is_same<decltype(&Producer::flush), bool (Producer::*)(std::chrono::nanoseconds) noexcept>::value,
                "Producer::flush signature changed unexpectedly");
  static_assert(
      std::is_same<decltype(&Consumer::pop_for), bool (Consumer::*)(int&, std::chrono::nanoseconds) noexcept>::value,
      "Consumer::pop_for signature changed unexpectedly");

  ASSERT_TRUE(true);
}

TEST(V3SemanticsSpecTest, queue_shutdown_surface_is_stable) {
  using Ring = zeroring::MpmcRing<int>;

  static_assert(std::is_same<decltype(&Ring::close), void (Ring::*)() noexcept>::value,
                "Ring::close signature changed unexpectedly");
  static_assert(std::is_same<decltype(&Ring::is_closed), bool (Ring::*)() const noexcept>::value,
                "Ring::is_closed signature changed unexpectedly");

  ASSERT_TRUE(true);
}

}  // namespace

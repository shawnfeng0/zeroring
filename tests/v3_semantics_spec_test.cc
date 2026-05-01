#include "zeroring/queue/v3_queue.h"

#include <gtest/gtest.h>

#include <chrono>
#include <type_traits>

namespace {

TEST(V3SemanticsSpecTest, reservation_and_batch_contract_surface_is_stable) {
  using Queue = zeroring::v3::Queue<int>;
  using Reservation = Queue::Reservation;
  using Batch = Queue::Batch;

  static_assert(std::is_same<decltype(&Reservation::commit), void (Reservation::*)(size_t) noexcept>::value,
                "Reservation::commit must stay noexcept");
  static_assert(std::is_same<decltype(&Reservation::cancel), void (Reservation::*)() noexcept>::value,
                "Reservation::cancel must stay noexcept");

  static_assert(std::is_same<decltype(&Batch::release), void (Batch::*)() noexcept>::value,
                "Batch::release must stay noexcept");

  static_assert(std::is_same<decltype(&Batch::next), typename Queue::Chunk (Batch::*)() noexcept>::value,
                "Batch::next signature changed unexpectedly");

  ASSERT_TRUE(true);
}

TEST(V3SemanticsSpecTest, producer_consumer_time_bound_surface_is_stable) {
  using Queue = zeroring::v3::Queue<int>;
  using Producer = Queue::Producer;
  using Consumer = Queue::Consumer;

  static_assert(std::is_same<decltype(&Producer::flush), void (Producer::*)(std::chrono::nanoseconds) noexcept>::value,
                "Producer::flush signature changed unexpectedly");
  static_assert(std::is_same<decltype(&Consumer::pop_for), bool (Consumer::*)(int&, std::chrono::nanoseconds) noexcept>::value,
                "Consumer::pop_for signature changed unexpectedly");

  ASSERT_TRUE(true);
}

TEST(V3SemanticsSpecTest, queue_shutdown_surface_is_stable) {
  using Queue = zeroring::v3::Queue<int>;

  static_assert(std::is_same<decltype(&Queue::close), void (Queue::*)() noexcept>::value,
                "Queue::close signature changed unexpectedly");
  static_assert(std::is_same<decltype(&Queue::is_closed), bool (Queue::*)() const noexcept>::value,
                "Queue::is_closed signature changed unexpectedly");

  ASSERT_TRUE(true);
}

}  // namespace


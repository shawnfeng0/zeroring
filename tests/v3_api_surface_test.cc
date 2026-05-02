#include "zeroring/queue/v3_queue.h"

#include <gtest/gtest.h>

#include <chrono>
#include <type_traits>

namespace {

TEST(V3ApiSurfaceTest, queue_options_have_expected_defaults) {
  zeroring::v3::QueueOptions options;
  ASSERT_EQ(options.meta_capacity, 1024u);
  ASSERT_EQ(options.payload_capacity, 1024u);
  ASSERT_TRUE(options.enable_wrap);
  ASSERT_EQ(options.wait_strategy, zeroring::v3::WaitStrategy::kHybridSpinThenPark);
  ASSERT_EQ(options.spin_limit, 64u);
  ASSERT_EQ(options.yield_after, 0u);
  ASSERT_EQ(options.park_duration, std::chrono::microseconds(50));
  ASSERT_EQ(options.telemetry, zeroring::v3::TelemetryLevel::kBasic);
  ASSERT_NE(options.memory, nullptr);
}

TEST(V3ApiSurfaceTest, producer_and_consumer_signatures_are_present) {
  using Queue = zeroring::v3::Queue<int>;
  using Producer = Queue::Producer;
  using Consumer = Queue::Consumer;
  using Reservation = Queue::Reservation;
  using Batch = Queue::Batch;

  static_assert(std::is_same<decltype(&Queue::Create), std::shared_ptr<Queue> (*)(const zeroring::v3::QueueOptions&)>::value,
                "Queue::Create signature changed unexpectedly");

  static_assert(std::is_same<decltype(&Producer::reserve), Reservation (Producer::*)(size_t) noexcept>::value,
                "Producer::reserve signature changed unexpectedly");
  static_assert(
      std::is_same<decltype(&Producer::reserve_for),
                   Reservation (Producer::*)(size_t, std::chrono::nanoseconds) noexcept>::value,
      "Producer::reserve_for signature changed unexpectedly");
  static_assert(
      std::is_same<decltype(&Producer::reserve_until),
                   Reservation (Producer::*)(size_t, std::chrono::steady_clock::time_point) noexcept>::value,
      "Producer::reserve_until signature changed unexpectedly");

  static_assert(std::is_same<decltype(static_cast<bool (Producer::*)(const int&) noexcept>(&Producer::try_push)),
                             bool (Producer::*)(const int&) noexcept>::value,
                "Producer::try_push(const T&) signature changed unexpectedly");
  static_assert(std::is_same<decltype(static_cast<bool (Producer::*)(int&&) noexcept>(&Producer::try_push)),
                             bool (Producer::*)(int&&) noexcept>::value,
                "Producer::try_push(T&&) signature changed unexpectedly");

  static_assert(std::is_same<decltype(&Consumer::read), Batch (Consumer::*)() noexcept>::value,
                "Consumer::read signature changed unexpectedly");
  static_assert(std::is_same<decltype(&Consumer::read_for), Batch (Consumer::*)(std::chrono::nanoseconds) noexcept>::value,
                "Consumer::read_for signature changed unexpectedly");
  static_assert(
      std::is_same<decltype(&Consumer::read_until), Batch (Consumer::*)(std::chrono::steady_clock::time_point) noexcept>::value,
      "Consumer::read_until signature changed unexpectedly");

  static_assert(std::is_same<decltype(&Consumer::try_pop), bool (Consumer::*)(int&) noexcept>::value,
                "Consumer::try_pop signature changed unexpectedly");
  static_assert(std::is_same<decltype(&Consumer::pop_for), bool (Consumer::*)(int&, std::chrono::nanoseconds) noexcept>::value,
                "Consumer::pop_for signature changed unexpectedly");
}

}  // namespace


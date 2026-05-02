#include "zeroring/queue/v3_queue.h"

#include <gtest/gtest.h>

#include <string>

namespace {

using FixedStringQ = zeroring::v3::Queue<std::string, zeroring::v3::traits::mpmc_fixed>;
using VariableStringQ = zeroring::v3::Queue<std::string, zeroring::v3::traits::mpmc_variable>;

TEST(V3MpmcRuntimeTest, fixed_round_trip_with_class_object) {
  zeroring::v3::QueueOptions opt;
  opt.meta_capacity = 64;
  opt.payload_capacity = 4;
  const auto queue = FixedStringQ::Create(opt);

  FixedStringQ::Producer producer(queue);
  FixedStringQ::Consumer consumer(queue);

  auto reservation = producer.reserve(2);
  ASSERT_TRUE(reservation);
  auto* ptr = reservation.raw_objects();
  ASSERT_NE(ptr, nullptr);
  ptr[0] = "fixed-a";
  ptr[1] = "fixed-b";
  reservation.commit(2);

  auto batch = consumer.read();
  ASSERT_TRUE(batch);
  auto c0 = batch.next();
  ASSERT_TRUE(c0);
  ASSERT_EQ(c0.size, 1u);
  ASSERT_EQ(c0.data[0], "fixed-a");
  auto c1 = batch.next();
  ASSERT_TRUE(c1);
  ASSERT_EQ(c1.size, 1u);
  ASSERT_EQ(c1.data[0], "fixed-b");
  ASSERT_FALSE(batch.next());
  batch.release();
}

TEST(V3MpmcRuntimeTest, variable_round_trip_with_class_object) {
  zeroring::v3::QueueOptions opt;
  opt.meta_capacity = 64;
  opt.payload_capacity = 64;
  const auto queue = VariableStringQ::Create(opt);

  VariableStringQ::Producer producer(queue);
  VariableStringQ::Consumer consumer(queue);

  auto reservation = producer.reserve(3);
  ASSERT_TRUE(reservation);
  auto* ptr = reservation.raw_objects();
  ASSERT_NE(ptr, nullptr);
  ptr[0] = "var-a";
  ptr[1] = "var-b";
  ptr[2] = "var-c";
  reservation.commit(3);

  auto batch = consumer.read();
  ASSERT_TRUE(batch);
  auto c = batch.next();
  ASSERT_TRUE(c);
  ASSERT_EQ(c.size, 3u);
  ASSERT_EQ(c.data[0], "var-a");
  ASSERT_EQ(c.data[1], "var-b");
  ASSERT_EQ(c.data[2], "var-c");
  ASSERT_FALSE(batch.next());
  batch.release();
}

}  // namespace


#include "zeroring/queue/v3_queue.h"

#include <gtest/gtest.h>

#include <atomic>
#include <string>

namespace {

struct Tracked {
  static std::atomic<int> live;

  Tracked() : value(0) { ++live; }
  explicit Tracked(int v) : value(v) { ++live; }
  Tracked(const Tracked&) = delete;
  Tracked& operator=(const Tracked&) = delete;
  Tracked(Tracked&& other) noexcept : value(other.value) { ++live; }
  Tracked& operator=(Tracked&& other) noexcept {
    if (this != &other) {
      value = other.value;
    }
    return *this;
  }
  ~Tracked() { --live; }

  int value;
};

std::atomic<int> Tracked::live{0};

TEST(V3SpscFixedRuntimeTest, reserve_commit_read_release_round_trip) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 8;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto reservation = producer.reserve(3);
  ASSERT_TRUE(reservation);
  ASSERT_TRUE(reservation.contiguous());

  int* ptr = reservation.raw_objects();
  ASSERT_NE(ptr, nullptr);
  ptr[0] = 10;
  ptr[1] = 20;
  ptr[2] = 30;
  reservation.commit(3);
  ASSERT_EQ(reservation.committed(), 3u);

  auto batch = consumer.read();
  ASSERT_TRUE(batch);
  ASSERT_EQ(batch.size(), 3u);

  auto chunk = batch.next();
  ASSERT_TRUE(chunk);
  ASSERT_EQ(chunk.size, 3u);
  ASSERT_EQ(chunk.data[0], 10);
  ASSERT_EQ(chunk.data[1], 20);
  ASSERT_EQ(chunk.data[2], 30);

  auto empty = batch.next();
  ASSERT_FALSE(empty);
  batch.release();

  auto none = consumer.read();
  ASSERT_FALSE(none);
}

TEST(V3SpscFixedRuntimeTest, emplace_and_pop_support_move_semantics) {
  using Queue = zeroring::v3::Queue<std::string, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 4;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  ASSERT_TRUE(producer.try_emplace("alpha"));
  ASSERT_TRUE(producer.try_push(std::string("beta")));

  std::string out;
  ASSERT_TRUE(consumer.try_pop(out));
  ASSERT_EQ(out, "alpha");

  ASSERT_TRUE(consumer.try_pop(out));
  ASSERT_EQ(out, "beta");

  ASSERT_FALSE(consumer.try_pop(out));
}

TEST(V3SpscFixedRuntimeTest, cancel_and_release_manage_object_lifetime) {
  using Queue = zeroring::v3::Queue<Tracked, zeroring::v3::traits::spsc_fixed>;

  Tracked::live.store(0);
  zeroring::v3::QueueOptions options;
  options.meta_capacity = 4;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto reservation = producer.reserve(2);
  ASSERT_TRUE(reservation);
  reservation.emplace_back(1);
  ASSERT_EQ(Tracked::live.load(), 1);
  reservation.cancel();
  ASSERT_EQ(Tracked::live.load(), 0);

  ASSERT_TRUE(producer.try_emplace(7));
  ASSERT_EQ(Tracked::live.load(), 1);
  auto batch = consumer.read();
  ASSERT_TRUE(batch);
  batch.release();
  ASSERT_EQ(Tracked::live.load(), 0);
}

TEST(V3SpscFixedRuntimeTest, close_rejects_new_reserve_and_allows_drain) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 4;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  ASSERT_TRUE(producer.try_push(42));
  queue->close();
  ASSERT_TRUE(queue->is_closed());

  auto failed = producer.reserve(1);
  ASSERT_FALSE(failed);

  int out = 0;
  ASSERT_TRUE(consumer.try_pop(out));
  ASSERT_EQ(out, 42);
  ASSERT_FALSE(consumer.try_pop(out));
}

TEST(V3SpscFixedRuntimeTest, trivial_bulk_batch_fast_path_round_trip) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 16;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  int src[6] = {1, 2, 3, 4, 5, 6};
  int dst[6] = {0, 0, 0, 0, 0, 0};

  ASSERT_TRUE(producer.try_push_batch(src, 6));
  ASSERT_EQ(consumer.try_pop_batch(dst, 6), 6u);
  for (size_t i = 0; i < 6; ++i) {
    ASSERT_EQ(dst[i], src[i]);
  }
}

TEST(V3SpscFixedRuntimeTest, non_trivial_bulk_batch_fast_path_rejects) {
  using Queue = zeroring::v3::Queue<std::string, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 8;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  std::string src[2] = {"a", "b"};
  std::string dst[2];

  ASSERT_FALSE(producer.try_push_batch(src, 2));
  ASSERT_EQ(consumer.try_pop_batch(dst, 2), 0u);
}

}  // namespace


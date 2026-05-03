#include "zeroring/queue/v3_queue.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <limits>
#include <stdexcept>
#include <string>
#include <utility>

namespace {

struct ContractTracked {
  static std::atomic<int> live;

  ContractTracked() : value(0) { ++live; }
  explicit ContractTracked(int v) : value(v) { ++live; }
  ContractTracked(const ContractTracked&) = delete;
  ContractTracked& operator=(const ContractTracked&) = delete;
  ContractTracked(ContractTracked&& other) noexcept : value(other.value) { ++live; }
  ContractTracked& operator=(ContractTracked&& other) noexcept {
    if (this != &other) {
      value = other.value;
    }
    return *this;
  }
  ~ContractTracked() { --live; }

  int value;
};

std::atomic<int> ContractTracked::live{0};

class V3BehaviorContractTest : public ::testing::Test {};

TEST_F(V3BehaviorContractTest, reserve_is_claim_only_no_eager_construction) {
  using Queue = zeroring::v3::Queue<ContractTracked, zeroring::v3::traits::spsc_fixed>;

  ContractTracked::live.store(0);
  zeroring::v3::QueueOptions options;
  options.meta_capacity = 8;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);

  ASSERT_EQ(ContractTracked::live.load(), 0);
  auto reservation = producer.reserve(4);
  ASSERT_TRUE(reservation);
  ASSERT_EQ(ContractTracked::live.load(), 0);
  reservation.cancel();
  ASSERT_EQ(ContractTracked::live.load(), 0);
}

TEST_F(V3BehaviorContractTest, commit_publishes_prefix_only) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 8;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto reservation = producer.reserve(3);
  ASSERT_TRUE(reservation);
  int* ptr = reservation.raw_objects();
  ASSERT_NE(ptr, nullptr);
  ptr[0] = 11;
  ptr[1] = 22;
  ptr[2] = 33;
  reservation.commit(2);

  auto batch = consumer.read();
  ASSERT_TRUE(batch);
  ASSERT_EQ(batch.size(), 2u);
  auto chunk = batch.next();
  ASSERT_TRUE(chunk);
  ASSERT_EQ(chunk.size, 2u);
  ASSERT_EQ(chunk.data[0], 11);
  ASSERT_EQ(chunk.data[1], 22);
  batch.release();

  auto none = consumer.read();
  ASSERT_FALSE(none);
}

TEST_F(V3BehaviorContractTest, cancel_destroys_unpublished_constructed_elements) {
  using Queue = zeroring::v3::Queue<ContractTracked, zeroring::v3::traits::spsc_fixed>;

  ContractTracked::live.store(0);
  zeroring::v3::QueueOptions options;
  options.meta_capacity = 4;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto reservation = producer.reserve(2);
  ASSERT_TRUE(reservation);
  reservation.emplace_back(1);
  reservation.emplace_back(2);
  ASSERT_EQ(ContractTracked::live.load(), 2);
  reservation.cancel();
  ASSERT_EQ(ContractTracked::live.load(), 0);

  auto none = consumer.read();
  ASSERT_FALSE(none);
}

TEST_F(V3BehaviorContractTest, release_is_only_reclamation_boundary) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 2;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  ASSERT_TRUE(producer.try_push(1));
  ASSERT_TRUE(producer.try_push(2));
  auto batch = consumer.read();
  ASSERT_TRUE(batch);

  auto blocked = producer.reserve_for(1, std::chrono::milliseconds(1));
  ASSERT_FALSE(blocked);

  batch.release();
  auto reservation = producer.reserve_for(1, std::chrono::milliseconds(1));
  ASSERT_TRUE(reservation);
  reservation.cancel();
}

TEST_F(V3BehaviorContractTest, raii_fallback_for_reservation_and_batch) {
  using QueueObj = zeroring::v3::Queue<ContractTracked, zeroring::v3::traits::spsc_fixed>;

  ContractTracked::live.store(0);
  zeroring::v3::QueueOptions options;
  options.meta_capacity = 1;
  auto queue_obj = QueueObj::Create(options);
  QueueObj::Producer producer_obj(queue_obj);
  {
    auto reservation = producer_obj.reserve(1);
    ASSERT_TRUE(reservation);
    reservation.emplace_back(99);
    ASSERT_EQ(ContractTracked::live.load(), 1);
  }
  ASSERT_EQ(ContractTracked::live.load(), 0);

  using QueueInt = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;
  auto queue_int = QueueInt::Create(options);
  QueueInt::Producer producer_int(queue_int);
  QueueInt::Consumer consumer_int(queue_int);
  ASSERT_TRUE(producer_int.try_push(7));
  {
    auto batch = consumer_int.read();
    ASSERT_TRUE(batch);
  }
  auto reservation = producer_int.reserve_for(1, std::chrono::milliseconds(1));
  ASSERT_TRUE(reservation);
  reservation.cancel();
}

TEST_F(V3BehaviorContractTest, close_rejects_new_reserve_and_allows_drain) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 4;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  ASSERT_TRUE(producer.try_push(5));
  queue->close();
  ASSERT_TRUE(queue->is_closed());

  auto fail = producer.reserve(1);
  ASSERT_FALSE(fail);

  int out = 0;
  ASSERT_TRUE(consumer.try_pop(out));
  ASSERT_EQ(out, 5);
  ASSERT_FALSE(consumer.try_pop(out));
}

TEST_F(V3BehaviorContractTest, timeout_paths_return_consistent_failures) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 1;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  ASSERT_TRUE(producer.try_push(1));
  auto timeout_reservation = producer.reserve_for(1, std::chrono::milliseconds(1));
  ASSERT_FALSE(timeout_reservation);

  int out = 0;
  ASSERT_TRUE(consumer.try_pop(out));
  ASSERT_EQ(out, 1);

  auto empty_batch = consumer.read_for(std::chrono::milliseconds(1));
  ASSERT_FALSE(empty_batch);
}

TEST_F(V3BehaviorContractTest, pop_move_semantics_and_object_lifetime) {
  using Queue = zeroring::v3::Queue<std::string, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 4;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  ASSERT_TRUE(producer.try_push(std::string("x")));
  ASSERT_TRUE(producer.try_push(std::string("y")));

  std::string out;
  ASSERT_TRUE(consumer.try_pop(out));
  ASSERT_EQ(out, "x");
  ASSERT_TRUE(consumer.pop_for(out, std::chrono::milliseconds(1)));
  ASSERT_EQ(out, "y");
  ASSERT_FALSE(consumer.try_pop(out));
}

TEST_F(V3BehaviorContractTest, spsc_fixed_rejects_oversized_capacity) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  if constexpr (sizeof(size_t) <= 4) {
    GTEST_SKIP() << "host size_t too small to express oversized test capacity";
  } else {
    zeroring::v3::QueueOptions options;
    options.meta_capacity = (size_t{1} << 31) + 1;
    ASSERT_THROW((void)Queue::Create(options), std::overflow_error);
  }
}

TEST_F(V3BehaviorContractTest, moved_from_reservation_fails_safely) {
  using Queue = zeroring::v3::Queue<int, zeroring::v3::traits::spsc_fixed>;

  zeroring::v3::QueueOptions options;
  options.meta_capacity = 4;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);

  auto reservation = producer.reserve(1);
  ASSERT_TRUE(reservation);
  auto moved = std::move(reservation);
  ASSERT_TRUE(moved);
  ASSERT_THROW((void)reservation.emplace_back(1), std::runtime_error);

  moved.cancel();
}

}  // namespace


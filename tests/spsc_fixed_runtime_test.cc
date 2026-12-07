#include <gtest/gtest.h>

#include <atomic>
#include <string>

#include "zeroring/spsc_ring.h"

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
  using Queue = zeroring::SpscRing<int>;

  zeroring::SpscOptions options;
  options.capacity = 8;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto reservation = producer.try_reserve(3);
  ASSERT_TRUE(reservation);
  ASSERT_TRUE(reservation.contiguous());

  int* ptr = reservation.raw_objects();
  ASSERT_NE(ptr, nullptr);
  ptr[0] = 10;
  ptr[1] = 20;
  ptr[2] = 30;
  reservation.commit(3);
  ASSERT_EQ(reservation.committed(), 3u);

  auto batch = consumer.try_read();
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

  auto none = consumer.try_read();
  ASSERT_FALSE(none);
}

TEST(V3SpscFixedRuntimeTest, emplace_and_pop_support_move_semantics) {
  using Queue = zeroring::SpscRing<std::string>;

  zeroring::SpscOptions options;
  options.capacity = 4;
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
  using Queue = zeroring::SpscRing<Tracked>;

  Tracked::live.store(0);
  zeroring::SpscOptions options;
  options.capacity = 4;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  auto reservation = producer.try_reserve(2);
  ASSERT_TRUE(reservation);
  reservation.emplace_back(1);
  ASSERT_EQ(Tracked::live.load(), 1);
  reservation.cancel();
  ASSERT_EQ(Tracked::live.load(), 0);

  ASSERT_TRUE(producer.try_emplace(7));
  ASSERT_EQ(Tracked::live.load(), 1);
  auto batch = consumer.try_read();
  ASSERT_TRUE(batch);
  batch.release();
  ASSERT_EQ(Tracked::live.load(), 0);
}

TEST(V3SpscFixedRuntimeTest, close_rejects_new_reserve_and_allows_drain) {
  using Queue = zeroring::SpscRing<int>;

  zeroring::SpscOptions options;
  options.capacity = 4;
  auto queue = Queue::Create(options);
  Queue::Producer producer(queue);
  Queue::Consumer consumer(queue);

  ASSERT_TRUE(producer.try_push(42));
  queue->close();
  ASSERT_TRUE(queue->is_closed());

  auto failed = producer.try_reserve(1);
  ASSERT_FALSE(failed);

  int out = 0;
  ASSERT_TRUE(consumer.try_pop(out));
  ASSERT_EQ(out, 42);
  ASSERT_FALSE(consumer.try_pop(out));
}

TEST(V3SpscFixedRuntimeTest, trivial_bulk_batch_fast_path_round_trip) {
  using Queue = zeroring::SpscRing<int>;

  zeroring::SpscOptions options;
  options.capacity = 16;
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

TEST(V3SpscFixedRuntimeTest, non_trivial_bulk_batch_round_trip_and_move_only_rejects) {
  using StringQueue = zeroring::SpscRing<std::string>;

  zeroring::SpscOptions options;
  options.capacity = 8;
  auto queue = StringQueue::Create(options);
  StringQueue::Producer producer(queue);
  StringQueue::Consumer consumer(queue);

  std::string src[3] = {"alpha", "beta-longer-string-payload", "gamma"};
  std::string dst[3];

  ASSERT_TRUE(producer.try_push_batch(src, 3));
  ASSERT_EQ(consumer.try_pop_batch(dst, 3), 3u);
  ASSERT_EQ(dst[0], "alpha");
  ASSERT_EQ(dst[1], "beta-longer-string-payload");
  ASSERT_EQ(dst[2], "gamma");

  // Move-only types cannot copy from `const T*` in try_push_batch.
  using MoveOnlyQueue = zeroring::SpscRing<std::unique_ptr<int>>;
  MoveOnlyQueue mq(options);
  MoveOnlyQueue::Producer mp(mq);
  std::unique_ptr<int> msrc[1];
  msrc[0] = std::make_unique<int>(7);
  ASSERT_FALSE(mp.try_push_batch(msrc, 1));
}

TEST(V3SpscFixedRuntimeTest, empty_ring_wrap_supports_full_capacity_contiguous_reservation) {
  zeroring::SpscOptions opt;
  opt.capacity = 8;
  zeroring::SpscRing<uint32_t> ring(opt);
  zeroring::SpscRing<uint32_t>::Producer prod(ring);
  zeroring::SpscRing<uint32_t>::Consumer cons(ring);

  // Move in/out to offset 5 so ring is 100% empty with tail=3 and head=5.
  for (uint32_t i = 1; i <= 5; ++i) {
    ASSERT_TRUE(prod.try_push(i));
    uint32_t v = 0;
    ASSERT_TRUE(cons.try_pop(v));
    ASSERT_EQ(v, i);
  }
  ASSERT_TRUE(ring.empty());

  // Reserve 6 (> tail=3 AND > head=5): must wrap cleanly to offset 0!
  auto r6 = prod.try_reserve(6);
  ASSERT_TRUE(r6);
  ASSERT_EQ(r6.capacity(), 6u);
  for (uint32_t i = 0; i < 6; ++i) {
    r6.emplace_back(100u + i);
  }
  r6.commit(6);

  // Follow-up write of remaining 2 slots before consumer reads must also succeed!
  auto r2 = prod.try_reserve(2);
  ASSERT_TRUE(r2);
  r2.emplace_back(106u);
  r2.emplace_back(107u);
  r2.commit(2);
  ASSERT_FALSE(prod.try_reserve(1));  // Ring is now 100% full (8/8).

  // Drain element-by-element via try_pop across the wrap boundary.
  for (uint32_t i = 0; i < 8; ++i) {
    uint32_t v = 0;
    ASSERT_TRUE(cons.try_pop(v));
    ASSERT_EQ(v, 100u + i);
  }
  ASSERT_TRUE(ring.empty());

  // Now move to offset 3 and reserve FULL capacity (8/8) contiguously on empty ring!
  for (uint32_t i = 0; i < 3; ++i) {
    ASSERT_TRUE(prod.try_push(i));
    uint32_t v = 0;
    ASSERT_TRUE(cons.try_pop(v));
    ASSERT_EQ(v, i);
  }
  auto r8 = prod.try_reserve(8);
  ASSERT_TRUE(r8);
  for (uint32_t i = 0; i < 8; ++i) {
    r8.emplace_back(200u + i);
  }
  r8.commit(8);
  ASSERT_FALSE(prod.try_reserve(1));

  uint32_t bulk[8]{};
  ASSERT_EQ(cons.try_pop_batch(bulk, 3), 3u);
  ASSERT_EQ(cons.try_pop_batch(bulk + 3, 5), 5u);
  for (uint32_t i = 0; i < 8; ++i) {
    ASSERT_EQ(bulk[i], 200u + i);
  }
  ASSERT_TRUE(ring.empty());
}

TEST(V3SpscFixedRuntimeTest, two_pass_stream_push_pop_across_wrap_and_readable) {
  // 1) Byte stream 2-pass write & read achieving 100% capacity across physical wraparound.
  {
    zeroring::SpscOptions opt;
    opt.capacity = 8;
    zeroring::SpscRing<std::byte> ring(opt);
    zeroring::SpscRing<std::byte>::Producer prod(ring);
    zeroring::SpscRing<std::byte>::Consumer cons(ring);

    // Advance in/out to offset 5 (tail = 3, head = 5).
    const char seed[5] = {'1', '2', '3', '4', '5'};
    char tmp[8]{};
    ASSERT_EQ(prod.try_write_stream(seed, 5), 5u);
    ASSERT_EQ(ring.readable(), 5u);
    ASSERT_EQ(cons.try_read_stream(tmp, 5), 5u);
    ASSERT_EQ(std::memcmp(tmp, seed, 5), 0);
    ASSERT_EQ(ring.readable(), 0u);

    // Now write 10 bytes into an 8B ring starting at offset 5 -> must write 8/8 (3 tail + 5 head)!
    const char payload[10] = {'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J'};
    ASSERT_EQ(prod.try_write_stream(payload, 10), 8u);
    ASSERT_EQ(ring.readable(), 8u);
    ASSERT_EQ(prod.try_write_stream(payload + 8, 2), 0u);

    // Pop 6 bytes across the wraparound in a single 2-pass call (3 tail + 3 head)!
    std::memset(tmp, 0, sizeof(tmp));
    ASSERT_EQ(cons.try_read_stream(tmp, 6), 6u);
    ASSERT_EQ(std::memcmp(tmp, "ABCDEF", 6), 0);
    ASSERT_EQ(ring.readable(), 2u);

    // Write 6 more bytes (filling back up to 8/8 across the wrap again) and drain all 8!
    const char more[6] = {'K', 'L', 'M', 'N', 'O', 'P'};
    ASSERT_EQ(prod.try_write_stream(more, 6), 6u);
    ASSERT_EQ(ring.readable(), 8u);

    std::memset(tmp, 0, sizeof(tmp));
    ASSERT_EQ(cons.try_read_stream(tmp, 8), 8u);
    ASSERT_EQ(std::memcmp(tmp, "GHKLMNOP", 8), 0);
    ASSERT_TRUE(ring.empty());
    ASSERT_EQ(ring.readable(), 0u);
  }

  // 2) Non-trivial copyable std::string 2-pass stream + move-only returns 0 cleanly.
  {
    zeroring::SpscOptions opt;
    opt.capacity = 4;
    zeroring::SpscRing<std::string> sring(opt);
    zeroring::SpscRing<std::string>::Producer sp(sring);
    zeroring::SpscRing<std::string>::Consumer sc(sring);

    ASSERT_TRUE(sp.try_push("s0"));
    ASSERT_TRUE(sp.try_push("s1"));
    ASSERT_TRUE(sp.try_push("s2"));
    std::string out[4];
    ASSERT_EQ(sc.try_pop_stream(out, 2), 2u);
    ASSERT_EQ(out[0], "s0");
    ASSERT_EQ(out[1], "s1");

    // in=3, out=2 -> 3 free slots split across wrap (1 tail at [3] + 2 head at [0..2]).
    const std::string src[4] = {"w0", "w1", "w2", "w3"};
    ASSERT_EQ(sp.try_push_stream(src, 4), 3u);
    ASSERT_EQ(sring.readable(), 4u);
    ASSERT_EQ(sc.try_pop_stream(out, 4), 4u);
    ASSERT_EQ(out[0], "s2");
    ASSERT_EQ(out[1], "w0");
    ASSERT_EQ(out[2], "w1");
    ASSERT_EQ(out[3], "w2");
    ASSERT_TRUE(sring.empty());

    zeroring::SpscRing<std::unique_ptr<int>> mring(opt);
    zeroring::SpscRing<std::unique_ptr<int>>::Producer mp(mring);
    std::unique_ptr<int> u[1] = {std::make_unique<int>(9)};
    ASSERT_EQ(mp.try_push_stream(u, 1), 0u);
  }
}

}  // namespace

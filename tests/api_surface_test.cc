#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <thread>
#include <type_traits>
#include <vector>

#include "zeroring/chunk_pool.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/pubsub_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/spsc_ring.h"

namespace {

TEST(V3ApiSurfaceTest, native_options_have_expected_defaults) {
  zeroring::SpscOptions spsc_opt;
  ASSERT_EQ(spsc_opt.capacity, 1024u);
  ASSERT_TRUE(spsc_opt.enable_notify);
  ASSERT_EQ(spsc_opt.wait_strategy, zeroring::WaitStrategy::kPark);
#if ZERORING_SINGLE_CORE
  ASSERT_EQ(spsc_opt.spin_limit, 0u);
#else
  ASSERT_EQ(spsc_opt.spin_limit, 16u);
#endif
  ASSERT_EQ(spsc_opt.park_duration, std::chrono::microseconds(50));
  ASSERT_EQ(spsc_opt.telemetry, zeroring::TelemetryLevel::kOff);
  ASSERT_NE(spsc_opt.memory, nullptr);

  zeroring::MpscOptions mpsc_opt;
  ASSERT_TRUE(mpsc_opt.enable_notify);
  ASSERT_EQ(mpsc_opt.wait_strategy, zeroring::WaitStrategy::kPark);
  ASSERT_EQ(mpsc_opt.telemetry, zeroring::TelemetryLevel::kOff);

  zeroring::MpmcOptions mpmc_opt;
  ASSERT_TRUE(mpmc_opt.enable_notify);
  ASSERT_EQ(mpmc_opt.wait_strategy, zeroring::WaitStrategy::kPark);
  ASSERT_EQ(mpmc_opt.overflow_policy, zeroring::OverflowPolicy::kWaitAllReaders);
  ASSERT_EQ(mpmc_opt.retention_policy, zeroring::RetentionPolicy::kDefault);
  ASSERT_EQ(mpmc_opt.telemetry, zeroring::TelemetryLevel::kOff);
  ASSERT_NE(mpmc_opt.memory, nullptr);

  zeroring::ZeroCopyBroadcastOptions zcb_opt;
  static_assert(std::is_same_v<zeroring::ZeroCopyBroadcast<int>::Options, zeroring::ZeroCopyBroadcastOptions>);
  ASSERT_EQ(zcb_opt.ring_capacity, 16u);


}

TEST(V3ApiSurfaceTest, producer_and_consumer_signatures_are_present) {
  using Ring = zeroring::MpmcRing<int>;
  using Producer = Ring::Producer;
  using Consumer = Ring::Consumer;
  using Subscriber = Ring::Subscriber;
  using Reservation = Ring::Reservation;
  using Batch = Ring::Batch;

  static_assert(std::is_same_v<zeroring::ByteSpscRing, zeroring::SpscRing<std::byte>>);
  static_assert(std::is_same_v<zeroring::ByteMpscRing, zeroring::MpscRing<std::byte>>);
  static_assert(std::is_same_v<zeroring::ByteMpmcRing, zeroring::MpmcRing<std::byte>>);

  static_assert(std::is_same<decltype(&Ring::Create), std::shared_ptr<Ring> (*)(const zeroring::MpmcOptions&)>::value,
                "MpmcRing::Create signature changed unexpectedly");

  static_assert(std::is_same<decltype(&Producer::try_reserve), Reservation (Producer::*)(size_t) noexcept>::value,
                "Producer::try_reserve signature changed unexpectedly");
  static_assert(std::is_same<decltype(&Producer::reserve), Reservation (Producer::*)(size_t) noexcept>::value,
                "Producer::reserve signature changed unexpectedly");
  static_assert(std::is_same<decltype(&Producer::reserve_for),
                             Reservation (Producer::*)(size_t, std::chrono::nanoseconds) noexcept>::value,
                "Producer::reserve_for signature changed unexpectedly");
  static_assert(std::is_same<decltype(&Producer::reserve_until),
                             Reservation (Producer::*)(size_t, std::chrono::steady_clock::time_point) noexcept>::value,
                "Producer::reserve_until signature changed unexpectedly");

  static_assert(std::is_same<decltype(&zeroring::SpscRing<int>::Producer::try_reserve),
                             zeroring::SpscRing<int>::Reservation (zeroring::SpscRing<int>::Producer::*)(
                                 size_t) noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::SpscRing<int>::Producer::reserve),
                             zeroring::SpscRing<int>::Reservation (zeroring::SpscRing<int>::Producer::*)(
                                 size_t) noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::SpscRing<int>::Consumer::try_read),
                             zeroring::SpscRing<int>::Batch (zeroring::SpscRing<int>::Consumer::*)() noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::SpscRing<int>::Consumer::read),
                             zeroring::SpscRing<int>::Batch (zeroring::SpscRing<int>::Consumer::*)() noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::MpscRing<int>::Producer::try_reserve),
                             zeroring::MpscRing<int>::Reservation (zeroring::MpscRing<int>::Producer::*)(
                                 size_t) noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::MpscRing<int>::Producer::reserve),
                             zeroring::MpscRing<int>::Reservation (zeroring::MpscRing<int>::Producer::*)(
                                 size_t) noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::MpscRing<int>::Consumer::try_read),
                             zeroring::MpscRing<int>::Batch (zeroring::MpscRing<int>::Consumer::*)() noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::MpscRing<int>::Consumer::read),
                             zeroring::MpscRing<int>::Batch (zeroring::MpscRing<int>::Consumer::*)() noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::ShardedMpscRing<int>::Producer::try_reserve),
                             zeroring::ShardedMpscRing<int>::Reservation (zeroring::ShardedMpscRing<int>::Producer::*)(
                                 size_t) noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::ShardedMpscRing<int>::Producer::reserve),
                             zeroring::ShardedMpscRing<int>::Reservation (zeroring::ShardedMpscRing<int>::Producer::*)(
                                 size_t) noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::ShardedMpscRing<int>::Consumer::try_read),
                             zeroring::ShardedMpscRing<int>::Batch (
                                 zeroring::ShardedMpscRing<int>::Consumer::*)() noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::ShardedMpscRing<int>::Consumer::read),
                             zeroring::ShardedMpscRing<int>::Batch (
                                 zeroring::ShardedMpscRing<int>::Consumer::*)() noexcept>::value);

  static_assert(std::is_same<decltype(&Producer::flush), bool (Producer::*)(std::chrono::nanoseconds) noexcept>::value,
                "MpmcRing::Producer::flush must return bool");
  static_assert(std::is_same<decltype(&zeroring::SpscRing<int>::Producer::flush),
                             bool (zeroring::SpscRing<int>::Producer::*)(std::chrono::nanoseconds) noexcept>::value,
                "SpscRing::Producer::flush must return bool");
  static_assert(std::is_same<decltype(&zeroring::MpscRing<int>::Producer::flush),
                             bool (zeroring::MpscRing<int>::Producer::*)(std::chrono::nanoseconds) noexcept>::value,
                "MpscRing::Producer::flush must return bool");
  static_assert(
      std::is_same<decltype(&zeroring::ShardedMpscRing<int>::Producer::flush),
                   bool (zeroring::ShardedMpscRing<int>::Producer::*)(std::chrono::nanoseconds) noexcept>::value,
      "ShardedMpscRing::Producer::flush must return bool");
  static_assert(std::is_same<decltype(&zeroring::PubSubRing<int>::Publisher::flush),
                             bool (zeroring::PubSubRing<int>::Publisher::*)(std::chrono::nanoseconds) noexcept>::value,
                "PubSubRing::Publisher::flush must return bool");

  static_assert(std::is_same<decltype(static_cast<bool (Producer::*)(const int&) noexcept>(&Producer::try_push)),
                             bool (Producer::*)(const int&) noexcept>::value,
                "Producer::try_push(const T&) signature changed unexpectedly");
  static_assert(std::is_same<decltype(static_cast<bool (Producer::*)(int&&) noexcept>(&Producer::try_push)),
                             bool (Producer::*)(int&&) noexcept>::value,
                "Producer::try_push(T&&) signature changed unexpectedly");

  static_assert(std::is_same<decltype(&Consumer::try_read), Batch (Consumer::*)() noexcept>::value,
                "Consumer::try_read signature changed unexpectedly");
  static_assert(std::is_same<decltype(&Consumer::read), Batch (Consumer::*)() noexcept>::value,
                "Consumer::read signature changed unexpectedly");
  static_assert(
      std::is_same<decltype(&Consumer::read_for), Batch (Consumer::*)(std::chrono::nanoseconds) noexcept>::value,
      "Consumer::read_for signature changed unexpectedly");
  static_assert(std::is_same<decltype(&Consumer::read_until),
                             Batch (Consumer::*)(std::chrono::steady_clock::time_point) noexcept>::value,
                "Consumer::read_until signature changed unexpectedly");
  static_assert(std::is_same<decltype(&zeroring::PubSubRing<int>::Subscriber::read),
                             zeroring::PubSubReadResult (zeroring::PubSubRing<int>::Subscriber::*)(
                                 int*, size_t) noexcept>::value);

  static_assert(std::is_same<decltype(&Consumer::try_pop), bool (Consumer::*)(int&) noexcept>::value,
                "Consumer::try_pop signature changed unexpectedly");
  static_assert(
      std::is_same<decltype(&Consumer::pop_for), bool (Consumer::*)(int&, std::chrono::nanoseconds) noexcept>::value,
      "Consumer::pop_for signature changed unexpectedly");

  // Unified uint64_t dropped_frames() / dropped_bytes() across all engines.
  static_assert(std::is_same<decltype(&Consumer::dropped_frames), uint64_t (Consumer::*)() const noexcept>::value);
  static_assert(std::is_same<decltype(&Consumer::dropped_bytes), uint64_t (Consumer::*)() const noexcept>::value);
  static_assert(std::is_same<decltype(&Subscriber::dropped_frames), uint64_t (Subscriber::*)() const noexcept>::value);
  static_assert(std::is_same<decltype(&Subscriber::dropped_bytes), uint64_t (Subscriber::*)() const noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::PubSubRing<int>::Subscriber::dropped_bytes),
                             uint64_t (zeroring::PubSubRing<int>::Subscriber::*)() const noexcept>::value);
  static_assert(std::is_same<decltype(&zeroring::ZeroCopyBroadcast<int>::Subscriber::dropped_frames),
                             uint64_t (zeroring::ZeroCopyBroadcast<int>::Subscriber::*)() const noexcept>::value);

  // Unified 0/1 feature macros on host.
  static_assert(ZERORING_ENABLE_TELEMETRY == 1 || ZERORING_ENABLE_TELEMETRY == 0);
  static_assert(ZERORING_HAS_PMR == 1 || ZERORING_HAS_PMR == 0);
  static_assert(ZERORING_SINGLE_CORE == 1 || ZERORING_SINGLE_CORE == 0);
  static_assert(ZERORING_ENABLE_TEST_HOOKS == 1 || ZERORING_ENABLE_TEST_HOOKS == 0);

  // Unified valid() + explicit operator bool() across all handles.
  auto assert_handle_bool = [](auto* tag) {
    using H = std::remove_pointer_t<decltype(tag)>;
    static_assert(std::is_same<decltype(&H::valid), bool (H::*)() const noexcept>::value);
    static_assert(std::is_constructible_v<bool, const H&>);
    static_assert(!std::is_convertible_v<const H&, bool>);
  };
  assert_handle_bool(static_cast<zeroring::SpscRing<int>::Producer*>(nullptr));
  assert_handle_bool(static_cast<zeroring::SpscRing<int>::Consumer*>(nullptr));
  assert_handle_bool(static_cast<zeroring::MpscRing<int>::Producer*>(nullptr));
  assert_handle_bool(static_cast<zeroring::MpscRing<int>::Consumer*>(nullptr));
  assert_handle_bool(static_cast<zeroring::ShardedMpscRing<int>::Producer*>(nullptr));
  assert_handle_bool(static_cast<zeroring::ShardedMpscRing<int>::Consumer*>(nullptr));
  assert_handle_bool(static_cast<zeroring::MpmcRing<int>::Producer*>(nullptr));
  assert_handle_bool(static_cast<zeroring::MpmcRing<int>::Consumer*>(nullptr));
  assert_handle_bool(static_cast<zeroring::MpmcRing<int>::Subscriber*>(nullptr));
  assert_handle_bool(static_cast<zeroring::PubSubRing<int>::Publisher*>(nullptr));
  assert_handle_bool(static_cast<zeroring::PubSubRing<int>::Subscriber*>(nullptr));
  assert_handle_bool(static_cast<zeroring::ZeroCopyBroadcast<int>::Subscriber*>(nullptr));
}

TEST(V3ApiSurfaceTest, spsc_byte_helpers_and_pubsub_parity) {
  // 1. SpscRing<std::byte> byte/POD write helpers + valid()/operator bool().
  zeroring::SpscOptions spsc_opt;
  spsc_opt.capacity = 64u;
  auto spsc = zeroring::ByteSpscRing::Create(spsc_opt);
  ASSERT_NE(spsc, nullptr);
  zeroring::ByteSpscRing::Producer prod(spsc);
  zeroring::ByteSpscRing::Consumer cons(spsc);
  ASSERT_TRUE(prod.valid());
  ASSERT_TRUE(static_cast<bool>(prod));
  ASSERT_TRUE(cons.valid());
  ASSERT_TRUE(static_cast<bool>(cons));

  struct PodMsg {
    uint32_t id;
    uint32_t value;
  };
  const PodMsg p1{1u, 111u};
  const PodMsg p2{2u, 222u};
  const PodMsg p3{3u, 333u};
  const PodMsg p4{4u, 444u};
  ASSERT_TRUE(prod.try_write_bytes(&p1, sizeof(p1)));
  ASSERT_TRUE(prod.write_bytes_for(&p2, sizeof(p2), std::chrono::milliseconds(10)));
  ASSERT_TRUE(prod.try_write_pod(p3));
  prod.write_bytes(nullptr, 0u);
  prod.write_bytes(&p4, sizeof(p4));

  std::array<std::byte, sizeof(PodMsg) * 4u> out_buf{};
  size_t got = 0u;
  while (got < out_buf.size()) {
    auto batch = cons.try_read();
    ASSERT_TRUE(batch);
    while (auto chunk = batch.next()) {
      std::memcpy(out_buf.data() + got, chunk.data, chunk.size);
      got += chunk.size;
    }
    batch.release();
  }
  PodMsg r1{};
  PodMsg r2{};
  PodMsg r3{};
  PodMsg r4{};
  std::memcpy(&r1, out_buf.data(), sizeof(PodMsg));
  std::memcpy(&r2, out_buf.data() + sizeof(PodMsg), sizeof(PodMsg));
  std::memcpy(&r3, out_buf.data() + sizeof(PodMsg) * 2u, sizeof(PodMsg));
  std::memcpy(&r4, out_buf.data() + sizeof(PodMsg) * 3u, sizeof(PodMsg));
  ASSERT_EQ(r1.id, 1u);
  ASSERT_EQ(r1.value, 111u);
  ASSERT_EQ(r2.id, 2u);
  ASSERT_EQ(r2.value, 222u);
  ASSERT_EQ(r3.id, 3u);
  ASSERT_EQ(r3.value, 333u);
  ASSERT_EQ(r4.id, 4u);
  ASSERT_EQ(r4.value, 444u);

  // 2. PubSubRing: notify_subscribers(), has_data(), read_until(), blocking pop().
  zeroring::PubSubOptions ps_opt;
  ps_opt.capacity_bytes = 512u;
  auto ps = zeroring::PubSubRing<uint32_t>::Create(ps_opt);
  ASSERT_NE(ps, nullptr);
  zeroring::PubSubRing<uint32_t>::Publisher pub(ps);
  zeroring::PubSubRing<uint32_t>::Subscriber sub(ps, zeroring::SubscribeStart::kTail);
  ASSERT_TRUE(static_cast<bool>(pub));
  ASSERT_TRUE(static_cast<bool>(sub));
  ASSERT_FALSE(sub.has_data());

  const auto short_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(5);
  uint32_t tmp = 0u;
  ASSERT_FALSE(static_cast<bool>(sub.read_until(&tmp, 1u, short_deadline)));

  std::thread writer1([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    (void)pub.publish(77u);
  });

  uint32_t v1 = 0u;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
  auto rr = sub.read_until(&v1, 1u, deadline);
  writer1.join();
  ASSERT_TRUE(static_cast<bool>(rr));
  ASSERT_EQ(v1, 77u);
  ASSERT_FALSE(sub.has_data());

  ASSERT_TRUE(pub.publish(88u));
  ASSERT_TRUE(sub.has_data());

  uint32_t v2 = 0u;
  uint64_t dropped = 99u;
  ASSERT_TRUE(sub.pop(v2, &dropped));
  ASSERT_EQ(v2, 88u);
  ASSERT_EQ(dropped, 0u);
  ASSERT_FALSE(sub.has_data());

  std::thread writer2([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    (void)pub.publish(99u);
  });
  uint32_t v3 = 0u;
  const bool popped = sub.pop(v3, &dropped);
  writer2.join();
  ASSERT_TRUE(popped);
  ASSERT_EQ(v3, 99u);
  ASSERT_EQ(dropped, 0u);

  ps->notify_subscribers();
  ps->close();
  ASSERT_FALSE(sub.pop(v2));
}


TEST(V3ApiSurfaceTest, posix_blocking_reserve_read_and_batch2_invariants) {
  // 1. SpscRing / MpscRing / ShardedMpscRing / MpmcRing blocking reserve() + read() + impossible request pre-check.
  {
    zeroring::SpscOptions opt;
    opt.capacity = 4u;
    auto q = zeroring::SpscRing<int>::Create(opt);
    zeroring::SpscRing<int>::Producer p(q);
    zeroring::SpscRing<int>::Consumer c(q);
    ASSERT_FALSE(p.reserve(0u));
    ASSERT_FALSE(p.reserve(100u));
    ASSERT_FALSE(p.reserve_for(100u, std::chrono::milliseconds(5)));
    for (int i = 0; i < 4; ++i) ASSERT_TRUE(p.try_push(i));
    std::thread drainer([&]() {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      auto b = c.read();
      ASSERT_TRUE(b);
      b.release();
    });
    auto r = p.reserve(2u);
    drainer.join();
    ASSERT_TRUE(r);
    r.emplace_back(42);
    r.emplace_back(43);
    r.commit(2u);
    auto b = c.read();
    ASSERT_TRUE(b);
    ASSERT_EQ(b.size(), 2u);
    b.release();
    q->close();
    ASSERT_FALSE(c.read());
    ASSERT_FALSE(p.reserve(1u));
  }

  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 256u;
    auto q = zeroring::MpscRing<int>::Create(opt);
    zeroring::MpscRing<int>::Producer p(q);
    zeroring::MpscRing<int>::Consumer c(q);
    ASSERT_FALSE(p.reserve(0u));
    ASSERT_FALSE(p.reserve(10000u));
    std::thread writer([&]() {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      auto r = p.reserve(2u);
      ASSERT_TRUE(r);
      r.emplace_back(7);
      r.emplace_back(8);
      r.commit(2u);
    });
    auto b = c.read();
    writer.join();
    ASSERT_TRUE(b);
    ASSERT_EQ(b.size(), 2u);
    b.release();
    q->close();
    ASSERT_FALSE(c.read());
  }

  {
    zeroring::ShardedMpscOptions opt;
    opt.shard_capacity = 8u;
    opt.num_shards = 2u;
    auto q = zeroring::ShardedMpscRing<int>::Create(opt);
    zeroring::ShardedMpscRing<int>::Producer p(q);
    zeroring::ShardedMpscRing<int>::Consumer c(q);
    ASSERT_FALSE(p.reserve(0u));
    ASSERT_FALSE(p.reserve(1000u));
    std::thread writer([&]() {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      auto r = p.reserve(2u);
      ASSERT_TRUE(r);
      r.emplace_back(11);
      r.emplace_back(12);
      r.commit(2u);
    });
    auto b = c.read();
    writer.join();
    ASSERT_TRUE(b);
    ASSERT_EQ(b.size(), 2u);
    b.release();
    q->close();
    ASSERT_FALSE(c.read());
  }

  // 2. PubSubRing: SubscribeStart::kLatestSample starts at latest published frame + blocking read().
  {
    zeroring::PubSubOptions opt;
    opt.capacity_bytes = 512u;
    auto ps = zeroring::PubSubRing<uint32_t>::Create(opt);
    zeroring::PubSubRing<uint32_t>::Publisher pub(ps);
    ASSERT_TRUE(pub.publish(10u));
    ASSERT_TRUE(pub.publish(20u));
    ASSERT_TRUE(pub.publish(30u));

    zeroring::PubSubRing<uint32_t>::Subscriber sub_latest(ps, zeroring::SubscribeStart::kLatestSample);
    uint32_t val = 0u;
    auto rr = sub_latest.try_read(&val, 1u);
    ASSERT_TRUE(static_cast<bool>(rr));
    ASSERT_EQ(val, 30u);
    ASSERT_FALSE(sub_latest.has_data());

    std::thread writer([&]() {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      (void)pub.publish(40u);
    });
    auto rr2 = sub_latest.read(&val, 1u);
    writer.join();
    ASSERT_TRUE(static_cast<bool>(rr2));
    ASSERT_EQ(val, 40u);
    ps->close();
    ASSERT_FALSE(static_cast<bool>(sub_latest.read(&val, 1u)));
  }

  // 3. MpmcRing: pending_ handoff on try_pop->try_read, kAtLeastOneConsumed+kLatest no deadlock,
  //    cumulative Subscriber::dropped_bytes(), and rejecting kExclusiveSubBit in Consumer.
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 256u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer prod(ring);
    zeroring::MpmcRing<uint32_t>::Consumer bad_cons(ring, 0x80000001u);
    ASSERT_FALSE(bad_cons.valid());

    zeroring::MpmcRing<uint32_t>::Consumer cons(
        ring, zeroring::ConsumerOptions{0u, zeroring::SubscribeStart::kOldestAvailable,
                                        zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kSequential});
    zeroring::MpmcRing<uint32_t>::Subscriber sub(
        ring, zeroring::SubscriberOptions{zeroring::SubscribeStart::kOldestAvailable,
                                          zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kLatest});
    ASSERT_TRUE(cons.valid());
    ASSERT_TRUE(sub.valid());

    {
      auto r = prod.try_reserve(3u);
      ASSERT_TRUE(r);
      r.emplace_back(1u);
      r.emplace_back(2u);
      r.emplace_back(3u);
      r.commit(3u);
    }
    uint32_t first = 0u;
    ASSERT_TRUE(cons.try_pop(first));
    ASSERT_EQ(first, 1u);
    auto rem_batch = cons.try_read();
    ASSERT_TRUE(rem_batch);
    ASSERT_EQ(rem_batch.size(), 2u);
    auto ch = rem_batch.next();
    ASSERT_TRUE(ch);
    ASSERT_EQ(ch.size, 2u);
    ASSERT_EQ(ch.data[0], 2u);
    ASSERT_EQ(ch.data[1], 3u);
    rem_batch.release();

    // Push enough frames to force kLatest skips + ensure kAtLeastOneConsumed does NOT stall reclamation.
    for (uint32_t seq = 10u; seq < 16u; ++seq) {
      ASSERT_TRUE(prod.try_push(seq));
    }
    uint32_t latest_val = 0u;
    auto sub_rr = sub.try_read(&latest_val, 1u);
    ASSERT_TRUE(static_cast<bool>(sub_rr));
    ASSERT_EQ(latest_val, 15u);
    ASSERT_GT(sub_rr.dropped_bytes, 0u);
    ASSERT_EQ(sub.dropped_bytes(), sub_rr.dropped_bytes);
    // Drain remaining frames from cons so ring reclaims past skipped frames without stalling.
    while (auto b = cons.try_read()) {
      b.release();
    }
    for (uint32_t seq = 20u; seq < 40u; ++seq) {
      ASSERT_TRUE(prod.try_push(seq));
      while (auto b = cons.try_read()) b.release();
      auto sb = sub.try_read();
      if (sb) sb.release();
    }
    ASSERT_GT(sub.dropped_bytes(), 0u);
  }

  // 4. ZeroCopyBroadcast rejects foreign ChunkPool SharedChunk.
  {
    zeroring::ZeroCopyBroadcastOptions zopt;
    zopt.extra_chunks = 4u;
    zopt.chunk_elements = 8u;
    zopt.ring_capacity = 8u;
    zeroring::ZeroCopyBroadcast<uint32_t> topic_a(zopt);
    zeroring::ZeroCopyBroadcast<uint32_t> topic_b(zopt);
    auto foreign = topic_b.allocate();
    ASSERT_TRUE(foreign);
    foreign.emplace_back(99u);
    auto shared_foreign = std::move(foreign).share();
    ASSERT_FALSE(topic_a.publish_shared(std::move(shared_foreign)));
  }
}

TEST(V3ApiSurfaceTest, ModernCppRangeForSpanAndBatchForEachConsumeAll) {
  // 1. SpscRing: Chunk range-for, C++20 span(), and Batch::consume_all()
  {
    zeroring::SpscOptions opt{};
    opt.capacity = 16u;
    auto ring = zeroring::SpscRing<uint32_t>::Create(opt);
    zeroring::SpscRing<uint32_t>::Producer prod(ring);
    zeroring::SpscRing<uint32_t>::Consumer cons(ring);
    for (uint32_t i = 1u; i <= 5u; ++i) {
      ASSERT_TRUE(prod.try_push(i));
    }
    uint32_t sum = 0u;
    auto b = cons.try_read();
    ASSERT_TRUE(static_cast<bool>(b));
    b.consume_all([&](uint32_t v) { sum += v; });
    ASSERT_FALSE(static_cast<bool>(b));
    ASSERT_EQ(sum, 15u);
    ASSERT_TRUE(ring->empty());
  }

  // 2. MpscRing & ShardedMpscRing & MpmcRing: Batch::for_each + consume_all + Chunk range-for/span
  {
    zeroring::MpscOptions opt{};
    opt.capacity_bytes = 256u;
    auto mpsc = zeroring::MpscRing<uint32_t>::Create(opt);
    zeroring::MpscRing<uint32_t>::Producer p(mpsc);
    zeroring::MpscRing<uint32_t>::Consumer c(mpsc);
    ASSERT_TRUE(p.try_push(10u));
    ASSERT_TRUE(p.try_push(20u));
    uint32_t sum = 0u;
    auto b = c.try_read();
    ASSERT_TRUE(static_cast<bool>(b));
    b.consume_all([&](uint32_t v) { sum += v; });
    ASSERT_EQ(sum, 30u);
    ASSERT_TRUE(mpsc->empty());
  }
  {
    zeroring::ShardedMpscOptions opt{};
    opt.shard_capacity = 8u;
    opt.num_shards = 2u;
    auto sh = zeroring::ShardedMpscRing<uint32_t, 2>::Create(opt);
    zeroring::ShardedMpscRing<uint32_t, 2>::Producer p(sh);
    zeroring::ShardedMpscRing<uint32_t, 2>::Consumer c(sh);
    ASSERT_TRUE(p.try_push(7u));
    ASSERT_TRUE(p.try_push(8u));
    uint32_t sum = 0u;
    auto b = c.try_read();
    ASSERT_TRUE(static_cast<bool>(b));
    b.consume_all([&](uint32_t v) { sum += v; });
    ASSERT_EQ(sum, 15u);
    ASSERT_TRUE(sh->empty());
  }
  {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 256u;
    auto mpmc = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer p(mpmc);
    zeroring::MpmcRing<uint32_t>::Consumer c(mpmc);
    ASSERT_TRUE(p.try_push(3u));
    ASSERT_TRUE(p.try_push(4u));
    uint32_t sum = 0u;
    auto b = c.try_read();
    ASSERT_TRUE(static_cast<bool>(b));
    while (auto ch = b.next()) {
      for (uint32_t v : ch) sum += v;
#if ZERORING_HAS_SPAN
      ASSERT_EQ(ch.span().size(), ch.size);
#endif
    }
    b.release();
    ASSERT_EQ(sum, 7u);
  }

  // 3. ChunkPool / ZeroCopyBroadcast: ChunkLease & SharedChunk range-for + span()
  {
    zeroring::ZeroCopyBroadcastOptions zopt;
    zopt.ring_capacity = 4u;
    zopt.extra_chunks = 4u;
    zopt.chunk_elements = 4u;
    auto zcb = zeroring::ZeroCopyBroadcast<uint32_t>::Create(zopt);
    zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber sub(zcb, zeroring::SubscribeStart::kOldestAvailable);
    auto lease = zcb->allocate();
    ASSERT_TRUE(static_cast<bool>(lease));
    lease.emplace_back(11u);
    lease.emplace_back(22u);
    uint32_t lease_sum = 0u;
    for (uint32_t v : lease) lease_sum += v;
    ASSERT_EQ(lease_sum, 33u);
#if ZERORING_HAS_SPAN
    ASSERT_EQ(lease.span().size(), 2u);
#endif
    ASSERT_TRUE(zcb->publish(std::move(lease)));
    auto sc = sub.try_read();
    ASSERT_TRUE(static_cast<bool>(sc));
    uint32_t sc_sum = 0u;
    for (uint32_t v : sc) sc_sum += v;
    ASSERT_EQ(sc_sum, 33u);
#if ZERORING_HAS_SPAN
    ASSERT_EQ(sc.span().size(), 2u);
#endif
  }

}


}  // namespace

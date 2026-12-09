#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/spsc_ring.h"

namespace {

// Strict non-default-constructible, move-only, lifetime-tracked type.
struct NonDefaultMoveOnly {
  static std::atomic<int> live;
  static std::atomic<int> throw_on_value;

  NonDefaultMoveOnly() = delete;
  NonDefaultMoveOnly(int id, std::string payload) : id_(id), payload_(std::move(payload)) {
    if (throw_on_value.load(std::memory_order_relaxed) == id) {
      throw std::runtime_error("injected ctor failure");
    }
    live.fetch_add(1, std::memory_order_relaxed);
  }
  NonDefaultMoveOnly(const NonDefaultMoveOnly&) = delete;
  NonDefaultMoveOnly& operator=(const NonDefaultMoveOnly&) = delete;

  NonDefaultMoveOnly(NonDefaultMoveOnly&& other) noexcept : id_(other.id_), payload_(std::move(other.payload_)) {
    other.id_ = -1;
    live.fetch_add(1, std::memory_order_relaxed);
  }
  NonDefaultMoveOnly& operator=(NonDefaultMoveOnly&& other) noexcept {
    if (this != &other) {
      id_ = other.id_;
      payload_ = std::move(other.payload_);
      other.id_ = -1;
    }
    return *this;
  }

  ~NonDefaultMoveOnly() { live.fetch_sub(1, std::memory_order_relaxed); }

  int id() const noexcept { return id_; }
  const std::string& payload() const noexcept { return payload_; }

 private:
  int id_;
  std::string payload_;
};

std::atomic<int> NonDefaultMoveOnly::live{0};
std::atomic<int> NonDefaultMoveOnly::throw_on_value{-999999};

// Custom PMR counting memory resource to verify every byte is allocated and freed via PMR.
class CountingMemoryResource final : public std::pmr::memory_resource {
 public:
  std::atomic<size_t> alloc_calls{0};
  std::atomic<size_t> dealloc_calls{0};
  std::atomic<size_t> bytes_in_use{0};

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    alloc_calls.fetch_add(1, std::memory_order_relaxed);
    bytes_in_use.fetch_add(bytes, std::memory_order_relaxed);
    return std::pmr::get_default_resource()->allocate(bytes, alignment);
  }

  void do_deallocate(void* p, size_t bytes, size_t alignment) override {
    dealloc_calls.fetch_add(1, std::memory_order_relaxed);
    bytes_in_use.fetch_sub(bytes, std::memory_order_relaxed);
    std::pmr::get_default_resource()->deallocate(p, bytes, alignment);
  }

  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};

// Static concept checks across all native ring engines.
static_assert(zeroring::is_zeroring_queue_v<zeroring::SpscRing<int>>);
static_assert(zeroring::is_zeroring_queue_v<zeroring::MpscRing<int>>);
static_assert(zeroring::is_zeroring_queue_v<zeroring::MpscRing<std::byte>>);
static_assert(zeroring::is_zeroring_queue_v<zeroring::ShardedMpscRing<int>>);
static_assert(zeroring::is_zeroring_queue_v<zeroring::ShardedMpscRing<std::byte, 4>>);
static_assert(zeroring::is_zeroring_queue_v<zeroring::MpmcRing<int>>);
static_assert(zeroring::is_zeroring_queue_v<zeroring::MpmcRing<std::byte>>);

// Engine adapters for full-matrix TYPED_TEST_SUITE.
struct SpscEngineTag {
  template <typename T>
  using Queue = zeroring::SpscRing<T>;

  template <typename T>
  static std::shared_ptr<Queue<T>> Create(size_t capacity, size_t /*max_batch*/,
                                          std::pmr::memory_resource* mr = std::pmr::get_default_resource(),
                                          zeroring::TelemetryLevel tel = zeroring::TelemetryLevel::kOff,
                                          bool enable_notify = true) {
    zeroring::SpscOptions opt;
    opt.capacity = capacity;
    opt.memory = mr;
    opt.telemetry = tel;
    opt.enable_notify = enable_notify;
    return Queue<T>::Create(opt);
  }
  static constexpr bool kMultiProducer = false;
  static constexpr bool kMultiConsumer = false;
};

struct MpscFrameEngineTag {
  template <typename T>
  using Queue = zeroring::MpscRing<T>;

  template <typename T>
  static std::shared_ptr<Queue<T>> Create(size_t capacity, size_t /*max_batch*/,
                                          std::pmr::memory_resource* mr = std::pmr::get_default_resource(),
                                          zeroring::TelemetryLevel tel = zeroring::TelemetryLevel::kOff,
                                          bool enable_notify = true) {
    zeroring::MpscOptions opt;
    opt.capacity = capacity;
    opt.memory = mr;
    opt.telemetry = tel;
    opt.enable_notify = enable_notify;
    return Queue<T>::Create(opt);
  }
  static constexpr bool kMultiProducer = true;
  static constexpr bool kMultiConsumer = false;
};

struct ShardedMpscEngineTag {
  template <typename T>
  using Queue = zeroring::ShardedMpscRing<T, 8>;

  template <typename T>
  static std::shared_ptr<Queue<T>> Create(size_t capacity, size_t /*max_batch*/,
                                          std::pmr::memory_resource* mr = std::pmr::get_default_resource(),
                                          zeroring::TelemetryLevel tel = zeroring::TelemetryLevel::kOff,
                                          bool enable_notify = true) {
    zeroring::ShardedMpscOptions opt;
    opt.shard_capacity = capacity;
    opt.num_shards = 4;
    opt.memory = mr;
    opt.telemetry = tel;
    opt.enable_notify = enable_notify;
    return Queue<T>::Create(opt);
  }
  static constexpr bool kMultiProducer = true;
  static constexpr bool kMultiConsumer = false;
};

template <typename EngineTag>
class V1NativeContractTest : public ::testing::Test {
 protected:
  void SetUp() override {
    NonDefaultMoveOnly::live.store(0, std::memory_order_relaxed);
    NonDefaultMoveOnly::throw_on_value.store(-999999, std::memory_order_relaxed);
  }
};

struct MpmcFrameEngineTag {
  template <typename T>
  using Queue = zeroring::MpmcRing<T>;

  template <typename T>
  static std::shared_ptr<Queue<T>> Create(size_t capacity, size_t /*max_batch*/,
                                          std::pmr::memory_resource* mr = std::pmr::get_default_resource(),
                                          zeroring::TelemetryLevel tel = zeroring::TelemetryLevel::kOff,
                                          bool enable_notify = true) {
    zeroring::MpmcOptions opt;
    opt.capacity = capacity;
    opt.memory = mr;
    opt.telemetry = tel;
    opt.enable_notify = enable_notify;
    return Queue<T>::Create(opt);
  }
  static constexpr bool kMultiProducer = true;
  static constexpr bool kMultiConsumer = true;
};

using AllEngines = ::testing::Types<SpscEngineTag, MpscFrameEngineTag, ShardedMpscEngineTag, MpmcFrameEngineTag>;
TYPED_TEST_SUITE(V1NativeContractTest, AllEngines);

TYPED_TEST(V1NativeContractTest, no_eager_construction_and_non_default_move_only_lifetime) {
  using Q = typename TypeParam::template Queue<NonDefaultMoveOnly>;
  auto q = TypeParam::template Create<NonDefaultMoveOnly>(16, 4);
  typename Q::Producer prod(q);
  typename Q::Consumer cons(q);

  ASSERT_EQ(NonDefaultMoveOnly::live.load(), 0);

  auto res = prod.try_reserve(3);
  ASSERT_TRUE(res);
  ASSERT_EQ(NonDefaultMoveOnly::live.load(), 0);

  res.emplace_back(1, "alpha");
  res.emplace_back(2, "beta");
  res.emplace_back(3, "gamma");
  ASSERT_EQ(NonDefaultMoveOnly::live.load(), 3);

  // Partial commit: 3rd constructed object must be destroyed immediately.
  res.commit(2);
  ASSERT_FALSE(res);
  ASSERT_EQ(res.committed(), 2u);
  ASSERT_EQ(NonDefaultMoveOnly::live.load(), 2);

  auto batch = cons.try_read();
  ASSERT_TRUE(batch);
  ASSERT_EQ(batch.size(), 2u);

  std::vector<int> ids;
  std::vector<std::string> payloads;
  while (auto chunk = batch.next()) {
    for (size_t i = 0; i < chunk.size; ++i) {
      ids.push_back(chunk.data[i].id());
      payloads.push_back(chunk.data[i].payload());
    }
  }
  ASSERT_EQ(ids.size(), 2u);
  ASSERT_EQ(ids[0], 1);
  ASSERT_EQ(ids[1], 2);
  ASSERT_EQ(payloads[0], "alpha");
  ASSERT_EQ(payloads[1], "beta");

  // Objects stay alive until batch.release().
  ASSERT_EQ(NonDefaultMoveOnly::live.load(), 2);
  batch.release();
  ASSERT_FALSE(batch);
  ASSERT_EQ(NonDefaultMoveOnly::live.load(), 0);
}

TYPED_TEST(V1NativeContractTest, exception_safety_and_raii_fallback_destroy_exact_prefix) {
  using Q = typename TypeParam::template Queue<NonDefaultMoveOnly>;
  auto q = TypeParam::template Create<NonDefaultMoveOnly>(16, 4);
  typename Q::Producer prod(q);
  typename Q::Consumer cons(q);

  NonDefaultMoveOnly::throw_on_value.store(200, std::memory_order_relaxed);
  {
    auto res = prod.try_reserve(3);
    ASSERT_TRUE(res);
    res.emplace_back(100, "ok-1");
    ASSERT_EQ(NonDefaultMoveOnly::live.load(), 1);
    ASSERT_THROW((void)res.emplace_back(200, "boom"), std::runtime_error);
    ASSERT_EQ(NonDefaultMoveOnly::live.load(), 1);
    // RAII destructor cancels reservation and destroys the 1 constructed object.
  }
  ASSERT_EQ(NonDefaultMoveOnly::live.load(), 0);
  ASSERT_FALSE(cons.try_read());

  // Queue remains completely healthy after exception + cancel.
  NonDefaultMoveOnly::throw_on_value.store(-999999, std::memory_order_relaxed);
  ASSERT_TRUE(prod.try_emplace(300, "after-recovery"));
  ASSERT_EQ(NonDefaultMoveOnly::live.load(), 1);
  {
    auto batch = cons.try_read();
    ASSERT_TRUE(batch);
    ASSERT_EQ(batch.size(), 1u);
    auto c = batch.next();
    ASSERT_TRUE(c);
    ASSERT_EQ(c.size, 1u);
    ASSERT_EQ(c.data[0].id(), 300);
    ASSERT_EQ(c.data[0].payload(), "after-recovery");
    // RAII ~Batch() releases and destroys object.
  }
  ASSERT_EQ(NonDefaultMoveOnly::live.load(), 0);
}

TYPED_TEST(V1NativeContractTest, queue_destructor_destroys_unreleased_live_objects) {
  using Q = typename TypeParam::template Queue<NonDefaultMoveOnly>;
  {
    auto q = TypeParam::template Create<NonDefaultMoveOnly>(8, 4);
    typename Q::Producer prod(q);
    for (int i = 0; i < 6; ++i) {
      ASSERT_TRUE(prod.try_emplace(i, "unconsumed-" + std::to_string(i)));
    }
    ASSERT_EQ(NonDefaultMoveOnly::live.load(), 6);
  }
  ASSERT_EQ(NonDefaultMoveOnly::live.load(), 0);
}

TYPED_TEST(V1NativeContractTest, wrap_padding_and_partial_commit_never_truncate_batch) {
  // Specifically stresses the bug pattern where wrap padding or cancelled/partial-commit
  // holes sit inside the same read batch as subsequent valid elements.
  using Q = typename TypeParam::template Queue<uint64_t>;
  auto q = TypeParam::template Create<uint64_t>(8, 4);
  typename Q::Producer prod(q);
  typename Q::Consumer cons(q);

  std::vector<uint64_t> expected;
  std::vector<uint64_t> actual;
  uint64_t seq = 1;

  for (int round = 0; round < 64; ++round) {
    // 1) Reserve 3, commit 2 (leaves 1 empty hole in SlotRing)
    {
      auto r = prod.try_reserve(3);
      ASSERT_TRUE(r);
      r.emplace_back(seq);
      expected.push_back(seq++);
      r.emplace_back(seq);
      expected.push_back(seq++);
      r.emplace_back(999999);
      r.commit(2);
    }
    // 2) Reserve 2 and cancel (leaves cancelled hole)
    {
      auto r = prod.try_reserve(2);
      if (r) {
        r.emplace_back(888888);
        r.cancel();
      }
    }
    // 3) Reserve 3 (triggers wrap padding on capacity=8!) and commit all 3
    {
      auto r = prod.try_reserve(3);
      if (r) {
        for (size_t i = 0; i < r.capacity(); ++i) {
          r.emplace_back(seq);
          expected.push_back(seq++);
        }
        r.commit(r.capacity());
      }
    }
    // Drain all available batches and verify batch.size() matches chunks yielded
    while (auto batch = cons.try_read()) {
      size_t batch_counted = 0;
      while (auto chunk = batch.next()) {
        for (size_t i = 0; i < chunk.size; ++i) {
          actual.push_back(chunk.data[i]);
          ++batch_counted;
        }
      }
      ASSERT_EQ(batch_counted, batch.size());
      batch.release();
    }
  }

  ASSERT_EQ(actual.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    ASSERT_EQ(actual[i], expected[i]);
  }
}

TYPED_TEST(V1NativeContractTest, try_pop_and_pop_for_handle_multi_element_batches_and_cleanup) {
  using Q = typename TypeParam::template Queue<std::string>;
  auto q = TypeParam::template Create<std::string>(16, 4);
  typename Q::Producer prod(q);

  {
    auto r = prod.try_reserve(3);
    ASSERT_TRUE(r);
    r.emplace_back("m0");
    r.emplace_back("m1");
    r.emplace_back("m2");
    r.commit(3);
  }
  {
    typename Q::Consumer cons(q);
    std::string out;
    ASSERT_TRUE(cons.try_pop(out));
    ASSERT_EQ(out, "m0");
    ASSERT_TRUE(cons.pop_for(out, std::chrono::milliseconds(5)));
    ASSERT_EQ(out, "m1");
    // Destroy consumer mid-batch: ~Consumer() must release pending_batch_ without leaking.
  }

  // Subsequent push/pop continues cleanly.
  typename Q::Consumer cons2(q);
  ASSERT_TRUE(prod.try_emplace("after"));
  std::string out;
  ASSERT_TRUE(cons2.try_pop(out));
  // For SlotRing, m2 is still unread in slot 2; for VarSlot/Dynamic, m2 was part of released pending descriptor.
  if (out == "m2") {
    ASSERT_TRUE(cons2.try_pop(out));
  }
  ASSERT_EQ(out, "after");
}

TYPED_TEST(V1NativeContractTest, pmr_memory_resource_and_telemetry_counters) {
  CountingMemoryResource mr;
  {
    using Q = typename TypeParam::template Queue<int>;
    auto q = TypeParam::template Create<int>(16, 4, &mr, zeroring::TelemetryLevel::kDetailed, true);
    ASSERT_GT(mr.alloc_calls.load(), 0u);
    ASSERT_GT(mr.bytes_in_use.load(), 0u);

    typename Q::Producer prod(q);
    typename Q::Consumer cons(q);

    ASSERT_FALSE(cons.try_read());  // triggers read_empty
    {
      auto r = prod.try_reserve(2);
      ASSERT_TRUE(r);
      r.emplace_back(10);
      r.emplace_back(20);
      r.commit(2);
    }
    {
      auto r = prod.try_reserve(1);
      ASSERT_TRUE(r);
      r.cancel();
    }
    {
      auto b = cons.try_read();
      ASSERT_TRUE(b);
      ASSERT_EQ(b.size(), 2u);
      b.release();
    }

    const auto st = q->stats();
#if ZERORING_ENABLE_TELEMETRY
    ASSERT_EQ(st.reserve_ok, 2u);
    ASSERT_EQ(st.commit_count, 1u);
    ASSERT_EQ(st.commit_items, 2u);
    ASSERT_EQ(st.cancel_count, 1u);
    ASSERT_EQ(st.read_ok, 1u);
    ASSERT_EQ(st.read_empty, 1u);
    ASSERT_EQ(st.read_items, 2u);
    ASSERT_EQ(st.release_count, 1u);
#else
    ASSERT_EQ(st.reserve_ok, 0u);
    ASSERT_EQ(st.commit_count, 0u);
#endif
  }
  ASSERT_EQ(mr.bytes_in_use.load(), 0u);
  ASSERT_EQ(mr.alloc_calls.load(), mr.dealloc_calls.load());
}

TYPED_TEST(V1NativeContractTest, close_wakes_blocked_waiters_and_allows_drain) {
  using namespace std::chrono;
  using Q = typename TypeParam::template Queue<int>;
  auto q =
      TypeParam::template Create<int>(16, 2, std::pmr::get_default_resource(), zeroring::TelemetryLevel::kOff, true);

  std::atomic<bool> reader_done{false};
  std::atomic<bool> got_batch{true};
  std::atomic<int64_t> elapsed_ms{-1};

  std::thread reader([&] {
    typename Q::Consumer cons(q);
    const auto t0 = steady_clock::now();
    auto b = cons.read_for(seconds(3));
    elapsed_ms.store(duration_cast<milliseconds>(steady_clock::now() - t0).count(), std::memory_order_release);
    got_batch.store(static_cast<bool>(b), std::memory_order_release);
    reader_done.store(true, std::memory_order_release);
  });

  std::this_thread::sleep_for(milliseconds(20));
  q->close();
  reader.join();

  ASSERT_TRUE(reader_done.load(std::memory_order_acquire));
  ASSERT_FALSE(got_batch.load(std::memory_order_acquire));
  ASSERT_LT(elapsed_ms.load(std::memory_order_acquire), 1000);

  // New reserve fails after close.
  typename Q::Producer prod(q);
  ASSERT_FALSE(prod.try_reserve(1));
  ASSERT_FALSE(prod.reserve_for(1, milliseconds(5)));
}

TYPED_TEST(V1NativeContractTest, true_drain_flush_and_pop_batch_for_wake_pred) {
  using namespace std::chrono;
  using Q = typename TypeParam::template Queue<uint32_t>;
  auto q = TypeParam::template Create<uint32_t>(16, 4, std::pmr::get_default_resource(), zeroring::TelemetryLevel::kOff,
                                                true);
  typename Q::Producer prod(q);
  typename Q::Consumer cons(q);

  // 1) Empty queue flushes immediately.
  ASSERT_TRUE(q->flush(milliseconds(50)));
  ASSERT_TRUE(prod.flush_for(milliseconds(50)));

  // 2) Unconsumed items: flush times out (returns false).
  ASSERT_TRUE(prod.try_push(11u));
  ASSERT_TRUE(prod.try_push(22u));
  ASSERT_FALSE(q->flush(milliseconds(10)));
  ASSERT_FALSE(prod.flush_for(milliseconds(10)));

  // 3) Claimed but UNRELEASED batch MUST still block flush until `batch.release()` completes!
  auto held_batch = cons.try_read();
  ASSERT_TRUE(held_batch);
  ASSERT_EQ(held_batch.size(), 2u);
  ASSERT_FALSE(q->flush(milliseconds(10)));

  std::atomic<bool> flush_ok{false};
  std::atomic<int64_t> flush_ms{-1};
  std::thread flusher([&] {
    const auto t0 = steady_clock::now();
    const bool ok = prod.flush_for(seconds(2));
    flush_ms.store(duration_cast<milliseconds>(steady_clock::now() - t0).count(), std::memory_order_release);
    flush_ok.store(ok, std::memory_order_release);
  });

  std::this_thread::sleep_for(milliseconds(15));
  ASSERT_FALSE(flush_ok.load(std::memory_order_acquire));
  held_batch.release();
  flusher.join();
  ASSERT_TRUE(flush_ok.load(std::memory_order_acquire));
  ASSERT_LT(flush_ms.load(std::memory_order_acquire), 1000);

  // 4) pop_batch_for(timeout, wake_pred) + notify_consumers() wakes early with empty batch.
  std::atomic<bool> wake_flag{false};
  std::thread waker([&] {
    std::this_thread::sleep_for(milliseconds(10));
    wake_flag.store(true, std::memory_order_release);
    q->notify_consumers();
  });
  const auto t0 = steady_clock::now();
  auto early = cons.pop_batch_for(seconds(2), [&] { return wake_flag.load(std::memory_order_acquire); });
  const auto early_ms = duration_cast<milliseconds>(steady_clock::now() - t0).count();
  waker.join();
  ASSERT_FALSE(early);
  ASSERT_LT(early_ms, 500);

  // 5) Push + wake_pred set together still delivers the pushed item immediately.
  wake_flag.store(false, std::memory_order_release);
  std::thread pusher([&] {
    std::this_thread::sleep_for(milliseconds(10));
    ASSERT_TRUE(prod.try_push(77u));
    wake_flag.store(true, std::memory_order_release);
    q->notify_consumers();
  });
  auto got = cons.pop_batch_for(seconds(2), [&] { return wake_flag.load(std::memory_order_acquire); });
  pusher.join();
  ASSERT_TRUE(got);
  auto ch = got.next();
  ASSERT_EQ(ch.size, 1u);
  ASSERT_EQ(ch.data[0], 77u);
  got.release();
}

TYPED_TEST(V1NativeContractTest, concurrent_stress_exactly_once_with_strings) {
  using Q = typename TypeParam::template Queue<std::string>;
  constexpr size_t kProducers = TypeParam::kMultiProducer ? 4 : 1;
  constexpr size_t kConsumers = TypeParam::kMultiConsumer ? 4 : 1;
  constexpr size_t kPerProducer = 2000;
  constexpr size_t kTotal = kProducers * kPerProducer;

  auto q = TypeParam::template Create<std::string>(256, 4, std::pmr::get_default_resource(),
                                                   zeroring::TelemetryLevel::kOff, true);

  std::atomic<size_t> produced_count{0};
  std::atomic<size_t> consumed_count{0};
  std::atomic<uint64_t> checksum_expected{0};
  std::atomic<uint64_t> checksum_actual{0};

  std::vector<std::thread> producers;
  for (size_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p] {
      typename Q::Producer prod(q);
      uint64_t local_sum = 0;
      size_t sent = 0;
      while (sent < kPerProducer) {
        const size_t batch_n = std::min<size_t>(1 + (sent % 3), kPerProducer - sent);
        auto r = prod.reserve_for(batch_n, std::chrono::milliseconds(5));
        if (!r) continue;
        for (size_t i = 0; i < r.capacity(); ++i) {
          const uint64_t val = static_cast<uint64_t>(p * kPerProducer + sent + i + 1);
          r.emplace_back("msg-" + std::to_string(val));
          local_sum += val;
        }
        const size_t n = r.capacity();
        r.commit(n);
        sent += n;
      }
      checksum_expected.fetch_add(local_sum, std::memory_order_relaxed);
      if (produced_count.fetch_add(1, std::memory_order_acq_rel) + 1 == kProducers) {
        q->close();
      }
    });
  }

  std::vector<std::thread> consumers;
  for (size_t c = 0; c < kConsumers; ++c) {
    consumers.emplace_back([&] {
      typename Q::Consumer cons(q);
      uint64_t local_sum = 0;
      size_t local_count = 0;
      while (true) {
        auto b = cons.read_for(std::chrono::milliseconds(20));
        if (!b) {
          if (q->is_closed() && consumed_count.load(std::memory_order_acquire) >= kTotal) {
            break;
          }
          if (q->is_closed()) {
            // Double-check drain.
            auto tail = cons.try_read();
            if (!tail) break;
            b = std::move(tail);
          } else {
            continue;
          }
        }
        size_t batch_items = 0;
        while (auto chunk = b.next()) {
          for (size_t i = 0; i < chunk.size; ++i) {
            const auto& s = chunk.data[i];
            ASSERT_EQ(s.rfind("msg-", 0), 0u);
            local_sum += std::stoull(s.substr(4));
            ++local_count;
            ++batch_items;
          }
        }
        ASSERT_EQ(batch_items, b.size());
        b.release();
      }
      checksum_actual.fetch_add(local_sum, std::memory_order_relaxed);
      consumed_count.fetch_add(local_count, std::memory_order_release);
    });
  }

  for (auto& t : producers) t.join();
  for (auto& t : consumers) t.join();

  ASSERT_EQ(consumed_count.load(std::memory_order_acquire), kTotal);
  ASSERT_EQ(checksum_actual.load(std::memory_order_acquire), checksum_expected.load(std::memory_order_acquire));
}

TEST(V1MpmcHighContentionTest, mpmc_8x8_frame) {
  auto run_8x8 = [](auto create_fn) {
    auto q = create_fn();
    using Q = typename decltype(q)::element_type;
    constexpr size_t kP = 8;
    constexpr size_t kC = 8;
    constexpr size_t kPerP = 1500;
    constexpr size_t kTotal = kP * kPerP;

    std::atomic<size_t> done_p{0};
    std::atomic<size_t> total_c{0};
    std::atomic<uint64_t> sum_c{0};
    uint64_t expected_sum = 0;
    for (uint64_t i = 1; i <= kTotal; ++i) expected_sum += i;

    std::vector<std::thread> prod_threads;
    for (size_t p = 0; p < kP; ++p) {
      prod_threads.emplace_back([&, p] {
        typename Q::Producer prod(q);
        for (size_t i = 0; i < kPerP; ++i) {
          const uint64_t v = static_cast<uint64_t>(p * kPerP + i + 1);
          prod.push(v);
        }
        if (done_p.fetch_add(1, std::memory_order_acq_rel) + 1 == kP) {
          q->close();
        }
      });
    }

    std::vector<std::thread> cons_threads;
    for (size_t c = 0; c < kC; ++c) {
      cons_threads.emplace_back([&] {
        typename Q::Consumer cons(q);
        uint64_t local_sum = 0;
        size_t local_cnt = 0;
        while (true) {
          auto b = cons.read_for(std::chrono::milliseconds(10));
          if (!b) {
            if (q->is_closed()) {
              auto rem = cons.try_read();
              if (!rem) break;
              b = std::move(rem);
            } else {
              continue;
            }
          }
          while (auto chunk = b.next()) {
            for (size_t i = 0; i < chunk.size; ++i) {
              local_sum += chunk.data[i];
              ++local_cnt;
            }
          }
          b.release();
        }
        sum_c.fetch_add(local_sum, std::memory_order_relaxed);
        total_c.fetch_add(local_cnt, std::memory_order_release);
      });
    }

    for (auto& t : prod_threads) t.join();
    for (auto& t : cons_threads) t.join();

    ASSERT_EQ(total_c.load(std::memory_order_acquire), kTotal);
    ASSERT_EQ(sum_c.load(std::memory_order_acquire), expected_sum);
  };

  run_8x8([] {
    zeroring::MpmcOptions opt;
    opt.capacity = 512;
    return zeroring::MpmcRing<uint64_t>::Create(opt);
  });
}

TEST(V1EmbeddedSupportTest, static_external_buffer_zero_heap_and_non_owning_endpoints) {
  // 1. SpscRing on stack + external static buffer
  {
    zeroring::SpscOptions opt;
    opt.capacity = 32;
    const size_t need = zeroring::SpscRing<uint32_t>::RequiredBufferBytes(opt);
    alignas(std::max_align_t) std::vector<std::byte> storage(need + 64);
    opt.external_buffer = storage.data();
    opt.external_bytes = storage.size();

    zeroring::SpscRing<uint32_t> ring(opt);
    zeroring::SpscRing<uint32_t>::Producer prod(ring);
    zeroring::SpscRing<uint32_t>::Consumer cons(ring);
    for (uint32_t i = 0; i < 100; ++i) {
      ASSERT_TRUE(prod.try_push(i));
      uint32_t out = 0;
      ASSERT_TRUE(cons.try_pop(out));
      ASSERT_EQ(out, i);
    }
  }

  // 2. MpscRing on stack + external static buffer + >70,000 variable-batch wraps
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 256;
    const size_t need = zeroring::MpscRing<uint32_t>::RequiredBufferBytes(opt);
    alignas(std::max_align_t) std::vector<std::byte> storage(need + 64);
    opt.external_buffer = storage.data();
    opt.external_bytes = storage.size();

    zeroring::MpscRing<uint32_t> ring(opt);
    zeroring::MpscRing<uint32_t>::Producer prod(ring);
    zeroring::MpscRing<uint32_t>::Consumer cons(ring);

    constexpr uint32_t kOps = 70000;
    for (uint32_t i = 0; i < kOps; ++i) {
      const size_t n = (i % 5) + 1;
      auto res = prod.try_reserve(n);
      ASSERT_TRUE(res);
      for (size_t k = 0; k < n; ++k) {
        res.emplace_back(i * 10u + static_cast<uint32_t>(k));
      }
      res.commit(n);

      auto batch = cons.try_read();
      ASSERT_TRUE(batch);
      ASSERT_EQ(batch.size(), n);
      size_t idx = 0;
      while (auto ch = batch.next()) {
        for (size_t k = 0; k < ch.size; ++k) {
          ASSERT_EQ(ch.data[k], i * 10u + static_cast<uint32_t>(idx));
          ++idx;
        }
      }
      ASSERT_EQ(idx, n);
      batch.release();
    }
  }

  // 4. MpmcRing on stack + external static buffer + >70,000 variable-batch wraps
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 256;
    const size_t need = zeroring::MpmcRing<uint32_t>::RequiredBufferBytes(opt);
    alignas(std::max_align_t) std::vector<std::byte> storage(need + 64);
    opt.external_buffer = storage.data();
    opt.external_bytes = storage.size();

    zeroring::MpmcRing<uint32_t> ring(opt);
    zeroring::MpmcRing<uint32_t>::Producer prod(ring);
    zeroring::MpmcRing<uint32_t>::Consumer cons(ring);

    constexpr uint32_t kOps = 70000;
    for (uint32_t i = 0; i < kOps; ++i) {
      const size_t n = (i % 5) + 1;
      auto res = prod.try_reserve(n);
      ASSERT_TRUE(res);
      for (size_t k = 0; k < n; ++k) {
        res.emplace_back(i * 10u + static_cast<uint32_t>(k));
      }
      res.commit(n);

      auto batch = cons.try_read();
      ASSERT_TRUE(batch);
      ASSERT_EQ(batch.size(), n);
      size_t idx = 0;
      while (auto ch = batch.next()) {
        for (size_t k = 0; k < ch.size; ++k) {
          ASSERT_EQ(ch.data[k], i * 10u + static_cast<uint32_t>(idx));
          ++idx;
        }
      }
      ASSERT_EQ(idx, n);
      batch.release();
    }
  }
}

TEST(V1EmbeddedSupportTest, mpmc_frame_concurrent_4x4_static_external_buffer) {
  zeroring::MpmcOptions opt;
  opt.capacity_bytes = 2048;
  const size_t need = zeroring::MpmcRing<uint32_t>::RequiredBufferBytes(opt);
  alignas(std::max_align_t) std::vector<std::byte> storage(need + 64);
  opt.external_buffer = storage.data();
  opt.external_bytes = storage.size();

  zeroring::MpmcRing<uint32_t> ring(opt);

  constexpr size_t kP = 4;
  constexpr size_t kC = 4;
  constexpr size_t kPerP = 20000;
  constexpr size_t kTotal = kP * kPerP;
  uint64_t expected_sum = 0;
  for (size_t i = 1; i <= kTotal; ++i) expected_sum += i;

  std::atomic<size_t> done_p{0};
  std::atomic<size_t> total_c{0};
  std::atomic<uint64_t> sum_c{0};

  std::vector<std::thread> prod_threads;
  for (size_t p = 0; p < kP; ++p) {
    prod_threads.emplace_back([&, p] {
      zeroring::MpmcRing<uint32_t>::Producer prod(ring);
      for (size_t i = 0; i < kPerP; ++i) {
        const uint32_t v = static_cast<uint32_t>(p * kPerP + i + 1);
        prod.push(v);
      }
      if (done_p.fetch_add(1, std::memory_order_acq_rel) + 1 == kP) {
        ring.close();
      }
    });
  }

  std::vector<std::thread> cons_threads;
  for (size_t c = 0; c < kC; ++c) {
    cons_threads.emplace_back([&] {
      zeroring::MpmcRing<uint32_t>::Consumer cons(ring);
      uint64_t local_sum = 0;
      size_t local_cnt = 0;
      while (true) {
        auto b = cons.read_for(std::chrono::milliseconds(10));
        if (!b) {
          if (ring.is_closed()) {
            auto rem = cons.try_read();
            if (!rem) break;
            b = std::move(rem);
          } else {
            continue;
          }
        }
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            local_sum += ch.data[i];
            ++local_cnt;
          }
        }
        b.release();
      }
      sum_c.fetch_add(local_sum, std::memory_order_relaxed);
      total_c.fetch_add(local_cnt, std::memory_order_release);
    });
  }

  for (auto& t : prod_threads) t.join();
  for (auto& t : cons_threads) t.join();

  ASSERT_EQ(total_c.load(std::memory_order_acquire), kTotal);
  ASSERT_EQ(sum_c.load(std::memory_order_acquire), expected_sum);
}

}  // namespace

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#include "wrap_test_hook.h"
#include "zeroring/posix_shm.h"

namespace {

using Hook = zeroring::detail::WrapTestHook;
using SyncId = zeroring::detail::SyncPointId;
using SyncHook = zeroring::detail::TestSyncPointHook;
using namespace std::chrono_literals;

bool WaitFlagUntil(const std::atomic<bool>& flag, std::chrono::milliseconds timeout = 2500ms) noexcept {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (!flag.load(std::memory_order_acquire)) {
    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::sleep_for(200us);
  }
  return true;
}

struct AlignedShmBuffer {
  std::vector<std::byte> raw;
  void* ptr{nullptr};
  size_t len{0u};

  explicit AlignedShmBuffer(size_t bytes, size_t alignment = 128u) : raw(bytes + alignment, std::byte{0}), len(bytes) {
    void* p = raw.data();
    size_t sp = raw.size();
    ptr = std::align(alignment, bytes, p, sp);
  }

  void* data() noexcept { return ptr; }
  size_t size() const noexcept { return len; }
};

// Thread-targeted, one-shot deterministic sync-point trap.
// Pauses ONLY the designated thread on its first hit of `target_id`, signals `entered`,
// and spins until the test coordinator sets `release_gate`.
struct TargetedOneShotTrap {
  static inline std::atomic<TargetedOneShotTrap*> active{nullptr};

  uint32_t target_id{0u};
  std::atomic<bool> tid_ready{false};
  std::thread::id target_tid{};
  std::atomic<bool> armed{true};
  std::atomic<bool> entered{false};
  std::atomic<bool> release_gate{false};

  static void OnSyncPoint(uint32_t id) noexcept {
    TargetedOneShotTrap* self = active.load(std::memory_order_acquire);
    if (self == nullptr || id != self->target_id) return;
    if (!self->tid_ready.load(std::memory_order_acquire)) return;
    if (std::this_thread::get_id() != self->target_tid) return;
    if (!self->armed.exchange(false, std::memory_order_acq_rel)) return;

    self->entered.store(true, std::memory_order_release);
    while (!self->release_gate.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
  }

  explicit TargetedOneShotTrap(uint32_t id) noexcept : target_id(id) {
    active.store(this, std::memory_order_release);
    SyncHook::Slot().store(&TargetedOneShotTrap::OnSyncPoint, std::memory_order_release);
  }

  void bind_current_thread() noexcept {
    target_tid = std::this_thread::get_id();
    tid_ready.store(true, std::memory_order_release);
  }

  ~TargetedOneShotTrap() noexcept {
    release_gate.store(true, std::memory_order_release);
    SyncHook::Slot().store(nullptr, std::memory_order_release);
    active.store(nullptr, std::memory_order_release);
  }
};

struct CountingDoorbell {
  std::atomic<uint32_t> rings{0u};
  std::atomic<uint32_t> tokens{0u};
  zeroring::LiteNotifier cv{};

  void ring() noexcept {
    rings.fetch_add(1u, std::memory_order_acq_rel);
    tokens.fetch_add(1u, std::memory_order_release);
    cv.notify_all();
  }

  bool wait_for_token(std::chrono::milliseconds timeout = 2500ms) noexcept {
    return cv.wait_for(timeout, [&]() noexcept {
      uint32_t cur = tokens.load(std::memory_order_acquire);
      while (cur > 0u) {
        if (tokens.compare_exchange_weak(cur, cur - 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
          return true;
        }
      }
      return false;
    });
  }

  zeroring::ShmDoorbell handle() noexcept {
    return zeroring::ShmDoorbell{
        [](void* ctx) noexcept { static_cast<CountingDoorbell*>(ctx)->ring(); },
        this,
    };
  }
};

#if defined(__linux__)
struct CountingFutexDoorbell {
  std::atomic<uint32_t>* bell{nullptr};
  std::atomic<uint32_t> rings{0u};

  explicit CountingFutexDoorbell(std::atomic<uint32_t>* b) noexcept : bell(b) {}

  void ring() noexcept {
    rings.fetch_add(1u, std::memory_order_acq_rel);
    zeroring::ShmFutexWake(bell);
  }

  zeroring::ShmDoorbell handle() noexcept {
    return zeroring::ShmDoorbell{
        [](void* ctx) noexcept { static_cast<CountingFutexDoorbell*>(ctx)->ring(); },
        this,
    };
  }
};
#endif

}  // namespace

// =============================================================================
// 1. Deterministic Hazard Window A ("广播误以为没人等而跳过"):
//    Waiter fails initial pred(), pauses BEFORE `waiters_.fetch_add`;
//    Broadcaster publishes + calls `notify_all()`, sees `waiters_ == 0`, and
//    SKIPS broadcasting (`epoch == 0`); Waiter resumes -> MUST NOT sleep!
// =============================================================================
TEST(LostWakeupAndDeadlockTest, EventcountDeterministicMissedBroadcastWindowAllModes) {
  for (int mode = 0; mode < 3; ++mode) {
    zeroring::LiteNotifier notifier;
    std::atomic<bool> ready{false};
    std::atomic<bool> done{false};
    std::atomic<bool> wait_ok{false};

    TargetedOneShotTrap trap(SyncId::kEventcountBeforeWaiterInc);
    std::thread waiter([&] {
      trap.bind_current_thread();
      auto pred = [&]() noexcept { return ready.load(std::memory_order_acquire); };
      if (mode == 0) {
        notifier.wait(pred);
        wait_ok.store(true, std::memory_order_release);
      } else if (mode == 1) {
        wait_ok.store(notifier.wait_for(5s, pred), std::memory_order_release);
      } else {
        wait_ok.store(notifier.wait_until(std::chrono::steady_clock::now() + 5s, pred), std::memory_order_release);
      }
      done.store(true, std::memory_order_release);
    });

    ASSERT_TRUE(WaitFlagUntil(trap.entered));
    // Prove waiter has NOT registered in `waiters_` yet!
    ASSERT_EQ(Hook::notifier_waiters(notifier), 0u);
    ASSERT_EQ(Hook::notifier_epoch(notifier), 0u);

    // Broadcaster publishes the ONLY signal and calls notify_all(), which sees `waiters_ == 0` and SKIPS!
    ready.store(true, std::memory_order_release);
    notifier.notify_all();
    ASSERT_EQ(Hook::notifier_epoch(notifier), 0u);

    // Release waiter: post-fence re-check MUST catch `ready == true` immediately (< 300ms, never 5s!).
    const auto t0 = std::chrono::steady_clock::now();
    trap.release_gate.store(true, std::memory_order_release);
    const bool finished = WaitFlagUntil(done, 500ms);
    if (!finished) {
      notifier.notify_all();
    }
    waiter.join();

    ASSERT_TRUE(finished);
    ASSERT_TRUE(wait_ok.load(std::memory_order_acquire));
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
    ASSERT_LT(elapsed_ms, 450);
    ASSERT_EQ(Hook::notifier_waiters(notifier), 0u);
  }
}

// =============================================================================
// 2. Deterministic Hazard Window B ("广播先发、内核睡眠后到"):
//    Waiter increments `waiters_`, passes `!satisfied && epoch_ == e`, and pauses
//    RIGHT BEFORE entering `epoch_.wait(e)` / `UniqueLock(mutex_)`;
//    Broadcaster increments `epoch_` and fires kernel wake BEFORE waiter sleeps!
// =============================================================================
TEST(LostWakeupAndDeadlockTest, EventcountDeterministicPrematureBroadcastBeforeKernelParkAllModes) {
  for (int mode = 0; mode < 3; ++mode) {
    zeroring::LiteNotifier notifier;
    std::atomic<bool> ready{false};
    std::atomic<bool> done{false};
    std::atomic<bool> wait_ok{false};

    TargetedOneShotTrap trap(SyncId::kEventcountBeforeKernelPark);
    std::thread waiter([&] {
      trap.bind_current_thread();
      auto pred = [&]() noexcept { return ready.load(std::memory_order_acquire); };
      if (mode == 0) {
        notifier.wait(pred);
        wait_ok.store(true, std::memory_order_release);
      } else if (mode == 1) {
        wait_ok.store(notifier.wait_for(5s, pred), std::memory_order_release);
      } else {
        wait_ok.store(notifier.wait_until(std::chrono::steady_clock::now() + 5s, pred), std::memory_order_release);
      }
      done.store(true, std::memory_order_release);
    });

    ASSERT_TRUE(WaitFlagUntil(trap.entered));
    ASSERT_NE(Hook::notifier_waiters(notifier), 0u);
    ASSERT_EQ(Hook::notifier_epoch(notifier), 0u);

    // Fire broadcast into thin air BEFORE waiter enters kernel futex / mutex+condvar!
    ready.store(true, std::memory_order_release);
    notifier.notify_all();
    ASSERT_EQ(Hook::notifier_epoch(notifier), 1u);

    const auto t0 = std::chrono::steady_clock::now();
    trap.release_gate.store(true, std::memory_order_release);
    const bool finished = WaitFlagUntil(done, 500ms);
    if (!finished) {
      notifier.notify_all();
    }
    waiter.join();

    ASSERT_TRUE(finished);
    ASSERT_TRUE(wait_ok.load(std::memory_order_acquire));
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
    ASSERT_LT(elapsed_ms, 450);
    ASSERT_EQ(Hook::notifier_waiters(notifier), 0u);
  }
}

// =============================================================================
// 3. Mixed Untimed + Timed Waiters Racing Across `epoch_.fetch_add` Split Window
// =============================================================================
TEST(LostWakeupAndDeadlockTest, EventcountMixedUntimedAndTimedSplitEpochInterleaving) {
  zeroring::LiteNotifier notifier;
  std::atomic<int> tokens{0};
  std::atomic<bool> w_untimed_parked{false};
  std::atomic<bool> w_untimed_done{false};
  std::atomic<bool> w_timed_done{false};
  std::atomic<bool> w_timed_ok{false};

  auto try_take_token = [&]() noexcept -> bool {
    int cur = tokens.load(std::memory_order_acquire);
    while (cur > 0) {
      if (tokens.compare_exchange_weak(cur, cur - 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
        return true;
      }
    }
    return false;
  };

  std::thread untimed_waiter([&] {
    w_untimed_parked.store(true, std::memory_order_release);
    notifier.wait(try_take_token);
    w_untimed_done.store(true, std::memory_order_release);
  });

  ASSERT_TRUE(WaitFlagUntil(w_untimed_parked));
  const auto wait_deadline = std::chrono::steady_clock::now() + 1s;
  while (Hook::notifier_waiters(notifier) == 0u && std::chrono::steady_clock::now() < wait_deadline) {
    std::this_thread::sleep_for(200us);
  }
  ASSERT_NE(Hook::notifier_waiters(notifier), 0u);

  // Trap Notifier N1 right AFTER `epoch_.fetch_add(1)` and BEFORE `w = waiters_.load(seq_cst)`!
  TargetedOneShotTrap trap(SyncId::kEventcountAfterEpochBeforeLoadWaiters);
  std::thread n1([&] {
    trap.bind_current_thread();
    tokens.fetch_add(1, std::memory_order_release);
    notifier.notify_all();
  });

  ASSERT_TRUE(WaitFlagUntil(trap.entered));
  ASSERT_EQ(Hook::notifier_epoch(notifier), 1u);

  // While N1 is frozen mid-broadcast, launch a timed waiter AND publish a 2nd token from N2!
  std::thread timed_waiter([&] {
    w_timed_ok.store(notifier.wait_for(3s, try_take_token), std::memory_order_release);
    w_timed_done.store(true, std::memory_order_release);
  });
  std::this_thread::sleep_for(2ms);

  tokens.fetch_add(1, std::memory_order_release);
  notifier.notify_all();
  trap.release_gate.store(true, std::memory_order_release);

  const bool both_done = WaitFlagUntil(w_untimed_done, 1s) && WaitFlagUntil(w_timed_done, 1s);
  if (!both_done) {
    tokens.fetch_add(4, std::memory_order_release);
    notifier.notify_all();
  }
  n1.join();
  untimed_waiter.join();
  timed_waiter.join();

  ASSERT_TRUE(both_done);
  ASSERT_TRUE(w_timed_ok.load(std::memory_order_acquire));
  ASSERT_EQ(tokens.load(std::memory_order_acquire), 0);
  ASSERT_EQ(Hook::notifier_waiters(notifier), 0u);
}

// =============================================================================
// 4. Queue Missed-Broadcast Regression Suite:
//    - Truncated frame published while `Subscriber::read` / `pop` is in Window A (`waiters_ == 0`)
//    - Contended cancelled `SKIP` frame + `ring->close()` while `Consumer::read` is in Window A
// =============================================================================
TEST(LostWakeupAndDeadlockTest, QueueMissedBroadcastOnTruncatedFrameAndCancelledCloseNeverDeadlocks) {
  // 4A. PubSubRing::Subscriber::read(small_buf, 1) + missed broadcast on 4-elem truncated frame
  {
    zeroring::PubSubOptions opt{};
    opt.capacity = 64u;
    opt.enable_notify = true;
    auto ring = zeroring::PubSubRing<uint32_t>::Create(opt);
    zeroring::PubSubRing<uint32_t>::Publisher pub(ring);
    zeroring::PubSubRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);

    TargetedOneShotTrap trap(SyncId::kEventcountBeforeWaiterInc);
    std::atomic<bool> done{false};
    zeroring::PubSubReadResult got{};

    std::thread reader([&] {
      trap.bind_current_thread();
      uint32_t tiny = 0u;
      got = sub.read(&tiny, 1u);
      done.store(true, std::memory_order_release);
    });

    ASSERT_TRUE(WaitFlagUntil(trap.entered));
    const uint32_t big_frame[4] = {10u, 20u, 30u, 40u};
    ASSERT_TRUE(pub.try_publish_batch(big_frame, 4u));  // waiters_ == 0 -> skips broadcast!

    trap.release_gate.store(true, std::memory_order_release);
    const bool finished = WaitFlagUntil(done, 500ms);
    if (!finished) ring->close();
    reader.join();

    ASSERT_TRUE(finished);
    ASSERT_TRUE(got.truncated);
    ASSERT_EQ(got.count, 0u);
    ASSERT_EQ(got.required, 4u);
  }

  // 4B. MpmcRing::Subscriber::read(small_buf, 1) + missed broadcast on 4-elem truncated frame
  {
    zeroring::MpmcOptions opt{};
    opt.capacity = 64u;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer prod(ring);
    zeroring::MpmcRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);

    TargetedOneShotTrap trap(SyncId::kEventcountBeforeWaiterInc);
    std::atomic<bool> done{false};
    zeroring::PubSubReadResult got{};

    std::thread reader([&] {
      trap.bind_current_thread();
      uint32_t tiny = 0u;
      got = sub.read(&tiny, 1u);
      done.store(true, std::memory_order_release);
    });

    ASSERT_TRUE(WaitFlagUntil(trap.entered));
    const uint32_t big_frame[4] = {1u, 2u, 3u, 4u};
    ASSERT_TRUE(prod.try_push_batch(big_frame, 4u));  // waiters_ == 0 -> skips broadcast!

    trap.release_gate.store(true, std::memory_order_release);
    const bool finished = WaitFlagUntil(done, 500ms);
    if (!finished) ring->close();
    reader.join();

    ASSERT_TRUE(finished);
    ASSERT_TRUE(got.truncated);
    ASSERT_EQ(got.count, 0u);
    ASSERT_EQ(got.required, 4u);
  }

  // 4C. MpscRing::Consumer::read() + contended `SKIP` cancel + `close()` in Missed-Broadcast Window
  {
    zeroring::MpscOptions opt{};
    opt.capacity_bytes = 128u;
    opt.enable_notify = true;
    auto ring = zeroring::MpscRing<uint32_t>::Create(opt);
    zeroring::MpscRing<uint32_t>::Producer p1(ring);
    zeroring::MpscRing<uint32_t>::Producer p2(ring);
    zeroring::MpscRing<uint32_t>::Consumer cons(ring);

    TargetedOneShotTrap trap(SyncId::kEventcountBeforeWaiterInc);
    std::atomic<bool> done{false};
    bool batch_non_empty = true;

    std::thread reader([&] {
      trap.bind_current_thread();
      auto b = cons.read();
      batch_non_empty = static_cast<bool>(b);
      done.store(true, std::memory_order_release);
    });

    ASSERT_TRUE(WaitFlagUntil(trap.entered));
    // Create a contended non-shrinkable SKIP frame at head + shrink tail + close() while waiters_ == 0!
    auto r1 = p1.try_reserve(1u);
    auto r2 = p2.try_reserve(1u);
    ASSERT_TRUE(static_cast<bool>(r1));
    ASSERT_TRUE(static_cast<bool>(r2));
    r1.cancel();  // Emits kStateSkip at [0, 32) because r2 is ahead!
    r2.cancel();  // Shrinks write_pos_ back to 32, leaving [0, 32) as trailing SKIP!
    ring->close();

    trap.release_gate.store(true, std::memory_order_release);
    const bool finished = WaitFlagUntil(done, 500ms);
    if (!finished) ring->notify();
    reader.join();

    ASSERT_TRUE(finished);
    ASSERT_FALSE(batch_non_empty);
    ASSERT_TRUE(ring->empty());
  }
}

// =============================================================================
// 5. All 6 SHM Engines: Deterministic Missed-Doorbell (`wake_waiters == 0` skip)
//    AND Premature-Futex-Wake (`futex_wake` before `futex_wait`) + Close Unblock
//    + Uncommitted Crash-Claim Non-Spin Verification
// =============================================================================
TEST(LostWakeupAndDeadlockTest, ShmDekkerMissedDoorbellAndPrematureFutexAcrossAllSixShmEngines) {
  // --- 5.1 ShmSpscRing: BOTH Consumer::wait_for_data AND Producer::wait_for_space + close/notify_close ---
  {
    const size_t bytes = zeroring::ShmSpscRing<uint32_t>::RequiredBufferBytes(4u);
    AlignedShmBuffer shm(bytes);
    auto ring = zeroring::ShmSpscRing<uint32_t>::CreateInPlace(shm.data(), shm.size(), 4u);
    ASSERT_TRUE(ring.valid());

    CountingDoorbell cons_db{};
    CountingDoorbell prod_db{};
    zeroring::ShmSpscRing<uint32_t>::Producer prod(ring, cons_db.handle(), zeroring::ShmDoorbellMode::kOnWaiter);
    zeroring::ShmSpscRing<uint32_t>::Consumer cons(ring, prod_db.handle(), zeroring::ShmDoorbellMode::kOnWaiter);

    // (a) Consumer::wait_for_data Missed-Doorbell window (`cons_waiting == 0` -> 0 doorbell rings!)
    {
      TargetedOneShotTrap trap(SyncId::kShmSpscBeforeWaitFlag);
      std::atomic<bool> done{false};
      std::atomic<bool> has_data{false};

      std::thread t([&] {
        trap.bind_current_thread();
        has_data.store(cons.wait_for_data([&]() noexcept { return cons_db.wait_for_token(); }),
                       std::memory_order_release);
        done.store(true, std::memory_order_release);
      });

      ASSERT_TRUE(WaitFlagUntil(trap.entered));
      ASSERT_TRUE(prod.try_push(777u));
      ASSERT_EQ(cons_db.rings.load(std::memory_order_acquire), 0u);  // Skipped ringing!

      trap.release_gate.store(true, std::memory_order_release);
      ASSERT_TRUE(WaitFlagUntil(done, 500ms));
      t.join();
      ASSERT_TRUE(has_data.load(std::memory_order_acquire));
      uint32_t v = 0u;
      ASSERT_TRUE(cons.try_pop(v));
      ASSERT_EQ(v, 777u);
    }

    // (b) Producer::wait_for_space Missed-Doorbell window (`prod_waiting == 0` -> 0 doorbell rings!)
    for (uint32_t i = 0u; i < 4u; ++i) {
      ASSERT_TRUE(prod.try_push(i + 1u));
    }
    {
      TargetedOneShotTrap trap(SyncId::kShmSpscBeforeWaitFlag);
      std::atomic<bool> done{false};
      std::atomic<bool> has_space{false};

      std::thread t([&] {
        trap.bind_current_thread();
        has_space.store(prod.wait_for_space(2u, [&]() noexcept { return prod_db.wait_for_token(); }),
                        std::memory_order_release);
        done.store(true, std::memory_order_release);
      });

      ASSERT_TRUE(WaitFlagUntil(trap.entered));
      uint32_t popped[2]{};
      ASSERT_EQ(cons.try_pop_batch(popped, 2u), 2u);
      ASSERT_EQ(prod_db.rings.load(std::memory_order_acquire), 0u);  // Skipped ringing!

      trap.release_gate.store(true, std::memory_order_release);
      ASSERT_TRUE(WaitFlagUntil(done, 500ms));
      t.join();
      ASSERT_TRUE(has_space.load(std::memory_order_acquire));
    }

#if defined(__linux__)
    // (c) Linux cross-process futex: Premature wake + Consumer::notify_close() unblocking full-ring Producer!
    {
      uint32_t drain[4]{};
      ASSERT_EQ(cons.try_pop_stream(drain, 4u), 2u);
      ASSERT_TRUE(ring.empty());
      CountingFutexDoorbell futex_cons_db(ring.cons_wake_bell());
      CountingFutexDoorbell futex_prod_db(ring.prod_wake_bell());
      prod.set_doorbell(futex_cons_db.handle(), zeroring::ShmDoorbellMode::kOnWaiter);
      cons.set_doorbell(futex_prod_db.handle(), zeroring::ShmDoorbellMode::kOnWaiter);

      // Premature futex wake on Consumer::wait_for_data
      {
        TargetedOneShotTrap trap(SyncId::kShmSpscBeforeWaitFn);
        std::atomic<bool> done{false};
        std::atomic<bool> ok{false};
        std::thread t([&] {
          trap.bind_current_thread();
          ok.store(cons.wait_for_data(zeroring::MakeShmFutexWaiterForever()), std::memory_order_release);
          done.store(true, std::memory_order_release);
        });
        ASSERT_TRUE(WaitFlagUntil(trap.entered));
        ASSERT_TRUE(prod.try_push(888u));
        ASSERT_EQ(futex_cons_db.rings.load(std::memory_order_acquire), 1u);
        trap.release_gate.store(true, std::memory_order_release);
        ASSERT_TRUE(WaitFlagUntil(done, 500ms));
        t.join();
        ASSERT_TRUE(ok.load(std::memory_order_acquire));
        uint32_t out = 0u;
        ASSERT_TRUE(cons.try_pop(out));
        ASSERT_EQ(out, 888u);
      }

      // Fill ring and prove `cons.notify_close()` wakes a Producer parked in `wait_for_space(..., Forever)`!
      for (uint32_t i = 0u; i < 4u; ++i) {
        ASSERT_TRUE(prod.try_push(i));
      }
      std::atomic<bool> prod_done{false};
      std::atomic<bool> space_res{true};
      std::thread blocked_prod([&] {
        space_res.store(prod.wait_for_space(1u, zeroring::MakeShmFutexWaiterForever()), std::memory_order_release);
        prod_done.store(true, std::memory_order_release);
      });
      const auto dl = std::chrono::steady_clock::now() + 1s;
      while (!prod_done.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < dl) {
        std::this_thread::sleep_for(2ms);
        cons.notify_close();
        break;
      }
      if (!WaitFlagUntil(prod_done, 500ms)) {
        zeroring::ShmFutexWake(ring.prod_wake_bell());
      }
      blocked_prod.join();
      ASSERT_TRUE(prod_done.load(std::memory_order_acquire));
      ASSERT_FALSE(space_res.load(std::memory_order_acquire));
    }
#endif
  }

  // --- 5.2 ShmPubSubRing: Missed-Doorbell + Premature-Futex + Uncommitted Crash Claim Non-Spin ---
  {
    const size_t bytes = zeroring::ShmPubSubRing<uint32_t>::RequiredBufferBytes(256u);
    AlignedShmBuffer shm(bytes);
    auto ring = zeroring::ShmPubSubRing<uint32_t>::CreateInPlace(shm.data(), shm.size(), 256u);
    ASSERT_TRUE(ring.valid());

    CountingDoorbell db{};
    zeroring::ShmPubSubRing<uint32_t>::Publisher pub(ring, db.handle(), zeroring::ShmDoorbellMode::kOnWaiter);
    zeroring::ShmPubSubRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);

    // Missed-Doorbell (`wake_waiters == 0` -> 0 rings!)
    {
      TargetedOneShotTrap trap(SyncId::kShmDekkerBeforeWaiterInc);
      std::atomic<bool> done{false};
      std::atomic<bool> ok{false};
      std::thread t([&] {
        trap.bind_current_thread();
        ok.store(sub.wait_for_data([&]() noexcept { return db.wait_for_token(); }), std::memory_order_release);
        done.store(true, std::memory_order_release);
      });
      ASSERT_TRUE(WaitFlagUntil(trap.entered));
      ASSERT_TRUE(pub.publish(42u));
      ASSERT_EQ(db.rings.load(std::memory_order_acquire), 0u);
      trap.release_gate.store(true, std::memory_order_release);
      ASSERT_TRUE(WaitFlagUntil(done, 500ms));
      t.join();
      ASSERT_TRUE(ok.load(std::memory_order_acquire));
      uint32_t v = 0u;
      ASSERT_TRUE(sub.try_pop(v));
      ASSERT_EQ(v, 42u);
    }

    // Uncommitted crashed publisher claim (`claim_units` bumped, `granule_tag == 0`):
    // `has_data()` MUST be false and `wait_for_data` MUST actually park instead of 0ns busy-spinning!
    {
      auto ring2 = zeroring::ShmPubSubRing<uint32_t>::CreateInPlace(shm.data(), shm.size(), 256u);
      ASSERT_TRUE(ring2.valid());
      zeroring::ShmPubSubRing<uint32_t>::Subscriber sub2(ring2, zeroring::SubscribeStart::kOldestAvailable);
      Hook::simulate_shm_pubsub_uncommitted_claim(ring2, 1u);
      ASSERT_FALSE(sub2.has_data());
      uint32_t dummy = 0u;
      ASSERT_FALSE(sub2.try_pop(dummy));

      std::atomic<uint32_t> wait_invocations{0u};
      const bool woke = sub2.wait_for_data([&]() noexcept {
        wait_invocations.fetch_add(1u, std::memory_order_relaxed);
        return false;
      });
      ASSERT_FALSE(woke);
      ASSERT_EQ(wait_invocations.load(std::memory_order_relaxed), 1u);
    }
  }

  // --- 5.3 ShmLatestSlot: Missed-Doorbell + Premature-Wait ---
  {
    const size_t bytes = zeroring::ShmLatestSlot<uint32_t>::RequiredBufferBytes();
    AlignedShmBuffer shm(bytes);
    auto slot = zeroring::ShmLatestSlot<uint32_t>::CreateInPlace(shm.data(), shm.size());
    ASSERT_TRUE(slot.valid());
    CountingDoorbell db{};

    for (uint32_t sync_id : {SyncId::kShmDekkerBeforeWaiterInc, SyncId::kShmDekkerBeforeWaitFn}) {
      uint32_t prev_val = 0u;
      uint32_t last_seq = 0u;
      if (slot.has_value()) {
        ASSERT_TRUE(slot.read(prev_val, &last_seq));
      }
      const uint32_t prev_rings = db.rings.load(std::memory_order_acquire);

      TargetedOneShotTrap trap(sync_id);
      std::atomic<bool> done{false};
      std::atomic<bool> ok{false};
      std::thread t([&] {
        trap.bind_current_thread();
        ok.store(slot.wait_for_update(last_seq, [&]() noexcept { return db.wait_for_token(); }),
                 std::memory_order_release);
        done.store(true, std::memory_order_release);
      });
      ASSERT_TRUE(WaitFlagUntil(trap.entered));
      slot.write(prev_val + 100u, db.handle(), zeroring::ShmDoorbellMode::kOnWaiter);
      if (sync_id == SyncId::kShmDekkerBeforeWaiterInc) {
        ASSERT_EQ(db.rings.load(std::memory_order_acquire), prev_rings);
      } else {
        ASSERT_EQ(db.rings.load(std::memory_order_acquire), prev_rings + 1u);
      }
      trap.release_gate.store(true, std::memory_order_release);
      ASSERT_TRUE(WaitFlagUntil(done, 500ms));
      t.join();
      ASSERT_TRUE(ok.load(std::memory_order_acquire));
    }
  }

  // --- 5.4 ShmFramePool, 5.5 ShmMpmcSlotRing, 5.6 ShmMpmcVarRing: Missed-Doorbell + Premature-Futex ---
  {
    zeroring::ShmFramePoolOptions fp_opt{64u, 4u, 64u, 2u};
    AlignedShmBuffer fp_mem(zeroring::ShmFramePool<uint32_t>::RequiredBufferBytes(fp_opt));
    auto pool = zeroring::ShmFramePool<uint32_t>::CreateInPlace(fp_mem.data(), fp_mem.size(), fp_opt);
    ASSERT_TRUE(pool.valid());
    CountingDoorbell fp_db{};
    zeroring::ShmFramePool<uint32_t>::Writer fp_w(pool, 1u, fp_db.handle(), zeroring::ShmDoorbellMode::kOnWaiter);
    zeroring::ShmFramePool<uint32_t>::Reader fp_r(pool, zeroring::SubscribeStart::kOldestAvailable,
                                                  zeroring::ConsumePolicy::kSequential, 2u);

    for (uint32_t sync_id : {SyncId::kShmDekkerBeforeWaiterInc, SyncId::kShmDekkerBeforeWaitFn}) {
      const uint32_t r0 = fp_db.rings.load(std::memory_order_acquire);
      TargetedOneShotTrap trap(sync_id);
      std::atomic<bool> done{false};
      std::atomic<bool> ok{false};
      std::thread t([&] {
        trap.bind_current_thread();
        ok.store(fp_r.wait_for_data([&]() noexcept { return fp_db.wait_for_token(); }), std::memory_order_release);
        done.store(true, std::memory_order_release);
      });
      ASSERT_TRUE(WaitFlagUntil(trap.entered));
      const uint32_t v = sync_id;
      ASSERT_TRUE(fp_w.try_publish(&v, sizeof(v), v));
      if (sync_id == SyncId::kShmDekkerBeforeWaiterInc) {
        ASSERT_EQ(fp_db.rings.load(std::memory_order_acquire), r0);
      } else {
        ASSERT_EQ(fp_db.rings.load(std::memory_order_acquire), r0 + 1u);
      }
      trap.release_gate.store(true, std::memory_order_release);
      ASSERT_TRUE(WaitFlagUntil(done, 500ms));
      t.join();
      ASSERT_TRUE(ok.load(std::memory_order_acquire));
      auto view = fp_r.try_take();
      ASSERT_TRUE(static_cast<bool>(view));
      ASSERT_EQ(view.meta(), v);
    }
  }

  {
    zeroring::ShmMpmcSlotOptions sl_opt{};
    sl_opt.payload_size = 16u;
    sl_opt.queue_depth = 4u;
    AlignedShmBuffer sl_mem(zeroring::ShmMpmcSlotRing<uint32_t>::RequiredBufferBytes(sl_opt));
    auto sring = zeroring::ShmMpmcSlotRing<uint32_t>::CreateInPlace(sl_mem.data(), sl_mem.size(), sl_opt);
    ASSERT_TRUE(sring.valid());
    CountingDoorbell sl_db{};
    zeroring::ShmMpmcSlotRing<uint32_t>::Writer sl_w(sring, 1u, sl_db.handle(), zeroring::ShmDoorbellMode::kOnWaiter);
    zeroring::ShmMpmcReaderOptions ropt{};
    ropt.start = zeroring::SubscribeStart::kOldestAvailable;
    zeroring::ShmMpmcSlotRing<uint32_t>::Reader sl_r(sring, ropt);

    for (uint32_t sync_id : {SyncId::kShmDekkerBeforeWaiterInc, SyncId::kShmDekkerBeforeWaitFn}) {
      const uint32_t r0 = sl_db.rings.load(std::memory_order_acquire);
      TargetedOneShotTrap trap(sync_id);
      std::atomic<bool> done{false};
      std::atomic<bool> ok{false};
      std::thread t([&] {
        trap.bind_current_thread();
        ok.store(sl_r.wait_for_data([&]() noexcept { return sl_db.wait_for_token(); }), std::memory_order_release);
        done.store(true, std::memory_order_release);
      });
      ASSERT_TRUE(WaitFlagUntil(trap.entered));
      uint32_t buf[4] = {sync_id, 1u, 2u, 3u};
      ASSERT_TRUE(sl_w.try_publish(buf, sync_id));
      if (sync_id == SyncId::kShmDekkerBeforeWaiterInc) {
        ASSERT_EQ(sl_db.rings.load(std::memory_order_acquire), r0);
      } else {
        ASSERT_EQ(sl_db.rings.load(std::memory_order_acquire), r0 + 1u);
      }
      trap.release_gate.store(true, std::memory_order_release);
      ASSERT_TRUE(WaitFlagUntil(done, 500ms));
      t.join();
      ASSERT_TRUE(ok.load(std::memory_order_acquire));
      uint32_t out[4]{};
      ASSERT_TRUE(sl_r.try_take(out));
      ASSERT_EQ(out[0], sync_id);
    }
  }

  {
    zeroring::ShmMpmcVarOptions vr_opt{};
    vr_opt.arena_bytes = 512u;
    vr_opt.max_payload_bytes = 64u;
    vr_opt.queue_depth = 4u;
    AlignedShmBuffer vr_mem(zeroring::ShmMpmcVarRing<uint32_t>::RequiredBufferBytes(vr_opt));
    auto vring = zeroring::ShmMpmcVarRing<uint32_t>::CreateInPlace(vr_mem.data(), vr_mem.size(), vr_opt);
    ASSERT_TRUE(vring.valid());
    CountingDoorbell vr_db{};
    zeroring::ShmMpmcVarRing<uint32_t>::Writer vr_w(vring, 1u, vr_db.handle(), zeroring::ShmDoorbellMode::kOnWaiter);
    zeroring::ShmMpmcReaderOptions ropt{};
    ropt.start = zeroring::SubscribeStart::kOldestAvailable;
    ropt.owner_id = 2u;
    zeroring::ShmMpmcVarRing<uint32_t>::Reader vr_r(vring, ropt);

    for (uint32_t sync_id : {SyncId::kShmDekkerBeforeWaiterInc, SyncId::kShmDekkerBeforeWaitFn}) {
      const uint32_t r0 = vr_db.rings.load(std::memory_order_acquire);
      TargetedOneShotTrap trap(sync_id);
      std::atomic<bool> done{false};
      std::atomic<bool> ok{false};
      std::thread t([&] {
        trap.bind_current_thread();
        ok.store(vr_r.wait_for_data([&]() noexcept { return vr_db.wait_for_token(); }), std::memory_order_release);
        done.store(true, std::memory_order_release);
      });
      ASSERT_TRUE(WaitFlagUntil(trap.entered));
      ASSERT_TRUE(vr_w.try_publish(&sync_id, sizeof(sync_id), sync_id));
      if (sync_id == SyncId::kShmDekkerBeforeWaiterInc) {
        ASSERT_EQ(vr_db.rings.load(std::memory_order_acquire), r0);
      } else {
        ASSERT_EQ(vr_db.rings.load(std::memory_order_acquire), r0 + 1u);
      }
      trap.release_gate.store(true, std::memory_order_release);
      ASSERT_TRUE(WaitFlagUntil(done, 500ms));
      t.join();
      ASSERT_TRUE(ok.load(std::memory_order_acquire));
      auto view = vr_r.try_take();
      ASSERT_TRUE(static_cast<bool>(view));
      ASSERT_EQ(view.meta(), sync_id);
    }
  }
}

// =============================================================================
// 6. Mutual Deadlock Regression:
//    Full-Ring `MpmcRing::Producer::reserve()` + Late `Subscriber(ring, kTail / kLatestSample)`
// =============================================================================
TEST(LostWakeupAndDeadlockTest, MpmcFullRingProducerAndLateTailOrLatestSubscriberNoMutualDeadlock) {
  for (auto start_mode : {zeroring::SubscribeStart::kTail, zeroring::SubscribeStart::kLatestSample}) {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 2u * zeroring::detail::FrameGeometry<uint32_t>::FrameBytesConst(1);  // Exactly 2 frames
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.drop_when_no_readers = false;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer prod(ring);

    // Fill [0, 16) BEFORE any reader attaches!
    ASSERT_TRUE(prod.try_push(10u));
    ASSERT_TRUE(prod.try_push(20u));
    ASSERT_FALSE(prod.try_push(30u));

    std::atomic<bool> prod_started{false};
    std::atomic<bool> prod_done{false};
    std::thread producer([&] {
      prod_started.store(true, std::memory_order_release);
      auto res = prod.reserve(1u);
      if (res) {
        res.emplace_back(30u);
        res.commit(1u);
      }
      prod_done.store(true, std::memory_order_release);
    });

    ASSERT_TRUE(WaitFlagUntil(prod_started));
    std::this_thread::sleep_for(5ms);

    // Late Subscriber attaches at kTail (or kLatestSample) and blocks in `read()`:
    // MUST immediately reclaim inactive Group 0's [0, 64) (or [0, 32)) and unblock `producer`!
    std::atomic<bool> sub_done{false};
    std::vector<uint32_t> rx;
    std::thread subscriber([&] {
      zeroring::MpmcRing<uint32_t>::Subscriber sub(ring, start_mode);
      const size_t expected = (start_mode == zeroring::SubscribeStart::kTail) ? 1u : 2u;
      while (rx.size() < expected) {
        auto b = sub.read();
        if (!b) break;
        while (auto ch = b.next()) {
          for (size_t i = 0u; i < ch.size; ++i) {
            rx.push_back(ch.data[i]);
          }
        }
        b.release();
      }
      sub_done.store(true, std::memory_order_release);
    });

    const bool ok = WaitFlagUntil(prod_done, 1s) && WaitFlagUntil(sub_done, 1s);
    if (!ok) {
      ring->close();
    }
    producer.join();
    subscriber.join();

    ASSERT_TRUE(ok);
    if (start_mode == zeroring::SubscribeStart::kTail) {
      ASSERT_EQ(rx.size(), 1u);
      ASSERT_EQ(rx[0], 30u);
    } else {
      ASSERT_EQ(rx.size(), 2u);
      ASSERT_EQ(rx[0], 20u);
      ASSERT_EQ(rx[1], 30u);
    }
  }
}

// =============================================================================
// 7. `MpmcRing` `kWaitAllReaders` + `drop_when_no_readers = true` In-Flight Commit/Cancel
//    AND Slow Reader `detach()` Unblocking Full-Ring Blocked Producer
// =============================================================================
TEST(LostWakeupAndDeadlockTest, MpmcWaitAllDropWhenNoReadersInflightCommitAndLastDetachUnblocksProducer) {
  // 7A. 0 active readers + `drop_when_no_readers = true`: P1 & P2 hold uncommitted reservations,
  //     P3 parks on `cons_notifier_`, then P1 & P2 commit (and in round 2, cancel) -> P3 MUST wake!
  for (bool do_commit : {true, false}) {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 2u * zeroring::detail::FrameGeometry<uint32_t>::FrameBytesConst(1);  // 2 frames -> 100% full
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.drop_when_no_readers = true;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer p1(ring);
    zeroring::MpmcRing<uint32_t>::Producer p2(ring);
    zeroring::MpmcRing<uint32_t>::Producer p3(ring);

    auto r1 = p1.try_reserve(1u);
    auto r2 = p2.try_reserve(1u);
    ASSERT_TRUE(static_cast<bool>(r1));
    ASSERT_TRUE(static_cast<bool>(r2));

    std::atomic<bool> p3_started{false};
    std::atomic<bool> p3_done{false};
    std::atomic<bool> p3_ok{false};
    std::thread t3([&] {
      p3_started.store(true, std::memory_order_release);
      auto r3 = p3.reserve_for(1u, 3s);
      if (r3) {
        r3.emplace_back(99u);
        r3.commit(1u);
        p3_ok.store(true, std::memory_order_release);
      }
      p3_done.store(true, std::memory_order_release);
    });

    (void)WaitFlagUntil(p3_started);
    std::this_thread::sleep_for(5ms);
    const bool parked_before_release = !p3_done.load(std::memory_order_acquire);

    const auto t0 = std::chrono::steady_clock::now();
    if (do_commit) {
      r1.emplace_back(1u);
      r2.emplace_back(2u);
      r1.commit(1u);
      r2.commit(1u);
    } else {
      r1.cancel();
      r2.cancel();
    }

    const bool finished = WaitFlagUntil(p3_done, 500ms);
    if (!finished) ring->close();
    t3.join();

    ASSERT_TRUE(parked_before_release);
    ASSERT_TRUE(finished);
    ASSERT_TRUE(p3_ok.load(std::memory_order_acquire));
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
    ASSERT_LT(elapsed_ms, 450);
  }

  // 7B. Slow reader holding backpressure detaches (`~Subscriber()` / `~Consumer()`) while Producer is parked!
  {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 2u * zeroring::detail::FrameGeometry<uint32_t>::FrameBytesConst(1);  // 2 frames!
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.drop_when_no_readers = true;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer prod(ring);

    auto slow_sub = std::make_unique<zeroring::MpmcRing<uint32_t>::Subscriber>(
        ring, zeroring::SubscriberOptions{zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kStrict,
                                          zeroring::ConsumePolicy::kSequential});
    ASSERT_TRUE(prod.try_push(1u));
    ASSERT_TRUE(prod.try_push(2u));

    std::atomic<bool> prod_done{false};
    std::atomic<bool> prod_ok{false};
    std::thread blocked_prod([&] {
      auto r = prod.reserve_for(1u, 3s);
      if (r) {
        r.emplace_back(3u);
        r.commit(1u);
        prod_ok.store(true, std::memory_order_release);
      }
      prod_done.store(true, std::memory_order_release);
    });

    std::this_thread::sleep_for(5ms);
    const bool parked_before_detach = !prod_done.load(std::memory_order_acquire);

    // Destroying slow_sub detaches the strict group -> MUST immediately wake `blocked_prod`!
    slow_sub.reset();
    const bool finished = WaitFlagUntil(prod_done, 500ms);
    if (!finished) ring->close();
    blocked_prod.join();

    ASSERT_TRUE(parked_before_detach);
    ASSERT_TRUE(finished);
    ASSERT_TRUE(prod_ok.load(std::memory_order_acquire));
  }
}

// =============================================================================
// 8. Strict 1-Token Lockstep Ping-Pong Hammer Across ALL 6 Host Blocking Engines
//    (Producer NEVER publishes token i+1 until Consumer has woken via untimed
//    blocking `read()` / `pop()` on token i; ANY single lost wakeup stalls immediately!)
// =============================================================================
TEST(LostWakeupAndDeadlockTest, StrictSingleTokenPingPongZeroLostWakeupHammerAllBlockingEngines) {
  constexpr uint32_t kRounds = 400u;

  // 8.1 SpscRing (both enable_notify = true AND polling fallback enable_notify = false)
  for (bool notify_on : {true, false}) {
    zeroring::SpscOptions opt{};
    opt.capacity = 2u;
    opt.enable_notify = notify_on;
    opt.park_duration = 50us;
    auto ring = zeroring::SpscRing<uint32_t>::Create(opt);
    zeroring::SpscRing<uint32_t>::Producer prod(ring);
    zeroring::SpscRing<uint32_t>::Consumer cons(ring);

    std::atomic<uint32_t> ack{0u};
    std::atomic<bool> done{false};
    const uint32_t rounds = notify_on ? kRounds : 80u;

    std::thread c([&] {
      for (uint32_t i = 1u; i <= rounds; ++i) {
        auto b = cons.read();
        if (!b) break;
        auto ch = b.next();
        if (ch.size != 1u || ch.data[0] != i) break;
        b.release();
        ack.store(i, std::memory_order_release);
      }
      done.store(true, std::memory_order_release);
    });

    std::thread p([&] {
      for (uint32_t i = 1u; i <= rounds; ++i) {
        auto r = prod.reserve(1u);
        if (!r) break;
        r.emplace_back(i);
        r.commit(1u);
        const auto dl = std::chrono::steady_clock::now() + 2s;
        while (ack.load(std::memory_order_acquire) < i && std::chrono::steady_clock::now() < dl) {
          std::this_thread::yield();
        }
        if (ack.load(std::memory_order_acquire) < i) break;
      }
    });

    const bool ok = WaitFlagUntil(done, 4s);
    if (!ok) ring->close();
    p.join();
    c.join();
    ASSERT_TRUE(ok);
    ASSERT_EQ(ack.load(std::memory_order_acquire), rounds);
  }

  // 8.2 MpscRing
  {
    zeroring::MpscOptions opt{};
    opt.capacity_bytes = 64u;
    opt.enable_notify = true;
    auto ring = zeroring::MpscRing<uint32_t>::Create(opt);
    zeroring::MpscRing<uint32_t>::Producer prod(ring);
    zeroring::MpscRing<uint32_t>::Consumer cons(ring);

    std::atomic<uint32_t> ack{0u};
    std::atomic<bool> done{false};
    std::thread c([&] {
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        uint32_t v = 0u;
        cons.pop(v);
        if (v != i) break;
        ack.store(i, std::memory_order_release);
      }
      done.store(true, std::memory_order_release);
    });
    std::thread p([&] {
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        prod.push(i);
        while (ack.load(std::memory_order_acquire) < i && !ring->is_closed()) {
          std::this_thread::yield();
        }
      }
    });

    const bool ok = WaitFlagUntil(done, 4s);
    if (!ok) ring->close();
    p.join();
    c.join();
    ASSERT_TRUE(ok);
    ASSERT_EQ(ack.load(std::memory_order_acquire), kRounds);
  }

  // 8.3 ShardedMpscRing (alternating across 3 shards!)
  {
    zeroring::ShardedMpscOptions opt{};
    opt.shard_capacity = 2u;
    opt.num_shards = 4u;
    opt.enable_notify = true;
    auto ring = zeroring::ShardedMpscRing<uint32_t, 4>::Create(opt);
    zeroring::ShardedMpscRing<uint32_t, 4>::Producer p0(ring);
    zeroring::ShardedMpscRing<uint32_t, 4>::Producer p1(ring);
    zeroring::ShardedMpscRing<uint32_t, 4>::Producer p2(ring);
    zeroring::ShardedMpscRing<uint32_t, 4>::Consumer cons(ring);

    std::atomic<uint32_t> ack{0u};
    std::atomic<bool> done{false};
    std::thread c([&] {
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        uint32_t v = 0u;
        cons.pop(v);
        if (v != i) break;
        ack.store(i, std::memory_order_release);
      }
      done.store(true, std::memory_order_release);
    });
    std::thread p([&] {
      zeroring::ShardedMpscRing<uint32_t, 4>::Producer* ps[3] = {&p0, &p1, &p2};
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        ps[i % 3u]->push(i);
        while (ack.load(std::memory_order_acquire) < i && !ring->is_closed()) {
          std::this_thread::yield();
        }
      }
    });

    const bool ok = WaitFlagUntil(done, 4s);
    if (!ok) ring->close();
    p.join();
    c.join();
    ASSERT_TRUE(ok);
    ASSERT_EQ(ack.load(std::memory_order_acquire), kRounds);
  }

  // 8.4 MpmcRing (Consumer + Subscriber + kAtLeastOneConsumed + full-ring backpressure!)
  {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 64u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;
    opt.enable_notify = true;
    auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
    zeroring::MpmcRing<uint32_t>::Producer prod(ring);
    zeroring::MpmcRing<uint32_t>::Consumer cons(ring);
    zeroring::MpmcRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);

    std::atomic<uint32_t> cons_ack{0u};
    std::atomic<uint32_t> sub_ack{0u};
    std::atomic<bool> cons_done{false};
    std::atomic<bool> sub_done{false};

    std::thread tc([&] {
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        uint32_t v = 0u;
        cons.pop(v);
        if (v != i) break;
        cons_ack.store(i, std::memory_order_release);
      }
      cons_done.store(true, std::memory_order_release);
    });
    std::thread ts([&] {
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        uint32_t v = 0u;
        auto res = sub.read(&v, 1u);
        if (!res || v != i) break;
        sub_ack.store(i, std::memory_order_release);
      }
      sub_done.store(true, std::memory_order_release);
    });
    std::thread tp([&] {
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        prod.push(i);
        while ((cons_ack.load(std::memory_order_acquire) < i || sub_ack.load(std::memory_order_acquire) < i) &&
               !ring->is_closed()) {
          std::this_thread::yield();
        }
      }
    });

    const bool ok = WaitFlagUntil(cons_done, 4s) && WaitFlagUntil(sub_done, 4s);
    if (!ok) ring->close();
    tp.join();
    tc.join();
    ts.join();
    ASSERT_TRUE(ok);
    ASSERT_EQ(cons_ack.load(std::memory_order_acquire), kRounds);
    ASSERT_EQ(sub_ack.load(std::memory_order_acquire), kRounds);
  }

  // 8.5 PubSubRing & 8.6 ZeroCopyBroadcast
  {
    zeroring::PubSubOptions opt{};
    opt.capacity = 64u;
    opt.enable_notify = true;
    auto ring = zeroring::PubSubRing<uint32_t>::Create(opt);
    zeroring::PubSubRing<uint32_t>::Publisher pub(ring);
    zeroring::PubSubRing<uint32_t>::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);

    std::atomic<uint32_t> ack{0u};
    std::atomic<bool> done{false};
    std::thread ts([&] {
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        uint32_t v = 0u;
        if (!sub.pop(v) || v != i) break;
        ack.store(i, std::memory_order_release);
      }
      done.store(true, std::memory_order_release);
    });
    std::thread tp([&] {
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        (void)pub.publish(i);
        while (ack.load(std::memory_order_acquire) < i && !ring->is_closed()) {
          std::this_thread::yield();
        }
      }
    });

    const bool ok = WaitFlagUntil(done, 4s);
    if (!ok) ring->close();
    tp.join();
    ts.join();
    ASSERT_TRUE(ok);
    ASSERT_EQ(ack.load(std::memory_order_acquire), kRounds);
  }

  {
    zeroring::ZeroCopyBroadcast<uint32_t>::Options opt{};
    opt.ring_capacity = 8u;
    opt.extra_chunks = 8u;
    opt.chunk_elements = 4u;
    opt.enable_notify = true;
    auto zcb = zeroring::ZeroCopyBroadcast<uint32_t>::Create(opt);
    zeroring::ZeroCopyBroadcast<uint32_t>::Subscriber sub(zcb, zeroring::SubscribeStart::kOldestAvailable);

    std::atomic<uint32_t> ack{0u};
    std::atomic<bool> done{false};
    std::thread ts([&] {
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        auto sc = sub.read();
        if (!sc || sc.data()[0] != i) break;
        sc.reset();
        ack.store(i, std::memory_order_release);
      }
      done.store(true, std::memory_order_release);
    });
    std::thread tp([&] {
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        auto lease = zcb->allocate();
        if (!lease) break;
        lease.data()[0] = i;
        (void)zcb->publish(std::move(lease));
        while (ack.load(std::memory_order_acquire) < i && !zcb->is_closed()) {
          std::this_thread::yield();
        }
      }
    });

    const bool ok = WaitFlagUntil(done, 4s);
    if (!ok) zcb->close();
    tp.join();
    ts.join();
    ASSERT_TRUE(ok);
    ASSERT_EQ(ack.load(std::memory_order_acquire), kRounds);
  }
}

// =============================================================================
// 9. Bidirectional Full-Ring Saturation + Out-of-Order Cancel + Shrink-on-Commit
//    + `commit(0)` + Concurrent `flush()` + `close()` Stress (Zero Deadlocks!)
// =============================================================================
TEST(LostWakeupAndDeadlockTest, BidirectionalFullRingSaturationContendedCancelShrinkFlushCloseStress) {
  zeroring::MpmcOptions opt{};
  opt.capacity_bytes = 128u;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  opt.enable_notify = true;
  auto ring = zeroring::MpmcRing<uint64_t>::Create(opt);

  std::atomic<uint64_t> tx_sum{0u};
  std::atomic<uint64_t> rx_sum{0u};
  std::atomic<uint32_t> producers_finished{0u};
  std::atomic<bool> all_joined{false};

  constexpr uint32_t kNumProducers = 4u;
  constexpr uint32_t kOpsPerProducer = 350u;

  std::vector<std::thread> threads;
  for (uint32_t p = 0u; p < kNumProducers; ++p) {
    threads.emplace_back([&, p] {
      zeroring::MpmcRing<uint64_t>::Producer prod(ring);
      for (uint32_t i = 1u; i <= kOpsPerProducer; ++i) {
        const size_t req = (i % 3u) + 1u;
        auto res = prod.reserve(req);
        if (!res) break;
        if ((i % 5u) == 0u) {
          // Out-of-order / uncontended cancel!
          res.cancel();
        } else if ((i % 7u) == 0u) {
          // Zero-element commit!
          (void)res.commit(0u);
        } else {
          // Partial Shrink-on-Commit or full commit!
          const uint64_t val = (static_cast<uint64_t>(p + 1u) << 20u) | i;
          res.emplace_back(val);
          res.commit(1u);
          tx_sum.fetch_add(val, std::memory_order_relaxed);
        }
      }
      if (producers_finished.fetch_add(1u, std::memory_order_acq_rel) + 1u == kNumProducers) {
        (void)prod.flush(500ms);
        ring->close();
      }
    });
  }

  std::thread flusher([&] {
    while (producers_finished.load(std::memory_order_acquire) < kNumProducers && !ring->is_closed()) {
      (void)ring->flush(2ms);
      std::this_thread::sleep_for(500us);
    }
  });

  for (uint32_t c = 0u; c < 2u; ++c) {
    threads.emplace_back([&] {
      zeroring::MpmcRing<uint64_t>::Consumer cons(ring);
      uint64_t local_sum = 0u;
      for (;;) {
        auto b = cons.read();
        if (!b) break;
        while (auto ch = b.next()) {
          for (size_t k = 0u; k < ch.size; ++k) {
            local_sum += ch.data[k];
          }
        }
        b.release();
      }
      rx_sum.fetch_add(local_sum, std::memory_order_relaxed);
    });
  }

  std::thread joiner([&] {
    flusher.join();
    for (auto& t : threads) t.join();
    all_joined.store(true, std::memory_order_release);
  });

  const bool finished = WaitFlagUntil(all_joined, 5s);
  if (!finished) {
    ring->close();
  }
  joiner.join();

  ASSERT_TRUE(finished);
  ASSERT_EQ(tx_sum.load(std::memory_order_relaxed), rx_sum.load(std::memory_order_relaxed));
}

// =============================================================================
// 10. Multi-Lock Hierarchy Stress in `MpmcRing`:
//     Simultaneous `mgmt_mutex_` (dynamic group/subscriber attach+detach) +
//     `reclaim_serializer_` (`kDropOldest` + `kAtLeastOneConsumed` eviction) +
//     `prod_notifier_` & `cons_notifier_` mutexes — Zero AB-BA Deadlocks!
// =============================================================================
TEST(LostWakeupAndDeadlockTest, MpmcLockHierarchyDynamicAttachDetachEvictAndBlockingWaitNoDeadlock) {
  zeroring::MpmcOptions opt{};
  opt.capacity_bytes = 256u;
  opt.max_subscribers = 8u;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
  opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;
  opt.enable_notify = true;
  auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);

  std::atomic<bool> stop{false};
  std::atomic<bool> all_done{false};

  std::vector<std::thread> workers;
  // 2 blocking/evicting producers
  for (int p = 0; p < 2; ++p) {
    workers.emplace_back([&, p] {
      zeroring::MpmcRing<uint32_t>::Producer prod(ring);
      uint32_t seq = static_cast<uint32_t>(p * 1000000);
      while (!stop.load(std::memory_order_acquire)) {
        auto r = prod.reserve_for(2u, 5ms);
        if (r) {
          r.emplace_back(++seq);
          r.commit(1u);  // Shrink-on-Commit under kDropOldest + kAtLeastOneConsumed!
        }
      }
    });
  }

  // 2 steady sequential consumers advancing `consumed_pos_`
  for (int c = 0; c < 2; ++c) {
    workers.emplace_back([&, c] {
      zeroring::MpmcRing<uint32_t>::Consumer cons(
          ring, zeroring::ConsumerOptions{static_cast<uint32_t>(c + 1), zeroring::SubscribeStart::kOldestAvailable,
                                          zeroring::DeliveryMode::kBestEffort, zeroring::ConsumePolicy::kSequential});
      while (!stop.load(std::memory_order_acquire) || !ring->empty()) {
        auto b = cons.read_for(5ms);
        if (!b) {
          if (ring->is_closed()) break;
          continue;
        }
        b.release();
      }
    });
  }

  // 3 rapid attach/read/detach churners mixing kStrict and kBestEffort Subscribers & Consumers
  for (int k = 0; k < 3; ++k) {
    workers.emplace_back([&, k] {
      for (int iter = 0; iter < 60 && !stop.load(std::memory_order_acquire); ++iter) {
        const auto mode = (iter & 1) ? zeroring::DeliveryMode::kStrict : zeroring::DeliveryMode::kBestEffort;
        const auto start = (iter % 3 == 0) ? zeroring::SubscribeStart::kTail : zeroring::SubscribeStart::kLatestSample;
        zeroring::MpmcRing<uint32_t>::Subscriber sub(
            ring, zeroring::SubscriberOptions{start, mode, zeroring::ConsumePolicy::kSequential});
        if (sub.valid()) {
          uint32_t tmp[4]{};
          (void)sub.read_for(tmp, 4u, 2ms);
        }
        zeroring::MpmcRing<uint32_t>::Consumer grp(ring,
                                                   zeroring::ConsumerOptions{static_cast<uint32_t>(10 + k), start, mode,
                                                                             zeroring::ConsumePolicy::kSequential});
        if (grp.valid()) {
          uint32_t v = 0u;
          (void)grp.pop_for(v, 2ms);
        }
      }
    });
  }

  std::this_thread::sleep_for(60ms);
  stop.store(true, std::memory_order_release);
  ring->close();

  std::thread joiner([&] {
    for (auto& w : workers) w.join();
    all_done.store(true, std::memory_order_release);
  });

  ASSERT_TRUE(WaitFlagUntil(all_done, 5s));
  joiner.join();
}

// =============================================================================
// 11. Single Competing Consumer Group `notify_one()` Anti-Thundering-Herd Stress:
//     4 competing Consumers (mixed untimed `read()` and timed `read_for()`) share
//     Group 0 (`active_groups() == 1`, exercising `prod_notifier_.notify_one()`):
//     verifies 100% delivery across intermittent bursts + silence + `close()`!
// =============================================================================
TEST(LostWakeupAndDeadlockTest, MpmcSingleGroupNotifyOneCompetingWorkersNoLostWakeup) {
  zeroring::MpmcOptions opt{};
  opt.capacity_bytes = 256u;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  opt.enable_notify = true;
  auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
  zeroring::MpmcRing<uint32_t>::Producer prod(ring);

  constexpr uint32_t kWorkers = 4u;
  constexpr uint32_t kTotal = 200u;
  std::atomic<uint32_t> rx_cnt{0u};
  std::atomic<uint64_t> rx_sum{0u};
  std::atomic<uint32_t> exited{0u};

  std::vector<std::thread> workers;
  workers.reserve(kWorkers);
  for (uint32_t w = 0u; w < kWorkers; ++w) {
    workers.emplace_back([&, w] {
      zeroring::MpmcRing<uint32_t>::Consumer cons(ring);
      for (;;) {
        auto b = (w % 2u == 0u) ? cons.read() : cons.read_for(20ms);
        if (b) {
          b.consume_all([&](uint32_t v) {
            rx_sum.fetch_add(v, std::memory_order_relaxed);
            rx_cnt.fetch_add(1u, std::memory_order_acq_rel);
          });
          continue;
        }
        if (ring->is_closed() && ring->empty()) {
          break;
        }
      }
      exited.fetch_add(1u, std::memory_order_release);
    });
  }

  // Wait briefly so all 4 workers park on `prod_notifier_` before intermittent bursts!
  std::this_thread::sleep_for(5ms);

  uint64_t tx_sum = 0u;
  uint32_t seq = 0u;
  for (uint32_t burst = 0u; burst < 10u; ++burst) {
    for (uint32_t k = 0u; k < 20u; ++k) {
      ++seq;
      prod.push(seq);
      tx_sum += seq;
    }
    const auto dl = std::chrono::steady_clock::now() + 2s;
    while (rx_cnt.load(std::memory_order_acquire) < seq && std::chrono::steady_clock::now() < dl) {
      std::this_thread::sleep_for(200us);
    }
    if (rx_cnt.load(std::memory_order_acquire) != seq) break;
    // Complete producer silence so parked workers stay asleep between bursts!
    std::this_thread::sleep_for(3ms);
  }

  ring->close();
  const auto close_dl = std::chrono::steady_clock::now() + 2s;
  while (exited.load(std::memory_order_acquire) < kWorkers && std::chrono::steady_clock::now() < close_dl) {
    std::this_thread::sleep_for(200us);
  }
  for (auto& t : workers) t.join();

  ASSERT_EQ(exited.load(std::memory_order_acquire), kWorkers);
  ASSERT_EQ(rx_cnt.load(std::memory_order_acquire), kTotal);
  ASSERT_EQ(rx_sum.load(std::memory_order_relaxed), tx_sum);
}

// Regression test for out-of-order MPMC commit with 2 parked competing consumers:
// P1 reserves Frame 0 (uncommitted), P2 reserves & commits Frame 1 while C1 & C2 are parked,
// then P1 commits Frame 0. Both C1 and C2 must wake and receive both frames (zero lost wakeup).
TEST(LostWakeupAndDeadlockTest, MpmcOutOfOrderCommitCompetingConsumersNoLostWakeup) {
  zeroring::MpmcOptions opt{};
  opt.capacity_bytes = 2048u;
  opt.wait_strategy = zeroring::WaitStrategy::kPark;
  auto ring = zeroring::MpmcRing<uint32_t>::Create(opt);
  zeroring::MpmcRing<uint32_t>::Producer p1(ring);
  zeroring::MpmcRing<uint32_t>::Producer p2(ring);

  for (uint32_t round = 0u; round < 20u; ++round) {
    std::atomic<uint32_t> ready{0u};
    std::atomic<uint32_t> got_count{0u};
    std::atomic<uint64_t> got_sum{0u};

    auto worker = [&]() {
      zeroring::MpmcRing<uint32_t>::Consumer cons(ring, /*group_id=*/0u);
      ready.fetch_add(1u, std::memory_order_release);
      uint32_t v = 0u;
      cons.pop(v);
      if (v != 0u) {
        got_sum.fetch_add(v, std::memory_order_relaxed);
        got_count.fetch_add(1u, std::memory_order_release);
      }
    };

    std::thread c1(worker);
    std::thread c2(worker);
    while (ready.load(std::memory_order_acquire) < 2u) {
      std::this_thread::yield();
    }
    std::this_thread::sleep_for(2ms);

    // P1 holds Frame 0 uncommitted; P2 commits Frame 1 out of order; then P1 commits Frame 0.
    auto r0 = p1.try_reserve(1u);
    ASSERT_TRUE(static_cast<bool>(r0));
    r0.emplace_back(round * 2u + 1u);

    auto r1 = p2.try_reserve(1u);
    ASSERT_TRUE(static_cast<bool>(r1));
    r1.emplace_back(round * 2u + 2u);
    r1.commit(1u);

    std::this_thread::sleep_for(1ms);
    r0.commit(1u);

    const auto dl = std::chrono::steady_clock::now() + 2s;
    while (got_count.load(std::memory_order_acquire) < 2u && std::chrono::steady_clock::now() < dl) {
      std::this_thread::sleep_for(200us);
    }
    const uint32_t got = got_count.load(std::memory_order_acquire);
    if (got < 2u) {
      ring->close();
    }
    c1.join();
    c2.join();
    ASSERT_EQ(got, 2u);
    ASSERT_EQ(got_sum.load(std::memory_order_relaxed), static_cast<uint64_t>(round * 4u + 3u));
  }
}

// Verify CommonOptions::notify_watermark_bytes across SpscRing, MpscRing, and MpmcRing:
// 1) Over-sized watermark is clamped to capacity/2 and full-ring backpressure always wakes
//    even an untimed consumer (zero deadlock).
// 2) Partial tail below watermark is cleanly drained via flush() / read_for() / close().
TEST(LostWakeupAndDeadlockTest, NotifyWatermarkBatchWakeupAndFullRingNoDeadlock) {
  auto run_ring = [](auto make_ring) {
    auto ring = make_ring();
    using Ring = typename decltype(ring)::element_type;
    constexpr uint32_t kItems = 256u;
    std::atomic<uint64_t> rx_count{0u};
    std::atomic<uint64_t> rx_sum{0u};

    std::thread consumer([&]() {
      typename Ring::Consumer cons(ring);
      while (auto b = cons.read()) {
        b.consume_all([&](const uint32_t& v) {
          rx_sum.fetch_add(v, std::memory_order_relaxed);
          rx_count.fetch_add(1u, std::memory_order_release);
        });
      }
    });

    typename Ring::Producer prod(ring);
    uint64_t expected_sum = 0u;
    for (uint32_t i = 1u; i <= kItems; ++i) {
      prod.push(i);
      expected_sum += i;
    }
    ASSERT_TRUE(ring->flush(std::chrono::seconds(2)));
    ring->close();
    consumer.join();

    ASSERT_EQ(rx_count.load(std::memory_order_acquire), kItems);
    ASSERT_EQ(rx_sum.load(std::memory_order_relaxed), expected_sum);
  };

  run_ring([]() {
    zeroring::SpscOptions opt{};
    opt.capacity = 32u;
    opt.notify_watermark_bytes = 4096u;  // Deliberately > capacity: must clamp + wake on full.
    return zeroring::SpscRing<uint32_t>::Create(opt);
  });

  run_ring([]() {
    zeroring::MpscOptions opt{};
    opt.capacity_bytes = 256u;
    opt.notify_watermark_bytes = 4096u;
    return zeroring::MpscRing<uint32_t>::Create(opt);
  });

  run_ring([]() {
    zeroring::MpmcOptions opt{};
    opt.capacity_bytes = 256u;
    opt.notify_watermark_bytes = 4096u;
    return zeroring::MpmcRing<uint32_t>::Create(opt);
  });
}

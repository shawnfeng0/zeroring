#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "wrap_test_hook.h"

#if defined(__unix__) || defined(__APPLE__)
#include <sys/wait.h>
#include <unistd.h>

#include <csignal>

#include "zeroring/posix_shm.h"
#endif

#if defined(__linux__)
#include <poll.h>
#include <sys/eventfd.h>
#endif

namespace {

using Hook = zeroring::detail::WrapTestHook;

struct AudioPacket {
  uint32_t seq{0};
  uint32_t crc{0};
  int16_t samples[12]{};
};
static_assert(std::is_trivially_copyable_v<AudioPacket>);

struct OddSizedTelemetry {
  uint8_t tag{0};
  uint8_t bytes[6]{};
};
static_assert(sizeof(OddSizedTelemetry) == 7u && std::is_trivially_copyable_v<OddSizedTelemetry>);

struct TelemetryFrame {
  uint32_t seq{0};
  uint32_t magic{0};
  uint64_t ts{0};
  uint32_t checksum{0};

  static TelemetryFrame Make(uint32_t s) noexcept {
    TelemetryFrame f{};
    f.seq = s;
    f.magic = 0xCAFEBABEu;
    f.ts = static_cast<uint64_t>(s) * 1000ULL + 7ULL;
    f.checksum = f.seq ^ f.magic ^ static_cast<uint32_t>(f.ts) ^ static_cast<uint32_t>(f.ts >> 32u);
    return f;
  }

  bool ok() const noexcept {
    const uint32_t expected = seq ^ magic ^ static_cast<uint32_t>(ts) ^ static_cast<uint32_t>(ts >> 32u);
    return magic == 0xCAFEBABEu && checksum == expected;
  }
};

// Simulates an MCU Mailbox / semaphore doorbell between two cores or threads.
struct SimulatedMailbox {
  std::mutex mu;
  std::condition_variable cv;
  uint32_t pending{0};
  std::atomic<uint32_t> irq_count{0};

  static void Ring(void* ctx) noexcept {
    auto* self = static_cast<SimulatedMailbox*>(ctx);
    self->irq_count.fetch_add(1u, std::memory_order_relaxed);
    std::lock_guard<std::mutex> lk(self->mu);
    ++self->pending;
    self->cv.notify_one();
  }

  bool wait_ms(int ms) {
    std::unique_lock<std::mutex> lk(mu);
    if (!cv.wait_for(lk, std::chrono::milliseconds(ms), [&] { return pending > 0u; })) {
      return false;
    }
    --pending;
    return true;
  }
};

TEST(ShmRingTest, AttachExistingStrictlyValidatesHeaderLayoutAndIntegrity) {
  constexpr size_t kCap = 32;
  constexpr size_t kNeed = zeroring::ShmSpscRing<AudioPacket, 32>::RequiredBufferBytes(kCap);
  alignas(64) std::byte buf[kNeed + 64]{};

  // Uninitialized zeroed memory must fail AttachExisting.
  ASSERT_FALSE((zeroring::ShmSpscRing<AudioPacket, 32>::AttachExisting(buf, kNeed)));

  // Misaligned pointer must fail CreateInPlace and AttachExisting.
  ASSERT_FALSE((zeroring::ShmSpscRing<AudioPacket, 32>::CreateInPlace(buf + 4, kNeed, kCap)));

  // Undersized buffer must fail CreateInPlace.
  ASSERT_FALSE((zeroring::ShmSpscRing<AudioPacket, 32>::CreateInPlace(buf, kNeed - 1u, kCap)));

  // Valid creation succeeds and attaches cleanly with matching LineBytes & T.
  auto created = zeroring::ShmSpscRing<AudioPacket, 32>::CreateInPlace(buf, kNeed, kCap);
  ASSERT_TRUE(created);
  ASSERT_EQ(created.capacity(), kCap);
  ASSERT_EQ(created.total_bytes(), kNeed);

  auto attached = zeroring::ShmSpscRing<AudioPacket, 32>::AttachExisting(buf, kNeed);
  ASSERT_TRUE(attached);
  ASSERT_EQ(attached.capacity(), kCap);

  // Mismatched LineBytes (64 vs 32), mismatched elem_size (uint32_t vs AudioPacket),
  // mismatched engine kind (PubSub/Latest vs SPSC), or truncated view MUST fail!
  ASSERT_FALSE((zeroring::ShmSpscRing<AudioPacket, 64>::AttachExisting(buf, kNeed)));
  ASSERT_FALSE((zeroring::ShmSpscRing<uint32_t, 32>::AttachExisting(buf, kNeed)));
  ASSERT_FALSE((zeroring::ShmPubSubRing<AudioPacket, 32>::AttachExisting(buf, kNeed)));
  ASSERT_FALSE((zeroring::ShmLatestSlot<AudioPacket, 32>::AttachExisting(buf, kNeed)));
  ASSERT_FALSE((zeroring::ShmSpscRing<AudioPacket, 32>::AttachExisting(buf, kNeed - 4u)));

  // Corrupted header checksum MUST fail AttachExisting.
  buf[0] ^= std::byte{0x01};
  ASSERT_FALSE((zeroring::ShmSpscRing<AudioPacket, 32>::AttachExisting(buf, kNeed)));
}

TEST(ShmRingTest, ShmSpscContiguousReservePartialCommitAndUint32Wraparound) {
  constexpr size_t kCap = 32;
  constexpr size_t kBytes = zeroring::ShmSpscRing<uint32_t, 64>::RequiredBufferBytes(kCap);
  alignas(64) std::byte mem[kBytes]{};

  auto owner = zeroring::ShmSpscRing<uint32_t, 64>::CreateInPlace(mem, sizeof(mem), kCap);
  ASSERT_TRUE(owner);
  Hook::seed_shm_spsc(owner, 0xFFFFFFE4u);

  auto peer = zeroring::ShmSpscRing<uint32_t, 64>::AttachExisting(mem, sizeof(mem));
  ASSERT_TRUE(peer);

  zeroring::ShmSpscRing<uint32_t, 64>::Producer prod(owner);
  zeroring::ShmSpscRing<uint32_t, 64>::Consumer cons(peer);

  uint32_t next_v = 10u;
  for (int round = 0; round < 10; ++round) {
    // Alternate full-capacity empty-wrap reservations and partial commits across UINT32_MAX!
    const size_t req = (round % 2 == 0) ? kCap : 13u;
    const size_t commit_n = (round % 2 == 0) ? kCap : 9u;
    auto res = prod.try_reserve(req);
    ASSERT_TRUE(res);
    for (size_t i = 0; i < commit_n; ++i) {
      res.emplace_back(next_v + static_cast<uint32_t>(i));
    }
    ASSERT_TRUE(res.commit(commit_n));

    auto b = cons.try_read();
    ASSERT_TRUE(b);
    uint32_t got = 0;
    while (auto ch = b.next()) {
      for (size_t i = 0; i < ch.size; ++i) {
        ASSERT_EQ(ch.data[i], next_v + got);
        ++got;
      }
    }
    b.release();
    ASSERT_EQ(got, commit_n);
    next_v += static_cast<uint32_t>(commit_n);
  }
  ASSERT_LT(Hook::shm_spsc_in(owner), 0x00010000u);
}

TEST(ShmRingTest, ShmSpscZeroCasDekkerDoorbellSuppressesBurstIrqsAndNeverLosesWakeup) {
  constexpr size_t kCap = 64;
  constexpr size_t kBytes = zeroring::ShmSpscRing<uint32_t, 32>::RequiredBufferBytes(kCap);
  alignas(32) std::byte mem[kBytes]{};

  auto prod_view = zeroring::ShmSpscRing<uint32_t, 32>::CreateInPlace(mem, sizeof(mem), kCap);
  auto cons_view = zeroring::ShmSpscRing<uint32_t, 32>::AttachExisting(mem, sizeof(mem));
  ASSERT_TRUE(prod_view && cons_view);

  SimulatedMailbox cons_mbx;
  SimulatedMailbox prod_mbx;

  zeroring::ShmSpscRing<uint32_t, 32>::Producer prod(
      prod_view, zeroring::ShmDoorbell{&SimulatedMailbox::Ring, &cons_mbx}, zeroring::ShmDoorbellMode::kOnWaiter);
  zeroring::ShmSpscRing<uint32_t, 32>::Consumer cons(
      cons_view, zeroring::ShmDoorbell{&SimulatedMailbox::Ring, &prod_mbx}, zeroring::ShmDoorbellMode::kOnWaiter);

  // 1. Burst while consumer is NOT waiting -> ZERO doorbell IRQs fired!
  for (uint32_t i = 0; i < 32u; ++i) {
    ASSERT_TRUE(prod.try_push(i));
  }
  ASSERT_EQ(cons_mbx.irq_count.load(), 0u);
  for (uint32_t i = 0; i < 32u; ++i) {
    uint32_t v = 0;
    ASSERT_TRUE(cons.try_pop(v));
    ASSERT_EQ(v, i);
  }
  ASSERT_EQ(prod_mbx.irq_count.load(), 0u);

  // 2. Concurrent blocking idle->wake stress across 5,000 items (zero lost wakeups!)
  constexpr uint32_t kTotal = 5000u;
  std::thread ct([&] {
    uint32_t expected = 0;
    while (expected < kTotal) {
      uint32_t v = 0;
      if (cons.try_pop(v)) {
        ASSERT_EQ(v, expected);
        ++expected;
      } else {
        ASSERT_TRUE(cons.wait_for_data([&] { return cons_mbx.wait_ms(2000); }));
      }
    }
  });

  std::thread pt([&] {
    for (uint32_t i = 0; i < kTotal; ++i) {
      while (!prod.try_push(i)) {
        ASSERT_TRUE(prod.wait_for_space(1u, [&] { return prod_mbx.wait_ms(2000); }));
      }
      if ((i & 31u) == 0u) {
        std::this_thread::yield();
      }
    }
  });

  pt.join();
  ct.join();
  ASSERT_GT(cons_mbx.irq_count.load(), 0u);
  ASSERT_LE(cons_mbx.irq_count.load(), kTotal);  // Deterministic 0-IRQ burst suppression verified in step 1 above.
}

TEST(ShmRingTest, ShmPubSubRingConcurrentBroadcastOverwriteAndUint32Wrap) {
  constexpr size_t kArena = 512;
  constexpr size_t kBytes = zeroring::ShmPubSubRing<TelemetryFrame, 64>::RequiredBufferBytes(kArena);
  alignas(64) std::byte mem[kBytes]{};

  auto pub_view = zeroring::ShmPubSubRing<TelemetryFrame, 64>::CreateInPlace(mem, sizeof(mem), kArena);
  ASSERT_TRUE(pub_view);
  Hook::seed_shm_pubsub(pub_view, 0xFFFFFFE8u, 1u);

  auto sub_view1 = zeroring::ShmPubSubRing<TelemetryFrame, 64>::AttachExisting(mem, sizeof(mem));
  auto sub_view2 = zeroring::ShmPubSubRing<TelemetryFrame, 64>::AttachExisting(mem, sizeof(mem));
  ASSERT_TRUE(sub_view1 && sub_view2);

  std::atomic<bool> done{false};
  std::atomic<uint32_t> r1_ok{0}, r2_ok{0};

  std::thread t1([&] {
    zeroring::ShmPubSubRing<TelemetryFrame, 64>::Subscriber sub(sub_view1, zeroring::SubscribeStart::kTail);
    uint32_t prev = 0;
    while (!done.load(std::memory_order_acquire)) {
      TelemetryFrame f{};
      if (sub.try_pop(f)) {
        ASSERT_TRUE(f.ok());
        ASSERT_GT(f.seq, prev);
        prev = f.seq;
        r1_ok.fetch_add(1u, std::memory_order_relaxed);
      }
    }
  });

  std::thread t2([&] {
    zeroring::ShmPubSubRing<TelemetryFrame, 64>::Subscriber sub(sub_view2, zeroring::SubscribeStart::kOldestAvailable);
    uint32_t prev = 0;
    while (!done.load(std::memory_order_acquire)) {
      TelemetryFrame f{};
      if (sub.try_pop(f)) {
        ASSERT_TRUE(f.ok());
        ASSERT_GT(f.seq, prev);
        prev = f.seq;
        r2_ok.fetch_add(1u, std::memory_order_relaxed);
      } else {
        std::this_thread::yield();
      }
    }
  });

  zeroring::ShmPubSubRing<TelemetryFrame, 64>::Publisher pub(pub_view);
  for (uint32_t i = 1; i <= 4000u; ++i) {
    ASSERT_TRUE(pub.publish(TelemetryFrame::Make(i)));
  }
  done.store(true, std::memory_order_release);
  t1.join();
  t2.join();

  ASSERT_GE(Hook::shm_pubsub_claim64(pub_view), uint64_t{1} << 32);

  // Late subscriber attaches after UINT32_MAX rollover and reads recent consistent frames.
  auto late_view = zeroring::ShmPubSubRing<TelemetryFrame, 64>::AttachExisting(mem, sizeof(mem));
  ASSERT_TRUE(late_view);
  zeroring::ShmPubSubRing<TelemetryFrame, 64>::Subscriber late_sub(late_view,
                                                                   zeroring::SubscribeStart::kOldestAvailable);
  TelemetryFrame f{};
  uint32_t last_seq = 0;
  while (late_sub.try_pop(f)) {
    ASSERT_TRUE(f.ok());
    ASSERT_GT(f.seq, last_seq);
    last_seq = f.seq;
  }
  ASSERT_EQ(last_seq, 4000u);
}

TEST(ShmRingTest, ShmLatestSlotConcurrentTearFreeReadsOddSizeAndSeqWrap) {
  // 1. Odd-sized 7-byte struct + sequence rollover across 0xFFFFFFFE -> 0x00000000 -> 0x00000002
  {
    constexpr size_t kBytes = zeroring::ShmLatestSlot<OddSizedTelemetry, 32>::RequiredBufferBytes();
    alignas(32) std::byte mem[kBytes]{};
    auto w = zeroring::ShmLatestSlot<OddSizedTelemetry, 32>::CreateInPlace(mem, sizeof(mem));
    auto r = zeroring::ShmLatestSlot<OddSizedTelemetry, 32>::AttachExisting(mem, sizeof(mem));
    ASSERT_TRUE(w && r);
    ASSERT_FALSE(r.has_value());
    OddSizedTelemetry out{};
    ASSERT_FALSE(r.try_read(out));

    Hook::seed_shm_latest(w, 0xFFFFFFFCu);
    for (uint8_t k = 1; k <= 8u; ++k) {
      OddSizedTelemetry in{};
      in.tag = k;
      for (int i = 0; i < 6; ++i) in.bytes[i] = static_cast<uint8_t>(k + i);
      w.write(in);
      ASSERT_TRUE(r.has_value());
      ASSERT_TRUE(r.read(out));
      ASSERT_EQ(out.tag, k);
      for (int i = 0; i < 6; ++i) ASSERT_EQ(out.bytes[i], static_cast<uint8_t>(k + i));
    }
  }

  // 2. Concurrent multi-threaded Seqlock stress under TSan (zero torn reads, zero TSan races)
  {
    constexpr size_t kBytes = zeroring::ShmLatestSlot<TelemetryFrame, 64>::RequiredBufferBytes();
    alignas(64) std::byte mem[kBytes]{};
    auto writer = zeroring::ShmLatestSlot<TelemetryFrame, 64>::CreateInPlace(mem, sizeof(mem));
    auto reader = zeroring::ShmLatestSlot<TelemetryFrame, 64>::AttachExisting(mem, sizeof(mem));
    ASSERT_TRUE(writer && reader);

    std::atomic<bool> done{false};
    std::atomic<uint32_t> reads{0};
    std::thread rt([&] {
      uint32_t prev = 0;
      while (!done.load(std::memory_order_acquire)) {
        TelemetryFrame f{};
        if (reader.try_read(f)) {
          ASSERT_TRUE(f.ok());
          ASSERT_GE(f.seq, prev);
          prev = f.seq;
          reads.fetch_add(1u, std::memory_order_relaxed);
        }
      }
    });

    for (uint32_t i = 1; i <= 20000u; ++i) {
      writer.write(TelemetryFrame::Make(i));
    }
    done.store(true, std::memory_order_release);
    rt.join();

    TelemetryFrame final_f{};
    ASSERT_TRUE(reader.read(final_f));
    ASSERT_TRUE(final_f.ok());
    ASSERT_EQ(final_f.seq, 20000u);
  }
}

#if defined(__unix__) || defined(__APPLE__)

TEST(ShmMultiProcessTest, ForkShmOpenSpscZeroCopyAndEventFdDoorbell) {
  constexpr size_t kCap = 256;
  constexpr size_t kBytes = zeroring::ShmSpscRing<TelemetryFrame, 64>::RequiredBufferBytes(kCap);
  const std::string shm_name = "/zr_shm_spsc_" + std::to_string(static_cast<long>(::getpid()));
  zeroring::PosixShmRegion::UnlinkNamed(shm_name.c_str());

  auto parent_reg = zeroring::PosixShmRegion::CreateNamed(shm_name.c_str(), kBytes, /*unlink_on_destroy=*/true);
  ASSERT_TRUE(parent_reg);

  auto parent_ring =
      zeroring::ShmSpscRing<TelemetryFrame, 64>::CreateInPlace(parent_reg.data(), parent_reg.size(), kCap);
  ASSERT_TRUE(parent_ring);

#if defined(__linux__)
  const int efd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  ASSERT_GE(efd, 0);
  auto ring_eventfd = [](void* ctx) noexcept {
    const int fd = *static_cast<const int*>(ctx);
    const uint64_t one = 1ULL;
    const ssize_t ignored = ::write(fd, &one, sizeof(one));
    (void)ignored;
  };
#endif

  constexpr uint32_t kTotal = 20000u;
  const pid_t pid = ::fork();
  ASSERT_GE(pid, 0);

  if (pid == 0) {
    // Child process opens the SAME shared memory by POSIX name (independent mmap virtual address!)
    auto child_reg = zeroring::PosixShmRegion::OpenNamed(shm_name.c_str(), kBytes);
    if (!child_reg) ::_exit(10);
    auto child_ring = zeroring::ShmSpscRing<TelemetryFrame, 64>::AttachExisting(child_reg.data(), child_reg.size());
    if (!child_ring) ::_exit(11);

#if defined(__linux__)
    int fd_copy = efd;
    zeroring::ShmSpscRing<TelemetryFrame, 64>::Producer prod(child_ring, zeroring::ShmDoorbell{ring_eventfd, &fd_copy},
                                                             zeroring::ShmDoorbellMode::kOnWaiter);
#else
    zeroring::ShmSpscRing<TelemetryFrame, 64>::Producer prod(child_ring);
#endif
    for (uint32_t i = 1; i <= kTotal; ++i) {
      const TelemetryFrame f = TelemetryFrame::Make(i);
      while (!prod.try_push(f)) {
        ::sched_yield();
      }
    }
    prod.notify_close();
    ::_exit(0);
  }

  zeroring::ShmSpscRing<TelemetryFrame, 64>::Consumer cons(parent_ring);
  uint32_t expected = 1u;
  while (expected <= kTotal) {
    if (auto b = cons.try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          ASSERT_TRUE(ch.data[i].ok());
          ASSERT_EQ(ch.data[i].seq, expected);
          ++expected;
        }
      }
    } else {
#if defined(__linux__)
      (void)cons.wait_for_data([&] {
        struct pollfd pfd {};
        pfd.fd = efd;
        pfd.events = POLLIN;
        if (::poll(&pfd, 1, 200) > 0) {
          uint64_t val = 0;
          const ssize_t r = ::read(efd, &val, sizeof(val));
          (void)r;
          return true;
        }
        return false;
      });
#else
      ::sched_yield();
#endif
    }
  }

  int status = 0;
  ASSERT_EQ(::waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  ASSERT_EQ(WEXITSTATUS(status), 0);
  ASSERT_EQ(expected, kTotal + 1u);

#if defined(__linux__)
  ::close(efd);
#endif
}

TEST(ShmMultiProcessTest, ForkShmPubSubIsImmuneToReaderSigkillCrash) {
  constexpr size_t kArena = 2048;
  constexpr size_t kBytes = zeroring::ShmPubSubRing<TelemetryFrame, 64>::RequiredBufferBytes(kArena);
  const std::string shm_name = "/zr_shm_pubsub_" + std::to_string(static_cast<long>(::getpid()));
  zeroring::PosixShmRegion::UnlinkNamed(shm_name.c_str());

  auto parent_reg = zeroring::PosixShmRegion::CreateNamed(shm_name.c_str(), kBytes, /*unlink_on_destroy=*/true);
  ASSERT_TRUE(parent_reg);

  auto parent_topic =
      zeroring::ShmPubSubRing<TelemetryFrame, 64>::CreateInPlace(parent_reg.data(), parent_reg.size(), kArena);
  ASSERT_TRUE(parent_topic);

  // Shared anonymous atomic counter so parent knows reader1 started before sending SIGKILL.
  auto sync_reg = zeroring::PosixShmRegion::CreateAnonymousShared(64);
  ASSERT_TRUE(sync_reg);
  auto* reader1_seen = ::new (sync_reg.data()) std::atomic<uint32_t>(0u);

  // Fork Reader #1 (will be killed with SIGKILL mid-stream!)
  const pid_t victim = ::fork();
  ASSERT_GE(victim, 0);
  if (victim == 0) {
    auto reg = zeroring::PosixShmRegion::OpenNamed(shm_name.c_str(), kBytes);
    if (!reg) ::_exit(20);
    auto topic = zeroring::ShmPubSubRing<TelemetryFrame, 64>::AttachExisting(reg.data(), reg.size());
    if (!topic) ::_exit(21);
    zeroring::ShmPubSubRing<TelemetryFrame, 64>::Subscriber sub(topic, zeroring::SubscribeStart::kOldestAvailable);
    TelemetryFrame f{};
    while (true) {
      if (sub.try_pop(f)) {
        if (!f.ok()) ::_exit(22);
        reader1_seen->fetch_add(1u, std::memory_order_release);
      }
    }
  }

  // Fork Reader #2 (must survive Reader #1's SIGKILL and read cleanly until close!)
  const pid_t survivor = ::fork();
  ASSERT_GE(survivor, 0);
  if (survivor == 0) {
    auto reg = zeroring::PosixShmRegion::OpenNamed(shm_name.c_str(), kBytes);
    if (!reg) ::_exit(30);
    auto topic = zeroring::ShmPubSubRing<TelemetryFrame, 64>::AttachExisting(reg.data(), reg.size());
    if (!topic) ::_exit(31);
    zeroring::ShmPubSubRing<TelemetryFrame, 64>::Subscriber sub(topic, zeroring::SubscribeStart::kOldestAvailable);
    TelemetryFrame f{};
    uint32_t prev = 0;
    uint32_t got = 0;
    while (!topic.is_closed()) {
      if (sub.try_pop(f)) {
        if (!f.ok() || f.seq <= prev) ::_exit(32);
        prev = f.seq;
        ++got;
      } else {
        ::sched_yield();
      }
    }
    while (sub.try_pop(f)) {
      if (!f.ok() || f.seq <= prev) ::_exit(33);
      prev = f.seq;
      ++got;
    }
    if (got == 0u || prev != 5000u) ::_exit(34);
    ::_exit(0);
  }

  zeroring::ShmPubSubRing<TelemetryFrame, 64>::Publisher pub(parent_topic);
  bool killed_victim = false;
  for (uint32_t i = 1; i <= 5000u; ++i) {
    ASSERT_TRUE(pub.publish(TelemetryFrame::Make(i)));
    if (!killed_victim && (reader1_seen->load(std::memory_order_acquire) >= 5u || i == 1000u)) {
      ASSERT_EQ(::kill(victim, SIGKILL), 0);
      int vst = 0;
      ASSERT_EQ(::waitpid(victim, &vst, 0), victim);
      ASSERT_TRUE(WIFSIGNALED(vst));
      killed_victim = true;
    }
    if ((i & 63u) == 0u) {
      ::sched_yield();
    }
  }
  parent_topic.close();

  int sst = 0;
  ASSERT_EQ(::waitpid(survivor, &sst, 0), survivor);
  ASSERT_TRUE(WIFEXITED(sst));
  ASSERT_EQ(WEXITSTATUS(sst), 0);
}

TEST(ShmMultiProcessTest, ForkAnonymousShmLatestSlotSnapshots) {
  constexpr size_t kBytes = zeroring::ShmLatestSlot<TelemetryFrame, 64>::RequiredBufferBytes();
  auto reg = zeroring::PosixShmRegion::CreateAnonymousShared(kBytes);
  ASSERT_TRUE(reg);

  auto parent_slot = zeroring::ShmLatestSlot<TelemetryFrame, 64>::CreateInPlace(reg.data(), reg.size());
  ASSERT_TRUE(parent_slot);

  const pid_t pid = ::fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    auto child_slot = zeroring::ShmLatestSlot<TelemetryFrame, 64>::AttachExisting(reg.data(), reg.size());
    if (!child_slot) ::_exit(40);
    for (uint32_t i = 1; i <= 10000u; ++i) {
      child_slot.write(TelemetryFrame::Make(i));
    }
    ::_exit(0);
  }

  uint32_t prev = 0;
  TelemetryFrame f{};
  while (prev < 10000u) {
    if (parent_slot.try_read(f)) {
      ASSERT_TRUE(f.ok());
      ASSERT_GE(f.seq, prev);
      prev = f.seq;
    } else {
      ::sched_yield();
    }
  }

  int st = 0;
  ASSERT_EQ(::waitpid(pid, &st, 0), pid);
  ASSERT_TRUE(WIFEXITED(st));
  ASSERT_EQ(WEXITSTATUS(st), 0);
}

TEST(ShmRingTest, ShmSpscTwoPassStreamPushPopAcrossWrapAndReadable) {
  constexpr size_t kCap = 16;
  constexpr size_t kBytes = zeroring::ShmSpscRing<std::byte, 64>::RequiredBufferBytes(kCap);
  alignas(64) std::array<std::byte, kBytes> mem{};

  auto ring = zeroring::ShmSpscRing<std::byte, 64>::CreateInPlace(mem.data(), mem.size(), kCap);
  ASSERT_TRUE(ring);
  zeroring::ShmSpscRing<std::byte, 64>::Producer prod(ring);
  zeroring::ShmSpscRing<std::byte, 64>::Consumer cons(ring);

  // Move cursor to offset 11 (tail = 5, head = 11).
  const char seed[] = "0123456789A";
  char out[16]{};
  ASSERT_EQ(prod.try_write_stream(seed, 11), 11u);
  ASSERT_EQ(ring.readable(), 11u);
  ASSERT_EQ(cons.try_read_stream(out, 11), 11u);
  ASSERT_EQ(std::memcmp(out, seed, 11), 0);
  ASSERT_EQ(ring.readable(), 0u);

  // Write 20 bytes into 16B ring starting at offset 11 -> writes 16/16 across wrap (5 tail + 11 head)!
  const char msg[21] = "ABCDEFGHIJKLMNOPQRST";
  ASSERT_EQ(prod.try_write_stream(msg, 20), 16u);
  ASSERT_EQ(ring.readable(), 16u);
  ASSERT_EQ(prod.try_write_stream(msg + 16, 4), 0u);

  // Read 9 bytes across the wrap in one 2-pass call (5 tail + 4 head).
  std::memset(out, 0, sizeof(out));
  ASSERT_EQ(cons.try_read_stream(out, 9), 9u);
  ASSERT_EQ(std::memcmp(out, "ABCDEFGHI", 9), 0);
  ASSERT_EQ(ring.readable(), 7u);

  // Fill back to 16/16 and drain all 16.
  ASSERT_EQ(prod.try_write_stream("123456789", 9), 9u);
  ASSERT_EQ(ring.readable(), 16u);
  std::memset(out, 0, sizeof(out));
  ASSERT_EQ(cons.try_read_stream(out, 16), 16u);
  ASSERT_EQ(std::memcmp(out, "JKLMNOP123456789", 16), 0);
  ASSERT_TRUE(ring.empty());
  ASSERT_EQ(ring.readable(), 0u);
}

TEST(ShmMultiProcessTest, PosixShmHardeningReadOnlyAttachNoFollowAndCloexec) {
  const std::string base_path = "/tmp/zr_shm_file_" + std::to_string(static_cast<long>(::getpid()));
  const std::string link_path = base_path + "_symlink";
  zeroring::PosixShmRegion::UnlinkFile(base_path.c_str());
  zeroring::PosixShmRegion::UnlinkFile(link_path.c_str());

  // 1) File-backed ShmPubSubRing + O_CLOEXEC + O_NOFOLLOW symlink rejection + PROT_READ child attach!
  constexpr size_t kArena = 1024;
  constexpr size_t kPubBytes = zeroring::ShmPubSubRing<TelemetryFrame, 64>::RequiredBufferBytes(kArena);
  auto rw_reg = zeroring::PosixShmRegion::CreateFile(base_path.c_str(), kPubBytes, /*unlink_on_destroy=*/true);
  ASSERT_TRUE(rw_reg);
  ASSERT_FALSE(rw_reg.is_read_only());
  ASSERT_NE(rw_reg.data(), nullptr);
  ASSERT_GE(rw_reg.fd(), 0);
  ASSERT_NE(::fcntl(rw_reg.fd(), F_GETFD) & FD_CLOEXEC, 0);

  // Symlink MUST be rejected by O_NOFOLLOW for CreateFile, OpenFile, and OpenFileReadOnly!
  ASSERT_EQ(::symlink(base_path.c_str(), link_path.c_str()), 0);
  ASSERT_FALSE(zeroring::PosixShmRegion::OpenFile(link_path.c_str(), kPubBytes));
  ASSERT_FALSE(zeroring::PosixShmRegion::OpenFileReadOnly(link_path.c_str(), kPubBytes));
  ASSERT_FALSE(zeroring::PosixShmRegion::CreateFile(link_path.c_str(), kPubBytes));
  zeroring::PosixShmRegion::UnlinkFile(link_path.c_str());

  auto topic = zeroring::ShmPubSubRing<TelemetryFrame, 64>::CreateInPlace(rw_reg.data(), rw_reg.size(), kArena);
  ASSERT_TRUE(topic);
  zeroring::ShmPubSubRing<TelemetryFrame, 64>::Publisher pub(topic);
  ASSERT_TRUE(pub.valid());
  for (uint32_t i = 1; i <= 8u; ++i) {
    ASSERT_TRUE(pub.publish(TelemetryFrame::Make(i)));
  }

  // Fork child that maps the file strictly PROT_READ via OpenFileReadOnly + ShmPubSubRing::AttachReadOnly!
  const pid_t pid = ::fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    auto ro_reg = zeroring::PosixShmRegion::OpenFileReadOnly(base_path.c_str(), kPubBytes);
    if (!ro_reg || !ro_reg.is_read_only()) ::_exit(50);
    if (ro_reg.data() != nullptr || ro_reg.const_data() == nullptr) ::_exit(51);
    if ((::fcntl(ro_reg.fd(), F_GETFD) & FD_CLOEXEC) == 0) ::_exit(52);

    auto ro_topic = zeroring::ShmPubSubRing<TelemetryFrame, 64>::AttachReadOnly(ro_reg.const_data(), ro_reg.size());
    if (!ro_topic || !ro_topic.is_read_only()) ::_exit(53);
    // Attempting to create a Publisher or close() on a read-only handle MUST NOT write to PROT_READ memory!
    zeroring::ShmPubSubRing<TelemetryFrame, 64>::Publisher bad_pub(ro_topic);
    if (bad_pub.valid() || bad_pub.publish(TelemetryFrame::Make(999u))) ::_exit(54);
    ro_topic.close();
    if (ro_topic.is_closed()) ::_exit(55);

    zeroring::ShmPubSubRing<TelemetryFrame, 64>::Subscriber sub(ro_topic, zeroring::SubscribeStart::kOldestAvailable);
    TelemetryFrame f{};
    for (uint32_t i = 1; i <= 8u; ++i) {
      if (!sub.try_read(&f, 1u) || !f.ok() || f.seq != i) ::_exit(56);
    }
    ::_exit(0);
  }

  int st = 0;
  ASSERT_EQ(::waitpid(pid, &st, 0), pid);
  ASSERT_TRUE(WIFEXITED(st));
  ASSERT_EQ(WEXITSTATUS(st), 0);

  // 2) Named POSIX SHM OpenNamedReadOnly + ShmLatestSlot::AttachReadOnly (verifies guard against PROT_READ write).
  const std::string shm_name = "/zr_shm_ro_slot_" + std::to_string(static_cast<long>(::getpid()));
  zeroring::PosixShmRegion::UnlinkNamed(shm_name.c_str());
  constexpr size_t kSlotBytes = zeroring::ShmLatestSlot<TelemetryFrame, 64>::RequiredBufferBytes();
  auto slot_rw = zeroring::PosixShmRegion::CreateNamed(shm_name.c_str(), kSlotBytes, /*unlink_on_destroy=*/true);
  ASSERT_TRUE(slot_rw);
  ASSERT_NE(::fcntl(slot_rw.fd(), F_GETFD) & FD_CLOEXEC, 0);

  auto slot_w = zeroring::ShmLatestSlot<TelemetryFrame, 64>::CreateInPlace(slot_rw.data(), slot_rw.size());
  ASSERT_TRUE(slot_w);
  slot_w.write(TelemetryFrame::Make(77u));

  auto slot_ro_reg = zeroring::PosixShmRegion::OpenNamedReadOnly(shm_name.c_str(), kSlotBytes);
  ASSERT_TRUE(slot_ro_reg);
  ASSERT_TRUE(slot_ro_reg.is_read_only());
  ASSERT_EQ(slot_ro_reg.data(), nullptr);
  ASSERT_NE(slot_ro_reg.const_data(), nullptr);
  ASSERT_NE(::fcntl(slot_ro_reg.fd(), F_GETFD) & FD_CLOEXEC, 0);

  auto slot_r =
      zeroring::ShmLatestSlot<TelemetryFrame, 64>::AttachReadOnly(slot_ro_reg.const_data(), slot_ro_reg.size());
  ASSERT_TRUE(slot_r);
  ASSERT_TRUE(slot_r.is_read_only());
  // Write on read-only slot must safely no-op (zero SIGSEGV on PROT_READ mapping!).
  slot_r.write(TelemetryFrame::Make(888u));
  TelemetryFrame got{};
  ASSERT_TRUE(slot_r.try_read(got));
  ASSERT_TRUE(got.ok());
  ASSERT_EQ(got.seq, 77u);
}

TEST(ShmMultiProcessTest, ForkShmFramePoolSigkillReaderAndWriterSelfHeal) {
  struct ImageMeta {
    uint64_t stamp_ns{0u};
    uint32_t frame_id{0u};
    uint32_t checksum{0u};
  };
  using Pool = zeroring::ShmFramePool<ImageMeta, 64>;

  zeroring::ShmFramePoolOptions opt;
  opt.frame_bytes = 256u;
  opt.slot_count = 3u;
  opt.payload_align = 64u;
  opt.max_readers = 4u;
  const size_t kBytes = Pool::RequiredBufferBytes(opt);
  ASSERT_GT(kBytes, 0u);

  const std::string shm_name = "/zr_shm_fpool_" + std::to_string(static_cast<long>(::getpid()));
  zeroring::PosixShmRegion::UnlinkNamed(shm_name.c_str());

  auto parent_reg = zeroring::PosixShmRegion::CreateNamed(shm_name.c_str(), kBytes, /*unlink_on_destroy=*/true);
  ASSERT_TRUE(parent_reg);
  auto parent_pool = Pool::CreateInPlace(parent_reg.data(), parent_reg.size(), opt);
  ASSERT_TRUE(parent_pool);

  // Anonymous sync region so children notify parent when they hold pinned leases before SIGKILL.
  auto sync_reg = zeroring::PosixShmRegion::CreateAnonymousShared(64u);
  ASSERT_TRUE(sync_reg);
  auto* sync_flags = reinterpret_cast<std::atomic<uint32_t>*>(sync_reg.data());
  ::new (&sync_flags[0]) std::atomic<uint32_t>(0u);  // reader pinned
  ::new (&sync_flags[1]) std::atomic<uint32_t>(0u);  // writer reserved

  Pool::Writer parent_writer(parent_pool, static_cast<uint32_t>(::getpid()));
  ASSERT_TRUE(parent_writer.valid());
  std::array<uint8_t, 64> seed_buf{};
  seed_buf.fill(0x5Au);
  ASSERT_TRUE(parent_writer.try_publish(seed_buf.data(), seed_buf.size(), ImageMeta{1000u, 1u, 0x5Au}));
  ASSERT_TRUE(parent_writer.try_publish(seed_buf.data(), seed_buf.size(), ImageMeta{2000u, 2u, 0x5Au}));

  // Child #1: pins 2 of the 3 slots and hangs until SIGKILL!
  const pid_t victim_reader = ::fork();
  ASSERT_GE(victim_reader, 0);
  if (victim_reader == 0) {
    auto reg = zeroring::PosixShmRegion::OpenNamed(shm_name.c_str(), kBytes);
    if (!reg) ::_exit(60);
    auto pool = Pool::AttachExisting(reg.data(), reg.size(), &opt);
    if (!pool) ::_exit(61);
    Pool::Reader reader(pool, zeroring::SubscribeStart::kOldestAvailable, zeroring::ConsumePolicy::kSequential,
                        static_cast<uint32_t>(::getpid()));
    if (!reader.valid()) ::_exit(62);
    auto v1 = reader.try_take();
    auto v2 = reader.try_take();
    if (!v1 || !v2) ::_exit(63);
    sync_flags[0].store(1u, std::memory_order_release);
    for (;;) {
      ::usleep(10000);
    }
  }

  // Child #2: claims the 3rd (last remaining) slot in kFrameWriting and hangs until SIGKILL!
  const pid_t victim_writer = ::fork();
  ASSERT_GE(victim_writer, 0);
  if (victim_writer == 0) {
    while (sync_flags[0].load(std::memory_order_acquire) == 0u) {
      ::usleep(1000);
    }
    auto reg = zeroring::PosixShmRegion::OpenNamed(shm_name.c_str(), kBytes);
    if (!reg) ::_exit(70);
    auto pool = Pool::AttachExisting(reg.data(), reg.size(), &opt);
    if (!pool) ::_exit(71);
    Pool::Writer writer(pool, static_cast<uint32_t>(::getpid()));
    auto res = writer.try_reserve();
    if (!res) ::_exit(72);
    sync_flags[1].store(1u, std::memory_order_release);
    for (;;) {
      ::usleep(10000);
    }
  }

  while (sync_flags[0].load(std::memory_order_acquire) == 0u || sync_flags[1].load(std::memory_order_acquire) == 0u) {
    ::usleep(1000);
  }

  // All 3/3 slots are now pinned/writing by the two children -> parent reserve MUST return empty!
  ASSERT_FALSE(parent_writer.try_reserve());

  // Kill BOTH children abruptly with SIGKILL (no destructors run!).
  ASSERT_EQ(::kill(victim_reader, SIGKILL), 0);
  ASSERT_EQ(::kill(victim_writer, SIGKILL), 0);
  int st1 = 0, st2 = 0;
  ASSERT_EQ(::waitpid(victim_reader, &st1, 0), victim_reader);
  ASSERT_EQ(::waitpid(victim_writer, &st2, 0), victim_writer);

  // OS-agnostic stale-owner sweep with POSIX kill(pid, 0) predicate self-heals ALL 3 slots!
  const uint32_t reclaimed = parent_pool.reclaim_stale_owners(
      [](uint32_t pid) noexcept { return pid != 0u && ::kill(static_cast<pid_t>(pid), 0) != 0 && errno == ESRCH; });
  ASSERT_GE(reclaimed, 2u);
  ASSERT_EQ(parent_pool.active_readers(), 0u);

  // Child #3 (survivor) attaches and reads new frames streamed by parent after recovery!
  const pid_t survivor = ::fork();
  ASSERT_GE(survivor, 0);
  if (survivor == 0) {
    auto reg = zeroring::PosixShmRegion::OpenNamed(shm_name.c_str(), kBytes);
    if (!reg) ::_exit(80);
    auto pool = Pool::AttachExisting(reg.data(), reg.size(), &opt);
    if (!pool) ::_exit(81);
    Pool::Reader reader(pool, zeroring::SubscribeStart::kTail, zeroring::ConsumePolicy::kSequential,
                        static_cast<uint32_t>(::getpid()));
    if (!reader.valid()) ::_exit(82);
    sync_flags[0].store(2u, std::memory_order_release);
    uint32_t prev_fid = 99u;
    uint32_t got = 0u;
    while (prev_fid < 115u) {
      auto v = reader.try_take();
      if (v) {
        const uint32_t fid = v.meta().frame_id;
        if (v.size() != 64u || fid <= prev_fid || fid > 115u) ::_exit(83);
        const uint8_t expect_byte = static_cast<uint8_t>(fid & 0xFFu);
        if (static_cast<uint8_t>(v.bytes()[0]) != expect_byte || static_cast<uint8_t>(v.bytes()[63]) != expect_byte) {
          ::_exit(84);
        }
        prev_fid = fid;
        ++got;
      } else {
        ::sched_yield();
      }
    }
    if (got == 0u) ::_exit(85);
    ::_exit(0);
  }

  while (sync_flags[0].load(std::memory_order_acquire) != 2u) {
    ::usleep(1000);
  }
  for (uint32_t i = 0u; i < 16u; ++i) {
    std::array<uint8_t, 64> buf{};
    const uint32_t fid = 100u + i;
    buf.fill(static_cast<uint8_t>(fid & 0xFFu));
    while (!parent_writer.try_publish(buf.data(), buf.size(), ImageMeta{5000u + i, fid, fid})) {
      ::sched_yield();
    }
  }

  int st3 = 0;
  ASSERT_EQ(::waitpid(survivor, &st3, 0), survivor);
  ASSERT_TRUE(WIFEXITED(st3));
  ASSERT_EQ(WEXITSTATUS(st3), 0);
}

#endif  // defined(__unix__) || defined(__APPLE__)

TEST(ShmFramePoolTest, PigeonholePinnedSlotSkipMetaTAndAllSubscribeModes) {
  struct SensorMeta {
    uint64_t stamp_ns{0u};
    uint32_t source_id{0u};
    uint32_t flags{0u};
  };
  using Pool = zeroring::ShmFramePool<SensorMeta, 64>;

  zeroring::ShmFramePoolOptions opt;
  opt.frame_bytes = 128u;
  opt.slot_count = 4u;  // Pigeonhole: 2 pinned + 1 latest + 1 recyclable = 4!
  opt.payload_align = 64u;
  opt.max_readers = 4u;
  const size_t kBytes = Pool::RequiredBufferBytes(opt);
  ASSERT_GT(kBytes, 0u);

  alignas(64) std::vector<std::byte> storage(kBytes + 64u);
  void* aligned_ptr = storage.data();
  size_t space = storage.size();
  ASSERT_NE(std::align(64u, kBytes, aligned_ptr, space), nullptr);

  auto pool = Pool::CreateInPlace(aligned_ptr, kBytes, opt);
  ASSERT_TRUE(pool);
  ASSERT_EQ(pool.frame_bytes(), 128u);
  ASSERT_EQ(pool.slot_count(), 4u);
  ASSERT_EQ(pool.epoch(), 1u);

  Pool::Writer writer(pool, /*owner_id=*/10u);
  Pool::Reader slow_a(pool, zeroring::SubscribeStart::kOldestAvailable, zeroring::ConsumePolicy::kSequential, 21u);
  Pool::Reader slow_b(pool, zeroring::SubscribeStart::kOldestAvailable, zeroring::ConsumePolicy::kSequential, 22u);
  Pool::Reader fast_latest(pool, zeroring::SubscribeStart::kTail, zeroring::ConsumePolicy::kLatest, 23u);
  ASSERT_TRUE(writer.valid() && slow_a.valid() && slow_b.valid() && fast_latest.valid());

  // Publish frame 1 and frame 2; slow_a pins frame 1, slow_b pins frame 2.
  auto make_payload = [](uint32_t id) {
    std::array<uint8_t, 128> b{};
    b.fill(static_cast<uint8_t>(id & 0xFFu));
    std::memcpy(b.data(), &id, sizeof(id));
    return b;
  };

  auto p1 = make_payload(1u);
  auto p2 = make_payload(2u);
  ASSERT_TRUE(writer.try_publish(p1.data(), 128u, SensorMeta{100u, 1u, 0x11u}));
  ASSERT_TRUE(writer.try_publish(p2.data(), 128u, SensorMeta{200u, 2u, 0x22u}));

  auto pin_a = slow_a.try_take();
  ASSERT_TRUE(pin_a);
  ASSERT_EQ(pin_a.meta().source_id, 1u);

  auto skip_b1 = slow_b.try_take();
  ASSERT_TRUE(skip_b1);
  skip_b1.release();
  auto pin_b = slow_b.try_take();
  ASSERT_TRUE(pin_b);
  ASSERT_EQ(pin_b.meta().source_id, 2u);

  // Overwrite 150 frames while BOTH pin_a and pin_b remain held -> writer MUST NEVER stall or overwrite them!
  for (uint32_t id = 3u; id <= 152u; ++id) {
    auto buf = make_payload(id);
    ASSERT_TRUE(writer.try_publish(buf.data(), 96u + (id % 33u), SensorMeta{id * 100ULL, id, id & 0xFu}));
  }

  // Verify pinned slots are 100% intact byte-for-byte!
  ASSERT_EQ(std::memcmp(pin_a.data(), p1.data(), 128u), 0);
  ASSERT_EQ(pin_a.meta().stamp_ns, 100u);
  ASSERT_EQ(pin_a.meta().flags, 0x11u);
  ASSERT_EQ(std::memcmp(pin_b.data(), p2.data(), 128u), 0);
  ASSERT_EQ(pin_b.meta().stamp_ns, 200u);
  ASSERT_EQ(pin_b.meta().flags, 0x22u);

  // fast_latest jumps directly to frame 152 and accounts for skipped frames.
  auto v_lat = fast_latest.try_take();
  ASSERT_TRUE(v_lat);
  ASSERT_EQ(v_lat.meta().source_id, 152u);
  ASSERT_GT(fast_latest.dropped_frames(), 100u);
  v_lat.release();

  // Close slow_a BEFORE releasing pin_a: HeldEndpoint transitions DetachedWithViews -> Free on pin_a.release()!
  slow_a.close();
  ASSERT_EQ(pool.active_readers(), 2u);
  ASSERT_EQ(std::memcmp(pin_a.data(), p1.data(), 128u), 0);

  // Late attach SubscribeStart::kLatestSample sees frame 152 immediately!
  Pool::Reader late_from_latest(pool, zeroring::SubscribeStart::kLatestSample, zeroring::ConsumePolicy::kSequential,
                                24u);
  ASSERT_TRUE(late_from_latest.valid());
  ASSERT_TRUE(late_from_latest.has_data());
  auto v_fl = late_from_latest.try_take();
  ASSERT_TRUE(v_fl);
  ASSERT_EQ(v_fl.meta().source_id, 152u);
  v_fl.release();

  pin_a.release();
  pin_b.release();

  // Default EmptyShmMeta alias `ShmFramePool<>` works cleanly with zero meta overhead.
  zeroring::ShmFramePoolOptions copt;
  copt.frame_bytes = 64u;
  copt.slot_count = 3u;
  copt.payload_align = 64u;
  copt.max_readers = 2u;
  const size_t cbytes = zeroring::ShmFramePool<>::RequiredBufferBytes(copt);
  alignas(64) std::vector<std::byte> cmem(cbytes + 64u);
  void* cptr = cmem.data();
  size_t cspace = cmem.size();
  ASSERT_NE(std::align(64u, cbytes, cptr, cspace), nullptr);
  auto cpool = zeroring::ShmFramePool<>::CreateInPlace(cptr, cbytes, copt);
  ASSERT_TRUE(cpool);
  zeroring::ShmFramePool<>::Writer cw(cpool);
  zeroring::ShmFramePool<>::Reader cr(cpool, zeroring::SubscribeStart::kOldestAvailable);
  auto res = cw.try_reserve();
  ASSERT_TRUE(res);
  std::memcpy(res.data(), "chunk!", 6u);
  ASSERT_TRUE(res.commit(6u));
  auto cv = cr.try_take();
  ASSERT_TRUE(cv);
  ASSERT_EQ(cv.size(), 6u);
  ASSERT_EQ(std::memcmp(cv.data(), "chunk!", 6u), 0);
  cv.release();
}

TEST(ShmFramePoolTest, ZeroTrustAttachValidationAndEpochReconnect) {
  using Pool = zeroring::ShmFramePool<uint32_t, 64>;
  zeroring::ShmFramePoolOptions opt;
  opt.frame_bytes = 64u;
  opt.slot_count = 4u;
  opt.payload_align = 64u;
  opt.max_readers = 4u;
  const size_t kBytes = Pool::RequiredBufferBytes(opt);

  alignas(64) std::vector<std::byte> storage(kBytes + 64u);
  void* ptr = storage.data();
  size_t space = storage.size();
  ASSERT_NE(std::align(64u, kBytes, ptr, space), nullptr);

  auto pool = Pool::CreateInPlace(ptr, kBytes, opt);
  ASSERT_TRUE(pool);
  ASSERT_EQ(pool.epoch(), 1u);

  // Zero-trust checks: undersized buffer, wrong MetaT, expected_opt mismatch, corrupted header checksum.
  ASSERT_FALSE(Pool::AttachExisting(ptr, kBytes - 1u, &opt));
  ASSERT_FALSE(zeroring::ShmFramePool<uint64_t>::AttachExisting(ptr, kBytes));
  zeroring::ShmFramePoolOptions wrong_opt = opt;
  wrong_opt.frame_bytes = 128u;
  ASSERT_FALSE(Pool::AttachExisting(ptr, kBytes, &wrong_opt));

  // Corrupt one byte in PoolConfigBlock -> checksum mismatch rejects AttachExisting!
  std::vector<std::byte> tampered(kBytes + 64u);
  void* tptr = tampered.data();
  size_t tspace = tampered.size();
  ASSERT_NE(std::align(64u, kBytes, tptr, tspace), nullptr);
  std::memcpy(tptr, ptr, kBytes);
  static_cast<std::byte*>(tptr)[64] ^= std::byte{0x01};
  ASSERT_FALSE(Pool::AttachExisting(tptr, kBytes));

  // Epoch reconnect: attach reader in epoch 1, hold a stale View and stale Reservation,
  // then reinitialize with bump_epoch_if_existing=true -> epoch bumps to 2!
  Pool::Writer w1(pool, 1u);
  Pool::Reader r1(pool, zeroring::SubscribeStart::kLatestSample, zeroring::ConsumePolicy::kSequential, 2u);
  ASSERT_TRUE(w1.try_publish("ep1", 3u, 11u));
  auto stale_view = r1.try_take();
  ASSERT_TRUE(stale_view);
  ASSERT_EQ(stale_view.epoch(), 1u);
  auto stale_res = w1.try_reserve();
  ASSERT_TRUE(stale_res);

  auto pool2 = Pool::CreateInPlace(ptr, kBytes, opt, /*bump_epoch_if_existing=*/true);
  ASSERT_TRUE(pool2);
  ASSERT_EQ(pool2.epoch(), 2u);

  // Stale epoch Reservation::commit MUST fail safely, and stale View::release MUST NOT corrupt epoch 2!
  ASSERT_FALSE(stale_res.commit(4u, 99u));
  stale_view.release();

  Pool::Writer w2(pool2, 3u);
  ASSERT_TRUE(w2.try_publish("ep2!", 4u, 22u));

  // Reader r1 transparently rebinds to epoch 2 on try_take() and reads frame from epoch 2!
  ASSERT_TRUE(r1.has_data());
  auto v2 = r1.try_take();
  ASSERT_TRUE(v2);
  ASSERT_EQ(r1.epoch(), 2u);
  ASSERT_EQ(v2.epoch(), 2u);
  ASSERT_EQ(v2.meta(), 22u);
  ASSERT_EQ(v2.size(), 4u);
  ASSERT_EQ(std::memcmp(v2.data(), "ep2!", 4u), 0);
  v2.release();
}

TEST(ShmFramePoolTest, MultiWriterMultiReaderAndReclaimOwnerStress) {
  using Pool = zeroring::ShmFramePool<uint32_t, 64>;
  zeroring::ShmFramePoolOptions opt;
  opt.frame_bytes = 64u;
  opt.slot_count = 12u;
  opt.payload_align = 64u;
  opt.max_readers = 8u;
  const size_t kBytes = Pool::RequiredBufferBytes(opt);

  alignas(64) std::vector<std::byte> storage(kBytes + 64u);
  void* ptr = storage.data();
  size_t space = storage.size();
  ASSERT_NE(std::align(64u, kBytes, ptr, space), nullptr);

  auto pool = Pool::CreateInPlace(ptr, kBytes, opt);
  ASSERT_TRUE(pool);

  // Verify zombie writer reclamation & zombie Reservation::commit rejection.
  {
    Pool::Writer dead_w(pool, /*owner_id=*/777u);
    auto zombie_res = dead_w.try_reserve();
    ASSERT_TRUE(zombie_res);
    ASSERT_EQ(pool.reclaim_owner(777u), 1u);
    ASSERT_FALSE(zombie_res.commit(4u, 1u));
  }

  // Concurrent 3 writers + 4 readers (2 sequential + 2 latest) stress!
  constexpr uint32_t kWriters = 3u;
  constexpr uint32_t kPerWriter = 150u;
  std::atomic<uint32_t> done_writers{0u};
  std::atomic<uint32_t> total_read{0u};

  std::vector<std::thread> readers;
  std::atomic<uint32_t> readers_ready{0u};
  for (uint32_t r = 0u; r < 4u; ++r) {
    readers.emplace_back([&, r] {
      auto local_pool = Pool::AttachExisting(ptr, kBytes, &opt);
      ASSERT_TRUE(local_pool);
      const auto pol = (r < 2u) ? zeroring::ConsumePolicy::kSequential : zeroring::ConsumePolicy::kLatest;
      Pool::Reader reader(local_pool, zeroring::SubscribeStart::kTail, pol, 100u + r);
      ASSERT_TRUE(reader.valid());
      readers_ready.fetch_add(1u, std::memory_order_release);

      uint32_t local_cnt = 0u;
      while (done_writers.load(std::memory_order_acquire) < kWriters || reader.has_data()) {
        auto v = reader.try_take();
        if (v) {
          ASSERT_EQ(v.size(), sizeof(uint32_t) * 2u);
          uint32_t words[2]{};
          std::memcpy(words, v.data(), sizeof(words));
          ASSERT_EQ(words[0], v.meta());
          ASSERT_EQ(words[1], ~v.meta());
          ++local_cnt;
          v.release();
        } else {
          std::this_thread::yield();
        }
      }
      total_read.fetch_add(local_cnt, std::memory_order_relaxed);
    });
  }

  while (readers_ready.load(std::memory_order_acquire) < 4u) {
    std::this_thread::yield();
  }

  std::vector<std::thread> writers;
  for (uint32_t w = 0u; w < kWriters; ++w) {
    writers.emplace_back([&, w] {
      auto local_pool = Pool::AttachExisting(ptr, kBytes, &opt);
      ASSERT_TRUE(local_pool);
      Pool::Writer writer(local_pool, 200u + w);
      ASSERT_TRUE(writer.valid());
      for (uint32_t i = 1u; i <= kPerWriter; ++i) {
        const uint32_t tag = (w << 16u) | i;
        const uint32_t words[2] = {tag, ~tag};
        while (!writer.try_publish(words, sizeof(words), tag)) {
          std::this_thread::yield();
        }
      }
      done_writers.fetch_add(1u, std::memory_order_release);
    });
  }

  for (auto& t : writers) t.join();
  for (auto& t : readers) t.join();
  ASSERT_GT(total_read.load(std::memory_order_relaxed), 0u);
  ASSERT_EQ(pool.published_count(), kWriters * kPerWriter);
  ASSERT_EQ(pool.active_writers(), 0u);
  ASSERT_EQ(pool.active_readers(), 0u);
}

// =============================================================================
// Commit 4: Cross-Process 32-bit Lock-Free ShmMpmcSlotRing & ShmMpmcVarRing
// =============================================================================

struct ShmSampleMeta {
  uint32_t seq_tag{0u};
  uint32_t source_id{0u};
  uint64_t stamp_ns{0u};
};
static_assert(std::is_trivially_copyable_v<ShmSampleMeta>);

TEST(ShmMpmcSlotRingTest, MixedStrictBestEffortConsumerGroupsRetentionLatestAndEpoch) {
  using Ring = zeroring::ShmMpmcSlotRing<ShmSampleMeta, 64>;
  zeroring::ShmMpmcSlotOptions opt{};
  opt.payload_size = 32u;
  opt.payload_align = 8u;
  opt.queue_depth = 4u;
  opt.max_tracked_consumers = 8u;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
  opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;

  const size_t need = Ring::RequiredBufferBytes(opt);
  ASSERT_GT(need, 0u);
  std::vector<std::byte> backing(need + 128u);
  uintptr_t raw = reinterpret_cast<uintptr_t>(backing.data());
  void* ptr = reinterpret_cast<void*>((raw + 63u) & ~uintptr_t{63u});

  auto ring = Ring::CreateInPlace(ptr, need, opt);
  ASSERT_TRUE(ring);
  ASSERT_EQ(ring.epoch(), 1u);
  ASSERT_EQ(ring.queue_depth(), 4u);
  ASSERT_EQ(ring.physical_slots(), 8u);

  // Zero-trust AttachExisting rejects mismatched options or corrupted checksums.
  zeroring::ShmMpmcSlotOptions bad_opt = opt;
  bad_opt.payload_size = 64u;
  ASSERT_FALSE(Ring::AttachExisting(ptr, need, &bad_opt));
  ASSERT_FALSE(Ring::AttachExisting(ptr, need - 1u, &opt));
  ASSERT_FALSE((zeroring::ShmMpmcSlotRing<uint32_t, 64>::AttachExisting(ptr, need)));
  auto attached = Ring::AttachExisting(ptr, need, &opt);
  ASSERT_TRUE(attached);

  // 1. RetentionPolicy::kAtLeastOneConsumed with 0 readers protects up to queue_depth frames!
  uint32_t bell_rings = 0u;
  auto bell_cb = [](void* ctx) noexcept { ++(*static_cast<uint32_t*>(ctx)); };
  Ring::Writer writer(ring, 100u, zeroring::ShmDoorbell{bell_cb, &bell_rings}, zeroring::ShmDoorbellMode::kAlways);
  ASSERT_TRUE(writer.valid());

  for (uint32_t i = 1u; i <= 4u; ++i) {
    uint32_t payload[8]{};
    for (uint32_t k = 0u; k < 8u; ++k) payload[k] = i * 100u + k;
    if (i == 3u) {
      auto res = writer.try_reserve();
      ASSERT_TRUE(res);
      ASSERT_TRUE(res.write_bytes(payload, sizeof(payload)));
      ASSERT_TRUE(res.commit(ShmSampleMeta{i, 7u, i * 1000ULL}));
    } else {
      ASSERT_TRUE(writer.try_publish(payload, ShmSampleMeta{i, 7u, i * 1000ULL}));
    }
  }
  ASSERT_EQ(bell_rings, 4u);
  ASSERT_EQ(ring.wake_bell()->load(std::memory_order_acquire), 4u);

  // 5th publish MUST backpressure because kAtLeastOneConsumed has 0 consumed frames!
  uint32_t extra[8]{99u};
  ASSERT_FALSE(writer.try_publish(extra, ShmSampleMeta{5u, 7u, 5000ULL}));

  // Late attach with kFromLatest sees frame #4; kOldestAvailable replays frames 1..4!
  zeroring::ShmMpmcReaderOptions from_lat_opt{};
  from_lat_opt.start = zeroring::SubscribeStart::kLatestSample;
  from_lat_opt.delivery = zeroring::DeliveryMode::kBestEffort;
  Ring::Reader r_from_lat(attached, from_lat_opt);
  ASSERT_TRUE(r_from_lat.valid());
  ASSERT_TRUE(r_from_lat.has_data());
  uint32_t buf[8]{};
  Ring::SampleInfo info{};
  ASSERT_TRUE(r_from_lat.try_take(buf, &info));
  ASSERT_EQ(info.meta.seq_tag, 4u);
  ASSERT_EQ(buf[0], 400u);
  ASSERT_FALSE(r_from_lat.try_take(buf, &info));

  // Attach kOldestAvailable strict standalone + best-effort slow + kLatest + competing group 42!
  zeroring::ShmMpmcReaderOptions strict_opt{};
  strict_opt.start = zeroring::SubscribeStart::kOldestAvailable;
  strict_opt.delivery = zeroring::DeliveryMode::kStrict;
  strict_opt.owner_id = 201u;
  Ring::Reader r_strict(attached, strict_opt);
  ASSERT_TRUE(r_strict.valid() && r_strict.is_strict());

  zeroring::ShmMpmcReaderOptions be_opt{};
  be_opt.start = zeroring::SubscribeStart::kOldestAvailable;
  be_opt.delivery = zeroring::DeliveryMode::kBestEffort;
  Ring::Reader r_be(attached, be_opt);
  ASSERT_TRUE(r_be.valid() && !r_be.is_strict());

  zeroring::ShmMpmcReaderOptions lat_opt{};
  lat_opt.start = zeroring::SubscribeStart::kTail;
  lat_opt.delivery = zeroring::DeliveryMode::kBestEffort;
  lat_opt.consume = zeroring::ConsumePolicy::kLatest;
  Ring::Reader r_latest(attached, lat_opt);
  ASSERT_TRUE(r_latest.valid());

  // Invalid combo: kStrict + ConsumePolicy::kLatest must fail bind.
  zeroring::ShmMpmcReaderOptions bad_ropt = strict_opt;
  bad_ropt.consume = zeroring::ConsumePolicy::kLatest;
  Ring::Reader r_bad(attached, bad_ropt);
  ASSERT_FALSE(r_bad.valid());

  // Competing strict Consumer Group 42 with 2 workers.
  zeroring::ShmMpmcReaderOptions grp_opt{};
  grp_opt.group_id = 42u;
  grp_opt.start = zeroring::SubscribeStart::kOldestAvailable;
  grp_opt.delivery = zeroring::DeliveryMode::kStrict;
  grp_opt.owner_id = 202u;
  Ring::Reader g_w1(attached, grp_opt);
  Ring::Reader g_w2(attached, grp_opt);
  ASSERT_TRUE(g_w1.valid() && g_w2.valid());

  // Mismatched delivery mode on existing group 42 must fail bind.
  zeroring::ShmMpmcReaderOptions bad_grp_opt = grp_opt;
  bad_grp_opt.delivery = zeroring::DeliveryMode::kBestEffort;
  Ring::Reader g_bad(attached, bad_grp_opt);
  ASSERT_FALSE(g_bad.valid());

  // Drain initial 4 frames across r_strict and group 42 (w1 + w2 alternating).
  uint32_t grp_sum = 0u;
  uint32_t grp_cnt = 0u;
  for (uint32_t i = 1u; i <= 4u; ++i) {
    ASSERT_TRUE(r_strict.try_take(buf, &info));
    ASSERT_EQ(info.meta.seq_tag, i);
    ASSERT_EQ(buf[7], i * 100u + 7u);
    auto& gw = (i & 1u) ? g_w1 : g_w2;
    ASSERT_TRUE(gw.try_take(buf, &info));
    grp_sum += info.meta.seq_tag;
    ++grp_cnt;
  }
  ASSERT_EQ(grp_cnt, 4u);
  ASSERT_EQ(grp_sum, 10u);

  // Now push 16 more frames while draining strict + group 42, leaving r_be lagging!
  for (uint32_t i = 5u; i <= 20u; ++i) {
    uint32_t payload[8]{};
    for (uint32_t k = 0u; k < 8u; ++k) payload[k] = i * 100u + k;
    ASSERT_TRUE(writer.try_publish(payload, ShmSampleMeta{i, 9u, i * 1000ULL}));

    ASSERT_TRUE(r_strict.try_take(buf, &info));
    ASSERT_EQ(info.meta.seq_tag, i);
    auto& gw = (i & 1u) ? g_w1 : g_w2;
    ASSERT_TRUE(gw.try_take(buf, &info));
    ASSERT_EQ(info.meta.seq_tag, i);
  }
  ASSERT_EQ(r_strict.dropped_frames(), 0u);

  // r_latest jumps straight to frame #20; r_be sees dropped frames and catches up cleanly.
  ASSERT_TRUE(r_latest.try_take(buf, &info));
  ASSERT_EQ(info.meta.seq_tag, 20u);
  ASSERT_GT(r_latest.dropped_frames(), 0u);
  ASSERT_FALSE(r_latest.try_take(buf, &info));

  ASSERT_TRUE(r_be.try_take(buf, &info));
  ASSERT_GE(info.meta.seq_tag, 17u);
  ASSERT_GT(r_be.dropped_frames(), 0u);

  // 2. Reinitialize with bumped epoch -> readers transparently reconnect!
  auto ring2 = Ring::CreateInPlace(ptr, need, opt, /*bump_epoch_if_existing=*/true);
  ASSERT_TRUE(ring2);
  ASSERT_EQ(ring2.epoch(), 2u);

  uint32_t p2[8]{777u, 778u};
  Ring::Writer w2(ring2, 101u);
  ASSERT_TRUE(w2.try_publish(p2, ShmSampleMeta{77u, 2u, 7700ULL}));
  ASSERT_TRUE(r_from_lat.try_take(buf, &info));
  ASSERT_EQ(info.epoch, 2u);
  ASSERT_EQ(info.meta.seq_tag, 77u);
  ASSERT_EQ(buf[0], 777u);
}

TEST(ShmMpmcSlotRingTest, MultiWriterMultiGroupStressAndDeadWriterReclaim) {
  using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
  zeroring::ShmMpmcSlotOptions opt{};
  opt.payload_size = 16u;
  opt.payload_align = 8u;
  opt.queue_depth = 32u;
  opt.max_tracked_consumers = 8u;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;

  const size_t need = Ring::RequiredBufferBytes(opt);
  std::vector<std::byte> backing(need + 128u);
  void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});
  auto ring = Ring::CreateInPlace(ptr, need, opt);
  ASSERT_TRUE(ring);

  // 1. Dead writer holding an uncommitted Reservation + reclaim_owner recovery.
  {
    Ring::Writer dead_w(ring, 777u);
    auto dead_res = dead_w.try_reserve();
    ASSERT_TRUE(dead_res);
    Ring::Writer live_w(ring, 888u);
    const uint32_t ok_data[4] = {0x11u, 0x22u, 0x33u, 0x44u};
    ASSERT_TRUE(live_w.try_publish(ok_data, 555u));

    zeroring::ShmMpmcReaderOptions ropt{};
    ropt.start = zeroring::SubscribeStart::kOldestAvailable;
    ropt.delivery = zeroring::DeliveryMode::kBestEffort;
    Ring::Reader r(ring, ropt);
    ASSERT_TRUE(r.valid());
    uint32_t out[4]{};
    Ring::SampleInfo info{};
    ASSERT_FALSE(r.try_take(out, &info));  // Blocked behind dead_res at seq 0.

    ASSERT_EQ(ring.reclaim_owner(777u), 1u);
    // Zombie reservation commit MUST fail cleanly after reclaim_owner!
    ASSERT_FALSE(dead_res.commit(999u));

    ASSERT_TRUE(r.try_take(out, &info));
    ASSERT_EQ(info.meta, 555u);
    ASSERT_EQ(out[0], 0x11u);
    ASSERT_EQ(out[3], 0x44u);
  }

  // 2. Concurrent 3 writers x (2 strict competing group workers + 1 best-effort + 1 kLatest).
  ring = Ring::CreateInPlace(ptr, need, opt, /*bump_epoch_if_existing=*/true);
  ASSERT_TRUE(ring);
  constexpr uint32_t kWriters = 3u;
  constexpr uint32_t kPerWriter = 300u;
  constexpr uint32_t kTotal = kWriters * kPerWriter;

  std::atomic<uint32_t> ready{0u};
  std::atomic<uint32_t> grp_cnt{0u};
  std::atomic<uint64_t> grp_sum{0u};
  std::atomic<bool> writers_done{false};
  std::atomic<uint32_t> be_cnt{0u};

  std::vector<std::thread> readers;
  for (uint32_t w = 0u; w < 2u; ++w) {
    readers.emplace_back([&, w] {
      auto local = Ring::AttachExisting(ptr, need, &opt);
      ASSERT_TRUE(local);
      zeroring::ShmMpmcReaderOptions ropt{};
      ropt.group_id = 7u;
      ropt.start = zeroring::SubscribeStart::kOldestAvailable;
      ropt.delivery = zeroring::DeliveryMode::kStrict;
      ropt.owner_id = 300u + w;
      Ring::Reader r(local, ropt);
      ASSERT_TRUE(r.valid());
      ready.fetch_add(1u, std::memory_order_release);
      uint32_t out[4]{};
      Ring::SampleInfo info{};
      while (grp_cnt.load(std::memory_order_acquire) < kTotal) {
        if (r.try_take(out, &info)) {
          ASSERT_EQ(out[0], info.meta);
          ASSERT_EQ(out[1], ~info.meta);
          grp_sum.fetch_add(info.meta & 0xFFFFu, std::memory_order_relaxed);
          grp_cnt.fetch_add(1u, std::memory_order_release);
        } else {
          std::this_thread::yield();
        }
      }
    });
  }
  for (uint32_t b = 0u; b < 2u; ++b) {
    readers.emplace_back([&, b] {
      auto local = Ring::AttachExisting(ptr, need, &opt);
      ASSERT_TRUE(local);
      zeroring::ShmMpmcReaderOptions ropt{};
      ropt.start = zeroring::SubscribeStart::kOldestAvailable;
      ropt.delivery = zeroring::DeliveryMode::kBestEffort;
      ropt.consume = (b == 1u) ? zeroring::ConsumePolicy::kLatest : zeroring::ConsumePolicy::kSequential;
      Ring::Reader r(local, ropt);
      ASSERT_TRUE(r.valid());
      ready.fetch_add(1u, std::memory_order_release);
      uint32_t out[4]{};
      Ring::SampleInfo info{};
      uint32_t local_ok = 0u;
      while (!writers_done.load(std::memory_order_acquire) || r.has_data()) {
        if (r.try_take(out, &info)) {
          ASSERT_EQ(out[0], info.meta);
          ASSERT_EQ(out[1], ~info.meta);
          ++local_ok;
        } else {
          std::this_thread::yield();
        }
      }
      be_cnt.fetch_add(local_ok, std::memory_order_relaxed);
    });
  }

  while (ready.load(std::memory_order_acquire) < 4u) {
    std::this_thread::yield();
  }

  std::vector<std::thread> writers;
  for (uint32_t w = 0u; w < kWriters; ++w) {
    writers.emplace_back([&, w] {
      auto local = Ring::AttachExisting(ptr, need, &opt);
      ASSERT_TRUE(local);
      Ring::Writer wr(local, 400u + w);
      ASSERT_TRUE(wr.valid());
      for (uint32_t i = 1u; i <= kPerWriter; ++i) {
        const uint32_t tag = (w << 16u) | i;
        const uint32_t words[4] = {tag, ~tag, tag ^ 0xA5A5A5A5u, i};
        while (!wr.try_publish(words, tag)) {
          std::this_thread::yield();
        }
      }
    });
  }
  for (auto& t : writers) t.join();
  writers_done.store(true, std::memory_order_release);
  for (auto& t : readers) t.join();

  const uint64_t expected_sum = static_cast<uint64_t>(kWriters) * kPerWriter * (kPerWriter + 1u) / 2u;
  ASSERT_EQ(grp_cnt.load(), kTotal);
  ASSERT_EQ(grp_sum.load(), expected_sum);
  ASSERT_GT(be_cnt.load(), 0u);
  ASSERT_EQ(ring.active_writers(), 0u);
  ASSERT_EQ(ring.active_readers(), 0u);
}

TEST(ShmMpmcVarRingTest, VariableLengthShrinkOnCommitConsumerGroupsRetentionAndEpoch) {
  using Ring = zeroring::ShmMpmcVarRing<ShmSampleMeta, 64>;
  zeroring::ShmMpmcVarOptions opt{};
  opt.arena_bytes = 2048u;
  opt.max_payload_bytes = 1024u;
  opt.payload_align = 64u;
  opt.queue_depth = 4u;
  opt.max_readers = 8u;
  opt.max_tracked_consumers = 8u;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
  opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;

  const size_t need = Ring::RequiredBufferBytes(opt);
  ASSERT_GT(need, 0u);
  std::vector<std::byte> backing(need + 128u);
  void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});

  auto ring = Ring::CreateInPlace(ptr, need, opt);
  ASSERT_TRUE(ring);
  ASSERT_EQ(ring.arena_bytes(), 2048u);
  ASSERT_EQ(ring.granule_bytes(), 64u);
  ASSERT_EQ(ring.free_arena_bytes(), 2048u);

  // Zero-trust AttachExisting validation.
  zeroring::ShmMpmcVarOptions bad_opt = opt;
  bad_opt.arena_bytes = 4096u;
  ASSERT_FALSE(Ring::AttachExisting(ptr, need, &bad_opt));
  ASSERT_FALSE(Ring::AttachExisting(ptr, need - 1u, &opt));
  ASSERT_FALSE((zeroring::ShmMpmcVarRing<uint32_t, 64>::AttachExisting(ptr, need)));
  auto attached = Ring::AttachExisting(ptr, need, &opt);
  ASSERT_TRUE(attached);

  // 1. Uncontended Shrink-on-Commit rewinds unused granules in O(1)!
  Ring::Writer writer(ring, 500u);
  ASSERT_TRUE(writer.valid());
  {
    auto res = writer.try_reserve(512u);
    ASSERT_TRUE(res);
    ASSERT_EQ(res.capacity(), 512u);
    ASSERT_EQ(ring.free_arena_bytes(), 2048u - 512u);
    std::memset(res.data(), 0x5Au, 24u);
    ASSERT_TRUE(res.commit(24u, ShmSampleMeta{1u, 11u, 1000ULL}));
    // Shrunk from 512B (8 granules) to 64B (1 granule) -> 1984B free immediately!
    ASSERT_EQ(ring.free_arena_bytes(), 2048u - 64u);
  }

  // Push 3 more variable-sized frames (200B, 500B, 17B) to fill queue_depth=4 under kAtLeastOneConsumed.
  const uint32_t kLens[3] = {200u, 500u, 17u};
  for (uint32_t idx = 0u; idx < 3u; ++idx) {
    std::vector<uint8_t> data(kLens[idx], static_cast<uint8_t>(0x20u + idx));
    ASSERT_TRUE(writer.try_publish(data.data(), kLens[idx], ShmSampleMeta{idx + 2u, 11u, 2000ULL + idx}));
  }
  // 5th publish MUST fail because kAtLeastOneConsumed holds queue_depth=4 unconsumed frames!
  uint8_t dummy = 0u;
  ASSERT_FALSE(writer.try_publish(&dummy, 1u));

  // Attach standalone kStrict + competing group 99 (2 workers) + kBestEffort + kLatestSample!
  const auto strict_opt = zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                     zeroring::DeliveryMode::kStrict,
                                                                     zeroring::ConsumePolicy::kSequential, 601u);
  Ring::Reader r_strict(attached, strict_opt);
  ASSERT_TRUE(r_strict.valid());

  const auto grp_opt = zeroring::ShmMpmcReaderOptions::Group(99u, zeroring::SubscribeStart::kOldestAvailable,
                                                             zeroring::DeliveryMode::kStrict,
                                                             zeroring::ConsumePolicy::kSequential, 602u);
  Ring::Reader gw1(attached, grp_opt);
  Ring::Reader gw2(attached, grp_opt);
  ASSERT_TRUE(gw1.valid() && gw2.valid());

  const auto fl_opt = zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kLatestSample,
                                                                 zeroring::DeliveryMode::kBestEffort);
  Ring::Reader r_from_latest(attached, fl_opt);
  ASSERT_TRUE(r_from_latest.valid());

  // Verify View outliving its Reader cleanly releases HeldEndpoint (kEpDetachedWithViews -> kEpFree)!
  Ring::View outlived_view;
  {
    zeroring::ShmMpmcReaderOptions tmp_opt{};
    tmp_opt.start = zeroring::SubscribeStart::kLatestSample;
    tmp_opt.delivery = zeroring::DeliveryMode::kBestEffort;
    Ring::Reader tmp_r(attached, tmp_opt);
    ASSERT_TRUE(tmp_r.valid());
    outlived_view = tmp_r.try_take();
    ASSERT_TRUE(outlived_view);
    ASSERT_EQ(outlived_view.size(), 17u);
    ASSERT_EQ(outlived_view.meta().seq_tag, 4u);
  }
  ASSERT_EQ(static_cast<uint8_t>(outlived_view.bytes()[0]), 0x22u);
  outlived_view.release();

  // Drain initial 4 variable frames via r_strict and competing group 99.
  const uint32_t kAllLens[4] = {24u, 200u, 500u, 17u};
  for (uint32_t i = 0u; i < 4u; ++i) {
    auto v = r_strict.try_take();
    ASSERT_TRUE(v);
    ASSERT_EQ(v.size(), kAllLens[i]);
    ASSERT_EQ(v.meta().seq_tag, i + 1u);
    v.release();

    auto gv = ((i & 1u) ? gw2 : gw1).try_take();
    ASSERT_TRUE(gv);
    ASSERT_EQ(gv.size(), kAllLens[i]);
    ASSERT_EQ(gv.meta().seq_tag, i + 1u);
    gv.release();
  }

  // Stream 30 variable-sized frames crossing arena end multiple times (0 internal holes!).
  for (uint32_t i = 5u; i <= 34u; ++i) {
    const uint32_t len = 33u + ((i * 137u) % 640u);
    std::vector<uint8_t> payload(len, static_cast<uint8_t>(i & 0xFFu));
    ASSERT_TRUE(writer.try_publish(payload.data(), len, ShmSampleMeta{i, 12u, i * 100ULL}));

    auto v = r_strict.try_take();
    ASSERT_TRUE(v);
    ASSERT_EQ(v.size(), len);
    ASSERT_EQ(v.meta().seq_tag, i);
    ASSERT_EQ(static_cast<uint8_t>(v.bytes()[0]), static_cast<uint8_t>(i & 0xFFu));
    ASSERT_EQ(static_cast<uint8_t>(v.bytes()[len - 1u]), static_cast<uint8_t>(i & 0xFFu));
    v.release();

    auto gv = ((i & 1u) ? gw1 : gw2).try_take();
    ASSERT_TRUE(gv);
    ASSERT_EQ(gv.meta().seq_tag, i);
    gv.release();
  }

  // 2. Reinitialize with bumped epoch -> both standalone & grouped readers transparently reconnect!
  auto stale_view = r_from_latest.try_take();
  ASSERT_TRUE(stale_view);
  auto ring2 = Ring::CreateInPlace(ptr, need, opt, /*bump_epoch_if_existing=*/true);
  ASSERT_TRUE(ring2);
  ASSERT_EQ(ring2.epoch(), 2u);
  stale_view.release();  // Stale-epoch release must safely no-op!

  Ring::Writer w2(ring2, 501u);
  const char msg[] = "epoch2-ok";
  ASSERT_TRUE(w2.try_publish(msg, static_cast<uint32_t>(sizeof(msg)), ShmSampleMeta{200u, 2u, 0u}));

  auto v2 = r_from_latest.try_take();
  ASSERT_TRUE(v2);
  ASSERT_EQ(v2.epoch(), 2u);
  ASSERT_EQ(v2.meta().seq_tag, 200u);
  ASSERT_EQ(std::memcmp(v2.data(), msg, sizeof(msg)), 0);
  v2.release();

  // Grouped worker also transparently re-acquires HeldEndpoint + ConsumerTable on epoch 2!
  auto gv2 = gw1.try_take();
  ASSERT_TRUE(gv2);
  ASSERT_EQ(gv2.epoch(), 2u);
  ASSERT_EQ(gv2.meta().seq_tag, 200u);
  gv2.release();
}

TEST(ShmMpmcVarRingTest, MultiWriterMultiReaderStressAndDeadOwnerReclaim) {
  using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
  zeroring::ShmMpmcVarOptions opt{};
  opt.arena_bytes = 8192u;
  opt.max_payload_bytes = 512u;
  opt.payload_align = 64u;
  opt.queue_depth = 16u;
  opt.max_readers = 8u;
  opt.max_tracked_consumers = 8u;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;

  const size_t need = Ring::RequiredBufferBytes(opt);
  std::vector<std::byte> backing(need + 128u);
  void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});
  auto ring = Ring::CreateInPlace(ptr, need, opt);
  ASSERT_TRUE(ring);

  // 1. Dead writer + dead pinned strict reader reclaimed cleanly -> full arena restored!
  {
    Ring::Writer w(ring, 701u);
    zeroring::ShmMpmcReaderOptions dead_ropt{};
    dead_ropt.start = zeroring::SubscribeStart::kOldestAvailable;
    dead_ropt.delivery = zeroring::DeliveryMode::kStrict;
    dead_ropt.owner_id = 702u;
    Ring::Reader dead_r(ring, dead_ropt);
    ASSERT_TRUE(dead_r.valid());

    const uint32_t d[4] = {1u, 2u, 3u, 4u};
    ASSERT_TRUE(w.try_publish(d, sizeof(d), 10u));
    auto pinned = dead_r.try_take();
    ASSERT_TRUE(pinned);

    auto stuck_res = w.try_reserve(256u);
    ASSERT_TRUE(stuck_res);
    ASSERT_LT(ring.free_arena_bytes(), ring.arena_bytes());

    ASSERT_GT(ring.reclaim_owner(702u), 0u);
    ASSERT_GT(ring.reclaim_owner(701u), 0u);
    ASSERT_FALSE(stuck_res.commit(16u, 99u));
    pinned.release();  // Already reclaimed: must not underflow refcount!
  }

  // 2. Concurrent 3 writers x (2 strict competing group workers + 1 best-effort + 1 kLatest).
  ring = Ring::CreateInPlace(ptr, need, opt, /*bump_epoch_if_existing=*/true);
  ASSERT_TRUE(ring);
  constexpr uint32_t kWriters = 3u;
  constexpr uint32_t kPerWriter = 250u;
  constexpr uint32_t kTotal = kWriters * kPerWriter;

  std::atomic<uint32_t> ready{0u};
  std::atomic<uint32_t> grp_cnt{0u};
  std::atomic<uint64_t> grp_sum{0u};
  std::atomic<bool> writers_done{false};
  std::atomic<uint32_t> be_cnt{0u};

  std::vector<std::thread> readers;
  for (uint32_t ridx = 0u; ridx < 2u; ++ridx) {
    readers.emplace_back([&, ridx] {
      auto local = Ring::AttachExisting(ptr, need, &opt);
      ASSERT_TRUE(local);
      zeroring::ShmMpmcReaderOptions ropt{};
      ropt.group_id = 11u;
      ropt.start = zeroring::SubscribeStart::kOldestAvailable;
      ropt.delivery = zeroring::DeliveryMode::kStrict;
      ropt.owner_id = 800u + ridx;
      Ring::Reader r(local, ropt);
      ASSERT_TRUE(r.valid());
      ready.fetch_add(1u, std::memory_order_release);
      while (grp_cnt.load(std::memory_order_acquire) < kTotal) {
        if (auto v = r.try_take()) {
          ASSERT_GE(v.size(), 8u);
          uint32_t w0 = 0u;
          uint32_t w1 = 0u;
          std::memcpy(&w0, v.bytes(), 4u);
          std::memcpy(&w1, v.bytes() + 4u, 4u);
          ASSERT_EQ(w0, v.meta());
          ASSERT_EQ(w1, ~v.meta());
          grp_sum.fetch_add(v.meta() & 0xFFFFu, std::memory_order_relaxed);
          grp_cnt.fetch_add(1u, std::memory_order_release);
          v.release();
        } else {
          std::this_thread::yield();
        }
      }
    });
  }
  for (uint32_t b = 0u; b < 2u; ++b) {
    readers.emplace_back([&, b] {
      auto local = Ring::AttachExisting(ptr, need, &opt);
      ASSERT_TRUE(local);
      zeroring::ShmMpmcReaderOptions ropt{};
      ropt.start = zeroring::SubscribeStart::kOldestAvailable;
      ropt.delivery = zeroring::DeliveryMode::kBestEffort;
      ropt.consume = (b == 1u) ? zeroring::ConsumePolicy::kLatest : zeroring::ConsumePolicy::kSequential;
      ropt.owner_id = 810u + b;
      Ring::Reader r(local, ropt);
      ASSERT_TRUE(r.valid());
      ready.fetch_add(1u, std::memory_order_release);
      uint32_t local_ok = 0u;
      while (!writers_done.load(std::memory_order_acquire) || r.has_data()) {
        if (auto v = r.try_take()) {
          uint32_t w0 = 0u;
          uint32_t w1 = 0u;
          std::memcpy(&w0, v.bytes(), 4u);
          std::memcpy(&w1, v.bytes() + 4u, 4u);
          ASSERT_EQ(w0, v.meta());
          ASSERT_EQ(w1, ~v.meta());
          ++local_ok;
          v.release();
        } else {
          std::this_thread::yield();
        }
      }
      be_cnt.fetch_add(local_ok, std::memory_order_relaxed);
    });
  }

  while (ready.load(std::memory_order_acquire) < 4u) {
    std::this_thread::yield();
  }

  std::vector<std::thread> writers;
  for (uint32_t w = 0u; w < kWriters; ++w) {
    writers.emplace_back([&, w] {
      auto local = Ring::AttachExisting(ptr, need, &opt);
      ASSERT_TRUE(local);
      Ring::Writer wr(local, 900u + w);
      ASSERT_TRUE(wr.valid());
      std::vector<uint8_t> buf(256u, 0u);
      for (uint32_t i = 1u; i <= kPerWriter; ++i) {
        const uint32_t tag = (w << 16u) | i;
        const uint32_t len = 16u + ((i * 29u) % 200u);
        std::memcpy(buf.data(), &tag, 4u);
        const uint32_t inv = ~tag;
        std::memcpy(buf.data() + 4u, &inv, 4u);
        while (!wr.try_publish(buf.data(), len, tag)) {
          std::this_thread::yield();
        }
      }
    });
  }

  for (auto& t : writers) t.join();
  writers_done.store(true, std::memory_order_release);
  for (auto& t : readers) t.join();

  const uint64_t expected_sum = static_cast<uint64_t>(kWriters) * kPerWriter * (kPerWriter + 1u) / 2u;
  ASSERT_EQ(grp_cnt.load(), kTotal);
  ASSERT_EQ(grp_sum.load(), expected_sum);
  ASSERT_GT(be_cnt.load(), 0u);
  ASSERT_EQ(ring.active_writers(), 0u);
  ASSERT_EQ(ring.active_readers(), 0u);
}

#if defined(__unix__) || defined(__APPLE__)
TEST(ShmMultiProcessTest, ForkShmMpmcSlotAndVarSigkillSelfHeal) {
  auto is_pid_dead = [](uint32_t pid_u32) noexcept -> bool {
    if (pid_u32 == 0u) return false;
    return ::kill(static_cast<pid_t>(pid_u32), 0) == -1 && errno == ESRCH;
  };

  // Part A: ShmMpmcSlotRing real fork() + SIGKILL strict reader & stuck writer self-heal!
  {
    using SlotRing = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 16u;
    opt.payload_align = 8u;
    opt.queue_depth = 2u;
    opt.max_tracked_consumers = 4u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    const size_t bytes = SlotRing::RequiredBufferBytes(opt);

    const std::string name = "/zr_mpmc_slot_" + std::to_string(static_cast<long>(::getpid()));
    zeroring::PosixShmRegion::UnlinkNamed(name.c_str());
    auto region = zeroring::PosixShmRegion::CreateNamed(name.c_str(), bytes, /*unlink_on_destroy=*/true);
    ASSERT_TRUE(region);
    auto ring = SlotRing::CreateInPlace(region.data(), region.size(), opt);
    ASSERT_TRUE(ring);

    // Child 1: binds a kStrict reader, does NOT read, then gets SIGKILLed!
    pid_t c1 = ::fork();
    ASSERT_GE(c1, 0);
    if (c1 == 0) {
      auto cr = zeroring::PosixShmRegion::OpenNamed(name.c_str(), bytes);
      if (!cr) ::_exit(11);
      auto cring = SlotRing::AttachExisting(cr.data(), cr.size(), &opt);
      if (!cring) ::_exit(12);
      zeroring::ShmMpmcReaderOptions ropt{};
      ropt.start = zeroring::SubscribeStart::kOldestAvailable;
      ropt.delivery = zeroring::DeliveryMode::kStrict;
      ropt.owner_id = static_cast<uint32_t>(::getpid());
      SlotRing::Reader r(cring, ropt);
      if (!r.valid()) ::_exit(13);
      for (;;) ::pause();
    }

    while (ring.active_readers() < 1u) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    SlotRing::Writer pw(ring, static_cast<uint32_t>(::getpid()));
    const uint32_t d[4] = {10u, 20u, 30u, 40u};
    ASSERT_TRUE(pw.try_publish(d, 1u));
    ASSERT_TRUE(pw.try_publish(d, 2u));
    ASSERT_FALSE(pw.try_publish(d, 3u));  // Blocked by Child 1 kStrict reader!

    ASSERT_EQ(::kill(c1, SIGKILL), 0);
    int st = 0;
    ASSERT_EQ(::waitpid(c1, &st, 0), c1);
    ASSERT_TRUE(WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL);

    // Parent automatically self-heals via reclaim_stale_owners(is_pid_dead)!
    ASSERT_GT(ring.reclaim_stale_owners(is_pid_dead), 0u);
    ASSERT_EQ(ring.active_readers(), 0u);
    ASSERT_TRUE(pw.try_publish(d, 3u));
  }

  // Part B: ShmMpmcVarRing real fork() + SIGKILL pinned reader & stuck writer self-heal!
  {
    using VarRing = zeroring::ShmMpmcVarRing<uint32_t, 64>;
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 1024u;
    opt.max_payload_bytes = 512u;
    opt.payload_align = 64u;
    opt.queue_depth = 2u;
    opt.max_readers = 4u;
    opt.max_tracked_consumers = 4u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    const size_t bytes = VarRing::RequiredBufferBytes(opt);

    const std::string name = "/zr_mpmc_var_" + std::to_string(static_cast<long>(::getpid()));
    zeroring::PosixShmRegion::UnlinkNamed(name.c_str());
    auto region = zeroring::PosixShmRegion::CreateNamed(name.c_str(), bytes, /*unlink_on_destroy=*/true);
    ASSERT_TRUE(region);
    auto ring = VarRing::CreateInPlace(region.data(), region.size(), opt);
    ASSERT_TRUE(ring);

    VarRing::Writer pw(ring, static_cast<uint32_t>(::getpid()));
    std::vector<uint8_t> chunk(400u, 0xABu);
    ASSERT_TRUE(pw.try_publish(chunk.data(), 400u, 100u));

    // Child 1: takes pinned zero-copy View as kStrict reader, then gets SIGKILLed!
    pid_t c1 = ::fork();
    ASSERT_GE(c1, 0);
    if (c1 == 0) {
      auto cr = zeroring::PosixShmRegion::OpenNamed(name.c_str(), bytes);
      if (!cr) ::_exit(21);
      auto cring = VarRing::AttachExisting(cr.data(), cr.size(), &opt);
      if (!cring) ::_exit(22);
      zeroring::ShmMpmcReaderOptions ropt{};
      ropt.start = zeroring::SubscribeStart::kOldestAvailable;
      ropt.delivery = zeroring::DeliveryMode::kStrict;
      ropt.owner_id = static_cast<uint32_t>(::getpid());
      VarRing::Reader r(cring, ropt);
      if (!r.valid()) ::_exit(23);
      auto v = r.try_take();
      if (!v || v.meta() != 100u) ::_exit(24);
      for (;;) ::pause();
    }

    // Child 2: claims a 400B Reservation (filling remaining arena) and gets SIGKILLed mid-write!
    pid_t c2 = ::fork();
    ASSERT_GE(c2, 0);
    if (c2 == 0) {
      auto cr = zeroring::PosixShmRegion::OpenNamed(name.c_str(), bytes);
      if (!cr) ::_exit(31);
      auto cring = VarRing::AttachExisting(cr.data(), cr.size(), &opt);
      if (!cring) ::_exit(32);
      VarRing::Writer cw(cring, static_cast<uint32_t>(::getpid()));
      auto res = cw.try_reserve(400u);
      if (!res) ::_exit(33);
      for (;;) ::pause();
    }

    while (ring.active_readers() < 1u || ring.active_writers() < 2u || ring.free_arena_bytes() >= 512u) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    // Arena is pinned + occupied -> parent cannot reserve 512B!
    ASSERT_FALSE(pw.try_reserve(512u));

    ASSERT_EQ(::kill(c1, SIGKILL), 0);
    ASSERT_EQ(::kill(c2, SIGKILL), 0);
    int st = 0;
    ASSERT_EQ(::waitpid(c1, &st, 0), c1);
    ASSERT_EQ(::waitpid(c2, &st, 0), c2);

    // Self-heal both dead processes cleanly!
    ASSERT_GE(ring.reclaim_stale_owners(is_pid_dead), 2u);
    ASSERT_EQ(ring.active_readers(), 0u);

    // Parent publishes fresh 512B frame and Child 3 verifies exact payload!
    std::vector<uint8_t> fresh(512u, 0xCDu);
    ASSERT_TRUE(pw.try_publish(fresh.data(), 512u, 200u));

    pid_t c3 = ::fork();
    ASSERT_GE(c3, 0);
    if (c3 == 0) {
      auto cr = zeroring::PosixShmRegion::OpenNamed(name.c_str(), bytes);
      if (!cr) ::_exit(41);
      auto cring = VarRing::AttachExisting(cr.data(), cr.size(), &opt);
      if (!cring) ::_exit(42);
      zeroring::ShmMpmcReaderOptions ropt{};
      ropt.start = zeroring::SubscribeStart::kLatestSample;
      ropt.delivery = zeroring::DeliveryMode::kBestEffort;
      ropt.owner_id = static_cast<uint32_t>(::getpid());
      VarRing::Reader r(cring, ropt);
      if (!r.valid()) ::_exit(43);
      auto v = r.try_take();
      if (!v || v.meta() != 200u || v.size() != 512u) ::_exit(44);
      for (uint32_t i = 0u; i < 512u; ++i) {
        if (static_cast<uint8_t>(v.bytes()[i]) != 0xCDu) ::_exit(45);
      }
      v.release();
      ::_exit(0);
    }
    ASSERT_EQ(::waitpid(c3, &st, 0), c3);
    ASSERT_TRUE(WIFEXITED(st) && WEXITSTATUS(st) == 0);
  }
}

#if defined(__linux__)
TEST(ShmMultiProcessTest, ForkShmMpmcVarRingAndSpscLinuxFutexZeroSpin) {
  // 1) Cross-process ShmMpmcVarRing with Linux shared futex + kOnWaiter Dekker suppression.
  {
    using VarRing = zeroring::ShmMpmcVarRing<uint32_t, 64>;
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 32768u;
    opt.queue_depth = 64u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.max_readers = 4u;
    opt.max_tracked_consumers = 4u;
    const size_t bytes = VarRing::RequiredBufferBytes(opt);
    const std::string name = "/zr_futex_var_" + std::to_string(static_cast<uint64_t>(::getpid()));

    auto region = zeroring::PosixShmRegion::CreateNamed(name.c_str(), bytes, /*unlink_on_destroy=*/true);
    ASSERT_TRUE(region);
    auto ring = VarRing::CreateInPlace(region.data(), region.size(), opt);
    ASSERT_TRUE(ring);

    constexpr uint32_t kCount = 40u;
    std::atomic<uint32_t>* reader_ready = ring.wake_waiters();
    ASSERT_NE(reader_ready, nullptr);

    pid_t child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
      auto cr = zeroring::PosixShmRegion::OpenNamed(name.c_str(), bytes);
      if (!cr) ::_exit(11);
      auto cring = VarRing::AttachExisting(cr.data(), cr.size(), &opt);
      if (!cring) ::_exit(12);
      auto ropt = zeroring::ShmMpmcReaderOptions::Standalone(
          zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kStrict,
          zeroring::ConsumePolicy::kSequential, static_cast<uint32_t>(::getpid()));
      VarRing::Reader reader(cring, ropt);
      if (!reader.valid()) ::_exit(13);

      uint32_t received = 0u;
      while (received < kCount) {
        auto v = reader.try_take();
        if (!v) {
          if (!reader.wait_for_data(zeroring::MakeShmFutexWaiter(std::chrono::seconds(2)))) {
            if (cring.is_closed() && !reader.has_data()) break;
            ::_exit(14);
          }
          continue;
        }
        const uint32_t expected_len = 16u + (received % 5u) * 24u;
        if (v.meta() != received + 1u || v.size() != expected_len) ::_exit(15);
        for (uint32_t b = 0u; b < expected_len; ++b) {
          if (static_cast<uint8_t>(v.bytes()[b]) != static_cast<uint8_t>((received + b) & 0xFFu)) {
            ::_exit(16);
          }
        }
        v.release();
        ++received;
      }
      ::_exit(received == kCount ? 0 : 17);
    }

    // Wait briefly for child to attach strict reader, then send paced frames waking futex.
    while (ring.active_readers() == 0u) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    VarRing::Writer writer(ring, static_cast<uint32_t>(::getpid()), zeroring::MakeShmFutexDoorbell(ring.wake_bell()),
                           zeroring::ShmDoorbellMode::kOnWaiter);
    ASSERT_TRUE(writer.valid());

    for (uint32_t i = 0u; i < kCount; ++i) {
      const uint32_t len = 16u + (i % 5u) * 24u;
      std::vector<uint8_t> buf(len);
      for (uint32_t b = 0u; b < len; ++b) {
        buf[b] = static_cast<uint8_t>((i + b) & 0xFFu);
      }
      while (!writer.try_publish(buf.data(), len, i + 1u)) {
        std::this_thread::sleep_for(std::chrono::microseconds(200));
      }
      if ((i % 8u) == 0u) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
      }
    }
    writer.notify_close();

    int st = 0;
    ASSERT_EQ(::waitpid(child, &st, 0), child);
    ASSERT_TRUE(WIFEXITED(st) && WEXITSTATUS(st) == 0);
  }

  // 2) Cross-process ShmSpscRing with 0-CAS wake_bell + Linux shared futex.
  {
    using Spsc = zeroring::ShmSpscRing<uint32_t, 64>;
    const size_t bytes = Spsc::RequiredBufferBytes(64u);
    const std::string name = "/zr_futex_spsc_" + std::to_string(static_cast<uint64_t>(::getpid()));

    auto region = zeroring::PosixShmRegion::CreateNamed(name.c_str(), bytes, /*unlink_on_destroy=*/true);
    ASSERT_TRUE(region);
    auto ring = Spsc::CreateInPlace(region.data(), region.size(), 64u);
    ASSERT_TRUE(ring);

    constexpr uint32_t kCount = 50u;
    pid_t child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
      auto cr = zeroring::PosixShmRegion::OpenNamed(name.c_str(), bytes);
      if (!cr) ::_exit(21);
      auto cring = Spsc::AttachExisting(cr.data(), cr.size());
      if (!cring) ::_exit(22);
      Spsc::Consumer cons(cring, zeroring::MakeShmFutexDoorbell(cring.prod_wake_bell()),
                          zeroring::ShmDoorbellMode::kOnWaiter);
      uint32_t got = 0u;
      while (got < kCount) {
        uint32_t v = 0u;
        if (!cons.try_pop(v)) {
          if (!cons.wait_for_data(zeroring::MakeShmFutexWaiter(std::chrono::seconds(2)))) {
            if (cring.is_closed() && cring.empty()) break;
            ::_exit(23);
          }
          continue;
        }
        if (v != got + 100u) ::_exit(24);
        ++got;
      }
      ::_exit(got == kCount ? 0 : 25);
    }

    Spsc::Producer prod(ring, zeroring::MakeShmFutexDoorbell(ring.cons_wake_bell()),
                        zeroring::ShmDoorbellMode::kOnWaiter);
    for (uint32_t i = 0u; i < kCount; ++i) {
      while (!prod.try_push(i + 100u)) {
        ASSERT_TRUE(prod.wait_for_space(1u, zeroring::MakeShmFutexWaiter(std::chrono::seconds(2))));
      }
      if ((i % 10u) == 0u) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
      }
    }
    prod.notify_close();

    int st = 0;
    ASSERT_EQ(::waitpid(child, &st, 0), child);
    ASSERT_TRUE(WIFEXITED(st) && WEXITSTATUS(st) == 0);
  }
}
#endif
#endif

TEST(ShmRingTest, DekkerWaitForDataAndOnWaiterSuppressionAcrossAllShmEngines) {
  struct AlignedBuf {
    std::vector<std::byte> raw;
    void* ptr_{nullptr};
    explicit AlignedBuf(size_t n) : raw(n + 128u) {
      void* p = raw.data();
      size_t space = raw.size();
      ptr_ = std::align(64u, n, p, space);
    }
    void* ptr() noexcept { return ptr_; }
  };

  // 1) ShmMpmcSlotRing: kOnWaiter suppresses burst rings & never loses wakeup.
  {
    using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
    zeroring::ShmMpmcSlotOptions opt{};
    opt.queue_depth = 8u;
    opt.payload_size = sizeof(uint32_t);
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    const size_t bytes = Ring::RequiredBufferBytes(opt);
    AlignedBuf mem(bytes);
    auto ring = Ring::CreateInPlace(mem.ptr(), bytes, opt);
    ASSERT_TRUE(ring);

    SimulatedMailbox mbx;
    Ring::Writer w(ring, 1u, zeroring::ShmDoorbell{&SimulatedMailbox::Ring, &mbx},
                   zeroring::ShmDoorbellMode::kOnWaiter);
    Ring::Reader r(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                    zeroring::DeliveryMode::kBestEffort,
                                                                    zeroring::ConsumePolicy::kSequential, 2u));
    ASSERT_TRUE(w.valid() && r.valid());

    // Burst with no sleeping reader -> ZERO doorbell rings!
    for (uint32_t i = 1u; i <= 4u; ++i) {
      ASSERT_TRUE(w.try_publish(&i, i));
    }
    ASSERT_EQ(mbx.irq_count.load(std::memory_order_acquire), 0u);
    uint32_t val = 0u;
    for (uint32_t i = 1u; i <= 4u; ++i) {
      ASSERT_TRUE(r.try_take(&val));
      ASSERT_EQ(val, i);
    }

    // Reader sleeps in wait_for_data -> writer wakes it with 1 doorbell ring.
    std::thread prod([&] {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      uint32_t v = 777u;
      ASSERT_TRUE(w.try_publish(&v, 777u));
    });
    ASSERT_TRUE(r.wait_for_data([&]() noexcept { return mbx.wait_ms(2000); }));
    prod.join();
    ASSERT_GE(mbx.irq_count.load(std::memory_order_acquire), 1u);
    ASSERT_TRUE(r.try_take(&val));
    ASSERT_EQ(val, 777u);

    // notify_close wakes blocked reader cleanly.
    std::thread closer([&] {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      w.notify_close();
    });
    (void)r.wait_for_data([&]() noexcept { return mbx.wait_ms(2000); });
    closer.join();
    ASSERT_TRUE(ring.is_closed());
  }

  // 2) ShmFramePool: kOnWaiter suppression + Dekker wait_for_data wakeup.
  {
    using Pool = zeroring::ShmFramePool<uint32_t, 64>;
    zeroring::ShmFramePoolOptions opt{};
    opt.frame_bytes = 64u;
    opt.slot_count = 4u;
    opt.max_readers = 2u;
    const size_t bytes = Pool::RequiredBufferBytes(opt);
    AlignedBuf mem(bytes);
    auto pool = Pool::CreateInPlace(mem.ptr(), bytes, opt);
    ASSERT_TRUE(pool);

    SimulatedMailbox mbx;
    Pool::Writer w(pool, 1u, zeroring::ShmDoorbell{&SimulatedMailbox::Ring, &mbx},
                   zeroring::ShmDoorbellMode::kOnWaiter);
    Pool::Reader r(pool, zeroring::SubscribeStart::kOldestAvailable, zeroring::ConsumePolicy::kSequential, 2u);
    ASSERT_TRUE(w.valid() && r.valid());

    uint32_t burst = 55u;
    ASSERT_TRUE(w.try_publish(&burst, sizeof(burst), 1u));
    ASSERT_EQ(mbx.irq_count.load(std::memory_order_acquire), 0u);
    {
      auto v = r.try_take();
      ASSERT_TRUE(v);
      ASSERT_EQ(v.meta(), 1u);
    }

    std::thread prod([&] {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      uint32_t payload = 88u;
      ASSERT_TRUE(w.try_publish(&payload, sizeof(payload), 2u));
    });
    ASSERT_TRUE(r.wait_for_data([&]() noexcept { return mbx.wait_ms(2000); }));
    prod.join();
    auto v2 = r.try_take();
    ASSERT_TRUE(v2);
    ASSERT_EQ(v2.meta(), 2u);
  }

  // 3) ShmPubSubRing + ShmLatestSlot: kOnWaiter suppression + Dekker wakeup.
  {
    using PubSub = zeroring::ShmPubSubRing<uint32_t, 64>;
    const size_t bytes = PubSub::RequiredBufferBytes(4096u);
    AlignedBuf mem(bytes);
    auto ring = PubSub::CreateInPlace(mem.ptr(), bytes, 4096u);
    ASSERT_TRUE(ring);

    SimulatedMailbox mbx;
    PubSub::Publisher pub(ring, zeroring::ShmDoorbell{&SimulatedMailbox::Ring, &mbx},
                          zeroring::ShmDoorbellMode::kOnWaiter);
    PubSub::Subscriber sub(ring, zeroring::SubscribeStart::kOldestAvailable);

    ASSERT_TRUE(pub.publish(11u));
    ASSERT_EQ(mbx.irq_count.load(std::memory_order_acquire), 0u);
    uint32_t out = 0u;
    ASSERT_TRUE(sub.try_pop(out));
    ASSERT_EQ(out, 11u);

    std::thread producer([&] {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      ASSERT_TRUE(pub.publish(22u));
    });
    ASSERT_TRUE(sub.wait_for_data([&]() noexcept { return mbx.wait_ms(2000); }));
    producer.join();
    ASSERT_TRUE(sub.try_pop(out));
    ASSERT_EQ(out, 22u);
  }
  {
    using Latest = zeroring::ShmLatestSlot<uint32_t, 64>;
    const size_t bytes = Latest::RequiredBufferBytes();
    AlignedBuf mem(bytes);
    auto slot = Latest::CreateInPlace(mem.ptr(), bytes);
    ASSERT_TRUE(slot);

    SimulatedMailbox mbx;
    slot.write(10u, zeroring::ShmDoorbell{&SimulatedMailbox::Ring, &mbx}, zeroring::ShmDoorbellMode::kOnWaiter);
    ASSERT_EQ(mbx.irq_count.load(std::memory_order_acquire), 0u);

    uint32_t val = 0u;
    uint32_t seq = 0u;
    ASSERT_TRUE(slot.try_read(val, &seq));
    ASSERT_EQ(val, 10u);

    std::thread writer([&] {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      slot.write(20u, zeroring::ShmDoorbell{&SimulatedMailbox::Ring, &mbx}, zeroring::ShmDoorbellMode::kOnWaiter);
    });
    ASSERT_TRUE(slot.wait_for_update(seq, [&]() noexcept { return mbx.wait_ms(2000); }));
    writer.join();
    uint32_t seq2 = 0u;
    ASSERT_TRUE(slot.try_read(val, &seq2));
    ASSERT_EQ(val, 20u);
    ASSERT_NE(seq2, seq);
  }

#if defined(__linux__)
  // 4) Linux shared futex helper in-process timeout + wakeup check across ShmMpmcVarRing.
  {
    using VarRing = zeroring::ShmMpmcVarRing<uint32_t, 64>;
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 8192u;
    opt.queue_depth = 16u;
    const size_t bytes = VarRing::RequiredBufferBytes(opt);
    AlignedBuf mem(bytes);
    auto ring = VarRing::CreateInPlace(mem.ptr(), bytes, opt);
    ASSERT_TRUE(ring);

    VarRing::Writer w(ring, 1u, zeroring::MakeShmFutexDoorbell(ring.wake_bell()), zeroring::ShmDoorbellMode::kOnWaiter);
    VarRing::Reader r(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kTail,
                                                                       zeroring::DeliveryMode::kBestEffort,
                                                                       zeroring::ConsumePolicy::kSequential, 2u));

    // Empty futex wait times out cleanly without spinning.
    ASSERT_FALSE(r.wait_for_data(zeroring::MakeShmFutexWaiter(std::chrono::milliseconds(15))));

    std::thread prod([&] {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      const uint32_t payload = 909u;
      ASSERT_TRUE(w.try_publish(&payload, sizeof(payload), 909u));
    });
    const auto t0 = std::chrono::steady_clock::now();
    ASSERT_TRUE(r.wait_for_data(zeroring::MakeShmFutexWaiter(std::chrono::seconds(2))));
    const auto dt = std::chrono::steady_clock::now() - t0;
    prod.join();
    ASSERT_LT(dt, std::chrono::milliseconds(500));
    auto v = r.try_take();
    ASSERT_TRUE(v);
    ASSERT_EQ(v.meta(), 909u);
  }
#endif
}

TEST(ShmRingTest, DefensiveBoundsReclaimCommitSafetyAndMoveOnlyContracts) {
  struct AlignedBuf {
    std::vector<std::byte> storage;
    explicit AlignedBuf(size_t n) : storage(n + 128u) {}
    void* ptr() noexcept {
      const auto p = reinterpret_cast<uintptr_t>(storage.data());
      return reinterpret_cast<void*>((p + 127u) & ~uintptr_t{127u});
    }
  };
  static_assert(!std::is_copy_constructible_v<zeroring::ShmMpmcSlotRing<uint32_t, 64>>);
  static_assert(!std::is_copy_assignable_v<zeroring::ShmMpmcSlotRing<uint32_t, 64>>);
  static_assert(!std::is_copy_constructible_v<zeroring::ShmMpmcVarRing<uint32_t, 64>>);
  static_assert(!std::is_copy_assignable_v<zeroring::ShmMpmcVarRing<uint32_t, 64>>);

  // 1. ShmPubSubRing: reject corrupted tiny capacity=1 even with valid checksum; kLatestSample; read-only wake_bell.
  {
    using Ring = zeroring::ShmPubSubRing<uint32_t, 64>;
    const size_t bytes = Ring::RequiredBufferBytes(512u);
    AlignedBuf mem(bytes);
    auto ring = Ring::CreateInPlace(mem.ptr(), bytes, 512u);
    ASSERT_TRUE(ring);
    ASSERT_EQ(ring.total_bytes(), bytes);

    Ring::Publisher pub(ring);
    ASSERT_TRUE(pub.publish(10u));
    ASSERT_TRUE(pub.publish(20u));
    ASSERT_TRUE(pub.publish(30u));
    Ring::Subscriber sub_latest(ring, zeroring::SubscribeStart::kLatestSample);
    uint32_t v = 0u;
    ASSERT_TRUE(sub_latest.try_pop(v));
    ASSERT_EQ(v, 30u);
    ASSERT_FALSE(sub_latest.has_data());

    auto ro = Ring::AttachReadOnly(mem.ptr(), bytes);
    ASSERT_TRUE(ro);
    ASSERT_EQ(ro.wake_bell(), nullptr);
    ASSERT_NE(static_cast<const Ring&>(ro).wake_bell(), nullptr);

    // Corrupt header capacity to 1 with recomputed valid checksum -> MUST reject!
    auto* hdr = reinterpret_cast<zeroring::detail::ShmHeader*>(mem.ptr());
    hdr->capacity = 1u;
    hdr->checksum = hdr->expected_checksum();
    ASSERT_FALSE(Ring::AttachExisting(mem.ptr(), bytes));
  }

  // 2. ShmLatestSlot: read-only wake_bell returns nullptr while const overload is valid.
  {
    using Slot = zeroring::ShmLatestSlot<uint32_t, 64>;
    AlignedBuf mem(Slot::RequiredBufferBytes());
    auto slot = Slot::CreateInPlace(mem.ptr(), Slot::RequiredBufferBytes());
    ASSERT_TRUE(slot);
    auto ro = Slot::AttachReadOnly(mem.ptr(), Slot::RequiredBufferBytes());
    ASSERT_TRUE(ro);
    ASSERT_EQ(ro.wake_bell(), nullptr);
    ASSERT_NE(static_cast<const Slot&>(ro).wake_bell(), nullptr);
  }

  // 3. ShmFramePool: reclaimed slow writer commit() MUST NOT advance write_seq or leave SeqEntry hole!
  {
    using Pool = zeroring::ShmFramePool<uint32_t, 64>;
    zeroring::ShmFramePoolOptions opt{};
    opt.frame_bytes = 64u;
    opt.slot_count = 4u;
    const size_t bytes = Pool::RequiredBufferBytes(opt);
    AlignedBuf mem(bytes);
    auto pool = Pool::CreateInPlace(mem.ptr(), bytes, opt);
    ASSERT_TRUE(pool);

    Pool::Writer dead_w(pool, 100u);
    Pool::Writer live_w(pool, 200u);
    Pool::Reader r(pool, zeroring::SubscribeStart::kOldestAvailable, zeroring::ConsumePolicy::kSequential, 300u);

    auto stale_res = dead_w.try_reserve();
    ASSERT_TRUE(stale_res);
    ASSERT_EQ(pool.reclaim_owner(100u), 1u);

    // Slow/zombie writer tries to commit after reclaim -> MUST fail cleanly without creating a seq hole!
    const uint32_t bad = 0xDEADu;
    ASSERT_TRUE(stale_res.write_bytes(&bad, sizeof(bad)));
    ASSERT_FALSE(stale_res.commit(sizeof(bad), 999u));

    const uint32_t good = 0xCAFEu;
    ASSERT_TRUE(live_w.try_publish(&good, sizeof(good), 42u));
    auto view = r.try_take();
    ASSERT_TRUE(view);
    ASSERT_EQ(view.meta(), 42u);
    ASSERT_EQ(r.dropped_frames(), 0u);
  }

  // 4. ShmMpmcSlotRing: total_bytes(), reject tampered meta_offset even with valid checksum!
  {
    using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 32u;
    opt.queue_depth = 4u;
    const size_t bytes = Ring::RequiredBufferBytes(opt);
    AlignedBuf mem(bytes);
    auto ring = Ring::CreateInPlace(mem.ptr(), bytes, opt);
    ASSERT_TRUE(ring);
    ASSERT_EQ(ring.total_bytes(), bytes);

    // Corrupt meta_offset in config block at offset 64 (kConfigOffset) with valid checksum -> MUST reject!
    auto* cfg_u32 = reinterpret_cast<uint32_t*>(static_cast<std::byte*>(mem.ptr()) + 64u);
    // SlotConfigBlock layout: payload_size[0], payload_align[1], queue_depth[2], physical_slots[3],
    // slot_stride[4], meta_offset[5], ... config_checksum[15]
    cfg_u32[5] = 0xFFFFFFF0u;
    uint32_t h = 2166136261u;
    for (int i = 0; i < 14; ++i) {
      h = zeroring::detail::ShmHashStep(h, cfg_u32[i]);
    }
    cfg_u32[15] = h;
    ASSERT_FALSE(Ring::AttachExisting(mem.ptr(), bytes));
  }

  // 5. ShmMpmcVarRing: slow writer commit after reclaim NEVER clobbers recycled live reader lease!
  {
    using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 2048u;
    opt.queue_depth = 4u;
    const size_t bytes = Ring::RequiredBufferBytes(opt);
    AlignedBuf mem(bytes);
    auto ring = Ring::CreateInPlace(mem.ptr(), bytes, opt);
    ASSERT_TRUE(ring);
    ASSERT_EQ(ring.total_bytes(), bytes);

    Ring::Writer dead_w(ring, 101u);
    Ring::Writer live_w(ring, 202u);
    Ring::Reader r(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                    zeroring::DeliveryMode::kBestEffort,
                                                                    zeroring::ConsumePolicy::kSequential, 303u));

    auto zombie_res = dead_w.try_reserve(64u);
    ASSERT_TRUE(zombie_res);
    ASSERT_EQ(ring.reclaim_owner(101u), 1u);

    // Cycle full physical_slots (8) so phys_idx 0 is recycled and actively leased by a live reader!
    for (uint32_t i = 1u; i <= 8u; ++i) {
      ASSERT_TRUE(live_w.try_publish(&i, sizeof(i), i));
    }
    // Drain until we hold the recycled slot (seq 8 -> phys 0).
    Ring::View held;
    while (auto v = r.try_take()) {
      if (v.meta() == 8u) {
        held = std::move(v);
        break;
      }
    }
    ASSERT_TRUE(held);
    // Now zombie writer tries to commit -> MUST fail AND MUST NOT corrupt `held` or lease_state!
    ASSERT_FALSE(zombie_res.commit(16u, 777u));
    uint32_t got = 0u;
    std::memcpy(&got, held.data(), sizeof(got));
    ASSERT_EQ(got, 8u);
    held.release();
    // Ring stays completely healthy after release.
    const uint32_t after = 99u;
    ASSERT_TRUE(live_w.try_publish(&after, sizeof(after), 99u));
    auto v_after = r.try_take();
    ASSERT_TRUE(v_after);
    ASSERT_EQ(v_after.meta(), 99u);
  }
}

// Regression test: under kWaitAllReaders + drop_when_no_readers=false, detaching a faster strict
// consumer while a slower strict consumer remains attached must NOT jump hot->floor_seq ahead of
// the slower consumer when the slower consumer later detaches as the last strict reader.
TEST(ShmRingTest, ShmMpmcStrictFloorSeqTwoConsumerDetachPreservesUnreadBackpressure) {
  using Ring = zeroring::ShmMpmcSlotRing<uint32_t>;
  zeroring::ShmMpmcSlotOptions opt{};
  opt.payload_size = 16u;
  opt.queue_depth = 4u;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  opt.drop_when_no_readers = false;

  const size_t bytes = Ring::RequiredBufferBytes(opt);
  std::vector<std::byte> storage(bytes + 128u);
  void* aligned = storage.data();
  size_t space = storage.size();
  ASSERT_NE(std::align(64u, bytes, aligned, space), nullptr);

  auto ring = Ring::CreateInPlace(aligned, bytes, opt);
  ASSERT_TRUE(ring.valid());
  Ring::Writer w(ring, 1u);

  {
    auto ropt_a = zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                             zeroring::DeliveryMode::kStrict,
                                                             zeroring::ConsumePolicy::kSequential, 10u);
    auto ropt_b = zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                             zeroring::DeliveryMode::kStrict,
                                                             zeroring::ConsumePolicy::kSequential, 20u);

    Ring::Reader rb(ring, ropt_b);
    ASSERT_TRUE(rb.valid());

    // Publish 4 items filling queue_depth.
    uint32_t payload[4]{};
    for (uint32_t i = 0u; i < 4u; ++i) {
      payload[0] = i + 1u;
      ASSERT_TRUE(w.try_publish(payload, i + 1u));
    }
    ASSERT_FALSE(w.try_publish(payload, 99u));

    {
      // Faster Reader A consumes all 4 items and detaches while Reader B is still at seq 0.
      Ring::Reader ra(ring, ropt_a);
      ASSERT_TRUE(ra.valid());
      uint32_t out[4]{};
      for (uint32_t i = 0u; i < 4u; ++i) {
        ASSERT_TRUE(ra.try_take(out));
        ASSERT_EQ(out[0], i + 1u);
      }
    }  // ra detaches at safe_seq=4 while rb is still active at safe_seq=0.

    // Reader B is still at seq 0 -> writer must remain blocked.
    ASSERT_FALSE(w.try_publish(payload, 99u));
  }  // rb detaches at safe_seq=0 as the LAST strict reader -> floor_seq must persist as 0!

  // Zero strict readers remain, drop_when_no_readers=false -> unread 0..3 MUST still block writer!
  ASSERT_EQ(ring.inspect().floor_seq, 0u);
  uint32_t payload[4]{99u, 0u, 0u, 0u};
  ASSERT_FALSE(w.try_publish(payload, 99u));

  // New strict reader attaches and drains all 4 protected items intact.
  Ring::Reader rc(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                   zeroring::DeliveryMode::kStrict,
                                                                   zeroring::ConsumePolicy::kSequential, 30u));
  ASSERT_TRUE(rc.valid());
  uint32_t out[4]{};
  for (uint32_t i = 0u; i < 4u; ++i) {
    ASSERT_TRUE(rc.try_take(out));
    ASSERT_EQ(out[0], i + 1u);
  }
  ASSERT_TRUE(w.try_publish(payload, 100u));
}

TEST(ShmMpmcSlotRingTest, PureBestEffortShallowRingMultiWriterOverwriteTearFreeAndDropAccounting) {
  using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
  struct CheckedPayload {
    uint32_t writer_id;
    uint32_t seq_in_writer;
    uint32_t magic;
    uint32_t checksum;
  };
  zeroring::ShmMpmcSlotOptions opt{};
  opt.payload_size = sizeof(CheckedPayload);
  opt.payload_align = 8u;
  opt.queue_depth = 8u;  // Shallow ring: forces frequent multi-writer wraparound & lap contention.
  opt.max_tracked_consumers = 8u;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;

  const size_t need = Ring::RequiredBufferBytes(opt);
  std::vector<std::byte> backing(need + 128u);
  void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});
  auto ring = Ring::CreateInPlace(ptr, need, opt);
  ASSERT_TRUE(ring);

  // Pure Best-Effort (NO kStrict readers at all) so writers take the lock-free unthrottled overwrite path.
  constexpr uint32_t kWriters = 4u;
  constexpr uint32_t kPerWriter = 1500u;
  constexpr uint32_t kTotal = kWriters * kPerWriter;

  std::atomic<uint32_t> readers_ready{0u};
  std::atomic<bool> writers_done{false};
  std::atomic<uint32_t> seq_received{0u};
  std::atomic<uint64_t> seq_dropped{0u};
  std::atomic<uint32_t> latest_received{0u};

  std::thread seq_reader([&] {
    auto local = Ring::AttachExisting(ptr, need, &opt);
    ASSERT_TRUE(local);
    Ring::Reader r(local, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                      zeroring::DeliveryMode::kBestEffort,
                                                                      zeroring::ConsumePolicy::kSequential, 101u));
    ASSERT_TRUE(r.valid());
    readers_ready.fetch_add(1u, std::memory_order_release);

    CheckedPayload out{};
    Ring::SampleInfo info{};
    uint32_t cnt = 0u;
    auto drain_one = [&](bool& took) {
      took = r.try_take(&out, &info);
      if (!took) return;
      ASSERT_EQ(out.magic, 0xA55A1234u);
      ASSERT_EQ(out.checksum, (out.writer_id * 1315423911u) ^ (out.seq_in_writer * 2654435761u) ^ out.magic);
      ASSERT_EQ(info.meta, (out.writer_id << 16u) | (out.seq_in_writer & 0xFFFFu));
      ++cnt;
    };
    while (!writers_done.load(std::memory_order_acquire)) {
      bool took = false;
      drain_one(took);
      if (!took) std::this_thread::yield();
    }
    for (;;) {
      bool took = false;
      drain_one(took);
      if (!took) break;
    }
    seq_received.store(cnt, std::memory_order_release);
    seq_dropped.store(r.dropped_frames(), std::memory_order_release);
  });

  std::thread latest_reader([&] {
    auto local = Ring::AttachExisting(ptr, need, &opt);
    ASSERT_TRUE(local);
    Ring::Reader r(local, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                      zeroring::DeliveryMode::kBestEffort,
                                                                      zeroring::ConsumePolicy::kLatest, 102u));
    ASSERT_TRUE(r.valid());
    readers_ready.fetch_add(1u, std::memory_order_release);

    CheckedPayload out{};
    Ring::SampleInfo info{};
    uint32_t cnt = 0u;
    while (!writers_done.load(std::memory_order_acquire)) {
      if (r.try_take(&out, &info)) {
        ASSERT_EQ(out.magic, 0xA55A1234u);
        ASSERT_EQ(out.checksum, (out.writer_id * 1315423911u) ^ (out.seq_in_writer * 2654435761u) ^ out.magic);
        ++cnt;
      } else {
        std::this_thread::yield();
      }
    }
    if (r.try_take(&out, &info)) {
      ASSERT_EQ(out.magic, 0xA55A1234u);
      ASSERT_EQ(out.checksum, (out.writer_id * 1315423911u) ^ (out.seq_in_writer * 2654435761u) ^ out.magic);
      ++cnt;
    }
    latest_received.store(cnt, std::memory_order_release);
  });

  while (readers_ready.load(std::memory_order_acquire) < 2u) {
    std::this_thread::yield();
  }

  std::vector<std::thread> writers;
  for (uint32_t wid = 1u; wid <= kWriters; ++wid) {
    writers.emplace_back([&, wid] {
      auto local = Ring::AttachExisting(ptr, need, &opt);
      ASSERT_TRUE(local);
      Ring::Writer w(local, wid);
      for (uint32_t i = 0u; i < kPerWriter; ++i) {
        CheckedPayload p{};
        p.writer_id = wid;
        p.seq_in_writer = i;
        p.magic = 0xA55A1234u;
        p.checksum = (wid * 1315423911u) ^ (i * 2654435761u) ^ p.magic;
        const uint32_t meta = (wid << 16u) | (i & 0xFFFFu);
        if ((i & 3u) == 0u) {
          for (;;) {
            if (auto res = w.try_reserve()) {
              ASSERT_TRUE(res.write_bytes(&p, sizeof(p)));
              ASSERT_TRUE(res.commit(meta));
              break;
            }
            std::this_thread::yield();
          }
        } else {
          while (!w.try_publish(&p, meta)) {
            std::this_thread::yield();
          }
        }
      }
    });
  }

  for (auto& t : writers) t.join();
  writers_done.store(true, std::memory_order_release);
  seq_reader.join();
  latest_reader.join();

  const auto snap = ring.inspect();
  ASSERT_EQ(snap.published_count, kTotal);
  ASSERT_GE(snap.write_seq, kTotal);
  ASSERT_GT(seq_received.load(std::memory_order_acquire), 0u);
  ASSERT_GT(latest_received.load(std::memory_order_acquire), 0u);
  ASSERT_EQ(static_cast<uint64_t>(seq_received.load(std::memory_order_acquire)) +
                seq_dropped.load(std::memory_order_acquire),
            static_cast<uint64_t>(snap.write_seq));
}

TEST(ShmMpmcVarRingTest, PureBestEffortSmallArenaMultiWriterOverwriteShrinkCancelAndZeroLeak) {
  using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
  zeroring::ShmMpmcVarOptions opt{};
  opt.arena_bytes = 4096u;  // Tight arena: forces frequent wrap + eviction under multi-writer overwrite.
  opt.max_payload_bytes = 256u;
  opt.payload_align = 16u;
  opt.queue_depth = 8u;
  opt.max_readers = 8u;
  opt.max_tracked_consumers = 8u;
  opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;

  const size_t need = Ring::RequiredBufferBytes(opt);
  std::vector<std::byte> backing(need + 128u);
  void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});
  auto ring = Ring::CreateInPlace(ptr, need, opt);
  ASSERT_TRUE(ring);

  constexpr uint32_t kWriters = 4u;
  constexpr uint32_t kItersPerWriter = 600u;
  std::atomic<uint32_t> readers_ready{0u};
  std::atomic<bool> writers_done{false};
  std::atomic<uint32_t> total_reads{0u};

  auto verify_view = [](const Ring::View& v) {
    const uint32_t meta = v.meta();
    if (v.size() == 0u) {
      ASSERT_EQ(meta & 0xFFFFu, 0u);
      return;
    }
    ASSERT_GE(v.size(), 8u);
    uint32_t w0 = 0u;
    uint32_t w1 = 0u;
    std::memcpy(&w0, v.bytes(), 4u);
    std::memcpy(&w1, v.bytes() + 4u, 4u);
    ASSERT_EQ(w0, meta);
    ASSERT_EQ(w1, ~meta ^ static_cast<uint32_t>(v.size()));
    const uint8_t expected_fill = static_cast<uint8_t>(meta & 0xFFu);
    const auto* raw = reinterpret_cast<const uint8_t*>(v.bytes());
    ASSERT_EQ(raw[v.size() - 1u], expected_fill);
  };

  std::vector<std::thread> readers;
  for (uint32_t ridx = 0u; ridx < 3u; ++ridx) {
    readers.emplace_back([&, ridx] {
      auto local = Ring::AttachExisting(ptr, need, &opt);
      ASSERT_TRUE(local);
      const auto policy = (ridx == 2u) ? zeroring::ConsumePolicy::kLatest : zeroring::ConsumePolicy::kSequential;
      Ring::Reader r(local, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                        zeroring::DeliveryMode::kBestEffort, policy,
                                                                        200u + ridx));
      ASSERT_TRUE(r.valid());
      readers_ready.fetch_add(1u, std::memory_order_release);

      uint32_t local_cnt = 0u;
      while (!writers_done.load(std::memory_order_acquire)) {
        if (auto v = r.try_take()) {
          verify_view(v);
          ++local_cnt;
          // Hold lease briefly on reader 0 to exercise concurrent lease-vs-eviction protection.
          if (ridx == 0u && (local_cnt & 15u) == 0u) {
            std::this_thread::yield();
          }
          v.release();
        } else {
          std::this_thread::yield();
        }
      }
      while (auto v = r.try_take()) {
        verify_view(v);
        ++local_cnt;
        v.release();
      }
      total_reads.fetch_add(local_cnt, std::memory_order_relaxed);
    });
  }

  while (readers_ready.load(std::memory_order_acquire) < 3u) {
    std::this_thread::yield();
  }

  std::vector<std::thread> writers;
  for (uint32_t wid = 1u; wid <= kWriters; ++wid) {
    writers.emplace_back([&, wid] {
      auto local = Ring::AttachExisting(ptr, need, &opt);
      ASSERT_TRUE(local);
      Ring::Writer w(local, wid);
      for (uint32_t i = 0u; i < kItersPerWriter; ++i) {
        const uint32_t mode = i % 5u;
        const uint32_t req_len = 16u + ((wid * 37u + i * 29u) % 200u);
        for (;;) {
          if (auto res = w.try_reserve(req_len)) {
            if (mode == 0u) {
              // Active cancel() interleaving.
              res.cancel();
            } else if (mode == 1u) {
              // Shrink-on-Commit to 0 bytes (EOS frame).
              const uint32_t meta = (wid << 16u);
              ASSERT_TRUE(res.commit(0u, meta));
            } else {
              // Shrink-on-Commit to smaller variable payload.
              const uint32_t actual = (mode == 2u) ? (8u + (req_len / 3u)) : req_len;
              const uint32_t meta = (wid << 16u) | ((i + 1u) & 0xFFFFu);
              const uint32_t w1 = ~meta ^ actual;
              std::memset(res.bytes(), static_cast<int>(meta & 0xFFu), actual);
              std::memcpy(res.bytes(), &meta, 4u);
              std::memcpy(res.bytes() + 4u, &w1, 4u);
              ASSERT_TRUE(res.commit(actual, meta));
            }
            break;
          }
          std::this_thread::yield();
        }
      }
    });
  }

  for (auto& t : writers) t.join();
  writers_done.store(true, std::memory_order_release);
  for (auto& t : readers) t.join();

  ASSERT_GT(total_reads.load(std::memory_order_acquire), 0u);
  // After all readers detach and we reclaim any unleased tail via a fresh reserve/cancel, no leaks remain.
  Ring::Writer probe_w(ring, 999u);
  auto probe_res = probe_w.try_reserve(opt.max_payload_bytes);
  ASSERT_TRUE(probe_res);
  probe_res.cancel();
}

TEST(ShmMpmcVarRingTest, ZeroTrustRuntimeDescriptorCorruptionReportsCorruptedAndRecovers) {
  using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
  using Hook = zeroring::detail::WrapTestHook;
  zeroring::ShmMpmcVarOptions opt{};
  opt.arena_bytes = 2048u;
  opt.max_payload_bytes = 256u;
  opt.payload_align = 16u;
  opt.queue_depth = 4u;
  opt.max_readers = 4u;
  opt.max_tracked_consumers = 4u;

  const size_t need = Ring::RequiredBufferBytes(opt);
  std::vector<std::byte> backing(need + 128u);
  void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});

  struct CorruptionCase {
    uint32_t off;
    uint32_t cap;
    uint32_t len;
  };
  const CorruptionCase cases[] = {
      {0xFFFFFF00u, 64u, 16u},   // offset + cap wraps 32-bit / OOB
      {0u, 0u, 0u},              // cap == 0
      {0u, 4096u, 16u},          // cap > arena_bytes
      {1920u, 256u, 16u},        // off + cap > arena_bytes
      {0u, 64u, 128u},           // actual_len > cap
  };

  for (const auto& c : cases) {
    auto ring = Ring::CreateInPlace(ptr, need, opt);
    ASSERT_TRUE(ring);
    Ring::Writer w(ring, 1u);
    Ring::Reader r(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                    zeroring::DeliveryMode::kBestEffort,
                                                                    zeroring::ConsumePolicy::kSequential, 2u));
    ASSERT_TRUE(r.valid());
    const uint32_t payload = 0xCAFEBABEu;
    ASSERT_TRUE(w.try_publish(&payload, sizeof(payload), 7u));

    Hook::poison_shm_mpmc_var_descriptor(ring, 0u, c.off, c.cap, c.len);
    Ring::TakeStatus st = Ring::TakeStatus::kOk;
    auto v = r.try_take(&st);
    ASSERT_FALSE(v);
    ASSERT_EQ(st, Ring::TakeStatus::kCorrupted);
  }
}

TEST(ShmFramePoolTest, ZeroTrustRuntimeSlotAndLengthCorruptionReportsCorrupted) {
  using Pool = zeroring::ShmFramePool<uint32_t, 64>;
  using Hook = zeroring::detail::WrapTestHook;
  zeroring::ShmFramePoolOptions opt{};
  opt.frame_bytes = 128u;
  opt.slot_count = 4u;
  opt.max_readers = 4u;

  const size_t need = Pool::RequiredBufferBytes(opt);
  std::vector<std::byte> backing(need + 128u);
  void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});

  // Case 1: Out-of-bounds slot_idx in seq_entry->slot_packed.
  {
    auto pool = Pool::CreateInPlace(ptr, need, opt);
    ASSERT_TRUE(pool);
    Pool::Writer w(pool, 1u);
    Pool::Reader r(pool, zeroring::SubscribeStart::kOldestAvailable, zeroring::ConsumePolicy::kSequential, 2u);
    ASSERT_TRUE(r.valid());
    const uint32_t val = 123u;
    ASSERT_TRUE(w.try_publish(&val, sizeof(val), 1u));

    Hook::poison_shm_frame_pool_seq_entry(pool, 0u, (1u << 16u) | 999u);
    Pool::TakeStatus st = Pool::TakeStatus::kOk;
    ASSERT_FALSE(r.try_take(&st));
    ASSERT_EQ(st, Pool::TakeStatus::kCorrupted);
  }

  // Case 2: actual_len > frame_bytes in SlotDesc.
  {
    auto pool = Pool::CreateInPlace(ptr, need, opt);
    ASSERT_TRUE(pool);
    Pool::Writer w(pool, 1u);
    Pool::Reader r(pool, zeroring::SubscribeStart::kOldestAvailable, zeroring::ConsumePolicy::kSequential, 2u);
    ASSERT_TRUE(r.valid());
    auto res = w.try_reserve();
    ASSERT_TRUE(res);
    const uint32_t slot_idx = res.slot_index();
    ASSERT_TRUE(res.commit(16u, 2u));

    Hook::poison_shm_frame_pool_actual_len(pool, slot_idx, opt.frame_bytes + 64u);
    Pool::TakeStatus st = Pool::TakeStatus::kOk;
    ASSERT_FALSE(r.try_take(&st));
    ASSERT_EQ(st, Pool::TakeStatus::kCorrupted);
  }
}

TEST(ShmRingTest, GroupDeliveryConflictDetectionAndTableFullDisambiguation) {
  // 1) ShmMpmcSlotRing
  {
    using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = 16u;
    opt.queue_depth = 4u;
    opt.max_tracked_consumers = 2u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    const size_t need = Ring::RequiredBufferBytes(opt);
    std::vector<std::byte> backing(need + 128u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});
    auto ring = Ring::CreateInPlace(ptr, need, opt);
    ASSERT_TRUE(ring);

    ASSERT_FALSE(ring.has_group_delivery_conflict(0u, zeroring::DeliveryMode::kStrict));
    ASSERT_FALSE(ring.has_group_delivery_conflict(10u, zeroring::DeliveryMode::kStrict));

    {
      zeroring::ShmMpmcReaderOptions s_opt{};
      s_opt.group_id = 10u;
      s_opt.delivery = zeroring::DeliveryMode::kStrict;
      s_opt.owner_id = 1u;
      Ring::Reader r1(ring, s_opt);
      ASSERT_TRUE(r1.valid());

      ASSERT_FALSE(ring.has_group_delivery_conflict(10u, zeroring::DeliveryMode::kStrict));
      ASSERT_TRUE(ring.has_group_delivery_conflict(10u, zeroring::DeliveryMode::kBestEffort));

      zeroring::ShmMpmcReaderOptions be_conflict = s_opt;
      be_conflict.delivery = zeroring::DeliveryMode::kBestEffort;
      be_conflict.owner_id = 2u;
      Ring::Reader bad_r(ring, be_conflict);
      ASSERT_FALSE(bad_r.valid());

      // Fill the second (last) tracked consumer slot with another group -> table is now full.
      zeroring::ShmMpmcReaderOptions g2_opt{};
      g2_opt.group_id = 20u;
      g2_opt.delivery = zeroring::DeliveryMode::kBestEffort;
      g2_opt.owner_id = 3u;
      Ring::Reader r2(ring, g2_opt);
      ASSERT_TRUE(r2.valid());

      // Group 30 has NO conflict, yet attach fails due to table full -> caller can distinguish!
      ASSERT_FALSE(ring.has_group_delivery_conflict(30u, zeroring::DeliveryMode::kStrict));
      zeroring::ShmMpmcReaderOptions g3_opt{};
      g3_opt.group_id = 30u;
      g3_opt.delivery = zeroring::DeliveryMode::kStrict;
      g3_opt.owner_id = 4u;
      Ring::Reader full_r(ring, g3_opt);
      ASSERT_FALSE(full_r.valid());
    }

    // After group 10 empties, re-joining group 10 with kBestEffort succeeds cleanly.
    ASSERT_FALSE(ring.has_group_delivery_conflict(10u, zeroring::DeliveryMode::kBestEffort));
    zeroring::ShmMpmcReaderOptions be_ok{};
    be_ok.group_id = 10u;
    be_ok.delivery = zeroring::DeliveryMode::kBestEffort;
    be_ok.owner_id = 5u;
    Ring::Reader r_be(ring, be_ok);
    ASSERT_TRUE(r_be.valid());
    ASSERT_TRUE(ring.has_group_delivery_conflict(10u, zeroring::DeliveryMode::kStrict));
  }

  // 2) ShmMpmcVarRing
  {
    using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 2048u;
    opt.queue_depth = 4u;
    opt.max_readers = 4u;
    opt.max_tracked_consumers = 2u;
    opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
    const size_t need = Ring::RequiredBufferBytes(opt);
    std::vector<std::byte> backing(need + 128u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});
    auto ring = Ring::CreateInPlace(ptr, need, opt);
    ASSERT_TRUE(ring);

    zeroring::ShmMpmcReaderOptions g1_opt{};
    g1_opt.group_id = 77u;
    g1_opt.delivery = zeroring::DeliveryMode::kBestEffort;
    g1_opt.owner_id = 1u;
    Ring::Reader r1(ring, g1_opt);
    ASSERT_TRUE(r1.valid());

    ASSERT_TRUE(ring.has_group_delivery_conflict(77u, zeroring::DeliveryMode::kStrict));
    ASSERT_FALSE(ring.has_group_delivery_conflict(77u, zeroring::DeliveryMode::kBestEffort));
    zeroring::ShmMpmcReaderOptions g1_bad = g1_opt;
    g1_bad.delivery = zeroring::DeliveryMode::kStrict;
    g1_bad.owner_id = 2u;
    Ring::Reader r_bad(ring, g1_bad);
    ASSERT_FALSE(r_bad.valid());
  }
}

TEST(ShmRingTest, ZeroLengthPayloadsAndShrinkToZeroAcrossVarRingAndFramePool) {
  // 1) ShmMpmcVarRing: try_reserve(0), shrink-to-0 commit(0), try_publish(nullptr, 0)
  {
    using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 2048u;
    opt.max_payload_bytes = 256u;
    opt.queue_depth = 8u;
    opt.max_readers = 4u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    const size_t need = Ring::RequiredBufferBytes(opt);
    std::vector<std::byte> backing(need + 128u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});
    auto ring = Ring::CreateInPlace(ptr, need, opt);
    ASSERT_TRUE(ring);

    Ring::Writer w(ring, 1u);
    Ring::Reader r(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                    zeroring::DeliveryMode::kStrict,
                                                                    zeroring::ConsumePolicy::kSequential, 2u));
    ASSERT_TRUE(r.valid());

    // 1a. try_reserve(0) -> commit(0)
    auto res0 = w.try_reserve(0u);
    ASSERT_TRUE(res0);
    ASSERT_TRUE(res0.commit(0u, 1001u));

    // 1b. try_reserve(256) -> shrink-on-commit to 0 (must rewind arena tail back to 1 granule)
    const uint32_t free_before_shrink = ring.free_arena_bytes();
    auto res1 = w.try_reserve(256u);
    ASSERT_TRUE(res1);
    ASSERT_TRUE(res1.commit(0u, 1002u));
    ASSERT_GT(ring.free_arena_bytes(), free_before_shrink - 256u);

    // 1c. try_publish(nullptr, 0)
    ASSERT_TRUE(w.try_publish(nullptr, 0u, 1003u));

    for (uint32_t expected_meta : {1001u, 1002u, 1003u}) {
      Ring::TakeStatus st = Ring::TakeStatus::kEmpty;
      auto v = r.try_take(&st);
      ASSERT_TRUE(v);
      ASSERT_EQ(st, Ring::TakeStatus::kOk);
      ASSERT_EQ(v.size(), 0u);
      ASSERT_EQ(v.meta(), expected_meta);
      v.release();
    }
    ASSERT_EQ(ring.free_arena_bytes(), ring.arena_bytes());
  }

  // 2) ShmFramePool: commit(0) & try_publish(nullptr, 0)
  {
    using Pool = zeroring::ShmFramePool<uint32_t, 64>;
    zeroring::ShmFramePoolOptions opt{};
    opt.frame_bytes = 64u;
    opt.slot_count = 4u;
    opt.max_readers = 4u;
    const size_t need = Pool::RequiredBufferBytes(opt);
    std::vector<std::byte> backing(need + 128u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});
    auto pool = Pool::CreateInPlace(ptr, need, opt);
    ASSERT_TRUE(pool);

    Pool::Writer w(pool, 1u);
    Pool::Reader r(pool, zeroring::SubscribeStart::kOldestAvailable, zeroring::ConsumePolicy::kSequential, 2u);
    ASSERT_TRUE(r.valid());

    auto res = w.try_reserve();
    ASSERT_TRUE(res);
    ASSERT_TRUE(res.commit(0u, 2001u));
    ASSERT_TRUE(w.try_publish(nullptr, 0u, 2002u));

    for (uint32_t expected_meta : {2001u, 2002u}) {
      Pool::TakeStatus st = Pool::TakeStatus::kEmpty;
      auto v = r.try_take(&st);
      ASSERT_TRUE(v);
      ASSERT_EQ(st, Pool::TakeStatus::kOk);
      ASSERT_EQ(v.size(), 0u);
      ASSERT_EQ(v.meta(), expected_meta);
      v.release();
    }
  }
}

TEST(ShmRingTest, ActiveReservationCancelDiscardInterleavingAndDeadTableLockTakeover) {
  using Hook = zeroring::detail::WrapTestHook;

  // 1) ShmMpmcSlotRing: interleaved cancel() + RAII discard + kSequential/kLatest/Group + dead table_lock takeover.
  {
    using Ring = zeroring::ShmMpmcSlotRing<uint32_t, 64>;
    zeroring::ShmMpmcSlotOptions opt{};
    opt.payload_size = sizeof(uint32_t);
    opt.queue_depth = 8u;
    opt.max_tracked_consumers = 4u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    const size_t need = Ring::RequiredBufferBytes(opt);
    std::vector<std::byte> backing(need + 128u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});
    auto ring = Ring::CreateInPlace(ptr, need, opt);
    ASSERT_TRUE(ring);

    Ring::Writer w(ring, 1u);
    Ring::Reader r_seq(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                        zeroring::DeliveryMode::kStrict,
                                                                        zeroring::ConsumePolicy::kSequential, 10u));
    Ring::Reader r_lat(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                        zeroring::DeliveryMode::kBestEffort,
                                                                        zeroring::ConsumePolicy::kLatest, 11u));
    ASSERT_TRUE(r_seq.valid());
    ASSERT_TRUE(r_lat.valid());

    // Interleave: cancel -> publish(10) -> RAII discard -> publish(20) -> cancel -> publish(30)
    {
      auto c1 = w.try_reserve();
      ASSERT_TRUE(c1);
      c1.cancel();
    }
    uint32_t v10 = 10u;
    ASSERT_TRUE(w.try_publish(&v10, 10u));
    {
      auto c2 = w.try_reserve();
      ASSERT_TRUE(c2);
      // Let destructor discard c2.
    }
    uint32_t v20 = 20u;
    ASSERT_TRUE(w.try_publish(&v20, 20u));
    {
      auto c3 = w.try_reserve();
      ASSERT_TRUE(c3);
      c3.cancel();
    }
    uint32_t v30 = 30u;
    ASSERT_TRUE(w.try_publish(&v30, 30u));

    uint32_t out = 0u;
    for (uint32_t exp : {10u, 20u, 30u}) {
      ASSERT_TRUE(r_seq.try_take(&out));
      ASSERT_EQ(out, exp);
    }
    ASSERT_FALSE(r_seq.try_take(&out));

    // kLatest must land cleanly on 30 without getting stuck on discarded slots.
    ASSERT_TRUE(r_lat.try_take(&out));
    ASSERT_EQ(out, 30u);

    // Dead table_lock takeover: simulate peer owner_id=4242 dying while holding table_lock.
    Hook::poison_shm_mpmc_slot_table_lock(ring, 0x80000000u | 4242u);
    (void)ring.reclaim_stale_owners([](uint32_t oid) noexcept { return oid == 4242u; });
    // After takeover and unlock, a new tracked reader attaches cleanly.
    zeroring::ShmMpmcReaderOptions g_opt{};
    g_opt.group_id = 55u;
    g_opt.delivery = zeroring::DeliveryMode::kStrict;
    g_opt.owner_id = 12u;
    Ring::Reader r_after(ring, g_opt);
    ASSERT_TRUE(r_after.valid());
  }

  // 2) ShmMpmcVarRing: interleaved cancel() + RAII discard + dead table_lock takeover.
  {
    using Ring = zeroring::ShmMpmcVarRing<uint32_t, 64>;
    zeroring::ShmMpmcVarOptions opt{};
    opt.arena_bytes = 2048u;
    opt.max_payload_bytes = 128u;
    opt.queue_depth = 8u;
    opt.max_readers = 4u;
    opt.max_tracked_consumers = 4u;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    const size_t need = Ring::RequiredBufferBytes(opt);
    std::vector<std::byte> backing(need + 128u);
    void* ptr = reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(backing.data()) + 63u) & ~uintptr_t{63u});
    auto ring = Ring::CreateInPlace(ptr, need, opt);
    ASSERT_TRUE(ring);

    Ring::Writer w(ring, 1u);
    Ring::Reader r_seq(ring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable,
                                                                        zeroring::DeliveryMode::kStrict,
                                                                        zeroring::ConsumePolicy::kSequential, 20u));
    ASSERT_TRUE(r_seq.valid());

    for (uint32_t i = 1u; i <= 3u; ++i) {
      {
        auto c = w.try_reserve(64u);
        ASSERT_TRUE(c);
        if (i == 2u) c.cancel();
      }
      ASSERT_TRUE(w.try_publish(&i, sizeof(i), i * 100u));
    }

    for (uint32_t i = 1u; i <= 3u; ++i) {
      auto v = r_seq.try_take();
      ASSERT_TRUE(v);
      ASSERT_EQ(v.meta(), i * 100u);
      uint32_t val = 0u;
      std::memcpy(&val, v.bytes(), sizeof(val));
      ASSERT_EQ(val, i);
      v.release();
    }
    ASSERT_FALSE(r_seq.try_take());
    ASSERT_EQ(ring.free_arena_bytes(), ring.arena_bytes());

    // Dead table_lock takeover on ShmMpmcVarRing.
    Hook::poison_shm_mpmc_var_table_lock(ring, 0x80000000u | 5353u);
    (void)ring.reclaim_stale_owners([](uint32_t oid) noexcept { return oid == 5353u; });
    zeroring::ShmMpmcReaderOptions g_opt{};
    g_opt.group_id = 66u;
    g_opt.delivery = zeroring::DeliveryMode::kStrict;
    g_opt.owner_id = 21u;
    Ring::Reader r_after(ring, g_opt);
    ASSERT_TRUE(r_after.valid());
  }
}

}  // namespace

#include <fcntl.h>
#include <mqueue.h>
// clang-format off
#include <nuttx/config.h>
// clang-format on
#include <nuttx/clock.h>
#include <nuttx/irq.h>
#include <pthread.h>
#include <sched.h>
#include <semaphore.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <vector>

#include "zeroring/chunk_pool.h"
#include "zeroring/latest_buffer.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/pubsub_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/spsc_ring.h"

namespace {

// =============================================================================
// High-Resolution ARMv7-M SysTick Cycle Timer + NOP Calibration
// =============================================================================
uint32_t g_syst_reload = 120000u;
uint32_t g_cyc_freq = 12000000u;
uint32_t g_ticks_per_1000_insns = 400u;  // Calibrated at startup
volatile uint32_t g_sink = 0;

inline uint32_t NowCycles() noexcept {
  constexpr uintptr_t kSystCvr = 0xE000E018u;
  const uint32_t reload = g_syst_reload;
  while (true) {
    const uint32_t t1 = static_cast<uint32_t>(clock_systime_ticks());
    const uint32_t cvr = *reinterpret_cast<const volatile uint32_t*>(kSystCvr) & 0x00FFFFFFu;
    const uint32_t t2 = static_cast<uint32_t>(clock_systime_ticks());
    if (t1 == t2) {
      return t1 * reload + (reload - 1u - cvr);
    }
  }
}

void CalibrateTimer() {
  constexpr uintptr_t kSystRvr = 0xE000E014u;
  const uint32_t rvr = *reinterpret_cast<const volatile uint32_t*>(kSystRvr) & 0x00FFFFFFu;
  g_syst_reload = rvr + 1u;
  g_cyc_freq = g_syst_reload * static_cast<uint32_t>(TICK_PER_SEC);

  constexpr uint32_t kIters = 10000u;
  const uint32_t t0 = NowCycles();
  for (uint32_t i = 0; i < kIters; ++i) {
    __asm__ __volatile__(
        "nop\n nop\n nop\n nop\n nop\n nop\n nop\n nop\n"
        "nop\n nop\n nop\n nop\n nop\n nop\n nop\n nop\n" ::
            : "memory");
  }
  const uint32_t dt = NowCycles() - t0;
  // 16 NOPs + 2 loop instructions = 18 insns/iter -> 180,000 insns total
  g_ticks_per_1000_insns = (dt > 0u) ? static_cast<uint32_t>((static_cast<uint64_t>(dt) * 1000u) / 180000u) : 1000u;
  if (g_ticks_per_1000_insns == 0u) g_ticks_per_1000_insns = 1u;
  printf("# Calibration: reload=%u, tick_hz=%u, cyc_hz=%u, 180k_nop_ticks=%u, ticks_per_1k_insns=%u\n",
         static_cast<unsigned>(g_syst_reload), static_cast<unsigned>(TICK_PER_SEC), static_cast<unsigned>(g_cyc_freq),
         static_cast<unsigned>(dt), static_cast<unsigned>(g_ticks_per_1000_insns));
}

inline uint32_t TicksToInsns(uint32_t ticks) noexcept {
  return static_cast<uint32_t>((static_cast<uint64_t>(ticks) * 1000u + (g_ticks_per_1000_insns / 2u)) /
                               g_ticks_per_1000_insns);
}

inline uint32_t TicksToUsTenths(uint32_t ticks) noexcept {
  // Returns us * 10 at g_cyc_freq
  return static_cast<uint32_t>((static_cast<uint64_t>(ticks) * 10000000ULL) / g_cyc_freq);
}

// =============================================================================
// Payloads
// =============================================================================
struct Msg64 {
  uint32_t seq{};
  uint32_t send_cyc{};
  uint32_t prod_id{};
  uint32_t len{64};
  uint8_t body[48]{};
};
static_assert(sizeof(Msg64) == 64 && std::is_trivially_copyable_v<Msg64>);

struct Blob1K {
  uint32_t seq{};
  uint32_t send_cyc{};
  uint8_t body[1024 - 8]{};
};
static_assert(sizeof(Blob1K) == 1024 && std::is_trivially_copyable_v<Blob1K>);

// =============================================================================
// Locked Baselines on Single-Core NuttX
// =============================================================================
template <typename T, size_t Cap>
class IrqLockRing {
  static_assert((Cap & (Cap - 1)) == 0);

 public:
  bool try_push(const T& v, uint32_t* out_irq_ticks = nullptr) noexcept {
    const uint32_t t0 = out_irq_ticks ? NowCycles() : 0u;
    const irqstate_t flags = enter_critical_section();
    if (count_ == Cap) {
      leave_critical_section(flags);
      return false;
    }
    buf_[head_ & (Cap - 1)] = v;
    ++head_;
    ++count_;
    leave_critical_section(flags);
    if (out_irq_ticks) *out_irq_ticks = NowCycles() - t0;
    return true;
  }

  bool try_pop(T& out) noexcept {
    const irqstate_t flags = enter_critical_section();
    if (count_ == 0) {
      leave_critical_section(flags);
      return false;
    }
    out = buf_[tail_ & (Cap - 1)];
    ++tail_;
    --count_;
    leave_critical_section(flags);
    return true;
  }

 private:
  T buf_[Cap]{};
  uint32_t head_{0};
  uint32_t tail_{0};
  uint32_t count_{0};
};

template <typename T, size_t Cap>
class PthreadMutexRing {
  static_assert((Cap & (Cap - 1)) == 0);

 public:
  PthreadMutexRing() {
    pthread_mutex_init(&mu_, nullptr);
    sem_init(&sem_, 0, 0);
  }
  ~PthreadMutexRing() {
    sem_destroy(&sem_);
    pthread_mutex_destroy(&mu_);
  }

  bool try_push(const T& v, bool post_sem = false) noexcept {
    pthread_mutex_lock(&mu_);
    if (count_ == Cap) {
      pthread_mutex_unlock(&mu_);
      return false;
    }
    buf_[head_ & (Cap - 1)] = v;
    ++head_;
    ++count_;
    pthread_mutex_unlock(&mu_);
    if (post_sem) sem_post(&sem_);
    return true;
  }

  bool try_pop(T& out) noexcept {
    pthread_mutex_lock(&mu_);
    if (count_ == 0) {
      pthread_mutex_unlock(&mu_);
      return false;
    }
    out = buf_[tail_ & (Cap - 1)];
    ++tail_;
    --count_;
    pthread_mutex_unlock(&mu_);
    return true;
  }

  bool pop_blocking(T& out) noexcept {
    sem_wait(&sem_);
    return try_pop(out);
  }

 private:
  pthread_mutex_t mu_{};
  sem_t sem_{};
  T buf_[Cap]{};
  uint32_t head_{0};
  uint32_t tail_{0};
  uint32_t count_{0};
};

// =============================================================================
// Thread Spawn Helper (2 KiB stack fits 64 KB SRAM cleanly!)
// =============================================================================
pthread_t SpawnPthread(void* (*fn)(void*), void* arg, int prio) {
  pthread_attr_t attr;
  pthread_attr_init(&attr);
  pthread_attr_setstacksize(&attr, 2048);
  struct sched_param sp {};
  sp.sched_priority = prio;
  pthread_attr_setschedparam(&attr, &sp);
  pthread_t tid{};
  const int rc = pthread_create(&tid, &attr, fn, arg);
  pthread_attr_destroy(&attr);
  if (rc != 0) {
    printf("[ERROR] pthread_create failed rc=%d\n", rc);
  }
  return tid;
}

// =============================================================================
// Integer-Only Table Printers (CONFIG_LIBC_FLOATINGPOINT=n safe)
// =============================================================================
void PrintHeader(const char* title) {
  printf("\n### %s\n\n", title);
  printf("| Candidate | Insns/op | kops/s (@100MHz eq) | Mem (B) | Notes |\n");
  printf("| :--- | ---: | ---: | ---: | :--- |\n");
}

void PrintRow(const char* name, uint32_t total_ticks, uint32_t ops, size_t mem_bytes, const char* notes) {
  const uint32_t insns = TicksToInsns(static_cast<uint32_t>((static_cast<uint64_t>(total_ticks) + (ops / 2u)) / ops));
  // kops/s @ 100MHz eq (1.2 CPI) * 10 for 1 decimal place
  const uint32_t kops_x10 = (insns > 0u) ? static_cast<uint32_t>(1000000u / (insns * 12u / 10u)) : 0u;
  printf("| %s | %u | %u.%u | %u | %s |\n", name, static_cast<unsigned>(insns), static_cast<unsigned>(kops_x10 / 10u),
         static_cast<unsigned>(kops_x10 % 10u), static_cast<unsigned>(mem_bytes), notes);
}

// =============================================================================
// Suite N1A: Single-Core Pure Per-Op Cost (64B, 5k ops, 0 scheduler noise)
// =============================================================================
void RunSuiteN1A() {
  PrintHeader("Suite N1A: NuttX Single-Core Pure Per-Op Cost (64B, 5k push+pop)");
  constexpr uint32_t N = 5000u;
  Msg64 src{}, dst{};
  src.body[0] = 0x5Au;

  {
    auto r = std::make_unique<IrqLockRing<Msg64, 32>>();
    uint32_t sum = 0, irq_t = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      r->try_push(src, (i == 10u) ? &irq_t : nullptr);
      r->try_pop(dst);
      sum += dst.seq;
    }
    const uint32_t dt = NowCycles() - t0;
    g_sink += sum;
    char note[64];
    snprintf(note, sizeof(note), "LOCKED(irq_save), irq_off~%u insns", static_cast<unsigned>(TicksToInsns(irq_t)));
    PrintRow("IrqLockRing (enter_critical_section)", dt, N, sizeof(*r), note);
  }
  {
    auto r = std::make_unique<PthreadMutexRing<Msg64, 32>>();
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      r->try_push(src);
      r->try_pop(dst);
      sum += dst.seq;
    }
    PrintRow("PthreadMutexRing (NuttX pthread_mutex)", NowCycles() - t0, N, sizeof(*r), "LOCKED(pthread_mutex)");
    g_sink += sum;
  }
  {
    // Respect CONFIG_MQ_MAXMSGSIZE (32B on default lm3s6965-ek; passing > max triggers a NuttX VFS bug).
    constexpr size_t kMqBytes = (sizeof(Msg64) <= CONFIG_MQ_MAXMSGSIZE) ? sizeof(Msg64) : CONFIG_MQ_MAXMSGSIZE;
    struct mq_attr attr {};
    attr.mq_maxmsg = 16;
    attr.mq_msgsize = static_cast<long>(kMqBytes);
    mq_unlink("/zr_b1");
    mqd_t mq = mq_open("/zr_b1", O_RDWR | O_CREAT | O_NONBLOCK, 0666, &attr);
    if (mq != reinterpret_cast<mqd_t>(-1)) {
      uint32_t sum = 0;
      const uint32_t t0 = NowCycles();
      for (uint32_t i = 0; i < N; ++i) {
        src.seq = i;
        mq_send(mq, reinterpret_cast<const char*>(&src), kMqBytes, 0);
        mq_receive(mq, reinterpret_cast<char*>(&dst), kMqBytes, nullptr);
        sum += dst.seq;
      }
      char note[64];
      snprintf(note, sizeof(note), "LOCKED(kernel mqueue, %uB)", static_cast<unsigned>(kMqBytes));
      PrintRow("NuttX POSIX mqueue (O_NONBLOCK)", NowCycles() - t0, N, 16 * kMqBytes, note);
      g_sink += sum;
      mq_close(mq);
      mq_unlink("/zr_b1");
    }
  }
  {
    zeroring::SpscOptions opt;
    opt.capacity = 32;
    opt.enable_notify = false;
    auto r = zeroring::SpscRing<Msg64>::Create(opt);
    const size_t mem = sizeof(*r) + zeroring::SpscRing<Msg64>::RequiredBufferBytes(opt);
    zeroring::SpscRing<Msg64>::Producer p(r);
    zeroring::SpscRing<Msg64>::Consumer c(r);
    uint32_t sum = 0;
    {
      const uint32_t t0 = NowCycles();
      for (uint32_t i = 0; i < N; ++i) {
        src.seq = i;
        p.try_push(src);
        c.try_pop(dst);
        sum += dst.seq;
      }
      PrintRow("SpscRing (1-by-1 try_pop, notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, 0 irq_off");
    }
    opt.enable_notify = true;
    auto r_on = zeroring::SpscRing<Msg64>::Create(opt);
    zeroring::SpscRing<Msg64>::Producer p_on(r_on);
    zeroring::SpscRing<Msg64>::Consumer c_on(r_on);
    {
      const uint32_t t0 = NowCycles();
      for (uint32_t i = 0; i < N; ++i) {
        src.seq = i;
        p_on.try_push(src);
        c_on.try_pop(dst);
        sum += dst.seq;
      }
      PrintRow("SpscRing (1-by-1 try_pop, notify=ON)", NowCycles() - t0, N, mem, "LOCK-FREE + DMB seq_cst");
    }
    g_sink += sum;
  }
  {
    zeroring::ShardedMpscOptions opt;
    opt.shard_capacity = 16;
    opt.num_shards = 3;
    opt.enable_notify = false;
    using Ring = zeroring::ShardedMpscRing<Msg64, 3>;
    auto r = Ring::Create(opt);
    const size_t mem = sizeof(*r) + Ring::RequiredBufferBytes(opt);
    Ring::Producer p(r);
    Ring::Consumer c(r);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      p.try_push(src);
      if (auto b = c.try_read()) {
        while (auto ch = b.next()) sum += ch.data[0].seq;
      }
    }
    PrintRow("ShardedMpscRing<3> (notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, 3 SPSC shards");
    g_sink += sum;
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 4096;
    opt.enable_notify = false;
    auto r = zeroring::MpscRing<Msg64>::Create(opt);
    const size_t mem = sizeof(*r) + zeroring::MpscRing<Msg64>::RequiredBufferBytes(opt);
    zeroring::MpscRing<Msg64>::Producer p(r);
    zeroring::MpscRing<Msg64>::Consumer c(r);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      p.try_push(src);
      if (auto b = c.try_read()) {
        while (auto ch = b.next()) sum += ch.data[0].seq;
      }
    }
    PrintRow("MpscRing (word-zero, notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, 32-bit zero");
    g_sink += sum;
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 4096;
    opt.enable_notify = false;
    auto r = zeroring::MpmcRing<Msg64>::Create(opt);
    const size_t mem = sizeof(*r) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt);
    zeroring::MpmcRing<Msg64>::Producer p(r);
    zeroring::MpmcRing<Msg64>::Consumer c(r);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      p.try_push(src);
      if (auto b = c.try_read()) {
        while (auto ch = b.next()) sum += ch.data[0].seq;
      }
    }
    PrintRow("MpmcRing (word-zero, notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, HazardPin");
    g_sink += sum;
  }
  {
    zeroring::PubSubOptions opt;
    opt.capacity_bytes = 4096;
    opt.enable_notify = false;
    using RDrop = zeroring::PubSubRing<Msg64>;
    auto r = RDrop::Create(opt);
    const size_t mem = sizeof(*r) + RDrop::RequiredBufferBytes(opt);
    RDrop::Subscriber s(r, zeroring::SubscribeStart::kOldestAvailable);
    RDrop::Publisher p(r);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      p.publish(src);
      if (s.try_read(&dst, 1)) sum += dst.seq;
    }
    PrintRow("PubSubRing<kDropOldest> (1 sub)", NowCycles() - t0, N, mem, "WAIT-FREE pub, Seqlock");
    g_sink += sum;
  }
  {
    auto lb = zeroring::LatestBuffer<Msg64, 3>::Create();
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      lb->write(src);
      if (auto g = lb->read_latest()) sum += g->seq;
    }
    PrintRow("LatestBuffer<Msg64,3>", NowCycles() - t0, N, sizeof(*lb), "WAIT-FREE 1W, 0-copy");
    g_sink += sum;
  }
}

// =============================================================================
// Suite N1B: 1 KiB Payload — Cost vs IRQ-Off Latency Window (1k ops)
// =============================================================================
void RunSuiteN1B() {
  PrintHeader("Suite N1B: NuttX 1 KiB Payload — Cost vs IRQ-Off Window (1k ops)");
  constexpr uint32_t N = 1000u;
  auto src = std::make_unique<Blob1K>();
  auto dst = std::make_unique<Blob1K>();
  src->body[0] = 0xAAu;

  {
    auto r = std::make_unique<IrqLockRing<Blob1K, 4>>();
    uint32_t sum = 0, irq_t = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src->seq = i;
      r->try_push(*src, (i == 5u) ? &irq_t : nullptr);
      r->try_pop(*dst);
      sum += dst->seq + dst->body[0];
    }
    char note[64];
    snprintf(note, sizeof(note), "IRQ MASKED ~%u insns!", static_cast<unsigned>(TicksToInsns(irq_t)));
    PrintRow("IrqLockRing<Blob1K>", NowCycles() - t0, N, sizeof(*r), note);
    g_sink += sum;
  }
  {
    auto r = std::make_unique<PthreadMutexRing<Blob1K, 4>>();
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src->seq = i;
      r->try_push(*src);
      r->try_pop(*dst);
      sum += dst->seq + dst->body[0];
    }
    PrintRow("PthreadMutexRing<Blob1K>", NowCycles() - t0, N, sizeof(*r), "0 irq_off, 2x1KiB copy");
    g_sink += sum;
  }
  {
    zeroring::SpscOptions opt;
    opt.capacity = 4;
    opt.enable_notify = false;
    auto r = zeroring::SpscRing<Blob1K>::Create(opt);
    zeroring::SpscRing<Blob1K>::Producer p(r);
    zeroring::SpscRing<Blob1K>::Consumer c(r);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src->seq = i;
      p.try_push(*src);
      if (auto b = c.try_read()) {
        while (auto ch = b.next()) sum += ch.data[0].seq + ch.data[0].body[0];
      }
    }
    PrintRow("SpscRing<Blob1K> (0-copy read)", NowCycles() - t0, N,
             sizeof(*r) + zeroring::SpscRing<Blob1K>::RequiredBufferBytes(opt), "0 irq_off, 1x copy");
    g_sink += sum;
  }
  {
    auto lb = zeroring::LatestBuffer<Blob1K, 3>::Create();
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src->seq = i;
      lb->write(*src);
      if (auto g = lb->read_latest()) sum += g->seq + g->body[0];
    }
    PrintRow("LatestBuffer<Blob1K,3>", NowCycles() - t0, N, sizeof(*lb), "0 irq_off, 1x copy");
    g_sink += sum;
  }
  {
    zeroring::PubSubOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    using RDrop = zeroring::PubSubRing<Blob1K>;
    auto r = RDrop::Create(opt);
    RDrop::Subscriber s(r, zeroring::SubscribeStart::kOldestAvailable);
    RDrop::Publisher p(r);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src->seq = i;
      p.publish(*src);
      if (s.try_read(dst.get(), 1)) sum += dst->seq + dst->body[0];
    }
    PrintRow("PubSubRing<Blob1K,kDropOldest>", NowCycles() - t0, N, sizeof(*r) + RDrop::RequiredBufferBytes(opt),
             "0 irq_off, 32-bit word copy");
    g_sink += sum;
  }
}

// =============================================================================
// Suite N2A: Single-Core 1P1C 2-Thread Pipeline (64B, 4k msgs, equal prio)
// =============================================================================
template <typename RingT, typename OptionsT>
void Run1P1CThreadedZeroring(const char* name, const OptionsT& opt, uint32_t total, const char* note) {
  auto ring = RingT::Create(opt);
  const size_t mem = sizeof(*ring) + RingT::RequiredBufferBytes(opt);
  struct Ctx {
    std::shared_ptr<RingT> r;
    uint32_t n;
    uint32_t sum{0};
  } ctx{ring, total, 0};

  auto pfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    typename RingT::Producer p(c->r);
    Msg64 m{};
    for (uint32_t i = 0; i < c->n; ++i) {
      m.seq = i;
      while (!p.try_push(m)) sched_yield();
    }
    return nullptr;
  };
  auto cfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    typename RingT::Consumer cons(c->r);
    uint32_t got = 0, sum = 0;
    while (got < c->n) {
      if (auto b = cons.try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) sum += ch.data[i].seq;
          got += static_cast<uint32_t>(ch.size);
        }
      } else {
        sched_yield();
      }
    }
    c->sum = sum;
    return nullptr;
  };

  const uint32_t t0 = NowCycles();
  pthread_t pt = SpawnPthread(pfn, &ctx, 100);
  pthread_t ct = SpawnPthread(cfn, &ctx, 100);
  pthread_join(pt, nullptr);
  pthread_join(ct, nullptr);
  PrintRow(name, NowCycles() - t0, total, mem, note);
  g_sink += ctx.sum;
}

template <typename LockedRingT>
void Run1P1CThreadedLocked(const char* name, uint32_t total, const char* note) {
  auto ring = std::make_unique<LockedRingT>();
  struct Ctx {
    LockedRingT* r;
    uint32_t n;
    uint32_t sum{0};
  } ctx{ring.get(), total, 0};
  auto pfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    Msg64 m{};
    for (uint32_t i = 0; i < c->n; ++i) {
      m.seq = i;
      while (!c->r->try_push(m)) sched_yield();
    }
    return nullptr;
  };
  auto cfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    Msg64 m{};
    uint32_t got = 0, sum = 0;
    while (got < c->n) {
      if (c->r->try_pop(m)) {
        sum += m.seq;
        ++got;
      } else
        sched_yield();
    }
    c->sum = sum;
    return nullptr;
  };
  const uint32_t t0 = NowCycles();
  pthread_t pt = SpawnPthread(pfn, &ctx, 100);
  pthread_t ct = SpawnPthread(cfn, &ctx, 100);
  pthread_join(pt, nullptr);
  pthread_join(ct, nullptr);
  PrintRow(name, NowCycles() - t0, total, sizeof(*ring), note);
  g_sink += ctx.sum;
}

void RunSuiteN2A() {
  PrintHeader("Suite N2A: NuttX Single-Core 1P1C 2-Thread Pipeline (64B, 4k msgs)");
  constexpr uint32_t N = 4000u;
  Run1P1CThreadedLocked<IrqLockRing<Msg64, 32>>("IrqLockRing (32 slots)", N, "LOCKED(irq_save)");
  Run1P1CThreadedLocked<PthreadMutexRing<Msg64, 32>>("PthreadMutexRing (32 slots)", N, "LOCKED(pthread_mutex)");
  {
    zeroring::SpscOptions opt;
    opt.capacity = 32;
    opt.enable_notify = false;
    Run1P1CThreadedZeroring<zeroring::SpscRing<Msg64>>("SpscRing (notify=OFF)", opt, N, "LOCK-FREE, batch read");
    opt.enable_notify = true;
    Run1P1CThreadedZeroring<zeroring::SpscRing<Msg64>>("SpscRing (notify=ON)", opt, N, "LOCK-FREE + DMB seq_cst");
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 4096;
    opt.enable_notify = false;
    Run1P1CThreadedZeroring<zeroring::MpscRing<Msg64>>("MpscRing (notify=OFF)", opt, N, "LOCK-FREE, word-zero");
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 4096;
    opt.enable_notify = false;
    Run1P1CThreadedZeroring<zeroring::MpmcRing<Msg64>>("MpmcRing (notify=OFF)", opt, N, "LOCK-FREE, HazardPin");
  }
}

// =============================================================================
// Suite N2B: Preemptive Blocking Wakeup Latency (Cons Prio=120 > Prod Prio=100)
// =============================================================================
void PrintWakeHeader() {
  printf("\n### Suite N2B: NuttX Preemptive Blocking Wakeup (300 wakeups, Cons Prio=120 > Prod Prio=100)\n\n");
  printf("| Candidate | P50 Insns | P99 Insns | P50 (us @sysclk) | P99 (us @sysclk) | Notes |\n");
  printf("| :--- | ---: | ---: | ---: | ---: | :--- |\n");
}

void PrintWakeRow(const char* name, std::vector<uint32_t>& ticks, const char* note) {
  std::sort(ticks.begin(), ticks.end());
  const uint32_t p50 = ticks[ticks.size() / 2];
  const uint32_t p99 = ticks[(ticks.size() * 99) / 100];
  const uint32_t p50_u10 = TicksToUsTenths(p50);
  const uint32_t p99_u10 = TicksToUsTenths(p99);
  printf("| %s | %u | %u | %u.%u | %u.%u | %s |\n", name, static_cast<unsigned>(TicksToInsns(p50)),
         static_cast<unsigned>(TicksToInsns(p99)), static_cast<unsigned>(p50_u10 / 10u),
         static_cast<unsigned>(p50_u10 % 10u), static_cast<unsigned>(p99_u10 / 10u),
         static_cast<unsigned>(p99_u10 % 10u), note);
}

template <typename RingT, typename OptionsT>
void RunPreemptWakeZeroring(const char* name, OptionsT opt, uint32_t count, const char* note) {
  opt.enable_notify = true;
  opt.wait_strategy = zeroring::WaitStrategy::kPark;
  opt.spin_limit = 0;
  auto ring = RingT::Create(opt);
  struct Ctx {
    std::shared_ptr<RingT> r;
    uint32_t n;
    std::vector<uint32_t> lat;
  } ctx{ring, count, {}};
  ctx.lat.reserve(count);

  auto cfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    typename RingT::Consumer cons(c->r);
    uint32_t got = 0;
    while (got < c->n) {
      if (auto b = cons.read_for(std::chrono::milliseconds(500))) {
        const uint32_t t1 = NowCycles();
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) {
            c->lat.push_back(t1 - ch.data[i].send_cyc);
            ++got;
          }
        }
      }
    }
    return nullptr;
  };
  auto pfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    typename RingT::Producer p(c->r);
    Msg64 m{};
    for (uint32_t i = 0; i < c->n; ++i) {
      m.seq = i;
      m.send_cyc = NowCycles();
      while (!p.try_push(m)) sched_yield();
    }
    return nullptr;
  };

  pthread_t ct = SpawnPthread(cfn, &ctx, 120);
  pthread_t pt = SpawnPthread(pfn, &ctx, 100);
  pthread_join(pt, nullptr);
  pthread_join(ct, nullptr);
  PrintWakeRow(name, ctx.lat, note);
}

void RunSuiteN2B() {
  PrintWakeHeader();
  constexpr uint32_t N = 300u;

  // 1. PthreadMutex + sem_t baseline
  {
    auto r = std::make_unique<PthreadMutexRing<Msg64, 16>>();
    struct Ctx {
      PthreadMutexRing<Msg64, 16>* r;
      uint32_t n;
      std::vector<uint32_t> lat;
    } ctx{r.get(), N, {}};
    ctx.lat.reserve(N);
    auto cfn = [](void* a) -> void* {
      auto* c = static_cast<Ctx*>(a);
      Msg64 m{};
      for (uint32_t i = 0; i < c->n; ++i) {
        c->r->pop_blocking(m);
        c->lat.push_back(NowCycles() - m.send_cyc);
      }
      return nullptr;
    };
    auto pfn = [](void* a) -> void* {
      auto* c = static_cast<Ctx*>(a);
      Msg64 m{};
      for (uint32_t i = 0; i < c->n; ++i) {
        m.seq = i;
        m.send_cyc = NowCycles();
        c->r->try_push(m, true);
      }
      return nullptr;
    };
    pthread_t ct = SpawnPthread(cfn, &ctx, 120);
    pthread_t pt = SpawnPthread(pfn, &ctx, 100);
    pthread_join(pt, nullptr);
    pthread_join(ct, nullptr);
    PrintWakeRow("PthreadMutexRing + sem_t", ctx.lat, "native NuttX sem_post");
  }

  // 2. NuttX POSIX mqueue (blocking)
  {
    constexpr size_t kMqBytes = (sizeof(Msg64) <= CONFIG_MQ_MAXMSGSIZE) ? sizeof(Msg64) : CONFIG_MQ_MAXMSGSIZE;
    struct mq_attr attr {};
    attr.mq_maxmsg = 8;
    attr.mq_msgsize = static_cast<long>(kMqBytes);
    mq_unlink("/zr_bw");
    mqd_t mq = mq_open("/zr_bw", O_RDWR | O_CREAT, 0666, &attr);
    if (mq != reinterpret_cast<mqd_t>(-1)) {
      struct Ctx {
        mqd_t mq;
        uint32_t n;
        size_t sz;
        std::vector<uint32_t> lat;
      } ctx{mq, N, kMqBytes, {}};
      ctx.lat.reserve(N);
      auto cfn = [](void* a) -> void* {
        auto* c = static_cast<Ctx*>(a);
        Msg64 m{};
        for (uint32_t i = 0; i < c->n; ++i) {
          mq_receive(c->mq, reinterpret_cast<char*>(&m), c->sz, nullptr);
          c->lat.push_back(NowCycles() - m.send_cyc);
        }
        return nullptr;
      };
      auto pfn = [](void* a) -> void* {
        auto* c = static_cast<Ctx*>(a);
        Msg64 m{};
        for (uint32_t i = 0; i < c->n; ++i) {
          m.seq = i;
          m.send_cyc = NowCycles();
          mq_send(c->mq, reinterpret_cast<const char*>(&m), c->sz, 0);
        }
        return nullptr;
      };
      pthread_t ct = SpawnPthread(cfn, &ctx, 120);
      pthread_t pt = SpawnPthread(pfn, &ctx, 100);
      pthread_join(pt, nullptr);
      pthread_join(ct, nullptr);
      char note[64];
      snprintf(note, sizeof(note), "native kernel mqueue (%uB)", static_cast<unsigned>(kMqBytes));
      PrintWakeRow("NuttX POSIX mqueue (blocking)", ctx.lat, note);
      mq_close(mq);
      mq_unlink("/zr_bw");
    }
  }

  // 3. zeroring Eventcount on NuttX
  {
    zeroring::SpscOptions opt;
    opt.capacity = 16;
    RunPreemptWakeZeroring<zeroring::SpscRing<Msg64>>("SpscRing (Eventcount)", opt, N, "NuttX Eventcount");
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 2048;
    RunPreemptWakeZeroring<zeroring::MpscRing<Msg64>>("MpscRing (Eventcount)", opt, N, "NuttX Eventcount");
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    RunPreemptWakeZeroring<zeroring::MpmcRing<Msg64>>("MpmcRing (Eventcount)", opt, N, "NuttX Eventcount");
  }
}

// =============================================================================
// Suite N3: Single-Core MPSC 3P1C (64B, 3k msgs) & MPMC 2P2C (64B, 2k msgs)
// =============================================================================
template <typename RingT, typename OptionsT>
void RunMpsc3P1C(const char* name, const OptionsT& opt, uint32_t per_prod, const char* note) {
  auto ring = RingT::Create(opt);
  const size_t mem = sizeof(*ring) + RingT::RequiredBufferBytes(opt);
  struct Ctx {
    std::shared_ptr<RingT> r;
    uint32_t per_p;
    uint32_t total;
    uint32_t sum{0};
  } ctx{ring, per_prod, 3 * per_prod, 0};

  auto pfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    typename RingT::Producer p(c->r);
    Msg64 m{};
    for (uint32_t i = 0; i < c->per_p; ++i) {
      m.seq = i;
      while (!p.try_push(m)) sched_yield();
    }
    return nullptr;
  };
  auto cfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    typename RingT::Consumer cons(c->r);
    uint32_t got = 0, sum = 0;
    while (got < c->total) {
      if (auto b = cons.try_read()) {
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) sum += ch.data[i].seq;
          got += static_cast<uint32_t>(ch.size);
        }
      } else {
        sched_yield();
      }
    }
    c->sum = sum;
    return nullptr;
  };
  const uint32_t t0 = NowCycles();
  pthread_t t[4] = {SpawnPthread(pfn, &ctx, 100), SpawnPthread(pfn, &ctx, 100), SpawnPthread(pfn, &ctx, 100),
                    SpawnPthread(cfn, &ctx, 100)};
  for (int i = 0; i < 4; ++i) pthread_join(t[i], nullptr);
  PrintRow(name, NowCycles() - t0, 3 * per_prod, mem, note);
  g_sink += ctx.sum;
}

template <typename LockedRingT>
void RunMpsc3P1CLocked(const char* name, uint32_t per_prod, const char* note) {
  auto ring = std::make_unique<LockedRingT>();
  struct Ctx {
    LockedRingT* r;
    uint32_t per_p;
    uint32_t total;
    uint32_t sum{0};
  } ctx{ring.get(), per_prod, 3 * per_prod, 0};
  auto pfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    Msg64 m{};
    for (uint32_t i = 0; i < c->per_p; ++i) {
      m.seq = i;
      while (!c->r->try_push(m)) sched_yield();
    }
    return nullptr;
  };
  auto cfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    Msg64 m{};
    uint32_t got = 0, sum = 0;
    while (got < c->total) {
      if (c->r->try_pop(m)) {
        sum += m.seq;
        ++got;
      } else
        sched_yield();
    }
    c->sum = sum;
    return nullptr;
  };
  const uint32_t t0 = NowCycles();
  pthread_t t[4] = {SpawnPthread(pfn, &ctx, 100), SpawnPthread(pfn, &ctx, 100), SpawnPthread(pfn, &ctx, 100),
                    SpawnPthread(cfn, &ctx, 100)};
  for (int i = 0; i < 4; ++i) pthread_join(t[i], nullptr);
  PrintRow(name, NowCycles() - t0, 3 * per_prod, sizeof(*ring), note);
  g_sink += ctx.sum;
}

template <typename RingT, typename OptionsT>
void RunMpmc2P2C(const char* name, const OptionsT& opt, uint32_t per_prod, const char* note) {
  auto ring = RingT::Create(opt);
  const size_t mem = sizeof(*ring) + RingT::RequiredBufferBytes(opt);
  std::atomic<uint32_t> consumed{0};
  struct Ctx {
    std::shared_ptr<RingT> r;
    uint32_t per_p;
    uint32_t total;
    std::atomic<uint32_t>* cons;
  } ctx{ring, per_prod, 2 * per_prod, &consumed};

  auto pfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    typename RingT::Producer p(c->r);
    Msg64 m{};
    for (uint32_t i = 0; i < c->per_p; ++i) {
      m.seq = i;
      while (!p.try_push(m)) sched_yield();
    }
    return nullptr;
  };
  auto cfn = [](void* a) -> void* {
    auto* c = static_cast<Ctx*>(a);
    typename RingT::Consumer cons(c->r);
    uint32_t sum = 0;
    while (c->cons->load(std::memory_order_relaxed) < c->total) {
      if (auto b = cons.try_read()) {
        uint32_t cnt = 0;
        while (auto ch = b.next()) {
          for (size_t i = 0; i < ch.size; ++i) sum += ch.data[i].seq;
          cnt += static_cast<uint32_t>(ch.size);
        }
        c->cons->fetch_add(cnt, std::memory_order_relaxed);
      } else {
        sched_yield();
      }
    }
    g_sink += sum;
    return nullptr;
  };
  const uint32_t t0 = NowCycles();
  pthread_t t[4] = {SpawnPthread(pfn, &ctx, 100), SpawnPthread(pfn, &ctx, 100), SpawnPthread(cfn, &ctx, 100),
                    SpawnPthread(cfn, &ctx, 100)};
  for (int i = 0; i < 4; ++i) pthread_join(t[i], nullptr);
  PrintRow(name, NowCycles() - t0, 2 * per_prod, mem, note);
}

void RunSuiteN3() {
  PrintHeader("Suite N3: NuttX Single-Core MPSC 3P1C (3k msgs) & MPMC 2P2C (2k msgs)");
  RunMpsc3P1CLocked<IrqLockRing<Msg64, 64>>("3P1C IrqLockRing (64 slots)", 1000u, "LOCKED(irq_save)");
  RunMpsc3P1CLocked<PthreadMutexRing<Msg64, 64>>("3P1C PthreadMutexRing (64 slots)", 1000u, "LOCKED(pthread_mutex)");
  {
    zeroring::ShardedMpscOptions opt;
    opt.shard_capacity = 32;
    opt.num_shards = 3;
    opt.enable_notify = false;
    RunMpsc3P1C<zeroring::ShardedMpscRing<Msg64, 3>>("3P1C ShardedMpscRing<3> (3x32)", opt, 1000u,
                                                     "LOCK-FREE, per-prod FIFO");
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    RunMpsc3P1C<zeroring::MpscRing<Msg64>>("3P1C MpscRing (8KiB)", opt, 1000u, "LOCK-FREE, word-zero");
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    RunMpsc3P1C<zeroring::MpmcRing<Msg64>>("3P1C MpmcRing (8KiB)", opt, 1000u, "LOCK-FREE, word-zero");
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    RunMpmc2P2C<zeroring::MpmcRing<Msg64>>("2P2C MpmcRing (8KiB)", opt, 1000u, "LOCK-FREE, word-zero");
  }
}

// =============================================================================
// Suite N4: NuttX Eventcount & MonotonicNow Sanity Checks
//   1) Timed wait_for timeout accuracy (kPark + notify=ON -> sem_clockwait)
//   2) Timed wait_for timeout accuracy (kSpinThenPark + notify=OFF -> MonotonicNow)
//   3) Multi-waiter broadcast (3 high-prio subscribers woken by 1 low-prio producer)
// =============================================================================
void RunNuttXSyncSanity() {
  printf("\n### Suite N4: NuttX Sync & Timeout Correctness Verification\n\n");
  bool all_ok = true;

  // 1) kPark + notify=ON timeout accuracy (~30ms => >=20ms, <=150ms)
  {
    zeroring::SpscOptions opt;
    opt.capacity = 8;
    opt.enable_notify = true;
    opt.wait_strategy = zeroring::WaitStrategy::kPark;
    opt.spin_limit = 0;
    auto r = zeroring::SpscRing<Msg64>::Create(opt);
    zeroring::SpscRing<Msg64>::Consumer c(r);
    const uint32_t t0 = static_cast<uint32_t>(clock_systime_ticks());
    auto b = c.read_for(std::chrono::milliseconds(30));
    const uint32_t dt_ms = (static_cast<uint32_t>(clock_systime_ticks()) - t0) * (1000u / TICK_PER_SEC);
    const bool ok = (!b) && (dt_ms >= 20u) && (dt_ms <= 200u);
    printf("- [N4.1] kPark + sem_clockwait 30ms timeout: empty=%d elapsed=%ums -> %s\n", (!b ? 1 : 0),
           static_cast<unsigned>(dt_ms), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // 2) kSpinThenPark + notify=OFF timeout accuracy (exercises MonotonicNow)
  {
    zeroring::SpscOptions opt;
    opt.capacity = 8;
    opt.enable_notify = false;
    opt.wait_strategy = zeroring::WaitStrategy::kSpinThenPark;
    opt.spin_limit = 16;
    opt.park_duration = std::chrono::milliseconds(10);
    auto r = zeroring::SpscRing<Msg64>::Create(opt);
    zeroring::SpscRing<Msg64>::Consumer c(r);
    const uint32_t t0 = static_cast<uint32_t>(clock_systime_ticks());
    auto b = c.read_for(std::chrono::milliseconds(30));
    const uint32_t dt_ms = (static_cast<uint32_t>(clock_systime_ticks()) - t0) * (1000u / TICK_PER_SEC);
    const bool ok = (!b) && (dt_ms >= 20u) && (dt_ms <= 200u);
    printf("- [N4.2] kSpinThenPark + notify=OFF (MonotonicNow) 30ms timeout: empty=%d elapsed=%ums -> %s\n",
           (!b ? 1 : 0), static_cast<unsigned>(dt_ms), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // 3) Multi-waiter broadcast: 3 high-prio subscribers blocked on 1 MpmcRing
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    opt.enable_notify = true;
    opt.wait_strategy = zeroring::WaitStrategy::kPark;
    opt.spin_limit = 0;
    auto r = zeroring::MpmcRing<Msg64>::Create(opt);
    constexpr uint32_t kMsgs = 20u;
    struct SubCtx {
      std::shared_ptr<zeroring::MpmcRing<Msg64>> ring;
      uint32_t expected;
      uint32_t got{0};
      uint32_t sum{0};
    };
    SubCtx sctx[3]{{r, kMsgs}, {r, kMsgs}, {r, kMsgs}};
    auto sfn = [](void* a) -> void* {
      auto* c = static_cast<SubCtx*>(a);
      zeroring::MpmcRing<Msg64>::Subscriber sub(c->ring, zeroring::SubscribeStart::kOldestAvailable);
      while (c->got < c->expected) {
        if (auto b = sub.read_for(std::chrono::milliseconds(300))) {
          while (auto ch = b.next()) {
            for (size_t i = 0; i < ch.size; ++i) {
              c->sum += ch.data[i].seq;
              ++c->got;
            }
          }
        } else {
          break;
        }
      }
      return nullptr;
    };
    struct ProdCtx {
      std::shared_ptr<zeroring::MpmcRing<Msg64>> ring;
      uint32_t count;
    } pctx{r, kMsgs};
    auto pfn = [](void* a) -> void* {
      auto* c = static_cast<ProdCtx*>(a);
      zeroring::MpmcRing<Msg64>::Producer p(c->ring);
      Msg64 m{};
      for (uint32_t i = 0; i < c->count; ++i) {
        m.seq = i;
        while (!p.try_push(m)) sched_yield();
      }
      return nullptr;
    };
    pthread_t st[3] = {SpawnPthread(sfn, &sctx[0], 120), SpawnPthread(sfn, &sctx[1], 120),
                       SpawnPthread(sfn, &sctx[2], 120)};
    pthread_t pt = SpawnPthread(pfn, &pctx, 100);
    pthread_join(pt, nullptr);
    for (int i = 0; i < 3; ++i) pthread_join(st[i], nullptr);
    const uint32_t expected_sum = (kMsgs * (kMsgs - 1u)) / 2u;
    const bool ok = (sctx[0].got == kMsgs && sctx[1].got == kMsgs && sctx[2].got == kMsgs &&
                     sctx[0].sum == expected_sum && sctx[1].sum == expected_sum && sctx[2].sum == expected_sum);
    printf("- [N4.3] Multi-waiter notify_all (3 subs x %u msgs): got=[%u,%u,%u] -> %s\n", static_cast<unsigned>(kMsgs),
           static_cast<unsigned>(sctx[0].got), static_cast<unsigned>(sctx[1].got), static_cast<unsigned>(sctx[2].got),
           ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  printf("- Suite N4 Result: %s\n", all_ok ? "ALL_PASS" : "FAILED");
}

}  // namespace

extern "C" int main(int argc, char* argv[]) {
  (void)argc;
  (void)argv;
  printf("\n# zeroring v0.1.0 Single-Core RTOS Benchmark (Apache NuttX / Cortex-M3 lm3s6965-ek)\n");
  printf(
      "# ZERORING_SINGLE_CORE=%d, ZERORING_USE_PTHREAD=%d, ZERORING_USE_NUTTX_SEM=%d, kCacheLineSize=%u, "
      "ZERORING_HAS_EXCEPTIONS=%d\n",
      ZERORING_SINGLE_CORE, ZERORING_USE_PTHREAD, ZERORING_USE_NUTTX_SEM,
      static_cast<unsigned>(zeroring::kCacheLineSize), ZERORING_HAS_EXCEPTIONS);

  CalibrateTimer();
  RunSuiteN1A();
  RunSuiteN1B();
  RunSuiteN2A();
  RunSuiteN2B();
  RunSuiteN3();
  RunNuttXSyncSanity();

  printf("\n=== ZERORING_NUTTX_BENCH_DONE (sink=%u) ===\n", static_cast<unsigned>(g_sink));
  return 0;
}

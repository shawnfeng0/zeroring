#include <pthread.h>
#include <zephyr/kernel.h>
#include <zephyr/sys/printk.h>

#include <algorithm>
#include <array>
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
// Timing & Calibration Helpers (Deterministic QEMU icount + Zephyr SysTick)
// =============================================================================
uint32_t g_cyc_freq = 25000000u;
double g_ticks_per_insn = 0.8;  // Calibrated at startup
volatile uint32_t g_sink = 0;

inline uint32_t NowCycles() noexcept { return k_cycle_get_32(); }

void CalibrateTimer() {
  g_cyc_freq = sys_clock_hw_cycles_per_sec();
  constexpr uint32_t kIters = 10000u;
  // Each loop body has 16 NOPs + 2 loop instructions (subs + bne) = 18 ARMv7-M insns.
  const uint32_t t0 = NowCycles();
  for (uint32_t i = 0; i < kIters; ++i) {
    __asm__ __volatile__(
        "nop\n nop\n nop\n nop\n nop\n nop\n nop\n nop\n"
        "nop\n nop\n nop\n nop\n nop\n nop\n nop\n nop\n" ::
            : "memory");
  }
  const uint32_t dt = NowCycles() - t0;
  const double total_insns = static_cast<double>(kIters) * 18.0;
  g_ticks_per_insn = (dt > 0u) ? (static_cast<double>(dt) / total_insns) : 1.0;
  printf("# Calibration: hw_cycles_per_sec=%u, 180k_nop_ticks=%u, ticks_per_insn=%.3f\n", g_cyc_freq, dt,
         g_ticks_per_insn);
}

inline double TicksToInsns(double ticks) noexcept {
  return (g_ticks_per_insn > 0.0) ? (ticks / g_ticks_per_insn) : ticks;
}

inline double TicksToUs25M(double ticks) noexcept { return (ticks * 1e6) / static_cast<double>(g_cyc_freq); }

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

std::atomic<int32_t> g_moveonly_live{0};

struct MoveOnlyHandle {
  uint32_t seq{};
  uint32_t send_cyc{};
  uint32_t active{0};
  uint8_t body[52]{};

  MoveOnlyHandle() noexcept = default;
  MoveOnlyHandle(uint32_t s, uint32_t cyc, uint8_t tag) noexcept : seq(s), send_cyc(cyc), active(1u) {
    body[0] = tag;
    g_moveonly_live.fetch_add(1, std::memory_order_relaxed);
  }
  MoveOnlyHandle(const MoveOnlyHandle&) = delete;
  MoveOnlyHandle& operator=(const MoveOnlyHandle&) = delete;
  MoveOnlyHandle(MoveOnlyHandle&& o) noexcept : seq(o.seq), send_cyc(o.send_cyc), active(o.active) {
    std::memcpy(body, o.body, sizeof(body));
    o.active = 0u;
  }
  MoveOnlyHandle& operator=(MoveOnlyHandle&& o) noexcept {
    if (this != &o) {
      if (active) g_moveonly_live.fetch_sub(1, std::memory_order_relaxed);
      seq = o.seq;
      send_cyc = o.send_cyc;
      active = o.active;
      std::memcpy(body, o.body, sizeof(body));
      o.active = 0u;
    }
    return *this;
  }
  ~MoveOnlyHandle() noexcept {
    if (active) g_moveonly_live.fetch_sub(1, std::memory_order_relaxed);
  }
};
static_assert(sizeof(MoveOnlyHandle) == 64 && !std::is_trivially_copyable_v<MoveOnlyHandle>);

// =============================================================================
// Static Thread Pool (5 reusable Zephyr threads with static 4 KiB stacks)
// =============================================================================
constexpr size_t kMaxWorkers = 5;
constexpr size_t kWorkerStackSize = 4096;
K_THREAD_STACK_ARRAY_DEFINE(g_worker_stacks, kMaxWorkers, kWorkerStackSize);
struct k_thread g_worker_tcbs[kMaxWorkers];

struct WorkerTask {
  void (*fn)(void*){nullptr};
  void* arg{nullptr};
};

void WorkerTrampoline(void* p1, void*, void*) {
  auto* task = static_cast<WorkerTask*>(p1);
  task->fn(task->arg);
}

k_tid_t SpawnWorker(size_t idx, WorkerTask* task, int prio) {
  return k_thread_create(&g_worker_tcbs[idx], g_worker_stacks[idx], kWorkerStackSize, WorkerTrampoline, task, nullptr,
                         nullptr, prio, 0, K_NO_WAIT);
}

// =============================================================================
// Locked Baselines for Single-Core RTOS Comparison
// =============================================================================

// 1. Single-core IRQ-Disabled Ring Buffer (`irq_lock` / `irq_unlock`, CPSID i)
template <typename T, size_t Cap>
class IrqLockRing {
  static_assert((Cap & (Cap - 1)) == 0);

 public:
  bool try_push(const T& v, uint32_t* out_irq_ticks = nullptr) noexcept {
    const uint32_t t0 = out_irq_ticks ? NowCycles() : 0u;
    const unsigned int key = irq_lock();
    if (count_ == Cap) {
      irq_unlock(key);
      return false;
    }
    buf_[head_ & (Cap - 1)] = v;
    ++head_;
    ++count_;
    irq_unlock(key);
    if (out_irq_ticks) *out_irq_ticks = NowCycles() - t0;
    return true;
  }

  bool try_pop(T& out, uint32_t* out_irq_ticks = nullptr) noexcept {
    const uint32_t t0 = out_irq_ticks ? NowCycles() : 0u;
    const unsigned int key = irq_lock();
    if (count_ == 0) {
      irq_unlock(key);
      return false;
    }
    out = buf_[tail_ & (Cap - 1)];
    ++tail_;
    --count_;
    irq_unlock(key);
    if (out_irq_ticks) *out_irq_ticks = NowCycles() - t0;
    return true;
  }

 private:
  T buf_[Cap]{};
  uint32_t head_{0};
  uint32_t tail_{0};
  uint32_t count_{0};
};

// 2. Zephyr Native `k_mutex` Ring Buffer (+ optional `k_sem` for blocking wakeup)
template <typename T, size_t Cap>
class KMutexRing {
  static_assert((Cap & (Cap - 1)) == 0);

 public:
  KMutexRing() {
    k_mutex_init(&mu_);
    k_sem_init(&sem_, 0, Cap);
  }

  template <typename U>
  bool try_push(U&& v, bool signal_sem = false) noexcept {
    k_mutex_lock(&mu_, K_FOREVER);
    if (count_ == Cap) {
      k_mutex_unlock(&mu_);
      return false;
    }
    buf_[head_ & (Cap - 1)] = std::forward<U>(v);
    ++head_;
    ++count_;
    k_mutex_unlock(&mu_);
    if (signal_sem) k_sem_give(&sem_);
    return true;
  }

  bool try_pop(T& out) noexcept {
    k_mutex_lock(&mu_, K_FOREVER);
    if (count_ == 0) {
      k_mutex_unlock(&mu_);
      return false;
    }
    out = std::move(buf_[tail_ & (Cap - 1)]);
    ++tail_;
    --count_;
    k_mutex_unlock(&mu_);
    return true;
  }

  bool pop_blocking(T& out) noexcept {
    k_sem_take(&sem_, K_FOREVER);
    return try_pop(out);
  }

 private:
  struct k_mutex mu_ {};
  struct k_sem sem_ {};
  T buf_[Cap]{};
  uint32_t head_{0};
  uint32_t tail_{0};
  uint32_t count_{0};
};

// 3. POSIX `pthread_mutex_t` Ring Buffer (standard NuttX / Zephyr POSIX pattern)
template <typename T, size_t Cap>
class PthreadMutexRing {
  static_assert((Cap & (Cap - 1)) == 0);

 public:
  PthreadMutexRing() { pthread_mutex_init(&mu_, nullptr); }
  ~PthreadMutexRing() { pthread_mutex_destroy(&mu_); }

  bool try_push(const T& v) noexcept {
    pthread_mutex_lock(&mu_);
    if (count_ == Cap) {
      pthread_mutex_unlock(&mu_);
      return false;
    }
    buf_[head_ & (Cap - 1)] = v;
    ++head_;
    ++count_;
    pthread_mutex_unlock(&mu_);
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

 private:
  pthread_mutex_t mu_{};
  T buf_[Cap]{};
  uint32_t head_{0};
  uint32_t tail_{0};
  uint32_t count_{0};
};

// 4. Locked Snapshot Baselines for Keep-Last(1)
template <typename T>
class IrqLockSnapshot {
 public:
  void write(const T& v, uint32_t* out_irq_ticks = nullptr) noexcept {
    const uint32_t t0 = out_irq_ticks ? NowCycles() : 0u;
    const unsigned int key = irq_lock();
    val_ = v;
    has_ = true;
    irq_unlock(key);
    if (out_irq_ticks) *out_irq_ticks = NowCycles() - t0;
  }
  bool read(T& out, uint32_t* out_irq_ticks = nullptr) noexcept {
    const uint32_t t0 = out_irq_ticks ? NowCycles() : 0u;
    const unsigned int key = irq_lock();
    if (!has_) {
      irq_unlock(key);
      return false;
    }
    out = val_;
    irq_unlock(key);
    if (out_irq_ticks) *out_irq_ticks = NowCycles() - t0;
    return true;
  }

 private:
  T val_{};
  bool has_{false};
};

template <typename T>
class KMutexSnapshot {
 public:
  KMutexSnapshot() { k_mutex_init(&mu_); }
  void write(const T& v) noexcept {
    k_mutex_lock(&mu_, K_FOREVER);
    val_ = v;
    has_ = true;
    k_mutex_unlock(&mu_);
  }
  bool read(T& out) noexcept {
    k_mutex_lock(&mu_, K_FOREVER);
    if (!has_) {
      k_mutex_unlock(&mu_);
      return false;
    }
    out = val_;
    k_mutex_unlock(&mu_);
    return true;
  }

 private:
  struct k_mutex mu_ {};
  T val_{};
  bool has_{false};
};

// =============================================================================
// Reporting Helpers
// =============================================================================
void PrintHeader(const char* title) {
  printf("\n### %s\n\n", title);
  printf("| Candidate | Insns/op | Cycles/op (25MHz) | kops/s (@100MHz eq) | Mem (KiB) | Notes |\n");
  printf("| :--- | ---: | ---: | ---: | ---: | :--- |\n");
}

void PrintRow(const char* name, uint32_t total_ticks, uint32_t ops, double mem_kib, const char* notes) {
  const double cyc_per_op = static_cast<double>(total_ticks) / static_cast<double>(ops);
  const double insns_per_op = TicksToInsns(cyc_per_op);
  // Equivalent throughput on a 100 MHz Cortex-M3/M4 assuming ~1.2 CPI average:
  const double kops_100m = (insns_per_op > 0.0) ? (100000.0 / (insns_per_op * 1.2)) : 0.0;
  printf("| %s | %.0f | %.0f | %.1f | %.1f | %s |\n", name, insns_per_op, cyc_per_op, kops_100m, mem_kib, notes);
}

// =============================================================================
// Suite R1A: Single-Thread Pure Per-Op Overhead (64B, Locked vs Lock-Free)
// =============================================================================
void RunSuiteR1A() {
  PrintHeader("Suite R1A: Single-Core Pure Per-Op Cost (64B, 10k push+pop, 0 scheduler noise)");
  constexpr uint32_t N = 10000u;
  Msg64 src{}, dst{};
  src.body[0] = 0x5Au;

  // 1. IrqLockRing
  {
    auto r = std::make_unique<IrqLockRing<Msg64, 64>>();
    uint32_t sum = 0, max_irq = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      uint32_t irq_t = 0;
      r->try_push(src, (i == 0) ? &irq_t : nullptr);
      if (irq_t > max_irq) max_irq = irq_t;
      r->try_pop(dst);
      sum += dst.seq;
    }
    const uint32_t dt = NowCycles() - t0;
    g_sink += sum;
    char note[64];
    snprintf(note, sizeof(note), "LOCKED(irq_lock), irq_off~%.0f insns", TicksToInsns(max_irq));
    PrintRow("IrqLockRing (irq_lock/unlock)", dt, N, sizeof(*r) / 1024.0, note);
  }

  // 2. KMutexRing
  {
    auto r = std::make_unique<KMutexRing<Msg64, 64>>();
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      r->try_push(src);
      r->try_pop(dst);
      sum += dst.seq;
    }
    const uint32_t dt = NowCycles() - t0;
    g_sink += sum;
    PrintRow("KMutexRing (Zephyr k_mutex)", dt, N, sizeof(*r) / 1024.0, "LOCKED(RTOS mutex)");
  }

  // 3. PthreadMutexRing
  {
    auto r = std::make_unique<PthreadMutexRing<Msg64, 64>>();
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      r->try_push(src);
      r->try_pop(dst);
      sum += dst.seq;
    }
    const uint32_t dt = NowCycles() - t0;
    g_sink += sum;
    PrintRow("PthreadMutexRing (POSIX mutex)", dt, N, sizeof(*r) / 1024.0, "LOCKED(pthread_mutex)");
  }

  // 4. Zephyr k_msgq
  {
    static uint8_t kmsgq_buf[64 * sizeof(Msg64)] __aligned(4);
    struct k_msgq q;
    k_msgq_init(&q, reinterpret_cast<char*>(kmsgq_buf), sizeof(Msg64), 64);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      k_msgq_put(&q, &src, K_NO_WAIT);
      k_msgq_get(&q, &dst, K_NO_WAIT);
      sum += dst.seq;
    }
    const uint32_t dt = NowCycles() - t0;
    g_sink += sum;
    PrintRow("Zephyr k_msgq (K_NO_WAIT)", dt, N, (sizeof(q) + sizeof(kmsgq_buf)) / 1024.0, "LOCKED(kernel spinlock)");
  }

  // 5. SpscRing (1-by-1 pop, batch read, batch16, notify=ON)
  {
    zeroring::SpscOptions opt;
    opt.capacity = 64;
    opt.enable_notify = false;
    auto r = zeroring::SpscRing<Msg64>::Create(opt);
    const double mem = (sizeof(*r) + zeroring::SpscRing<Msg64>::RequiredBufferBytes(opt)) / 1024.0;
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
    {
      const uint32_t t0 = NowCycles();
      for (uint32_t i = 0; i < N; ++i) {
        src.seq = i;
        p.try_push(src);
        if (auto b = c.try_read()) {
          while (auto ch = b.next()) sum += ch.data[0].seq;
        }
      }
      PrintRow("SpscRing (1-by-1 read(), notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, 0-copy read");
    }
    {
      Msg64 batch[16]{};
      const uint32_t t0 = NowCycles();
      for (uint32_t i = 0; i < N; i += 16) {
        for (uint32_t k = 0; k < 16; ++k) batch[k].seq = i + k;
        p.try_push_batch(batch, 16);
        if (auto b = c.try_read()) {
          while (auto ch = b.next()) {
            for (size_t k = 0; k < ch.size; ++k) sum += ch.data[k].seq;
          }
        }
      }
      PrintRow("SpscRing (batch16 push+read, notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, amortized");
    }
    g_sink += sum;

    // SpscRing notify=ON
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

  // 6. ShardedMpscRing<Msg64, 3>
  {
    zeroring::ShardedMpscOptions opt;
    opt.shard_capacity = 32;
    opt.num_shards = 3;
    opt.enable_notify = false;
    using Ring = zeroring::ShardedMpscRing<Msg64, 3>;
    auto r = Ring::Create(opt);
    const double mem = (sizeof(*r) + Ring::RequiredBufferBytes(opt)) / 1024.0;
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

  // 7. MpscRing (1-by-1 & batch16)
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    auto r = zeroring::MpscRing<Msg64>::Create(opt);
    const double mem = (sizeof(*r) + zeroring::MpscRing<Msg64>::RequiredBufferBytes(opt)) / 1024.0;
    zeroring::MpscRing<Msg64>::Producer p(r);
    zeroring::MpscRing<Msg64>::Consumer c(r);
    uint32_t sum = 0;
    {
      const uint32_t t0 = NowCycles();
      for (uint32_t i = 0; i < N; ++i) {
        src.seq = i;
        p.try_push(src);
        if (auto b = c.try_read()) {
          while (auto ch = b.next()) sum += ch.data[0].seq;
        }
      }
      PrintRow("MpscRing (1-by-1, notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, LDREX+zero");
    }
    {
      Msg64 batch[16]{};
      const uint32_t t0 = NowCycles();
      for (uint32_t i = 0; i < N; i += 16) {
        for (uint32_t k = 0; k < 16; ++k) batch[k].seq = i + k;
        p.try_push_batch(batch, 16);
        if (auto b = c.try_read()) {
          while (auto ch = b.next()) {
            for (size_t k = 0; k < ch.size; ++k) sum += ch.data[k].seq;
          }
        }
      }
      PrintRow("MpscRing (batch16, notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, 1 hdr/16 msgs");
    }
    g_sink += sum;
  }

  // 8. MpmcRing (1-by-1 & batch16)
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    auto r = zeroring::MpmcRing<Msg64>::Create(opt);
    const double mem = (sizeof(*r) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt)) / 1024.0;
    zeroring::MpmcRing<Msg64>::Producer p(r);
    zeroring::MpmcRing<Msg64>::Consumer c(r);
    uint32_t sum = 0;
    {
      const uint32_t t0 = NowCycles();
      for (uint32_t i = 0; i < N; ++i) {
        src.seq = i;
        p.try_push(src);
        if (auto b = c.try_read()) {
          while (auto ch = b.next()) sum += ch.data[0].seq;
        }
      }
      PrintRow("MpmcRing (1-by-1, notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, HazardPin+Group");
    }
    {
      Msg64 batch[16]{};
      const uint32_t t0 = NowCycles();
      for (uint32_t i = 0; i < N; i += 16) {
        for (uint32_t k = 0; k < 16; ++k) batch[k].seq = i + k;
        p.try_push_batch(batch, 16);
        if (auto b = c.try_read()) {
          while (auto ch = b.next()) {
            for (size_t k = 0; k < ch.size; ++k) sum += ch.data[k].seq;
          }
        }
      }
      PrintRow("MpmcRing (batch16, notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, 1 hdr/16 msgs");
    }
    g_sink += sum;
  }

  // 9. PubSubRing (1 sub)
  {
    zeroring::PubSubOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    using RDrop = zeroring::PubSubRing<Msg64>;
    auto r = RDrop::Create(opt);
    const double mem = (sizeof(*r) + RDrop::RequiredBufferBytes(opt)) / 1024.0;
    RDrop::Subscriber s(r, zeroring::SubscribeStart::kOldestAvailable);
    RDrop::Publisher p(r);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      p.publish(src);
      if (s.try_read(&dst, 1)) sum += dst.seq;
    }
    PrintRow("PubSubRing (1 sub)", NowCycles() - t0, N, mem, "WAIT-FREE pub, Seqlock");
    g_sink += sum;
  }

  // 11. LatestBuffer & ZeroCopyBroadcast
  {
    auto lb = zeroring::LatestBuffer<Msg64, 3>::Create();
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      lb->write(src);
      if (auto g = lb->read_latest()) sum += g->seq;
    }
    PrintRow("LatestBuffer<Msg64,3>", NowCycles() - t0, N, sizeof(*lb) / 1024.0, "WAIT-FREE 1W, 0-copy read");
    g_sink += sum;
  }
  {
    zeroring::ZeroCopyBroadcast<Msg64>::Options opt;
    opt.ring_capacity = 8;
    opt.extra_chunks = 8;
    opt.chunk_elements = 1;
    auto zc = zeroring::ZeroCopyBroadcast<Msg64>::Create(opt);
    zeroring::ZeroCopyBroadcast<Msg64>::Subscriber s(zc, zeroring::SubscribeStart::kOldestAvailable);
    const double mem = (sizeof(*zc) + 16 * sizeof(Msg64)) / 1024.0;
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      auto l = zc->allocate();
      *l.data() = src;
      l.data()->seq = i;
      l.set_size(1);
      zc->publish(std::move(l));
      if (auto sc = s.try_read()) sum += sc->seq;
    }
    PrintRow("ZeroCopyBroadcast<Msg64>", NowCycles() - t0, N, mem, "LOCK-FREE ChunkPool");
    g_sink += sum;
  }
}

// =============================================================================
// Suite R1B: Large 1 KiB Payload — Pure Cost + IRQ-Disabled Window Comparison
// =============================================================================
void RunSuiteR1B() {
  PrintHeader("Suite R1B: 1 KiB Payload — Cost vs IRQ-Off Latency Window (2k ops)");
  constexpr uint32_t N = 2000u;
  auto src = std::make_unique<Blob1K>();
  auto dst = std::make_unique<Blob1K>();
  src->body[0] = 0xAAu;
  src->body[sizeof(src->body) - 1] = 0x55u;

  {
    auto r = std::make_unique<IrqLockRing<Blob1K, 8>>();
    uint32_t sum = 0, irq_t = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src->seq = i;
      r->try_push(*src, (i == 10) ? &irq_t : nullptr);
      r->try_pop(*dst);
      sum += dst->seq + dst->body[0];
    }
    char note[80];
    snprintf(note, sizeof(note), "IRQ MASKED ~%.0f insns (~%.1fus@25MHz)!", TicksToInsns(irq_t), TicksToUs25M(irq_t));
    PrintRow("IrqLockRing<Blob1K>", NowCycles() - t0, N, sizeof(*r) / 1024.0, note);
    g_sink += sum;
  }
  {
    auto r = std::make_unique<KMutexRing<Blob1K, 8>>();
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src->seq = i;
      r->try_push(*src);
      r->try_pop(*dst);
      sum += dst->seq + dst->body[0];
    }
    PrintRow("KMutexRing<Blob1K>", NowCycles() - t0, N, sizeof(*r) / 1024.0, "0 irq_off, 2x1KiB copy");
    g_sink += sum;
  }
  {
    auto kbuf = std::make_unique<uint8_t[]>(8 * sizeof(Blob1K));
    struct k_msgq q;
    k_msgq_init(&q, reinterpret_cast<char*>(kbuf.get()), sizeof(Blob1K), 8);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src->seq = i;
      k_msgq_put(&q, src.get(), K_NO_WAIT);
      k_msgq_get(&q, dst.get(), K_NO_WAIT);
      sum += dst->seq + dst->body[0];
    }
    PrintRow("Zephyr k_msgq (1 KiB)", NowCycles() - t0, N, (sizeof(q) + 8 * sizeof(Blob1K)) / 1024.0,
             "spinlock(IRQ OFF!) + 2x copy");
    g_sink += sum;
  }
  {
    zeroring::SpscOptions opt;
    opt.capacity = 8;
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
             (sizeof(*r) + zeroring::SpscRing<Blob1K>::RequiredBufferBytes(opt)) / 1024.0, "0 irq_off, 1x copy only");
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
    PrintRow("LatestBuffer<Blob1K,3>", NowCycles() - t0, N, sizeof(*lb) / 1024.0, "0 irq_off, 1x copy, 0-copy read");
    g_sink += sum;
  }
  {
    zeroring::ZeroCopyBroadcast<Blob1K>::Options opt;
    opt.ring_capacity = 4;
    opt.extra_chunks = 4;
    opt.chunk_elements = 1;
    auto zc = zeroring::ZeroCopyBroadcast<Blob1K>::Create(opt);
    zeroring::ZeroCopyBroadcast<Blob1K>::Subscriber s(zc, zeroring::SubscribeStart::kOldestAvailable);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      auto l = zc->allocate();
      *l.data() = *src;
      l.data()->seq = i;
      l.set_size(1);
      zc->publish(std::move(l));
      if (auto sc = s.try_read()) sum += sc->seq + sc->body[0];
    }
    PrintRow("ZeroCopyBroadcast<Blob1K>", NowCycles() - t0, N, (sizeof(*zc) + 8 * sizeof(Blob1K)) / 1024.0,
             "0 irq_off, 1x copy, 0-copy read");
    g_sink += sum;
  }
  {
    zeroring::PubSubOptions opt;
    opt.capacity_bytes = 16384;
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
    PrintRow("PubSubRing<Blob1K,kDropOldest>", NowCycles() - t0, N,
             (sizeof(*r) + RDrop::RequiredBufferBytes(opt)) / 1024.0, "0 irq_off, 2x copy (Seqlock)");
    g_sink += sum;
  }
}

// =============================================================================
// Suite R2A: Single-Core 1P1C Threaded Pipeline (2 equal-prio threads, 8k msgs)
// =============================================================================
template <typename RingT, typename OptionsT>
void Run1P1CThreadedZeroring(const char* name, const OptionsT& opt, uint32_t total_msgs, const char* note) {
  auto ring = RingT::Create(opt);
  const double mem = (sizeof(*ring) + RingT::RequiredBufferBytes(opt)) / 1024.0;
  struct Ctx {
    std::shared_ptr<RingT> r;
    uint32_t n;
    uint32_t sum{0};
  } ctx{ring, total_msgs, 0};

  WorkerTask ptask{[](void* a) {
                     auto* c = static_cast<Ctx*>(a);
                     typename RingT::Producer p(c->r);
                     Msg64 m{};
                     for (uint32_t i = 0; i < c->n; ++i) {
                       m.seq = i;
                       m.body[0] = static_cast<uint8_t>(i & 0xFFu);
                       while (!p.try_push(m)) k_yield();
                     }
                   },
                   &ctx};

  WorkerTask ctask{[](void* a) {
                     auto* c = static_cast<Ctx*>(a);
                     typename RingT::Consumer cons(c->r);
                     uint32_t got = 0, sum = 0;
                     while (got < c->n) {
                       if (auto b = cons.try_read()) {
                         while (auto ch = b.next()) {
                           for (size_t i = 0; i < ch.size; ++i) sum += ch.data[i].seq + ch.data[i].body[0];
                           got += static_cast<uint32_t>(ch.size);
                         }
                       } else {
                         k_yield();
                       }
                     }
                     c->sum = sum;
                   },
                   &ctx};

  const uint32_t t0 = NowCycles();
  k_tid_t pt = SpawnWorker(0, &ptask, 6);
  k_tid_t ct = SpawnWorker(1, &ctask, 6);
  k_thread_join(pt, K_FOREVER);
  k_thread_join(ct, K_FOREVER);
  const uint32_t dt = NowCycles() - t0;
  g_sink += ctx.sum;
  PrintRow(name, dt, total_msgs, mem, note);
}

template <typename LockedRingT>
void Run1P1CThreadedLocked(const char* name, uint32_t total_msgs, const char* note) {
  auto ring = std::make_unique<LockedRingT>();
  struct Ctx {
    LockedRingT* r;
    uint32_t n;
    uint32_t sum{0};
  } ctx{ring.get(), total_msgs, 0};

  WorkerTask ptask{[](void* a) {
                     auto* c = static_cast<Ctx*>(a);
                     Msg64 m{};
                     for (uint32_t i = 0; i < c->n; ++i) {
                       m.seq = i;
                       m.body[0] = static_cast<uint8_t>(i & 0xFFu);
                       while (!c->r->try_push(m)) k_yield();
                     }
                   },
                   &ctx};

  WorkerTask ctask{[](void* a) {
                     auto* c = static_cast<Ctx*>(a);
                     Msg64 m{};
                     uint32_t got = 0, sum = 0;
                     while (got < c->n) {
                       if (c->r->try_pop(m)) {
                         sum += m.seq + m.body[0];
                         ++got;
                       } else {
                         k_yield();
                       }
                     }
                     c->sum = sum;
                   },
                   &ctx};

  const uint32_t t0 = NowCycles();
  k_tid_t pt = SpawnWorker(0, &ptask, 6);
  k_tid_t ct = SpawnWorker(1, &ctask, 6);
  k_thread_join(pt, K_FOREVER);
  k_thread_join(ct, K_FOREVER);
  const uint32_t dt = NowCycles() - t0;
  g_sink += ctx.sum;
  PrintRow(name, dt, total_msgs, sizeof(*ring) / 1024.0, note);
}

void RunSuiteR2A() {
  PrintHeader("Suite R2A: Single-Core 1P1C 2-Thread Pipeline (64B, 8k msgs, ~4-8KiB ring)");
  constexpr uint32_t N = 8000u;

  Run1P1CThreadedLocked<IrqLockRing<Msg64, 64>>("IrqLockRing (64 slots)", N, "LOCKED(irq_lock), 1-by-1");
  Run1P1CThreadedLocked<KMutexRing<Msg64, 64>>("KMutexRing (64 slots)", N, "LOCKED(k_mutex), 1-by-1");
  Run1P1CThreadedLocked<PthreadMutexRing<Msg64, 64>>("PthreadMutexRing (64 slots)", N, "LOCKED(pthread), 1-by-1");

  // Zephyr k_msgq
  {
    auto kbuf = std::make_unique<uint8_t[]>(64 * sizeof(Msg64));
    struct k_msgq q;
    k_msgq_init(&q, reinterpret_cast<char*>(kbuf.get()), sizeof(Msg64), 64);
    struct Ctx {
      struct k_msgq* q;
      uint32_t n;
      uint32_t sum{0};
    } ctx{&q, N, 0};
    WorkerTask ptask{[](void* a) {
                       auto* c = static_cast<Ctx*>(a);
                       Msg64 m{};
                       for (uint32_t i = 0; i < c->n; ++i) {
                         m.seq = i;
                         m.body[0] = static_cast<uint8_t>(i & 0xFFu);
                         while (k_msgq_put(c->q, &m, K_NO_WAIT) != 0) k_yield();
                       }
                     },
                     &ctx};
    WorkerTask ctask{[](void* a) {
                       auto* c = static_cast<Ctx*>(a);
                       Msg64 m{};
                       uint32_t got = 0, sum = 0;
                       while (got < c->n) {
                         if (k_msgq_get(c->q, &m, K_NO_WAIT) == 0) {
                           sum += m.seq + m.body[0];
                           ++got;
                         } else
                           k_yield();
                       }
                       c->sum = sum;
                     },
                     &ctx};
    const uint32_t t0 = NowCycles();
    k_tid_t pt = SpawnWorker(0, &ptask, 6);
    k_tid_t ct = SpawnWorker(1, &ctask, 6);
    k_thread_join(pt, K_FOREVER);
    k_thread_join(ct, K_FOREVER);
    g_sink += ctx.sum;
    PrintRow("Zephyr k_msgq (64 slots, K_NO_WAIT)", NowCycles() - t0, N, (sizeof(q) + 64 * sizeof(Msg64)) / 1024.0,
             "LOCKED(kernel spinlock)");
  }

  {
    zeroring::SpscOptions opt;
    opt.capacity = 64;
    opt.enable_notify = false;
    Run1P1CThreadedZeroring<zeroring::SpscRing<Msg64>>("SpscRing (notify=OFF, batch read)", opt, N,
                                                       "LOCK-FREE, 0-copy batch");
    opt.enable_notify = true;
    Run1P1CThreadedZeroring<zeroring::SpscRing<Msg64>>("SpscRing (notify=ON, batch read)", opt, N,
                                                       "LOCK-FREE + DMB seq_cst");
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    Run1P1CThreadedZeroring<zeroring::MpscRing<Msg64>>("MpscRing (notify=OFF)", opt, N, "LOCK-FREE, Aeron zeroing");
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    Run1P1CThreadedZeroring<zeroring::MpmcRing<Msg64>>("MpmcRing (notify=OFF)", opt, N, "LOCK-FREE, HazardPin");
  }
}

// =============================================================================
// Suite R2B: Preemptive Blocking Wakeup Latency (High-Prio Consumer Prio=4, Prod=6)
// =============================================================================
void PrintWakeHeader() {
  printf(
      "\n### Suite R2B: Single-Core Preemptive Blocking Wakeup Latency (500 wakeups, Cons Prio=4 > Prod Prio=6)\n\n");
  printf("| Candidate | P50 Insns | P99 Insns | P50 (us @25MHz) | P99 (us @25MHz) | Notes |\n");
  printf("| :--- | ---: | ---: | ---: | ---: | :--- |\n");
}

void PrintWakeRow(const char* name, std::vector<uint32_t>& ticks, const char* note) {
  std::sort(ticks.begin(), ticks.end());
  const uint32_t p50 = ticks[ticks.size() / 2];
  const uint32_t p99 = ticks[(ticks.size() * 99) / 100];
  printf("| %s | %.0f | %.0f | %.1f | %.1f | %s |\n", name, TicksToInsns(p50), TicksToInsns(p99), TicksToUs25M(p50),
         TicksToUs25M(p99), note);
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

  WorkerTask ctask{[](void* a) {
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
                   },
                   &ctx};

  WorkerTask ptask{[](void* a) {
                     auto* c = static_cast<Ctx*>(a);
                     typename RingT::Producer p(c->r);
                     Msg64 m{};
                     for (uint32_t i = 0; i < c->n; ++i) {
                       m.seq = i;
                       m.send_cyc = NowCycles();
                       p.try_push(m);
                     }
                   },
                   &ctx};

  // Start higher-prio consumer FIRST so it immediately blocks waiting on empty queue!
  k_tid_t ct = SpawnWorker(0, &ctask, 4);
  k_tid_t pt = SpawnWorker(1, &ptask, 6);
  k_thread_join(pt, K_FOREVER);
  k_thread_join(ct, K_FOREVER);
  PrintWakeRow(name, ctx.lat, note);
}

void RunSuiteR2B() {
  PrintWakeHeader();
  constexpr uint32_t N = 500u;

  // 1. Zephyr k_msgq (K_FOREVER)
  {
    static uint8_t kbuf[16 * sizeof(Msg64)] __aligned(4);
    struct k_msgq q;
    k_msgq_init(&q, reinterpret_cast<char*>(kbuf), sizeof(Msg64), 16);
    struct Ctx {
      struct k_msgq* q;
      uint32_t n;
      std::vector<uint32_t> lat;
    } ctx{&q, N, {}};
    ctx.lat.reserve(N);

    WorkerTask ctask{[](void* a) {
                       auto* c = static_cast<Ctx*>(a);
                       Msg64 m{};
                       for (uint32_t i = 0; i < c->n; ++i) {
                         k_msgq_get(c->q, &m, K_FOREVER);
                         c->lat.push_back(NowCycles() - m.send_cyc);
                       }
                     },
                     &ctx};
    WorkerTask ptask{[](void* a) {
                       auto* c = static_cast<Ctx*>(a);
                       Msg64 m{};
                       for (uint32_t i = 0; i < c->n; ++i) {
                         m.seq = i;
                         m.send_cyc = NowCycles();
                         k_msgq_put(c->q, &m, K_FOREVER);
                       }
                     },
                     &ctx};
    k_tid_t ct = SpawnWorker(0, &ctask, 4);
    k_tid_t pt = SpawnWorker(1, &ptask, 6);
    k_thread_join(pt, K_FOREVER);
    k_thread_join(ct, K_FOREVER);
    PrintWakeRow("Zephyr k_msgq (K_FOREVER)", ctx.lat, "native kernel waitq wakeup");
  }

  // 2. KMutexRing + k_sem
  {
    auto r = std::make_unique<KMutexRing<Msg64, 16>>();
    struct Ctx {
      KMutexRing<Msg64, 16>* r;
      uint32_t n;
      std::vector<uint32_t> lat;
    } ctx{r.get(), N, {}};
    ctx.lat.reserve(N);
    WorkerTask ctask{[](void* a) {
                       auto* c = static_cast<Ctx*>(a);
                       Msg64 m{};
                       for (uint32_t i = 0; i < c->n; ++i) {
                         c->r->pop_blocking(m);
                         c->lat.push_back(NowCycles() - m.send_cyc);
                       }
                     },
                     &ctx};
    WorkerTask ptask{[](void* a) {
                       auto* c = static_cast<Ctx*>(a);
                       Msg64 m{};
                       for (uint32_t i = 0; i < c->n; ++i) {
                         m.seq = i;
                         m.send_cyc = NowCycles();
                         c->r->try_push(m, true);
                       }
                     },
                     &ctx};
    k_tid_t ct = SpawnWorker(0, &ctask, 4);
    k_tid_t pt = SpawnWorker(1, &ptask, 6);
    k_thread_join(pt, K_FOREVER);
    k_thread_join(ct, K_FOREVER);
    PrintWakeRow("KMutexRing + k_sem", ctx.lat, "native k_mutex + k_sem");
  }

  // 3. zeroring Eventcount (POSIX pthread_cond under Zephyr)
  {
    zeroring::SpscOptions opt;
    opt.capacity = 16;
    RunPreemptWakeZeroring<zeroring::SpscRing<Msg64>>(
        "SpscRing (Eventcount)", opt, N, ZERORING_USE_ZEPHYR ? "native Zephyr k_sem" : "POSIX pthread_cond wakeup");
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 4096;
    RunPreemptWakeZeroring<zeroring::MpscRing<Msg64>>(
        "MpscRing (Eventcount)", opt, N, ZERORING_USE_ZEPHYR ? "native Zephyr k_sem" : "POSIX pthread_cond wakeup");
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 4096;
    RunPreemptWakeZeroring<zeroring::MpmcRing<Msg64>>(
        "MpmcRing (Eventcount)", opt, N, ZERORING_USE_ZEPHYR ? "native Zephyr k_sem" : "POSIX pthread_cond wakeup");
  }
}

// =============================================================================
// Suite R3: Single-Core MPSC 3P1C (64B, 6k msgs) — vs 6-Core Linux!
// =============================================================================
template <typename RingT, typename OptionsT>
void RunMpsc3P1CZeroring(const char* name, const OptionsT& opt, uint32_t per_prod, const char* note) {
  auto ring = RingT::Create(opt);
  const double mem = (sizeof(*ring) + RingT::RequiredBufferBytes(opt)) / 1024.0;
  constexpr uint32_t P = 3;
  const uint32_t total = P * per_prod;

  struct ProdCtx {
    std::shared_ptr<RingT> r;
    uint32_t pid;
    uint32_t n;
  };
  struct ConsCtx {
    std::shared_ptr<RingT> r;
    uint32_t total;
    uint32_t sum{0};
  };
  ProdCtx pctx[P] = {{ring, 0, per_prod}, {ring, 1, per_prod}, {ring, 2, per_prod}};
  ConsCtx cctx{ring, total, 0};

  WorkerTask ptasks[P];
  for (uint32_t i = 0; i < P; ++i) {
    ptasks[i] = {[](void* a) {
                   auto* c = static_cast<ProdCtx*>(a);
                   typename RingT::Producer p(c->r);
                   Msg64 m{};
                   m.prod_id = c->pid;
                   for (uint32_t k = 0; k < c->n; ++k) {
                     m.seq = k;
                     while (!p.try_push(m)) k_yield();
                   }
                 },
                 &pctx[i]};
  }
  WorkerTask ctask{[](void* a) {
                     auto* c = static_cast<ConsCtx*>(a);
                     typename RingT::Consumer cons(c->r);
                     uint32_t got = 0, sum = 0;
                     while (got < c->total) {
                       if (auto b = cons.try_read()) {
                         while (auto ch = b.next()) {
                           for (size_t i = 0; i < ch.size; ++i) sum += ch.data[i].seq;
                           got += static_cast<uint32_t>(ch.size);
                         }
                       } else {
                         k_yield();
                       }
                     }
                     c->sum = sum;
                   },
                   &cctx};

  const uint32_t t0 = NowCycles();
  k_tid_t tids[4];
  for (uint32_t i = 0; i < P; ++i) tids[i] = SpawnWorker(i, &ptasks[i], 6);
  tids[3] = SpawnWorker(3, &ctask, 6);
  for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
  const uint32_t dt = NowCycles() - t0;
  g_sink += cctx.sum;
  PrintRow(name, dt, total, mem, note);
}

template <typename LockedRingT>
void RunMpsc3P1CLocked(const char* name, uint32_t per_prod, const char* note) {
  auto ring = std::make_unique<LockedRingT>();
  constexpr uint32_t P = 3;
  const uint32_t total = P * per_prod;
  struct ProdCtx {
    LockedRingT* r;
    uint32_t pid;
    uint32_t n;
  };
  struct ConsCtx {
    LockedRingT* r;
    uint32_t total;
    uint32_t sum{0};
  };
  ProdCtx pctx[P] = {{ring.get(), 0, per_prod}, {ring.get(), 1, per_prod}, {ring.get(), 2, per_prod}};
  ConsCtx cctx{ring.get(), total, 0};

  WorkerTask ptasks[P];
  for (uint32_t i = 0; i < P; ++i) {
    ptasks[i] = {[](void* a) {
                   auto* c = static_cast<ProdCtx*>(a);
                   Msg64 m{};
                   m.prod_id = c->pid;
                   for (uint32_t k = 0; k < c->n; ++k) {
                     m.seq = k;
                     while (!c->r->try_push(m)) k_yield();
                   }
                 },
                 &pctx[i]};
  }
  WorkerTask ctask{[](void* a) {
                     auto* c = static_cast<ConsCtx*>(a);
                     Msg64 m{};
                     uint32_t got = 0, sum = 0;
                     while (got < c->total) {
                       if (c->r->try_pop(m)) {
                         sum += m.seq;
                         ++got;
                       } else
                         k_yield();
                     }
                     c->sum = sum;
                   },
                   &cctx};

  const uint32_t t0 = NowCycles();
  k_tid_t tids[4];
  for (uint32_t i = 0; i < P; ++i) tids[i] = SpawnWorker(i, &ptasks[i], 6);
  tids[3] = SpawnWorker(3, &ctask, 6);
  for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
  const uint32_t dt = NowCycles() - t0;
  g_sink += cctx.sum;
  PrintRow(name, dt, total, sizeof(*ring) / 1024.0, note);
}

void RunSuiteR3() {
  PrintHeader("Suite R3: Single-Core MPSC 3P1C (64B, 6k msgs — No Multi-Core Cache Contention!)");
  constexpr uint32_t PerP = 2000u;

  RunMpsc3P1CLocked<IrqLockRing<Msg64, 128>>("IrqLockRing (128 slots)", PerP, "LOCKED(irq_lock)");
  RunMpsc3P1CLocked<KMutexRing<Msg64, 128>>("KMutexRing (128 slots)", PerP, "LOCKED(k_mutex)");
  {
    auto kbuf = std::make_unique<uint8_t[]>(128 * sizeof(Msg64));
    struct k_msgq q;
    k_msgq_init(&q, reinterpret_cast<char*>(kbuf.get()), sizeof(Msg64), 128);
    struct PCtx {
      struct k_msgq* q;
      uint32_t n;
    } pctx{&q, PerP};
    struct CCtx {
      struct k_msgq* q;
      uint32_t total;
      uint32_t sum{0};
    } cctx{&q, 3 * PerP, 0};
    WorkerTask pt{[](void* a) {
                    auto* c = static_cast<PCtx*>(a);
                    Msg64 m{};
                    for (uint32_t i = 0; i < c->n; ++i) {
                      m.seq = i;
                      while (k_msgq_put(c->q, &m, K_NO_WAIT) != 0) k_yield();
                    }
                  },
                  &pctx};
    WorkerTask ct{[](void* a) {
                    auto* c = static_cast<CCtx*>(a);
                    Msg64 m{};
                    uint32_t got = 0, sum = 0;
                    while (got < c->total) {
                      if (k_msgq_get(c->q, &m, K_NO_WAIT) == 0) {
                        sum += m.seq;
                        ++got;
                      } else
                        k_yield();
                    }
                    c->sum = sum;
                  },
                  &cctx};
    const uint32_t t0 = NowCycles();
    k_tid_t tids[4] = {SpawnWorker(0, &pt, 6), SpawnWorker(1, &pt, 6), SpawnWorker(2, &pt, 6), SpawnWorker(3, &ct, 6)};
    for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
    g_sink += cctx.sum;
    PrintRow("Zephyr k_msgq (128 slots)", NowCycles() - t0, 3 * PerP, (sizeof(q) + 128 * sizeof(Msg64)) / 1024.0,
             "LOCKED(kernel spinlock)");
  }

  {
    zeroring::ShardedMpscOptions opt;
    opt.shard_capacity = 64;
    opt.num_shards = 3;
    opt.enable_notify = false;
    RunMpsc3P1CZeroring<zeroring::ShardedMpscRing<Msg64, 3>>("ShardedMpscRing<3> (3x64)", opt, PerP,
                                                             "LOCK-FREE, per-prod FIFO");
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 16384;
    opt.enable_notify = false;
    RunMpsc3P1CZeroring<zeroring::MpscRing<Msg64>>("MpscRing (16KiB)", opt, PerP, "LOCK-FREE, global order");
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 16384;
    opt.enable_notify = false;
    RunMpsc3P1CZeroring<zeroring::MpmcRing<Msg64>>("MpmcRing (16KiB)", opt, PerP, "LOCK-FREE, global order");
  }
}

// =============================================================================
// Suite R4: Single-Core MPMC 2P2C (64B, 4k msgs)
// =============================================================================
template <typename RingT, typename OptionsT>
void RunMpmc2P2CZeroring(const char* name, const OptionsT& opt, uint32_t per_prod, const char* note) {
  auto ring = RingT::Create(opt);
  const double mem = (sizeof(*ring) + RingT::RequiredBufferBytes(opt)) / 1024.0;
  const uint32_t total = 2 * per_prod;
  std::atomic<uint32_t> consumed{0};
  struct Ctx {
    std::shared_ptr<RingT> r;
    uint32_t per_p;
    uint32_t total;
    std::atomic<uint32_t>* cons;
    uint32_t sum{0};
  } ctx{ring, per_prod, total, &consumed, 0};

  WorkerTask pt{[](void* a) {
                  auto* c = static_cast<Ctx*>(a);
                  typename RingT::Producer p(c->r);
                  Msg64 m{};
                  for (uint32_t i = 0; i < c->per_p; ++i) {
                    m.seq = i;
                    while (!p.try_push(m)) k_yield();
                  }
                },
                &ctx};
  WorkerTask ct{[](void* a) {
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
                      k_yield();
                    }
                  }
                  g_sink += sum;
                },
                &ctx};

  const uint32_t t0 = NowCycles();
  k_tid_t tids[4] = {SpawnWorker(0, &pt, 6), SpawnWorker(1, &pt, 6), SpawnWorker(2, &ct, 6), SpawnWorker(3, &ct, 6)};
  for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
  PrintRow(name, NowCycles() - t0, total, mem, note);
}

template <typename LockedRingT>
void RunMpmc2P2CLocked(const char* name, uint32_t per_prod, const char* note) {
  auto ring = std::make_unique<LockedRingT>();
  const uint32_t total = 2 * per_prod;
  std::atomic<uint32_t> consumed{0};
  struct Ctx {
    LockedRingT* r;
    uint32_t per_p;
    uint32_t total;
    std::atomic<uint32_t>* cons;
  } ctx{ring.get(), per_prod, total, &consumed};

  WorkerTask pt{[](void* a) {
                  auto* c = static_cast<Ctx*>(a);
                  Msg64 m{};
                  for (uint32_t i = 0; i < c->per_p; ++i) {
                    m.seq = i;
                    while (!c->r->try_push(m)) k_yield();
                  }
                },
                &ctx};
  WorkerTask ct{[](void* a) {
                  auto* c = static_cast<Ctx*>(a);
                  Msg64 m{};
                  uint32_t sum = 0;
                  while (c->cons->load(std::memory_order_relaxed) < c->total) {
                    if (c->r->try_pop(m)) {
                      sum += m.seq;
                      c->cons->fetch_add(1u, std::memory_order_relaxed);
                    } else {
                      k_yield();
                    }
                  }
                  g_sink += sum;
                },
                &ctx};

  const uint32_t t0 = NowCycles();
  k_tid_t tids[4] = {SpawnWorker(0, &pt, 6), SpawnWorker(1, &pt, 6), SpawnWorker(2, &ct, 6), SpawnWorker(3, &ct, 6)};
  for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
  PrintRow(name, NowCycles() - t0, total, sizeof(*ring) / 1024.0, note);
}

void RunSuiteR4() {
  PrintHeader("Suite R4: Single-Core MPMC 2P2C Work Queue (64B, 4k msgs)");
  constexpr uint32_t PerP = 2000u;
  RunMpmc2P2CLocked<IrqLockRing<Msg64, 128>>("IrqLockRing (128 slots)", PerP, "LOCKED(irq_lock)");
  RunMpmc2P2CLocked<KMutexRing<Msg64, 128>>("KMutexRing (128 slots)", PerP, "LOCKED(k_mutex)");
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 16384;
    opt.enable_notify = false;
    RunMpmc2P2CZeroring<zeroring::MpmcRing<Msg64>>("MpmcRing (16KiB)", opt, PerP, "LOCK-FREE, batch read");
  }
}

// =============================================================================
// Suite R5: Single-Core 1P3S Broadcast (1 KiB) & 1W3R Keep-Last(1) (1 KiB)
// =============================================================================
void RunSuiteR5() {
  // 5A: 1P3S Broadcast 1 KiB (1000 publishes -> 3000 deliveries)
  PrintHeader("Suite R5A: Single-Core 1P3S Broadcast — 1 KiB Frames (1k publishes, 3 subs)");
  constexpr uint32_t NPub = 1000u;

  // 1. Locked baseline: 3x KMutexRing<Blob1K, 8> (manual fanout copy)
  {
    auto q0 = std::make_unique<KMutexRing<Blob1K, 8>>();
    auto q1 = std::make_unique<KMutexRing<Blob1K, 8>>();
    auto q2 = std::make_unique<KMutexRing<Blob1K, 8>>();
    KMutexRing<Blob1K, 8>* qs[3] = {q0.get(), q1.get(), q2.get()};
    struct PCtx {
      KMutexRing<Blob1K, 8>** qs;
      uint32_t n;
    } pctx{qs, NPub};
    struct SCtx {
      KMutexRing<Blob1K, 8>* q;
      uint32_t n;
    };
    SCtx sctx[3] = {{qs[0], NPub}, {qs[1], NPub}, {qs[2], NPub}};

    WorkerTask pt{[](void* a) {
                    auto* c = static_cast<PCtx*>(a);
                    auto m = std::make_unique<Blob1K>();
                    for (uint32_t i = 0; i < c->n; ++i) {
                      m->seq = i;
                      for (int s = 0; s < 3; ++s) {
                        while (!c->qs[s]->try_push(*m)) k_yield();
                      }
                    }
                  },
                  &pctx};
    WorkerTask st[3];
    for (int s = 0; s < 3; ++s) {
      st[s] = {[](void* a) {
                 auto* c = static_cast<SCtx*>(a);
                 auto m = std::make_unique<Blob1K>();
                 uint32_t got = 0, sum = 0;
                 while (got < c->n) {
                   if (c->q->try_pop(*m)) {
                     sum += m->seq + m->body[0];
                     ++got;
                   } else
                     k_yield();
                 }
                 g_sink += sum;
               },
               &sctx[s]};
    }
    const uint32_t t0 = NowCycles();
    k_tid_t tids[4] = {SpawnWorker(0, &pt, 6), SpawnWorker(1, &st[0], 6), SpawnWorker(2, &st[1], 6),
                       SpawnWorker(3, &st[2], 6)};
    for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
    PrintRow("3x KMutexRing<Blob1K> (fanout copy)", NowCycles() - t0, NPub, 3.0 * sizeof(*q0) / 1024.0,
             "LOCKED, 6x 1KiB copies!");
  }

  // 2. MpmcRing<Blob1K, 4> (0-copy reliable broadcast)
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 32768;
    opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
    opt.enable_notify = false;
    opt.drop_when_no_readers = false;
    using Ring = zeroring::MpmcRing<Blob1K, 4>;
    auto ring = Ring::Create(opt);
    const double mem = (sizeof(*ring) + Ring::RequiredBufferBytes(opt)) / 1024.0;
    auto s0 = std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kOldestAvailable);
    auto s1 = std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kOldestAvailable);
    auto s2 = std::make_unique<Ring::Subscriber>(ring, zeroring::SubscribeStart::kOldestAvailable);
    struct PCtx {
      std::shared_ptr<Ring> r;
      uint32_t n;
    } pctx{ring, NPub};
    struct SCtx {
      Ring::Subscriber* s;
      uint32_t n;
    } sctx[3] = {{s0.get(), NPub}, {s1.get(), NPub}, {s2.get(), NPub}};

    WorkerTask pt{[](void* a) {
                    auto* c = static_cast<PCtx*>(a);
                    Ring::Publisher p(c->r);
                    auto m = std::make_unique<Blob1K>();
                    for (uint32_t i = 0; i < c->n; ++i) {
                      m->seq = i;
                      while (!p.try_publish(*m)) k_yield();
                    }
                  },
                  &pctx};
    WorkerTask st[3];
    for (int s = 0; s < 3; ++s) {
      st[s] = {[](void* a) {
                 auto* c = static_cast<SCtx*>(a);
                 uint32_t got = 0, sum = 0;
                 while (got < c->n) {
                   if (auto b = c->s->try_read()) {
                     while (auto ch = b.next()) {
                       for (size_t k = 0; k < ch.size; ++k) sum += ch.data[k].seq + ch.data[k].body[0];
                       got += static_cast<uint32_t>(ch.size);
                     }
                   } else {
                     k_yield();
                   }
                 }
                 g_sink += sum;
               },
               &sctx[s]};
    }
    const uint32_t t0 = NowCycles();
    k_tid_t tids[4] = {SpawnWorker(0, &pt, 6), SpawnWorker(1, &st[0], 6), SpawnWorker(2, &st[1], 6),
                       SpawnWorker(3, &st[2], 6)};
    for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
    PrintRow("MpmcRing<Blob1K,kWaitAll> (0-copy)", NowCycles() - t0, NPub, mem, "LOCK-FREE, 1x copy only!");
  }

  // 3. ZeroCopyBroadcast<Blob1K> (DropOldest 0-copy)
  {
    zeroring::ZeroCopyBroadcast<Blob1K>::Options opt;
    opt.ring_capacity = 16;
    opt.extra_chunks = 8;
    opt.chunk_elements = 1;
    auto topic = zeroring::ZeroCopyBroadcast<Blob1K>::Create(opt);
    const double mem = (sizeof(*topic) + 24 * sizeof(Blob1K)) / 1024.0;
    auto s0 = std::make_unique<zeroring::ZeroCopyBroadcast<Blob1K>::Subscriber>(
        topic, zeroring::SubscribeStart::kOldestAvailable);
    auto s1 = std::make_unique<zeroring::ZeroCopyBroadcast<Blob1K>::Subscriber>(
        topic, zeroring::SubscribeStart::kOldestAvailable);
    auto s2 = std::make_unique<zeroring::ZeroCopyBroadcast<Blob1K>::Subscriber>(
        topic, zeroring::SubscribeStart::kOldestAvailable);
    std::atomic<bool> done{false};
    std::atomic<uint32_t> reads{0};
    struct PCtx {
      std::shared_ptr<zeroring::ZeroCopyBroadcast<Blob1K>> t;
      uint32_t n;
      std::atomic<bool>* done;
    } pctx{topic, NPub, &done};
    struct SCtx {
      zeroring::ZeroCopyBroadcast<Blob1K>::Subscriber* s;
      std::atomic<bool>* done;
      std::atomic<uint32_t>* reads;
    } sctx[3] = {{s0.get(), &done, &reads}, {s1.get(), &done, &reads}, {s2.get(), &done, &reads}};

    WorkerTask pt{[](void* a) {
                    auto* c = static_cast<PCtx*>(a);
                    auto src = std::make_unique<Blob1K>();
                    for (uint32_t i = 0; i < c->n; ++i) {
                      src->seq = i;
                      auto l = c->t->allocate();
                      while (!l) {
                        k_yield();
                        l = c->t->allocate();
                      }
                      *l.data() = *src;
                      l.set_size(1);
                      c->t->publish(std::move(l));
                      if ((i & 7u) == 7u) k_yield();
                    }
                    c->done->store(true, std::memory_order_release);
                  },
                  &pctx};
    WorkerTask st[3];
    for (int s = 0; s < 3; ++s) {
      st[s] = {[](void* a) {
                 auto* c = static_cast<SCtx*>(a);
                 uint32_t cnt = 0, sum = 0;
                 while (!c->done->load(std::memory_order_acquire)) {
                   if (auto sc = c->s->try_read()) {
                     sum += sc->seq + sc->body[0];
                     ++cnt;
                   } else
                     k_yield();
                 }
                 while (auto sc = c->s->try_read()) {
                   sum += sc->seq;
                   ++cnt;
                 }
                 c->reads->fetch_add(cnt, std::memory_order_relaxed);
                 g_sink += sum;
               },
               &sctx[s]};
    }
    const uint32_t t0 = NowCycles();
    k_tid_t tids[4] = {SpawnWorker(0, &pt, 6), SpawnWorker(1, &st[0], 6), SpawnWorker(2, &st[1], 6),
                       SpawnWorker(3, &st[2], 6)};
    for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
    char note[64];
    snprintf(note, sizeof(note), "LOCK-FREE 0-copy, reads=%u/3000", reads.load());
    PrintRow("ZeroCopyBroadcast<Blob1K> (DropOldest)", NowCycles() - t0, NPub, mem, note);
  }

  // 5B: 1W3R Keep-Last(1) 1 KiB (2000 writes, 3 readers)
  PrintHeader("Suite R5B: Single-Core 1W3R Keep-Last(1) — 1 KiB Snapshot (2k writes)");
  constexpr uint32_t NWr = 2000u;

  {
    auto snap = std::make_unique<IrqLockSnapshot<Blob1K>>();
    std::atomic<bool> done{false};
    std::atomic<uint32_t> reads{0};
    struct Ctx {
      IrqLockSnapshot<Blob1K>* s;
      uint32_t n;
      std::atomic<bool>* done;
      std::atomic<uint32_t>* reads;
    } ctx{snap.get(), NWr, &done, &reads};
    WorkerTask wt{[](void* a) {
                    auto* c = static_cast<Ctx*>(a);
                    auto src = std::make_unique<Blob1K>();
                    for (uint32_t i = 0; i < c->n; ++i) {
                      src->seq = i;
                      c->s->write(*src);
                      if ((i & 7u) == 7u) k_yield();
                    }
                    c->done->store(true, std::memory_order_release);
                  },
                  &ctx};
    WorkerTask rt{[](void* a) {
                    auto* c = static_cast<Ctx*>(a);
                    auto dst = std::make_unique<Blob1K>();
                    uint32_t cnt = 0, sum = 0;
                    while (!c->done->load(std::memory_order_acquire)) {
                      if (c->s->read(*dst)) {
                        sum += dst->seq + dst->body[0];
                        ++cnt;
                      }
                      k_yield();
                    }
                    c->reads->fetch_add(cnt, std::memory_order_relaxed);
                    g_sink += sum;
                  },
                  &ctx};
    const uint32_t t0 = NowCycles();
    k_tid_t tids[4] = {SpawnWorker(0, &wt, 6), SpawnWorker(1, &rt, 6), SpawnWorker(2, &rt, 6), SpawnWorker(3, &rt, 6)};
    for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
    char note[64];
    snprintf(note, sizeof(note), "IRQ MASKED on 1KiB copy! reads=%u", reads.load());
    PrintRow("IrqLockSnapshot<Blob1K>", NowCycles() - t0, NWr, sizeof(*snap) / 1024.0, note);
  }
  {
    auto snap = std::make_unique<KMutexSnapshot<Blob1K>>();
    std::atomic<bool> done{false};
    std::atomic<uint32_t> reads{0};
    struct Ctx {
      KMutexSnapshot<Blob1K>* s;
      uint32_t n;
      std::atomic<bool>* done;
      std::atomic<uint32_t>* reads;
    } ctx{snap.get(), NWr, &done, &reads};
    WorkerTask wt{[](void* a) {
                    auto* c = static_cast<Ctx*>(a);
                    auto src = std::make_unique<Blob1K>();
                    for (uint32_t i = 0; i < c->n; ++i) {
                      src->seq = i;
                      c->s->write(*src);
                      if ((i & 7u) == 7u) k_yield();
                    }
                    c->done->store(true, std::memory_order_release);
                  },
                  &ctx};
    WorkerTask rt{[](void* a) {
                    auto* c = static_cast<Ctx*>(a);
                    auto dst = std::make_unique<Blob1K>();
                    uint32_t cnt = 0, sum = 0;
                    while (!c->done->load(std::memory_order_acquire)) {
                      if (c->s->read(*dst)) {
                        sum += dst->seq + dst->body[0];
                        ++cnt;
                      }
                      k_yield();
                    }
                    c->reads->fetch_add(cnt, std::memory_order_relaxed);
                    g_sink += sum;
                  },
                  &ctx};
    const uint32_t t0 = NowCycles();
    k_tid_t tids[4] = {SpawnWorker(0, &wt, 6), SpawnWorker(1, &rt, 6), SpawnWorker(2, &rt, 6), SpawnWorker(3, &rt, 6)};
    for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
    char note[64];
    snprintf(note, sizeof(note), "LOCKED(k_mutex), copy-out, reads=%u", reads.load());
    PrintRow("KMutexSnapshot<Blob1K>", NowCycles() - t0, NWr, sizeof(*snap) / 1024.0, note);
  }
  {
    auto lb = zeroring::LatestBuffer<Blob1K, 3>::Create();
    std::atomic<bool> done{false};
    std::atomic<uint32_t> reads{0};
    struct Ctx {
      std::shared_ptr<zeroring::LatestBuffer<Blob1K, 3>> lb;
      uint32_t n;
      std::atomic<bool>* done;
      std::atomic<uint32_t>* reads;
    } ctx{lb, NWr, &done, &reads};
    WorkerTask wt{[](void* a) {
                    auto* c = static_cast<Ctx*>(a);
                    auto src = std::make_unique<Blob1K>();
                    for (uint32_t i = 0; i < c->n; ++i) {
                      src->seq = i;
                      c->lb->write(*src);
                      if ((i & 7u) == 7u) k_yield();
                    }
                    c->done->store(true, std::memory_order_release);
                  },
                  &ctx};
    WorkerTask rt{[](void* a) {
                    auto* c = static_cast<Ctx*>(a);
                    uint32_t cnt = 0, sum = 0;
                    while (!c->done->load(std::memory_order_acquire)) {
                      if (auto g = c->lb->read_latest()) {
                        sum += g->seq + g->body[0];
                        ++cnt;
                      }
                      k_yield();
                    }
                    c->reads->fetch_add(cnt, std::memory_order_relaxed);
                    g_sink += sum;
                  },
                  &ctx};
    const uint32_t t0 = NowCycles();
    k_tid_t tids[4] = {SpawnWorker(0, &wt, 6), SpawnWorker(1, &rt, 6), SpawnWorker(2, &rt, 6), SpawnWorker(3, &rt, 6)};
    for (int i = 0; i < 4; ++i) k_thread_join(tids[i], K_FOREVER);
    char note[64];
    snprintf(note, sizeof(note), "WAIT-FREE 1W, 0-copy read, reads=%u", reads.load());
    PrintRow("LatestBuffer<Blob1K,3> (0-copy)", NowCycles() - t0, NWr, sizeof(*lb) / 1024.0, note);
  }
}

// =============================================================================
// Suite R6: Non-Trivial Move-Only Objects on Cortex-M3 (-fno-exceptions)
// =============================================================================
template <typename RingT, typename OptionsT>
void RunMoveOnly1P1C(const char* name, const OptionsT& opt, uint32_t total) {
  g_moveonly_live.store(0, std::memory_order_relaxed);
  uint32_t dt = 0;
  double mem = 0.0;
  {
    auto ring = RingT::Create(opt);
    mem = (sizeof(*ring) + RingT::RequiredBufferBytes(opt)) / 1024.0;
    struct Ctx {
      std::shared_ptr<RingT> r;
      uint32_t n;
      uint32_t sum{0};
    } ctx{ring, total, 0};
    WorkerTask pt{[](void* a) {
                    auto* c = static_cast<Ctx*>(a);
                    typename RingT::Producer p(c->r);
                    for (uint32_t i = 0; i < c->n; ++i) {
                      while (!p.try_emplace(i, 0u, static_cast<uint8_t>(i & 0xFFu))) k_yield();
                    }
                  },
                  &ctx};
    WorkerTask ct{[](void* a) {
                    auto* c = static_cast<Ctx*>(a);
                    typename RingT::Consumer cons(c->r);
                    uint32_t got = 0, sum = 0;
                    while (got < c->n) {
                      if (auto b = cons.try_read()) {
                        while (auto ch = b.next()) {
                          for (size_t i = 0; i < ch.size; ++i) sum += ch.data[i].seq + ch.data[i].body[0];
                          got += static_cast<uint32_t>(ch.size);
                        }
                      } else {
                        k_yield();
                      }
                    }
                    c->sum = sum;
                  },
                  &ctx};
    const uint32_t t0 = NowCycles();
    k_tid_t ptid = SpawnWorker(0, &pt, 6);
    k_tid_t ctid = SpawnWorker(1, &ct, 6);
    k_thread_join(ptid, K_FOREVER);
    k_thread_join(ctid, K_FOREVER);
    dt = NowCycles() - t0;
    g_sink += ctx.sum;
  }
  char note[64];
  snprintf(note, sizeof(note), "LOCK-FREE, leaks=%d", static_cast<int>(g_moveonly_live.load()));
  PrintRow(name, dt, total, mem, note);
}

void RunSuiteR6() {
  PrintHeader("Suite R6: Single-Core 1P1C Non-Trivial MoveOnlyHandle (64B, 4k msgs, -fno-exceptions)");
  constexpr uint32_t N = 4000u;

  // Locked baseline: KMutexRing<MoveOnlyHandle, 64>
  {
    g_moveonly_live.store(0, std::memory_order_relaxed);
    uint32_t dt = 0;
    double mem = 0.0;
    {
      auto r = std::make_unique<KMutexRing<MoveOnlyHandle, 64>>();
      mem = sizeof(*r) / 1024.0;
      struct Ctx {
        KMutexRing<MoveOnlyHandle, 64>* r;
        uint32_t n;
        uint32_t sum{0};
      } ctx{r.get(), N, 0};
      WorkerTask pt{[](void* a) {
                      auto* c = static_cast<Ctx*>(a);
                      for (uint32_t i = 0; i < c->n; ++i) {
                        MoveOnlyHandle h(i, 0u, static_cast<uint8_t>(i & 0xFFu));
                        while (!c->r->try_push(std::move(h))) k_yield();
                      }
                    },
                    &ctx};
      WorkerTask ct{[](void* a) {
                      auto* c = static_cast<Ctx*>(a);
                      MoveOnlyHandle h{};
                      uint32_t got = 0, sum = 0;
                      while (got < c->n) {
                        if (c->r->try_pop(h)) {
                          sum += h.seq + h.body[0];
                          ++got;
                        } else
                          k_yield();
                      }
                      c->sum = sum;
                    },
                    &ctx};
      const uint32_t t0 = NowCycles();
      k_tid_t ptid = SpawnWorker(0, &pt, 6);
      k_tid_t ctid = SpawnWorker(1, &ct, 6);
      k_thread_join(ptid, K_FOREVER);
      k_thread_join(ctid, K_FOREVER);
      dt = NowCycles() - t0;
      g_sink += ctx.sum;
    }
    char note[64];
    snprintf(note, sizeof(note), "LOCKED(k_mutex), leaks=%d", static_cast<int>(g_moveonly_live.load()));
    PrintRow("KMutexRing<MoveOnlyHandle> (64 slots)", dt, N, mem, note);
  }

  {
    zeroring::SpscOptions opt;
    opt.capacity = 64;
    opt.enable_notify = false;
    RunMoveOnly1P1C<zeroring::SpscRing<MoveOnlyHandle>>("SpscRing<MoveOnlyHandle>", opt, N);
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    RunMoveOnly1P1C<zeroring::MpscRing<MoveOnlyHandle>>("MpscRing<MoveOnlyHandle>", opt, N);
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 8192;
    opt.enable_notify = false;
    RunMoveOnly1P1C<zeroring::MpmcRing<MoveOnlyHandle>>("MpmcRing<MoveOnlyHandle>", opt, N);
  }
}

// =============================================================================
// Suite R7: Control Block Footprint (sizeof on 32-bit Cortex-M3, kCacheLine=4)
// =============================================================================
void RunSuiteR7() {
  printf("\n### Suite R7: Control-Block RAM Footprint on 32-bit Cortex-M3 (kCacheLineSize=%u)\n\n",
         static_cast<unsigned>(zeroring::kCacheLineSize));
  printf("| Type | sizeof(ControlBlock) (Bytes) |\n");
  printf("| :--- | ---: |\n");
  printf("| `SpscRing<Msg64>` | %u |\n", static_cast<unsigned>(sizeof(zeroring::SpscRing<Msg64>)));
  printf("| `ShardedMpscRing<Msg64, 3>` | %u |\n", static_cast<unsigned>(sizeof(zeroring::ShardedMpscRing<Msg64, 3>)));
  printf("| `MpscRing<Msg64>` | %u |\n", static_cast<unsigned>(sizeof(zeroring::MpscRing<Msg64>)));
  printf("| `MpmcRing<Msg64>` | %u |\n", static_cast<unsigned>(sizeof(zeroring::MpmcRing<Msg64>)));
  printf("| `PubSubRing<Msg64>` | %u |\n", static_cast<unsigned>(sizeof(zeroring::PubSubRing<Msg64>)));
  printf("| `LatestBuffer<Msg64, 3>` (incl. 5 inline slots) | %u |\n",
         static_cast<unsigned>(sizeof(zeroring::LatestBuffer<Msg64, 3>)));
  printf("| `ZeroCopyBroadcast<Msg64>` | %u |\n", static_cast<unsigned>(sizeof(zeroring::ZeroCopyBroadcast<Msg64>)));
  printf("| `Zephyr k_msgq` | %u |\n", static_cast<unsigned>(sizeof(struct k_msgq)));
  printf("| `Zephyr k_mutex` | %u |\n", static_cast<unsigned>(sizeof(struct k_mutex)));
}

}  // namespace

int main() {
  printf("\n# zeroring v0.1.0 Single-Core RTOS Benchmark (Zephyr / ARM Cortex-M3 mps2/an385)\n");
  printf(
      "# ZERORING_SINGLE_CORE=%d, ZERORING_USE_ZEPHYR=%d, ZERORING_USE_PTHREAD=%d, kCacheLineSize=%u, "
      "ZERORING_HAS_EXCEPTIONS=%d\n",
      ZERORING_SINGLE_CORE, ZERORING_USE_ZEPHYR, ZERORING_USE_PTHREAD, static_cast<unsigned>(zeroring::kCacheLineSize),
      ZERORING_HAS_EXCEPTIONS);

  CalibrateTimer();
  RunSuiteR1A();
  RunSuiteR1B();
  RunSuiteR2A();
  RunSuiteR2B();
  RunSuiteR3();
  RunSuiteR4();
  RunSuiteR5();
  RunSuiteR6();
  RunSuiteR7();

  printf("\n=== ZERORING_RTOS_BENCH_DONE (sink=%u) ===\n", static_cast<unsigned>(g_sink));
  return 0;
}

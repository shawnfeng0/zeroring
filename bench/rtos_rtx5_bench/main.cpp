#include <cmsis_os2.h>
#include <rtx_os.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <vector>

#include "mps2_cm3.h"
#include "zeroring/chunk_pool.h"
#include "zeroring/latest_buffer.h"
#include "zeroring/mpmc_ring.h"
#include "zeroring/mpsc_ring.h"
#include "zeroring/pubsub_ring.h"
#include "zeroring/sharded_mpsc_ring.h"
#include "zeroring/spsc_ring.h"
#include "zeroring/static_storage.h"

static_assert(ZERORING_USE_CMSIS_RTOS2 == 1, "Expected CMSIS-RTOS2 backend");
static_assert(ZERORING_USE_RTX5 == 1, "Expected RTX5 alias");
static_assert(ZERORING_HAS_RTX5_STATIC_CB == 1, "Expected static zero-heap RTX5 CBs");
static_assert(ZERORING_SINGLE_CORE == 1, "Expected single-core Cortex-M3");
static_assert(ZERORING_USE_PTHREAD == 0, "Expected pthread disabled on RTX5");

namespace {

void (*volatile g_irq0_callback)() = nullptr;

inline void NvicEnableIrq0(uint8_t priority_byte) noexcept {
  constexpr uintptr_t kNvicIpr0 = 0xE000E400u;
  constexpr uintptr_t kNvicIser0 = 0xE000E100u;
  *reinterpret_cast<volatile uint8_t*>(kNvicIpr0) = priority_byte;
  *reinterpret_cast<volatile uint32_t*>(kNvicIser0) = 1u;
  __asm__ __volatile__("dsb\n isb" ::: "memory");
}

inline void NvicTriggerIrq0() noexcept {
  constexpr uintptr_t kNvicStir = 0xE000EF00u;
  *reinterpret_cast<volatile uint32_t*>(kNvicStir) = 0u;
  __asm__ __volatile__("dsb\n isb" ::: "memory");
}

}  // namespace

extern "C" void IRQ0_Handler(void) {
  void (*cb)() = g_irq0_callback;
  if (cb != nullptr) {
    cb();
  }
}

namespace {

// Global ring constructed BEFORE main() / osKernelInitialize() to prove safe lazy RTX5 init!
zeroring::SpscOptions MakePreInitOpt() noexcept {
  zeroring::SpscOptions opt;
  opt.capacity = 8;
  opt.enable_notify = true;
  opt.wait_strategy = zeroring::WaitStrategy::kPark;
  opt.spin_limit = 0;
  return opt;
}
std::shared_ptr<zeroring::SpscRing<uint32_t>> g_preinit_ring = zeroring::SpscRing<uint32_t>::Create(MakePreInitOpt());

// =============================================================================
// High-Resolution ARMv7-M SysTick Cycle Timer + NOP Calibration
// =============================================================================
uint32_t g_syst_reload = 25000u;
uint32_t g_cyc_freq = 25000000u;
uint32_t g_ticks_per_1000_insns = 400u;
volatile uint32_t g_sink = 0;

inline uint32_t NowCycles() noexcept {
  constexpr uintptr_t kSystCvr = 0xE000E018u;
  const uint32_t reload = g_syst_reload;
  while (true) {
    const uint32_t t1 = osKernelGetTickCount();
    const uint32_t cvr = *reinterpret_cast<const volatile uint32_t*>(kSystCvr) & 0x00FFFFFFu;
    const uint32_t t2 = osKernelGetTickCount();
    if (t1 == t2) {
      return t1 * reload + (reload - 1u - cvr);
    }
  }
}

void CalibrateTimer() {
  constexpr uintptr_t kSystRvr = 0xE000E014u;
  const uint32_t rvr = *reinterpret_cast<const volatile uint32_t*>(kSystRvr) & 0x00FFFFFFu;
  const uint32_t tick_hz = osKernelGetTickFreq();
  g_syst_reload = rvr + 1u;
  g_cyc_freq = g_syst_reload * tick_hz;

  constexpr uint32_t kIters = 10000u;
  const uint32_t t0 = NowCycles();
  for (uint32_t i = 0; i < kIters; ++i) {
    __asm__ __volatile__(
        "nop\n nop\n nop\n nop\n nop\n nop\n nop\n nop\n"
        "nop\n nop\n nop\n nop\n nop\n nop\n nop\n nop\n" ::
            : "memory");
  }
  const uint32_t dt = NowCycles() - t0;
  g_ticks_per_1000_insns = (dt > 0u) ? static_cast<uint32_t>((static_cast<uint64_t>(dt) * 1000u) / 180000u) : 1000u;
  if (g_ticks_per_1000_insns == 0u) g_ticks_per_1000_insns = 1u;
  printf("# Calibration: reload=%u, tick_hz=%u, cyc_hz=%u, 180k_nop_ticks=%u, ticks_per_1k_insns=%u\n",
         static_cast<unsigned>(g_syst_reload), static_cast<unsigned>(tick_hz), static_cast<unsigned>(g_cyc_freq),
         static_cast<unsigned>(dt), static_cast<unsigned>(g_ticks_per_1000_insns));
}

inline uint32_t TicksToInsns(uint32_t ticks) noexcept {
  return static_cast<uint32_t>((static_cast<uint64_t>(ticks) * 1000u + (g_ticks_per_1000_insns / 2u)) /
                               g_ticks_per_1000_insns);
}

inline uint32_t TicksToUsTenths(uint32_t ticks) noexcept {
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

struct TrackedObj {
  static inline std::atomic<int32_t> live{0};
  uint32_t value{0};
  TrackedObj() noexcept { live.fetch_add(1, std::memory_order_relaxed); }
  explicit TrackedObj(uint32_t v) noexcept : value(v) { live.fetch_add(1, std::memory_order_relaxed); }
  TrackedObj(const TrackedObj& o) noexcept : value(o.value) { live.fetch_add(1, std::memory_order_relaxed); }
  TrackedObj(TrackedObj&& o) noexcept : value(o.value) {
    o.value = 0;
    live.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedObj& operator=(const TrackedObj& o) noexcept {
    value = o.value;
    return *this;
  }
  TrackedObj& operator=(TrackedObj&& o) noexcept {
    value = o.value;
    o.value = 0;
    return *this;
  }
  ~TrackedObj() noexcept { live.fetch_sub(1, std::memory_order_relaxed); }
};

// =============================================================================
// Joinable RTX5 Thread Helper
// =============================================================================
struct JoinableThread {
  void (*fn)(void*){nullptr};
  void* arg{nullptr};
  osThreadId_t id{nullptr};

  static void Trampoline(void* p) {
    auto* self = static_cast<JoinableThread*>(p);
    self->fn(self->arg);
    osThreadExit();
  }

  void start(const char* name, void (*f)(void*), void* a, osPriority_t prio, uint32_t stack_bytes = 3072u) {
    fn = f;
    arg = a;
    osThreadAttr_t attr{};
    attr.name = name;
    attr.attr_bits = osThreadJoinable;
    attr.stack_size = stack_bytes;
    attr.priority = prio;
    id = osThreadNew(Trampoline, this, &attr);
    if (id == nullptr) {
      printf("[ERROR] osThreadNew(%s) failed!\n", name);
    }
  }

  void join() {
    if (id != nullptr) {
      (void)osThreadJoin(id);
      id = nullptr;
    }
  }
};

// =============================================================================
// Locked Baselines on Single-Core Keil RTX5
// =============================================================================
template <typename T, size_t Cap>
class IrqLockRing {
  static_assert((Cap & (Cap - 1)) == 0);

 public:
  bool try_push(const T& v, uint32_t* out_irq_ticks = nullptr) noexcept {
    const uint32_t t0 = out_irq_ticks ? NowCycles() : 0u;
    const uint32_t primask = __get_PRIMASK();
    __disable_irq();
    if (count_ == Cap) {
      __set_PRIMASK(primask);
      return false;
    }
    buf_[head_ & (Cap - 1)] = v;
    ++head_;
    ++count_;
    __set_PRIMASK(primask);
    if (out_irq_ticks) *out_irq_ticks = NowCycles() - t0;
    return true;
  }

  bool try_pop(T& out) noexcept {
    const uint32_t primask = __get_PRIMASK();
    __disable_irq();
    if (count_ == 0) {
      __set_PRIMASK(primask);
      return false;
    }
    out = buf_[tail_ & (Cap - 1)];
    ++tail_;
    --count_;
    __set_PRIMASK(primask);
    return true;
  }

 private:
  T buf_[Cap]{};
  uint32_t head_{0};
  uint32_t tail_{0};
  uint32_t count_{0};
};

template <typename T, size_t Cap>
class Rtx5MutexRing {
  static_assert((Cap & (Cap - 1)) == 0);

 public:
  Rtx5MutexRing() noexcept {
    osMutexAttr_t mattr{};
    mattr.attr_bits = osMutexPrioInherit;
    mattr.cb_mem = mu_cb_;
    mattr.cb_size = sizeof(mu_cb_);
    mu_ = osMutexNew(&mattr);

    osSemaphoreAttr_t sattr{};
    sattr.cb_mem = sem_cb_;
    sattr.cb_size = sizeof(sem_cb_);
    sem_ = osSemaphoreNew(Cap, 0u, &sattr);
  }
  ~Rtx5MutexRing() noexcept {
    if (sem_) (void)osSemaphoreDelete(sem_);
    if (mu_) (void)osMutexDelete(mu_);
  }

  bool try_push(const T& v, bool post_sem = false) noexcept {
    osMutexAcquire(mu_, osWaitForever);
    if (count_ == Cap) {
      osMutexRelease(mu_);
      return false;
    }
    buf_[head_ & (Cap - 1)] = v;
    ++head_;
    ++count_;
    osMutexRelease(mu_);
    if (post_sem) osSemaphoreRelease(sem_);
    return true;
  }

  bool try_pop(T& out) noexcept {
    osMutexAcquire(mu_, osWaitForever);
    if (count_ == 0) {
      osMutexRelease(mu_);
      return false;
    }
    out = buf_[tail_ & (Cap - 1)];
    ++tail_;
    --count_;
    osMutexRelease(mu_);
    return true;
  }

  bool pop_blocking(T& out) noexcept {
    osSemaphoreAcquire(sem_, osWaitForever);
    return try_pop(out);
  }

 private:
  alignas(uint32_t) uint8_t mu_cb_[osRtxMutexCbSize]{};
  osMutexId_t mu_{nullptr};
  alignas(uint32_t) uint8_t sem_cb_[osRtxSemaphoreCbSize]{};
  osSemaphoreId_t sem_{nullptr};
  T buf_[Cap]{};
  uint32_t head_{0};
  uint32_t tail_{0};
  uint32_t count_{0};
};

// =============================================================================
// Printers
// =============================================================================
void PrintHeader(const char* title) {
  printf("\n### %s\n\n", title);
  printf("| Candidate | Insns/op | kops/s (@100MHz eq) | Mem (B) | Notes |\n");
  printf("| :--- | ---: | ---: | ---: | :--- |\n");
}

void PrintRow(const char* name, uint32_t total_ticks, uint32_t ops, size_t mem_bytes, const char* notes) {
  const uint32_t insns = TicksToInsns(static_cast<uint32_t>((static_cast<uint64_t>(total_ticks) + (ops / 2u)) / ops));
  const uint32_t kops_x10 = (insns > 0u) ? static_cast<uint32_t>(1000000u / (insns * 12u / 10u)) : 0u;
  printf("| %s | %u | %u.%u | %u | %s |\n", name, static_cast<unsigned>(insns), static_cast<unsigned>(kops_x10 / 10u),
         static_cast<unsigned>(kops_x10 % 10u), static_cast<unsigned>(mem_bytes), notes);
}

void PrintWakeHeader() {
  printf("\n### Suite X2B: Keil RTX5 Preemptive Blocking Wakeup (300 wakeups, Cons AboveNormal > Prod Normal)\n\n");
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

// =============================================================================
// Suite X0: Full Keil RTX5 Correctness Suite
// =============================================================================
bool RunSuiteX0() {
  printf("\n### Suite X0: Keil RTX5 Correctness & Sync Verification\n\n");
  bool all_ok = true;

  // X0.0: Global ring constructed BEFORE osKernelInitialize() with lazy semaphore creation
  {
    struct Ctx {
      uint32_t got{0};
      uint32_t sum{0};
    } ctx{};
    JoinableThread ct, pt;
    ct.start(
        "x0_pc",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          zeroring::SpscRing<uint32_t>::Consumer cons(g_preinit_ring);
          while (c->got < 16u) {
            if (auto b = cons.read_for(std::chrono::milliseconds(100))) {
              while (auto ch = b.next()) {
                for (size_t i = 0; i < ch.size; ++i) {
                  c->sum += ch.data[i];
                  ++c->got;
                }
              }
            } else {
              break;
            }
          }
        },
        &ctx, osPriorityAboveNormal);
    pt.start(
        "x0_pp",
        [](void*) {
          zeroring::SpscRing<uint32_t>::Producer p(g_preinit_ring);
          for (uint32_t i = 1; i <= 16u; ++i) {
            while (!p.try_push(i)) osThreadYield();
          }
        },
        nullptr, osPriorityNormal);
    pt.join();
    ct.join();
    const bool ok = (ctx.got == 16u && ctx.sum == (16u * 17u) / 2u);
    printf("- [X0.0] Pre-osKernelInitialize() global ring lazy init: got=%u -> %s\n", static_cast<unsigned>(ctx.got),
           ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // X0.1: SpscRing 1P1C blocking
  {
    zeroring::SpscOptions opt;
    opt.capacity = 32;
    opt.enable_notify = true;
    auto r = zeroring::SpscRing<uint32_t>::Create(opt);
    struct Ctx {
      std::shared_ptr<zeroring::SpscRing<uint32_t>> r;
      uint32_t got{0};
      uint32_t sum{0};
    } ctx{r};
    JoinableThread pt, ct;
    pt.start(
        "x0_sp",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          zeroring::SpscRing<uint32_t>::Producer p(c->r);
          for (uint32_t i = 0; i < 500u; ++i) {
            while (!p.try_push(i)) osThreadYield();
          }
        },
        &ctx, osPriorityNormal);
    ct.start(
        "x0_sc",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          zeroring::SpscRing<uint32_t>::Consumer cons(c->r);
          while (c->got < 500u) {
            if (auto b = cons.read_for(std::chrono::milliseconds(100))) {
              while (auto ch = b.next()) {
                for (size_t i = 0; i < ch.size; ++i) {
                  c->sum += ch.data[i];
                  ++c->got;
                }
              }
            }
          }
        },
        &ctx, osPriorityAboveNormal);
    pt.join();
    ct.join();
    const bool ok = (ctx.got == 500u && ctx.sum == (500u * 499u) / 2u);
    printf("- [X0.1] SpscRing 1P1C blocking (sizeof=%u): got=%u -> %s\n", static_cast<unsigned>(sizeof(*r)),
           static_cast<unsigned>(ctx.got), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // X0.2: MpscRing 2P1C
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 2048;
    opt.enable_notify = true;
    auto r = zeroring::MpscRing<uint32_t>::Create(opt);
    struct Ctx {
      std::shared_ptr<zeroring::MpscRing<uint32_t>> r;
      uint32_t got{0};
      uint32_t sum{0};
    } ctx{r};
    auto pfn = [](void* a) {
      auto* c = static_cast<Ctx*>(a);
      zeroring::MpscRing<uint32_t>::Producer p(c->r);
      for (uint32_t i = 1; i <= 300u; ++i) {
        while (!p.try_push(i)) osThreadYield();
      }
    };
    JoinableThread p1, p2, ct;
    p1.start("x0_p1", pfn, &ctx, osPriorityNormal);
    p2.start("x0_p2", pfn, &ctx, osPriorityNormal);
    ct.start(
        "x0_mc",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          zeroring::MpscRing<uint32_t>::Consumer cons(c->r);
          while (c->got < 600u) {
            if (auto b = cons.read_for(std::chrono::milliseconds(100))) {
              while (auto ch = b.next()) {
                for (size_t i = 0; i < ch.size; ++i) {
                  c->sum += ch.data[i];
                  ++c->got;
                }
              }
            }
          }
        },
        &ctx, osPriorityAboveNormal);
    p1.join();
    p2.join();
    ct.join();
    const bool ok = (ctx.got == 600u && ctx.sum == 2u * (300u * 301u) / 2u);
    printf("- [X0.2] MpscRing 2P1C (sizeof=%u): got=%u -> %s\n", static_cast<unsigned>(sizeof(*r)),
           static_cast<unsigned>(ctx.got), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // X0.3: MpmcRing<TrackedObj,kDropOldest> non-trivial eviction + zero leaks
  {
    TrackedObj::live.store(0);
    bool ok = false;
    {
      zeroring::MpmcOptions opt;
      opt.capacity_bytes = 512;
      opt.overflow_policy = zeroring::OverflowPolicy::kDropOldest;
      auto r = zeroring::MpmcRing<TrackedObj>::Create(opt);
      zeroring::MpmcRing<TrackedObj>::Producer p(r);
      zeroring::MpmcRing<TrackedObj>::Subscriber s(r, zeroring::SubscribeStart::kOldestAvailable);
      for (uint32_t i = 1; i <= 100u; ++i) p.try_emplace(i);
      uint32_t got = 0;
      while (auto b = s.try_read()) {
        while (auto ch = b.next()) got += static_cast<uint32_t>(ch.size);
      }
      ok = (got > 0 && got < 100u);
    }
    ok = ok && (TrackedObj::live.load() == 0);
    printf("- [X0.3] MpmcRing<TrackedObj,kDropOldest> non-trivial eviction: live=%d -> %s\n",
           static_cast<int>(TrackedObj::live.load()), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // X0.4: PubSubRing + ChunkPool + LatestBuffer
  {
    bool ok = true;
    {
      zeroring::PubSubOptions opt;
      opt.capacity_bytes = 1024;
      using R = zeroring::PubSubRing<uint32_t>;
      auto r = R::Create(opt);
      R::Subscriber s(r, zeroring::SubscribeStart::kOldestAvailable);
      R::Publisher p(r);
      for (uint32_t i = 0; i < 32u; ++i) p.publish(i);
      uint32_t out = 0, got = 0;
      while (s.try_read(&out, 1)) ++got;
      ok &= (got == 32u);
    }
    {
      zeroring::ChunkPoolOptions opt;
      opt.chunk_count = 4;
      opt.chunk_elements = 64;
      auto pool = zeroring::ChunkPool<uint8_t>::Create(opt);
      auto c = pool->allocate();
      ok &= static_cast<bool>(c);
    }
    {
      auto lb = zeroring::LatestBuffer<uint32_t, 3>::Create();
      lb->write(42u);
      auto g = lb->read_latest();
      ok &= (g && *g == 42u);
    }
    printf("- [X0.4] PubSubRing + ChunkPool + LatestBuffer: -> %s\n", ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // X0.5: kPark + osSemaphoreAcquire 30ms timeout accuracy
  {
    zeroring::SpscOptions opt;
    opt.capacity = 8;
    opt.enable_notify = true;
    opt.wait_strategy = zeroring::WaitStrategy::kPark;
    opt.spin_limit = 0;
    auto r = zeroring::SpscRing<Msg64>::Create(opt);
    zeroring::SpscRing<Msg64>::Consumer c(r);
    const uint32_t t0 = osKernelGetTickCount();
    auto b = c.read_for(std::chrono::milliseconds(30));
    const uint32_t dt_ms = (osKernelGetTickCount() - t0) * (1000u / osKernelGetTickFreq());
    const bool ok = (!b) && (dt_ms >= 28u) && (dt_ms <= 120u);
    printf("- [X0.5] kPark + osSemaphore timeout (30ms): empty=%d elapsed=%ums -> %s\n", (!b ? 1 : 0),
           static_cast<unsigned>(dt_ms), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // X0.6: kSpinThenPark + notify=OFF (MonotonicNow) 30ms timeout accuracy
  {
    zeroring::SpscOptions opt;
    opt.capacity = 8;
    opt.enable_notify = false;
    opt.wait_strategy = zeroring::WaitStrategy::kSpinThenPark;
    opt.spin_limit = 16;
    opt.park_duration = std::chrono::milliseconds(5);
    auto r = zeroring::SpscRing<Msg64>::Create(opt);
    zeroring::SpscRing<Msg64>::Consumer c(r);
    const uint32_t t0 = osKernelGetTickCount();
    auto b = c.read_for(std::chrono::milliseconds(30));
    const uint32_t dt_ms = (osKernelGetTickCount() - t0) * (1000u / osKernelGetTickFreq());
    const bool ok = (!b) && (dt_ms >= 28u) && (dt_ms <= 120u);
    printf("- [X0.6] kSpinThenPark + notify=OFF (MonotonicNow 30ms): empty=%d elapsed=%ums -> %s\n", (!b ? 1 : 0),
           static_cast<unsigned>(dt_ms), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // X0.7: Multi-waiter broadcast (3 high-prio subscribers woken simultaneously by 1 low-prio producer)
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    opt.enable_notify = true;
    opt.wait_strategy = zeroring::WaitStrategy::kPark;
    opt.spin_limit = 0;
    auto r = zeroring::MpmcRing<Msg64>::Create(opt);
    constexpr uint32_t kMsgs = 25u;
    struct SubCtx {
      std::shared_ptr<zeroring::MpmcRing<Msg64>> ring;
      uint32_t expected;
      uint32_t got{0};
      uint32_t sum{0};
    };
    SubCtx sctx[3]{{r, kMsgs}, {r, kMsgs}, {r, kMsgs}};
    auto sfn = [](void* a) {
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
    };
    struct ProdCtx {
      std::shared_ptr<zeroring::MpmcRing<Msg64>> ring;
      uint32_t count;
    } pctx{r, kMsgs};
    JoinableThread st[3], pt;
    for (int i = 0; i < 3; ++i) st[i].start("x0_sub", sfn, &sctx[i], osPriorityAboveNormal);
    pt.start(
        "x0_pub",
        [](void* a) {
          auto* c = static_cast<ProdCtx*>(a);
          zeroring::MpmcRing<Msg64>::Producer p(c->ring);
          Msg64 m{};
          for (uint32_t i = 0; i < c->count; ++i) {
            m.seq = i;
            while (!p.try_push(m)) osThreadYield();
          }
        },
        &pctx, osPriorityNormal);
    pt.join();
    for (int i = 0; i < 3; ++i) st[i].join();
    const uint32_t exp_sum = (kMsgs * (kMsgs - 1u)) / 2u;
    const bool ok = (sctx[0].got == kMsgs && sctx[1].got == kMsgs && sctx[2].got == kMsgs && sctx[0].sum == exp_sum &&
                     sctx[1].sum == exp_sum && sctx[2].sum == exp_sum);
    printf("- [X0.7] Multi-waiter notify_all (3 high-prio subs x %u): got=[%u,%u,%u] -> %s\n",
           static_cast<unsigned>(kMsgs), static_cast<unsigned>(sctx[0].got), static_cast<unsigned>(sctx[1].got),
           static_cast<unsigned>(sctx[2].got), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // X0.8: Real ARMv7-M NVIC IRQ0 (Handler Mode / IPSR != 0) waking 1 high-prio StaticSpscRing
  //       consumer AND 3 high-prio StaticMpmcRing subscribers with osRtxErrorNotify armed!
  {
    NvicEnableIrq0(0x80u);

    constexpr uint32_t kIsrMsgs = 40u;
    zeroring::SpscOptions sopt;
    sopt.enable_notify = true;
    sopt.wait_strategy = zeroring::WaitStrategy::kPark;
    sopt.spin_limit = 0;
    static zeroring::StaticSpscRing<uint32_t, 32> s_isr_spsc(sopt);
    static zeroring::SpscRing<uint32_t>::Producer s_isr_spsc_prod(s_isr_spsc);
    static uint32_t s_isr_next = 0u;
    static uint32_t s_isr_hits = 0u;
    s_isr_next = 0u;
    s_isr_hits = 0u;

    g_irq0_callback = []() {
      if (zeroring::detail::IsInIsr()) {
        ++s_isr_hits;
      }
      if (s_isr_spsc_prod.try_push(s_isr_next)) {
        ++s_isr_next;
      }
    };

    struct IsrConsCtx {
      uint32_t got{0};
      uint32_t sum{0};
    } cctx{};
    JoinableThread ct, trig;
    ct.start(
        "x0_ic",
        [](void* a) {
          auto* c = static_cast<IsrConsCtx*>(a);
          zeroring::SpscRing<uint32_t>::Consumer cons(s_isr_spsc);
          while (c->got < kIsrMsgs) {
            if (auto b = cons.read_for(std::chrono::milliseconds(300))) {
              while (auto ch = b.next()) {
                for (size_t i = 0; i < ch.size; ++i) {
                  c->sum += ch.data[i];
                  ++c->got;
                }
              }
            } else {
              break;
            }
          }
        },
        &cctx, osPriorityAboveNormal);
    trig.start(
        "x0_it",
        [](void*) {
          while (s_isr_next < kIsrMsgs) {
            NvicTriggerIrq0();
            osThreadYield();
          }
        },
        nullptr, osPriorityNormal);
    trig.join();
    ct.join();
    g_irq0_callback = nullptr;

    const bool ok_spsc =
        (cctx.got == kIsrMsgs && cctx.sum == (kIsrMsgs * (kIsrMsgs - 1u)) / 2u && s_isr_hits >= kIsrMsgs);

    constexpr uint32_t kMultiMsgs = 20u;
    zeroring::MpmcOptions mopt;
    mopt.enable_notify = true;
    mopt.wait_strategy = zeroring::WaitStrategy::kPark;
    mopt.spin_limit = 0;
    static zeroring::StaticMpmcRing<Msg64, 2048> s_isr_mpmc(mopt);
    static zeroring::MpmcRing<Msg64>::Producer s_isr_mpmc_prod(s_isr_mpmc);
    static uint32_t s_mpmc_next = 0u;
    static uint32_t s_mpmc_isr_hits = 0u;
    s_mpmc_next = 0u;
    s_mpmc_isr_hits = 0u;

    g_irq0_callback = []() {
      if (zeroring::detail::IsInIsr()) {
        ++s_mpmc_isr_hits;
      }
      Msg64 m{};
      m.seq = s_mpmc_next;
      if (s_isr_mpmc_prod.try_push(m)) {
        ++s_mpmc_next;
      }
    };

    struct SubCtx {
      uint32_t got{0};
      uint32_t sum{0};
    } sctx[3]{};
    auto sfn = [](void* a) {
      auto* c = static_cast<SubCtx*>(a);
      zeroring::MpmcRing<Msg64>::Subscriber sub(s_isr_mpmc, zeroring::SubscribeStart::kOldestAvailable);
      while (c->got < kMultiMsgs) {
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
    };
    JoinableThread st[3], mtrig;
    for (int i = 0; i < 3; ++i) st[i].start("x0_is", sfn, &sctx[i], osPriorityAboveNormal);
    mtrig.start(
        "x0_im",
        [](void*) {
          while (s_mpmc_next < kMultiMsgs) {
            NvicTriggerIrq0();
            osThreadYield();
          }
        },
        nullptr, osPriorityNormal);
    mtrig.join();
    for (int i = 0; i < 3; ++i) st[i].join();
    g_irq0_callback = nullptr;

    const uint32_t exp_msum = (kMultiMsgs * (kMultiMsgs - 1u)) / 2u;
    const bool ok_mpmc = (sctx[0].got == kMultiMsgs && sctx[1].got == kMultiMsgs && sctx[2].got == kMultiMsgs &&
                          sctx[0].sum == exp_msum && sctx[1].sum == exp_msum && sctx[2].sum == exp_msum &&
                          s_mpmc_isr_hits >= kMultiMsgs);
    const bool ok = ok_spsc && ok_mpmc;
    printf("- [X0.8] Real NVIC IRQ0 ISR wakeup (1W StaticSpsc=%u/%u, 3W StaticMpmc=[%u,%u,%u], isr_hits=%u+%u) -> %s\n",
           static_cast<unsigned>(cctx.got), static_cast<unsigned>(kIsrMsgs), static_cast<unsigned>(sctx[0].got),
           static_cast<unsigned>(sctx[1].got), static_cast<unsigned>(sctx[2].got), static_cast<unsigned>(s_isr_hits),
           static_cast<unsigned>(s_mpmc_isr_hits), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  printf("- Suite X0 Result: %s\n", all_ok ? "ALL_PASS" : "FAILED");
  return all_ok;
}

// =============================================================================
// Suite X1A: Pure Per-Op Cost (64B, 5k ops)
// =============================================================================
void RunSuiteX1A() {
  PrintHeader("Suite X1A: Keil RTX5 Single-Core Pure Per-Op Cost (64B, 5k push+pop)");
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
    char note[64];
    snprintf(note, sizeof(note), "LOCKED(PRIMASK), irq_off~%u insns", static_cast<unsigned>(TicksToInsns(irq_t)));
    PrintRow("IrqLockRing (__disable_irq)", NowCycles() - t0, N, sizeof(*r), note);
    g_sink += sum;
  }
  {
    auto r = std::make_unique<Rtx5MutexRing<Msg64, 32>>();
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      r->try_push(src);
      r->try_pop(dst);
      sum += dst.seq;
    }
    PrintRow("Rtx5MutexRing (osMutex)", NowCycles() - t0, N, sizeof(*r), "LOCKED(RTX5 osMutex SVC)");
    g_sink += sum;
  }
  {
    osMessageQueueId_t mq = osMessageQueueNew(32u, sizeof(Msg64), nullptr);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      osMessageQueuePut(mq, &src, 0u, 0u);
      osMessageQueueGet(mq, &dst, nullptr, 0u);
      sum += dst.seq;
    }
    PrintRow("RTX5 osMessageQueue (non-blocking)", NowCycles() - t0, N,
             osRtxMessageQueueCbSize + osRtxMessageQueueMemSize(32u, sizeof(Msg64)), "LOCKED(kernel SVC + 2x copy)");
    osMessageQueueDelete(mq);
    g_sink += sum;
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
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      p.try_push(src);
      c.try_pop(dst);
      sum += dst.seq;
    }
    PrintRow("SpscRing (1-by-1 try_pop, notify=OFF)", NowCycles() - t0, N, mem, "LOCK-FREE, 0 irq_off");
    opt.enable_notify = true;
    auto r_on = zeroring::SpscRing<Msg64>::Create(opt);
    zeroring::SpscRing<Msg64>::Producer p_on(r_on);
    zeroring::SpscRing<Msg64>::Consumer c_on(r_on);
    const uint32_t t1 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      p_on.try_push(src);
      c_on.try_pop(dst);
      sum += dst.seq;
    }
    PrintRow("SpscRing (1-by-1 try_pop, notify=ON)", NowCycles() - t1, N, mem, "LOCK-FREE + DMB seq_cst");
    g_sink += sum;
  }
  {
    zeroring::ShardedMpscOptions opt;
    opt.shard_capacity = 16;
    opt.num_shards = 3;
    opt.enable_notify = false;
    using Ring = zeroring::ShardedMpscRing<Msg64, 3>;
    auto r = Ring::Create(opt);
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
    PrintRow("ShardedMpscRing<3> (notify=OFF)", NowCycles() - t0, N, sizeof(*r) + Ring::RequiredBufferBytes(opt),
             "LOCK-FREE, 3 SPSC shards");
    g_sink += sum;
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 4096;
    opt.enable_notify = false;
    auto r = zeroring::MpscRing<Msg64>::Create(opt);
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
    PrintRow("MpscRing (word-zero, notify=OFF)", NowCycles() - t0, N,
             sizeof(*r) + zeroring::MpscRing<Msg64>::RequiredBufferBytes(opt), "LOCK-FREE, 32-bit zero");
    g_sink += sum;
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 4096;
    opt.enable_notify = false;
    auto r = zeroring::MpmcRing<Msg64>::Create(opt);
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
    PrintRow("MpmcRing (word-zero, notify=OFF)", NowCycles() - t0, N,
             sizeof(*r) + zeroring::MpmcRing<Msg64>::RequiredBufferBytes(opt), "LOCK-FREE, HazardPin");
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
// Suite X1B: 1 KiB Payload — Cost vs IRQ-Off Window
// =============================================================================
void RunSuiteX1B() {
  PrintHeader("Suite X1B: Keil RTX5 1 KiB Payload — Cost vs IRQ-Off Window (1k ops)");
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
    osMessageQueueId_t mq = osMessageQueueNew(4u, sizeof(Blob1K), nullptr);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src->seq = i;
      osMessageQueuePut(mq, src.get(), 0u, 0u);
      osMessageQueueGet(mq, dst.get(), nullptr, 0u);
      sum += dst->seq + dst->body[0];
    }
    PrintRow("RTX5 osMessageQueue<Blob1K>", NowCycles() - t0, N,
             osRtxMessageQueueCbSize + osRtxMessageQueueMemSize(4u, sizeof(Blob1K)), "SVC handler 2x1KiB copy");
    osMessageQueueDelete(mq);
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
}

// =============================================================================
// Suite X2A: 1P1C 2-Thread Pipeline (64B, 4k msgs, equal prio)
// =============================================================================
template <typename RingT, typename OptionsT>
void Run1P1CZeroring(const char* name, const OptionsT& opt, uint32_t total, const char* note) {
  auto ring = RingT::Create(opt);
  const size_t mem = sizeof(*ring) + RingT::RequiredBufferBytes(opt);
  struct Ctx {
    std::shared_ptr<RingT> r;
    uint32_t n;
    uint32_t sum{0};
  } ctx{ring, total, 0};
  JoinableThread pt, ct;
  const uint32_t t0 = NowCycles();
  pt.start(
      "p",
      [](void* a) {
        auto* c = static_cast<Ctx*>(a);
        typename RingT::Producer p(c->r);
        Msg64 m{};
        for (uint32_t i = 0; i < c->n; ++i) {
          m.seq = i;
          while (!p.try_push(m)) osThreadYield();
        }
      },
      &ctx, osPriorityNormal);
  ct.start(
      "c",
      [](void* a) {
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
            osThreadYield();
          }
        }
        c->sum = sum;
      },
      &ctx, osPriorityNormal);
  pt.join();
  ct.join();
  PrintRow(name, NowCycles() - t0, total, mem, note);
  g_sink += ctx.sum;
}

template <typename LockedRingT>
void Run1P1CLocked(const char* name, uint32_t total, const char* note) {
  auto ring = std::make_unique<LockedRingT>();
  struct Ctx {
    LockedRingT* r;
    uint32_t n;
    uint32_t sum{0};
  } ctx{ring.get(), total, 0};
  JoinableThread pt, ct;
  const uint32_t t0 = NowCycles();
  pt.start(
      "p",
      [](void* a) {
        auto* c = static_cast<Ctx*>(a);
        Msg64 m{};
        for (uint32_t i = 0; i < c->n; ++i) {
          m.seq = i;
          while (!c->r->try_push(m)) osThreadYield();
        }
      },
      &ctx, osPriorityNormal);
  ct.start(
      "c",
      [](void* a) {
        auto* c = static_cast<Ctx*>(a);
        Msg64 m{};
        uint32_t got = 0, sum = 0;
        while (got < c->n) {
          if (c->r->try_pop(m)) {
            sum += m.seq;
            ++got;
          } else
            osThreadYield();
        }
        c->sum = sum;
      },
      &ctx, osPriorityNormal);
  pt.join();
  ct.join();
  PrintRow(name, NowCycles() - t0, total, sizeof(*ring), note);
  g_sink += ctx.sum;
}

void RunSuiteX2A() {
  PrintHeader("Suite X2A: Keil RTX5 Single-Core 1P1C 2-Thread Pipeline (64B, 4k msgs)");
  constexpr uint32_t N = 4000u;
  Run1P1CLocked<IrqLockRing<Msg64, 32>>("IrqLockRing (32 slots)", N, "LOCKED(PRIMASK)");
  Run1P1CLocked<Rtx5MutexRing<Msg64, 32>>("Rtx5MutexRing (32 slots)", N, "LOCKED(osMutex)");
  {
    osMessageQueueId_t mq = osMessageQueueNew(32u, sizeof(Msg64), nullptr);
    struct Ctx {
      osMessageQueueId_t mq;
      uint32_t n;
      uint32_t sum{0};
    } ctx{mq, N, 0};
    JoinableThread pt, ct;
    const uint32_t t0 = NowCycles();
    pt.start(
        "qp",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          Msg64 m{};
          for (uint32_t i = 0; i < c->n; ++i) {
            m.seq = i;
            while (osMessageQueuePut(c->mq, &m, 0u, 0u) != osOK) osThreadYield();
          }
        },
        &ctx, osPriorityNormal);
    ct.start(
        "qc",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          Msg64 m{};
          uint32_t got = 0, sum = 0;
          while (got < c->n) {
            if (osMessageQueueGet(c->mq, &m, nullptr, 0u) == osOK) {
              sum += m.seq;
              ++got;
            } else
              osThreadYield();
          }
          c->sum = sum;
        },
        &ctx, osPriorityNormal);
    pt.join();
    ct.join();
    PrintRow("RTX5 osMessageQueue (32 slots)", NowCycles() - t0, N,
             osRtxMessageQueueCbSize + osRtxMessageQueueMemSize(32u, sizeof(Msg64)), "LOCKED(kernel queue)");
    osMessageQueueDelete(mq);
    g_sink += ctx.sum;
  }
  {
    zeroring::SpscOptions opt;
    opt.capacity = 32;
    opt.enable_notify = false;
    Run1P1CZeroring<zeroring::SpscRing<Msg64>>("SpscRing (notify=OFF)", opt, N, "LOCK-FREE, batch read");
    opt.enable_notify = true;
    Run1P1CZeroring<zeroring::SpscRing<Msg64>>("SpscRing (notify=ON)", opt, N, "LOCK-FREE + DMB seq_cst");
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 4096;
    opt.enable_notify = false;
    Run1P1CZeroring<zeroring::MpscRing<Msg64>>("MpscRing (notify=OFF)", opt, N, "LOCK-FREE, word-zero");
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 4096;
    opt.enable_notify = false;
    Run1P1CZeroring<zeroring::MpmcRing<Msg64>>("MpmcRing (notify=OFF)", opt, N, "LOCK-FREE, HazardPin");
  }
}

// =============================================================================
// Suite X2B: Preemptive Blocking Wakeup (Cons AboveNormal > Prod Normal)
// =============================================================================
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
  JoinableThread ct, pt;
  ct.start(
      "wc",
      [](void* a) {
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
      &ctx, osPriorityAboveNormal);
  pt.start(
      "wp",
      [](void* a) {
        auto* c = static_cast<Ctx*>(a);
        typename RingT::Producer p(c->r);
        Msg64 m{};
        for (uint32_t i = 0; i < c->n; ++i) {
          m.seq = i;
          m.send_cyc = NowCycles();
          while (!p.try_push(m)) osThreadYield();
        }
      },
      &ctx, osPriorityNormal);
  pt.join();
  ct.join();
  PrintWakeRow(name, ctx.lat, note);
}

void RunSuiteX2B() {
  PrintWakeHeader();
  constexpr uint32_t N = 300u;

  // 1. RTX5 native osMessageQueue blocking
  {
    osMessageQueueId_t mq = osMessageQueueNew(16u, sizeof(Msg64), nullptr);
    struct Ctx {
      osMessageQueueId_t mq;
      uint32_t n;
      std::vector<uint32_t> lat;
    } ctx{mq, N, {}};
    ctx.lat.reserve(N);
    JoinableThread ct, pt;
    ct.start(
        "wqc",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          Msg64 m{};
          for (uint32_t i = 0; i < c->n; ++i) {
            osMessageQueueGet(c->mq, &m, nullptr, osWaitForever);
            c->lat.push_back(NowCycles() - m.send_cyc);
          }
        },
        &ctx, osPriorityAboveNormal);
    pt.start(
        "wqp",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          Msg64 m{};
          for (uint32_t i = 0; i < c->n; ++i) {
            m.seq = i;
            m.send_cyc = NowCycles();
            osMessageQueuePut(c->mq, &m, 0u, osWaitForever);
          }
        },
        &ctx, osPriorityNormal);
    pt.join();
    ct.join();
    PrintWakeRow("RTX5 osMessageQueue (osWaitForever)", ctx.lat, "native kernel mqueue wakeup");
    osMessageQueueDelete(mq);
  }

  // 2. Rtx5MutexRing + osSemaphore
  {
    auto r = std::make_unique<Rtx5MutexRing<Msg64, 16>>();
    struct Ctx {
      Rtx5MutexRing<Msg64, 16>* r;
      uint32_t n;
      std::vector<uint32_t> lat;
    } ctx{r.get(), N, {}};
    ctx.lat.reserve(N);
    JoinableThread ct, pt;
    ct.start(
        "wmc",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          Msg64 m{};
          for (uint32_t i = 0; i < c->n; ++i) {
            c->r->pop_blocking(m);
            c->lat.push_back(NowCycles() - m.send_cyc);
          }
        },
        &ctx, osPriorityAboveNormal);
    pt.start(
        "wmp",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          Msg64 m{};
          for (uint32_t i = 0; i < c->n; ++i) {
            m.seq = i;
            m.send_cyc = NowCycles();
            c->r->try_push(m, true);
          }
        },
        &ctx, osPriorityNormal);
    pt.join();
    ct.join();
    PrintWakeRow("Rtx5MutexRing + osSemaphore", ctx.lat, "native osMutex + osSemaphore");
  }

  // 3. zeroring mutex-free RTX5 Eventcount
  {
    zeroring::SpscOptions opt;
    opt.capacity = 16;
    RunPreemptWakeZeroring<zeroring::SpscRing<Msg64>>("SpscRing (Eventcount)", opt, N, "RTX5 osSem Eventcount");
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 2048;
    RunPreemptWakeZeroring<zeroring::MpscRing<Msg64>>("MpscRing (Eventcount)", opt, N, "RTX5 osSem Eventcount");
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    RunPreemptWakeZeroring<zeroring::MpmcRing<Msg64>>("MpmcRing (Eventcount)", opt, N, "RTX5 osSem Eventcount");
  }
}

// =============================================================================
// Suite X3: MPSC 3P1C (3k msgs) & MPMC 2P2C (2k msgs)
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
  auto pfn = [](void* a) {
    auto* c = static_cast<Ctx*>(a);
    typename RingT::Producer p(c->r);
    Msg64 m{};
    for (uint32_t i = 0; i < c->per_p; ++i) {
      m.seq = i;
      while (!p.try_push(m)) osThreadYield();
    }
  };
  auto cfn = [](void* a) {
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
        osThreadYield();
      }
    }
    c->sum = sum;
  };
  JoinableThread t[4];
  const uint32_t t0 = NowCycles();
  for (int i = 0; i < 3; ++i) t[i].start("p", pfn, &ctx, osPriorityNormal);
  t[3].start("c", cfn, &ctx, osPriorityNormal);
  for (int i = 0; i < 4; ++i) t[i].join();
  PrintRow(name, NowCycles() - t0, 3 * per_prod, mem, note);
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
  auto pfn = [](void* a) {
    auto* c = static_cast<Ctx*>(a);
    typename RingT::Producer p(c->r);
    Msg64 m{};
    for (uint32_t i = 0; i < c->per_p; ++i) {
      m.seq = i;
      while (!p.try_push(m)) osThreadYield();
    }
  };
  auto cfn = [](void* a) {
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
        osThreadYield();
      }
    }
    g_sink += sum;
  };
  JoinableThread t[4];
  const uint32_t t0 = NowCycles();
  t[0].start("p0", pfn, &ctx, osPriorityNormal);
  t[1].start("p1", pfn, &ctx, osPriorityNormal);
  t[2].start("c0", cfn, &ctx, osPriorityNormal);
  t[3].start("c1", cfn, &ctx, osPriorityNormal);
  for (int i = 0; i < 4; ++i) t[i].join();
  PrintRow(name, NowCycles() - t0, 2 * per_prod, mem, note);
}

void RunSuiteX3() {
  PrintHeader("Suite X3: Keil RTX5 Single-Core MPSC 3P1C (3k msgs) & MPMC 2P2C (2k msgs)");
  {
    auto ring = std::make_unique<Rtx5MutexRing<Msg64, 64>>();
    struct Ctx {
      Rtx5MutexRing<Msg64, 64>* r;
      uint32_t per_p;
      uint32_t total;
      uint32_t sum{0};
    } ctx{ring.get(), 1000u, 3000u, 0};
    auto pfn = [](void* a) {
      auto* c = static_cast<Ctx*>(a);
      Msg64 m{};
      for (uint32_t i = 0; i < c->per_p; ++i) {
        m.seq = i;
        while (!c->r->try_push(m)) osThreadYield();
      }
    };
    auto cfn = [](void* a) {
      auto* c = static_cast<Ctx*>(a);
      Msg64 m{};
      uint32_t got = 0, sum = 0;
      while (got < c->total) {
        if (c->r->try_pop(m)) {
          sum += m.seq;
          ++got;
        } else
          osThreadYield();
      }
      c->sum = sum;
    };
    JoinableThread t[4];
    const uint32_t t0 = NowCycles();
    for (int i = 0; i < 3; ++i) t[i].start("mp", pfn, &ctx, osPriorityNormal);
    t[3].start("mc", cfn, &ctx, osPriorityNormal);
    for (int i = 0; i < 4; ++i) t[i].join();
    PrintRow("3P1C Rtx5MutexRing (64 slots)", NowCycles() - t0, 3000u, sizeof(*ring), "LOCKED(osMutex)");
    g_sink += ctx.sum;
  }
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

void BenchMainThread(void*) {
  printf("\n# zeroring v0.1.0 Single-Core RTOS Benchmark (Keil RTX5 / CMSIS-RTOS2 / Cortex-M3 mps2-an385)\n");
  printf(
      "# ZERORING_SINGLE_CORE=%d, ZERORING_USE_CMSIS_RTOS2=%d, ZERORING_HAS_RTX5_STATIC_CB=%d, kCacheLineSize=%u, "
      "ZERORING_HAS_EXCEPTIONS=%d\n",
      ZERORING_SINGLE_CORE, ZERORING_USE_CMSIS_RTOS2, ZERORING_HAS_RTX5_STATIC_CB,
      static_cast<unsigned>(zeroring::kCacheLineSize), ZERORING_HAS_EXCEPTIONS);

  CalibrateTimer();
  const bool x0_ok = RunSuiteX0();
  RunSuiteX1A();
  RunSuiteX1B();
  RunSuiteX2A();
  RunSuiteX2B();
  RunSuiteX3();

  printf("\n=== ZERORING_RTX5_BENCH_DONE (x0=%s, sink=%u) ===\n", x0_ok ? "PASS" : "FAIL",
         static_cast<unsigned>(g_sink));
  osThreadExit();
}

}  // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  osKernelInitialize();
  osThreadAttr_t attr{};
  attr.name = "main";
  attr.stack_size = 6144u;
  attr.priority = osPriorityHigh;
  osThreadNew(BenchMainThread, nullptr, &attr);
  osKernelStart();
  return 0;
}

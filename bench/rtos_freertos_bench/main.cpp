#include <FreeRTOS.h>
#include <queue.h>
#include <semphr.h>
#include <task.h>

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
#include "zeroring/static_storage.h"

static_assert(ZERORING_USE_FREERTOS == 1, "Expected native FreeRTOS backend");
static_assert(ZERORING_SINGLE_CORE == 1, "Expected single-core Cortex-M3");
static_assert(ZERORING_USE_PTHREAD == 0, "Expected pthread disabled on FreeRTOS");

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
    const uint32_t t1 = static_cast<uint32_t>(xTaskGetTickCount());
    const uint32_t cvr = *reinterpret_cast<const volatile uint32_t*>(kSystCvr) & 0x00FFFFFFu;
    const uint32_t t2 = static_cast<uint32_t>(xTaskGetTickCount());
    if (t1 == t2) {
      return t1 * reload + (reload - 1u - cvr);
    }
  }
}

void CalibrateTimer() {
  constexpr uintptr_t kSystRvr = 0xE000E014u;
  const uint32_t rvr = *reinterpret_cast<const volatile uint32_t*>(kSystRvr) & 0x00FFFFFFu;
  g_syst_reload = rvr + 1u;
  g_cyc_freq = g_syst_reload * static_cast<uint32_t>(configTICK_RATE_HZ);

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
         static_cast<unsigned>(g_syst_reload), static_cast<unsigned>(configTICK_RATE_HZ),
         static_cast<unsigned>(g_cyc_freq), static_cast<unsigned>(dt), static_cast<unsigned>(g_ticks_per_1000_insns));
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
// Joinable Task Helper
// =============================================================================
struct JoinableTask {
  void (*fn)(void*){nullptr};
  void* arg{nullptr};
  StaticSemaphore_t done_buf{};
  SemaphoreHandle_t done{nullptr};
  TaskHandle_t handle{nullptr};

  static void Trampoline(void* p) {
    auto* self = static_cast<JoinableTask*>(p);
    self->fn(self->arg);
    xSemaphoreGive(self->done);
    vTaskDelete(nullptr);
  }

  void start(const char* name, void (*f)(void*), void* a, UBaseType_t prio, uint32_t stack_words = 768u) {
    fn = f;
    arg = a;
    done = xSemaphoreCreateBinaryStatic(&done_buf);
    BaseType_t rc = xTaskCreate(Trampoline, name, stack_words, this, prio, &handle);
    if (rc != pdPASS) {
      printf("[ERROR] xTaskCreate(%s) failed!\n", name);
    }
  }

  void join() {
    if (done != nullptr) {
      xSemaphoreTake(done, portMAX_DELAY);
      vSemaphoreDelete(done);
      done = nullptr;
    }
  }
};

// =============================================================================
// Locked Baselines on Single-Core FreeRTOS
// =============================================================================
template <typename T, size_t Cap>
class IrqLockRing {
  static_assert((Cap & (Cap - 1)) == 0);

 public:
  bool try_push(const T& v, uint32_t* out_irq_ticks = nullptr) noexcept {
    const uint32_t t0 = out_irq_ticks ? NowCycles() : 0u;
    taskENTER_CRITICAL();
    if (count_ == Cap) {
      taskEXIT_CRITICAL();
      return false;
    }
    buf_[head_ & (Cap - 1)] = v;
    ++head_;
    ++count_;
    taskEXIT_CRITICAL();
    if (out_irq_ticks) *out_irq_ticks = NowCycles() - t0;
    return true;
  }

  bool try_pop(T& out) noexcept {
    taskENTER_CRITICAL();
    if (count_ == 0) {
      taskEXIT_CRITICAL();
      return false;
    }
    out = buf_[tail_ & (Cap - 1)];
    ++tail_;
    --count_;
    taskEXIT_CRITICAL();
    return true;
  }

 private:
  T buf_[Cap]{};
  uint32_t head_{0};
  uint32_t tail_{0};
  uint32_t count_{0};
};

template <typename T, size_t Cap>
class FreeRtosMutexRing {
  static_assert((Cap & (Cap - 1)) == 0);

 public:
  FreeRtosMutexRing() noexcept {
    mu_ = xSemaphoreCreateMutexStatic(&mu_buf_);
    sem_ = xSemaphoreCreateCountingStatic(Cap, 0u, &sem_buf_);
  }
  ~FreeRtosMutexRing() noexcept {
    if (sem_) vSemaphoreDelete(sem_);
    if (mu_) vSemaphoreDelete(mu_);
  }

  bool try_push(const T& v, bool give_sem = false) noexcept {
    xSemaphoreTake(mu_, portMAX_DELAY);
    if (count_ == Cap) {
      xSemaphoreGive(mu_);
      return false;
    }
    buf_[head_ & (Cap - 1)] = v;
    ++head_;
    ++count_;
    xSemaphoreGive(mu_);
    if (give_sem) xSemaphoreGive(sem_);
    return true;
  }

  bool try_pop(T& out) noexcept {
    xSemaphoreTake(mu_, portMAX_DELAY);
    if (count_ == 0) {
      xSemaphoreGive(mu_);
      return false;
    }
    out = buf_[tail_ & (Cap - 1)];
    ++tail_;
    --count_;
    xSemaphoreGive(mu_);
    return true;
  }

  bool pop_blocking(T& out) noexcept {
    xSemaphoreTake(sem_, portMAX_DELAY);
    return try_pop(out);
  }

 private:
  StaticSemaphore_t mu_buf_{};
  SemaphoreHandle_t mu_{nullptr};
  StaticSemaphore_t sem_buf_{};
  SemaphoreHandle_t sem_{nullptr};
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
  printf("\n### Suite F2B: FreeRTOS Preemptive Blocking Wakeup (300 wakeups, Cons Prio=4 > Prod Prio=2)\n\n");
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
// Suite F0: Full FreeRTOS Correctness Suite
// =============================================================================
bool RunSuiteF0() {
  printf("\n### Suite F0: FreeRTOS Correctness & Sync Verification\n\n");
  bool all_ok = true;

  // F0.1: SpscRing 1P1C blocking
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
    JoinableTask pt, ct;
    pt.start(
        "f0_sp",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          zeroring::SpscRing<uint32_t>::Producer p(c->r);
          for (uint32_t i = 0; i < 500u; ++i) {
            while (!p.try_push(i)) taskYIELD();
          }
        },
        &ctx, 2);
    ct.start(
        "f0_sc",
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
        &ctx, 3);
    pt.join();
    ct.join();
    const bool ok = (ctx.got == 500u && ctx.sum == (500u * 499u) / 2u);
    printf("- [F0.1] SpscRing 1P1C blocking (sizeof=%u): got=%u -> %s\n", static_cast<unsigned>(sizeof(*r)),
           static_cast<unsigned>(ctx.got), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // F0.2: MpscRing 2P1C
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
    JoinableTask p1, p2, ct;
    auto pfn = [](void* a) {
      auto* c = static_cast<Ctx*>(a);
      zeroring::MpscRing<uint32_t>::Producer p(c->r);
      for (uint32_t i = 1; i <= 300u; ++i) {
        while (!p.try_push(i)) taskYIELD();
      }
    };
    p1.start("f0_mp1", pfn, &ctx, 2);
    p2.start("f0_mp2", pfn, &ctx, 2);
    ct.start(
        "f0_mc",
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
        &ctx, 3);
    p1.join();
    p2.join();
    ct.join();
    const bool ok = (ctx.got == 600u && ctx.sum == 2u * (300u * 301u) / 2u);
    printf("- [F0.2] MpscRing 2P1C (sizeof=%u): got=%u -> %s\n", static_cast<unsigned>(sizeof(*r)),
           static_cast<unsigned>(ctx.got), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // F0.3: MpmcRing<TrackedObj> kDropOldest non-trivial eviction + zero leaks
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
      for (uint32_t i = 1; i <= 100u; ++i) {
        p.try_emplace(i);
      }
      uint32_t got = 0;
      while (auto b = s.try_read()) {
        while (auto ch = b.next()) got += static_cast<uint32_t>(ch.size);
      }
      ok = (got > 0 && got < 100u);
    }
    ok = ok && (TrackedObj::live.load() == 0);
    printf("- [F0.3] MpmcRing<TrackedObj,kDropOldest> non-trivial eviction: live=%d -> %s\n",
           static_cast<int>(TrackedObj::live.load()), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // F0.4: PubSubRing + ChunkPool + LatestBuffer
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
    printf("- [F0.4] PubSubRing + ChunkPool + LatestBuffer: -> %s\n", ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // F0.5: kPark + notify=ON 30ms timeout accuracy
  {
    zeroring::SpscOptions opt;
    opt.capacity = 8;
    opt.enable_notify = true;
    opt.wait_strategy = zeroring::WaitStrategy::kPark;
    opt.spin_limit = 0;
    auto r = zeroring::SpscRing<Msg64>::Create(opt);
    zeroring::SpscRing<Msg64>::Consumer c(r);
    const TickType_t t0 = xTaskGetTickCount();
    auto b = c.read_for(std::chrono::milliseconds(30));
    const uint32_t dt_ms = static_cast<uint32_t>(xTaskGetTickCount() - t0) * (1000u / configTICK_RATE_HZ);
    const bool ok = (!b) && (dt_ms >= 28u) && (dt_ms <= 120u);
    printf("- [F0.5] kPark + sem timeout (30ms): empty=%d elapsed=%ums -> %s\n", (!b ? 1 : 0),
           static_cast<unsigned>(dt_ms), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // F0.6: kSpinThenPark + notify=OFF (MonotonicNow) 30ms timeout accuracy
  {
    zeroring::SpscOptions opt;
    opt.capacity = 8;
    opt.enable_notify = false;
    opt.wait_strategy = zeroring::WaitStrategy::kSpinThenPark;
    opt.spin_limit = 16;
    opt.park_duration = std::chrono::milliseconds(5);
    auto r = zeroring::SpscRing<Msg64>::Create(opt);
    zeroring::SpscRing<Msg64>::Consumer c(r);
    const TickType_t t0 = xTaskGetTickCount();
    auto b = c.read_for(std::chrono::milliseconds(30));
    const uint32_t dt_ms = static_cast<uint32_t>(xTaskGetTickCount() - t0) * (1000u / configTICK_RATE_HZ);
    const bool ok = (!b) && (dt_ms >= 28u) && (dt_ms <= 120u);
    printf("- [F0.6] kSpinThenPark + notify=OFF (MonotonicNow 30ms): empty=%d elapsed=%ums -> %s\n", (!b ? 1 : 0),
           static_cast<unsigned>(dt_ms), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // F0.7: Multi-waiter broadcast (3 high-prio subscribers woken simultaneously by 1 low-prio producer)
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
    JoinableTask st[3], pt;
    for (int i = 0; i < 3; ++i) st[i].start("f0_sub", sfn, &sctx[i], 4);
    pt.start(
        "f0_pub",
        [](void* a) {
          auto* c = static_cast<ProdCtx*>(a);
          zeroring::MpmcRing<Msg64>::Producer p(c->ring);
          Msg64 m{};
          for (uint32_t i = 0; i < c->count; ++i) {
            m.seq = i;
            while (!p.try_push(m)) taskYIELD();
          }
        },
        &pctx, 2);
    pt.join();
    for (int i = 0; i < 3; ++i) st[i].join();
    const uint32_t exp_sum = (kMsgs * (kMsgs - 1u)) / 2u;
    const bool ok = (sctx[0].got == kMsgs && sctx[1].got == kMsgs && sctx[2].got == kMsgs && sctx[0].sum == exp_sum &&
                     sctx[1].sum == exp_sum && sctx[2].sum == exp_sum);
    printf("- [F0.7] Multi-waiter notify_all (3 high-prio subs x %u): got=[%u,%u,%u] -> %s\n",
           static_cast<unsigned>(kMsgs), static_cast<unsigned>(sctx[0].got), static_cast<unsigned>(sctx[1].got),
           static_cast<unsigned>(sctx[2].got), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  // F0.8: Real ARMv7-M NVIC IRQ0 (Handler Mode / xPortIsInsideInterrupt()==pdTRUE)
  //       waking 1 high-prio SPSC consumer AND 3 high-prio MPMC subscribers using Static*Ring!
  {
    NvicEnableIrq0(static_cast<uint8_t>(configMAX_SYSCALL_INTERRUPT_PRIORITY));

    // Part A: 1-waiter StaticSpscRing pushed from real IRQ0_Handler
    constexpr uint32_t kIsrMsgs = 40u;
    zeroring::SpscOptions sopt;
    sopt.enable_notify = true;
    sopt.wait_strategy = zeroring::WaitStrategy::kPark;
    sopt.spin_limit = 0;
    static zeroring::StaticSpscRing<uint32_t, 32> s_isr_spsc(sopt);
    static zeroring::SpscRing<uint32_t>::Producer s_isr_spsc_prod(s_isr_spsc);
    static uint32_t s_isr_next = 0u;
    static uint32_t s_isr_in_isr_hits = 0u;
    s_isr_next = 0u;
    s_isr_in_isr_hits = 0u;

    g_irq0_callback = []() {
      if (zeroring::detail::IsInIsr()) {
        ++s_isr_in_isr_hits;
      }
      if (s_isr_spsc_prod.try_push(s_isr_next)) {
        ++s_isr_next;
      }
    };

    struct IsrConsCtx {
      uint32_t got{0};
      uint32_t sum{0};
    } cctx{};
    JoinableTask ct;
    ct.start(
        "f0_ic",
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
        &cctx, 4);

    // Lower current trigger work via a low-prio helper task so consumer (prio 4) blocks first,
    // then immediately preempts on IRQ0 exit via portYIELD_FROM_ISR!
    JoinableTask trig;
    trig.start(
        "f0_it",
        [](void*) {
          while (s_isr_next < kIsrMsgs) {
            NvicTriggerIrq0();
            taskYIELD();
          }
        },
        nullptr, 2);
    trig.join();
    ct.join();
    g_irq0_callback = nullptr;

    const bool ok_spsc =
        (cctx.got == kIsrMsgs && cctx.sum == (kIsrMsgs * (kIsrMsgs - 1u)) / 2u && s_isr_in_isr_hits >= kIsrMsgs);

    // Part B: 3-waiter StaticMpmcRing broadcast pushed from real IRQ0_Handler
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
    JoinableTask st[3], mtrig;
    for (int i = 0; i < 3; ++i) st[i].start("f0_is", sfn, &sctx[i], 4);
    mtrig.start(
        "f0_im",
        [](void*) {
          while (s_mpmc_next < kMultiMsgs) {
            NvicTriggerIrq0();
            taskYIELD();
          }
        },
        nullptr, 2);
    mtrig.join();
    for (int i = 0; i < 3; ++i) st[i].join();
    g_irq0_callback = nullptr;

    const uint32_t exp_msum = (kMultiMsgs * (kMultiMsgs - 1u)) / 2u;
    const bool ok_mpmc = (sctx[0].got == kMultiMsgs && sctx[1].got == kMultiMsgs && sctx[2].got == kMultiMsgs &&
                          sctx[0].sum == exp_msum && sctx[1].sum == exp_msum && sctx[2].sum == exp_msum &&
                          s_mpmc_isr_hits >= kMultiMsgs);
    const bool ok = ok_spsc && ok_mpmc;
    printf(
        "- [F0.8] Real NVIC IRQ0 FromISR wakeup (1W StaticSpsc=%u/%u, 3W StaticMpmc=[%u,%u,%u], isr_hits=%u+%u) -> "
        "%s\n",
        static_cast<unsigned>(cctx.got), static_cast<unsigned>(kIsrMsgs), static_cast<unsigned>(sctx[0].got),
        static_cast<unsigned>(sctx[1].got), static_cast<unsigned>(sctx[2].got),
        static_cast<unsigned>(s_isr_in_isr_hits), static_cast<unsigned>(s_mpmc_isr_hits), ok ? "PASS" : "FAIL");
    all_ok &= ok;
  }

  printf("- Suite F0 Result: %s\n", all_ok ? "ALL_PASS" : "FAILED");
  return all_ok;
}

// =============================================================================
// Suite F1A: Pure Per-Op Cost (64B, 5k ops)
// =============================================================================
void RunSuiteF1A() {
  PrintHeader("Suite F1A: FreeRTOS Single-Core Pure Per-Op Cost (64B, 5k push+pop)");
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
    snprintf(note, sizeof(note), "LOCKED(critical), irq_off~%u insns", static_cast<unsigned>(TicksToInsns(irq_t)));
    PrintRow("IrqLockRing (taskENTER_CRITICAL)", NowCycles() - t0, N, sizeof(*r), note);
    g_sink += sum;
  }
  {
    auto r = std::make_unique<FreeRtosMutexRing<Msg64, 32>>();
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      r->try_push(src);
      r->try_pop(dst);
      sum += dst.seq;
    }
    PrintRow("FreeRtosMutexRing (xSemaphoreMutex)", NowCycles() - t0, N, sizeof(*r), "LOCKED(FreeRTOS mutex)");
    g_sink += sum;
  }
  {
    StaticQueue_t q_cb{};
    auto q_buf = std::make_unique<uint8_t[]>(32u * sizeof(Msg64));
    QueueHandle_t q = xQueueCreateStatic(32u, sizeof(Msg64), q_buf.get(), &q_cb);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src.seq = i;
      xQueueSend(q, &src, 0);
      xQueueReceive(q, &dst, 0);
      sum += dst.seq;
    }
    PrintRow("FreeRTOS xQueue (non-blocking)", NowCycles() - t0, N, sizeof(q_cb) + 32u * sizeof(Msg64),
             "LOCKED(kernel critical + 2x copy)");
    vQueueDelete(q);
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
// Suite F1B: 1 KiB Payload — Cost vs IRQ-Off Window
// =============================================================================
void RunSuiteF1B() {
  PrintHeader("Suite F1B: FreeRTOS 1 KiB Payload — Cost vs IRQ-Off Window (1k ops)");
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
    StaticQueue_t q_cb{};
    auto q_buf = std::make_unique<uint8_t[]>(4u * sizeof(Blob1K));
    QueueHandle_t q = xQueueCreateStatic(4u, sizeof(Blob1K), q_buf.get(), &q_cb);
    uint32_t sum = 0;
    const uint32_t t0 = NowCycles();
    for (uint32_t i = 0; i < N; ++i) {
      src->seq = i;
      xQueueSend(q, src.get(), 0);
      xQueueReceive(q, dst.get(), 0);
      sum += dst->seq + dst->body[0];
    }
    PrintRow("FreeRTOS xQueue<Blob1K>", NowCycles() - t0, N, sizeof(q_cb) + 4u * sizeof(Blob1K),
             "IRQ masked during 1KiB copy!");
    vQueueDelete(q);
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
// Suite F2A: 1P1C 2-Task Pipeline (64B, 4k msgs, equal prio)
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
  JoinableTask pt, ct;
  const uint32_t t0 = NowCycles();
  pt.start(
      "p",
      [](void* a) {
        auto* c = static_cast<Ctx*>(a);
        typename RingT::Producer p(c->r);
        Msg64 m{};
        for (uint32_t i = 0; i < c->n; ++i) {
          m.seq = i;
          while (!p.try_push(m)) taskYIELD();
        }
      },
      &ctx, 2);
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
            taskYIELD();
          }
        }
        c->sum = sum;
      },
      &ctx, 2);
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
  JoinableTask pt, ct;
  const uint32_t t0 = NowCycles();
  pt.start(
      "p",
      [](void* a) {
        auto* c = static_cast<Ctx*>(a);
        Msg64 m{};
        for (uint32_t i = 0; i < c->n; ++i) {
          m.seq = i;
          while (!c->r->try_push(m)) taskYIELD();
        }
      },
      &ctx, 2);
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
            taskYIELD();
        }
        c->sum = sum;
      },
      &ctx, 2);
  pt.join();
  ct.join();
  PrintRow(name, NowCycles() - t0, total, sizeof(*ring), note);
  g_sink += ctx.sum;
}

void RunSuiteF2A() {
  PrintHeader("Suite F2A: FreeRTOS Single-Core 1P1C 2-Task Pipeline (64B, 4k msgs)");
  constexpr uint32_t N = 4000u;
  Run1P1CLocked<IrqLockRing<Msg64, 32>>("IrqLockRing (32 slots)", N, "LOCKED(critical)");
  Run1P1CLocked<FreeRtosMutexRing<Msg64, 32>>("FreeRtosMutexRing (32 slots)", N, "LOCKED(mutex)");
  {
    StaticQueue_t q_cb{};
    auto q_buf = std::make_unique<uint8_t[]>(32u * sizeof(Msg64));
    QueueHandle_t q = xQueueCreateStatic(32u, sizeof(Msg64), q_buf.get(), &q_cb);
    struct Ctx {
      QueueHandle_t q;
      uint32_t n;
      uint32_t sum{0};
    } ctx{q, N, 0};
    JoinableTask pt, ct;
    const uint32_t t0 = NowCycles();
    pt.start(
        "qp",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          Msg64 m{};
          for (uint32_t i = 0; i < c->n; ++i) {
            m.seq = i;
            while (xQueueSend(c->q, &m, 0) != pdTRUE) taskYIELD();
          }
        },
        &ctx, 2);
    ct.start(
        "qc",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          Msg64 m{};
          uint32_t got = 0, sum = 0;
          while (got < c->n) {
            if (xQueueReceive(c->q, &m, 0) == pdTRUE) {
              sum += m.seq;
              ++got;
            } else
              taskYIELD();
          }
          c->sum = sum;
        },
        &ctx, 2);
    pt.join();
    ct.join();
    PrintRow("FreeRTOS xQueue (32 slots)", NowCycles() - t0, N, sizeof(q_cb) + 32u * sizeof(Msg64),
             "LOCKED(kernel queue)");
    vQueueDelete(q);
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
// Suite F2B: Preemptive Blocking Wakeup (Cons Prio=4 > Prod Prio=2)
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
  JoinableTask ct, pt;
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
      &ctx, 4);
  pt.start(
      "wp",
      [](void* a) {
        auto* c = static_cast<Ctx*>(a);
        typename RingT::Producer p(c->r);
        Msg64 m{};
        for (uint32_t i = 0; i < c->n; ++i) {
          m.seq = i;
          m.send_cyc = NowCycles();
          while (!p.try_push(m)) taskYIELD();
        }
      },
      &ctx, 2);
  pt.join();
  ct.join();
  PrintWakeRow(name, ctx.lat, note);
}

void RunSuiteF2B() {
  PrintWakeHeader();
  constexpr uint32_t N = 300u;

  // 1. FreeRTOS native xQueue blocking
  {
    StaticQueue_t q_cb{};
    auto q_buf = std::make_unique<uint8_t[]>(16u * sizeof(Msg64));
    QueueHandle_t q = xQueueCreateStatic(16u, sizeof(Msg64), q_buf.get(), &q_cb);
    struct Ctx {
      QueueHandle_t q;
      uint32_t n;
      std::vector<uint32_t> lat;
    } ctx{q, N, {}};
    ctx.lat.reserve(N);
    JoinableTask ct, pt;
    ct.start(
        "wqc",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          Msg64 m{};
          for (uint32_t i = 0; i < c->n; ++i) {
            xQueueReceive(c->q, &m, portMAX_DELAY);
            c->lat.push_back(NowCycles() - m.send_cyc);
          }
        },
        &ctx, 4);
    pt.start(
        "wqp",
        [](void* a) {
          auto* c = static_cast<Ctx*>(a);
          Msg64 m{};
          for (uint32_t i = 0; i < c->n; ++i) {
            m.seq = i;
            m.send_cyc = NowCycles();
            xQueueSend(c->q, &m, portMAX_DELAY);
          }
        },
        &ctx, 2);
    pt.join();
    ct.join();
    PrintWakeRow("FreeRTOS xQueue (portMAX_DELAY)", ctx.lat, "native kernel queue wakeup");
    vQueueDelete(q);
  }

  // 2. FreeRtosMutexRing + xSemaphore
  {
    auto r = std::make_unique<FreeRtosMutexRing<Msg64, 16>>();
    struct Ctx {
      FreeRtosMutexRing<Msg64, 16>* r;
      uint32_t n;
      std::vector<uint32_t> lat;
    } ctx{r.get(), N, {}};
    ctx.lat.reserve(N);
    JoinableTask ct, pt;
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
        &ctx, 4);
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
        &ctx, 2);
    pt.join();
    ct.join();
    PrintWakeRow("FreeRtosMutexRing + xSemaphore", ctx.lat, "native mutex + counting sem");
  }

  // 3. zeroring mutex-free FreeRTOS Eventcount
  {
    zeroring::SpscOptions opt;
    opt.capacity = 16;
    RunPreemptWakeZeroring<zeroring::SpscRing<Msg64>>("SpscRing (Eventcount)", opt, N, "FreeRTOS sem Eventcount");
  }
  {
    zeroring::MpscOptions opt;
    opt.capacity_bytes = 2048;
    RunPreemptWakeZeroring<zeroring::MpscRing<Msg64>>("MpscRing (Eventcount)", opt, N, "FreeRTOS sem Eventcount");
  }
  {
    zeroring::MpmcOptions opt;
    opt.capacity_bytes = 2048;
    RunPreemptWakeZeroring<zeroring::MpmcRing<Msg64>>("MpmcRing (Eventcount)", opt, N, "FreeRTOS sem Eventcount");
  }
}

// =============================================================================
// Suite F3: MPSC 3P1C (3k msgs) & MPMC 2P2C (2k msgs)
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
      while (!p.try_push(m)) taskYIELD();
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
        taskYIELD();
      }
    }
    c->sum = sum;
  };
  JoinableTask t[4];
  const uint32_t t0 = NowCycles();
  for (int i = 0; i < 3; ++i) t[i].start("p", pfn, &ctx, 2);
  t[3].start("c", cfn, &ctx, 2);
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
      while (!p.try_push(m)) taskYIELD();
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
        taskYIELD();
      }
    }
    g_sink += sum;
  };
  JoinableTask t[4];
  const uint32_t t0 = NowCycles();
  t[0].start("p0", pfn, &ctx, 2);
  t[1].start("p1", pfn, &ctx, 2);
  t[2].start("c0", cfn, &ctx, 2);
  t[3].start("c1", cfn, &ctx, 2);
  for (int i = 0; i < 4; ++i) t[i].join();
  PrintRow(name, NowCycles() - t0, 2 * per_prod, mem, note);
}

void RunSuiteF3() {
  PrintHeader("Suite F3: FreeRTOS Single-Core MPSC 3P1C (3k msgs) & MPMC 2P2C (2k msgs)");
  {
    auto ring = std::make_unique<FreeRtosMutexRing<Msg64, 64>>();
    struct Ctx {
      FreeRtosMutexRing<Msg64, 64>* r;
      uint32_t per_p;
      uint32_t total;
      uint32_t sum{0};
    } ctx{ring.get(), 1000u, 3000u, 0};
    auto pfn = [](void* a) {
      auto* c = static_cast<Ctx*>(a);
      Msg64 m{};
      for (uint32_t i = 0; i < c->per_p; ++i) {
        m.seq = i;
        while (!c->r->try_push(m)) taskYIELD();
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
          taskYIELD();
      }
      c->sum = sum;
    };
    JoinableTask t[4];
    const uint32_t t0 = NowCycles();
    for (int i = 0; i < 3; ++i) t[i].start("mp", pfn, &ctx, 2);
    t[3].start("mc", cfn, &ctx, 2);
    for (int i = 0; i < 4; ++i) t[i].join();
    PrintRow("3P1C FreeRtosMutexRing (64 slots)", NowCycles() - t0, 3000u, sizeof(*ring), "LOCKED(mutex)");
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

void BenchMainTask(void*) {
  printf("\n# zeroring v0.1.0 Single-Core RTOS Benchmark (FreeRTOS V11.1.0 / Cortex-M3 mps2-an385)\n");
  printf("# ZERORING_SINGLE_CORE=%d, ZERORING_USE_FREERTOS=%d, kCacheLineSize=%u, ZERORING_HAS_EXCEPTIONS=%d\n",
         ZERORING_SINGLE_CORE, ZERORING_USE_FREERTOS, static_cast<unsigned>(zeroring::kCacheLineSize),
         ZERORING_HAS_EXCEPTIONS);

  CalibrateTimer();
  const bool f0_ok = RunSuiteF0();
  RunSuiteF1A();
  RunSuiteF1B();
  RunSuiteF2A();
  RunSuiteF2B();
  RunSuiteF3();

  printf("\n=== ZERORING_FREERTOS_BENCH_DONE (f0=%s, sink=%u) ===\n", f0_ok ? "PASS" : "FAIL",
         static_cast<unsigned>(g_sink));
  vTaskDelete(nullptr);
}

}  // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  xTaskCreate(BenchMainTask, "main", 2048u, nullptr, 5, nullptr);
  vTaskStartScheduler();
  return 0;
}

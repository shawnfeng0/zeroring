#include <cstddef>
#include <cstdint>
#include <cstdio>

#include "zeroring/shm_ring.h"

#if defined(__unix__) || defined(__APPLE__)
#include <sys/wait.h>
#include <unistd.h>

#include <string>

#include "zeroring/posix_shm.h"
#endif

// Shared-Memory / Inter-Core IPC Example:
// 1. Bare-metal / Multi-Core MCU pattern (e.g. BES2800/2810 M55 <-> BTH/STAR-MC1/DSP):
//    - Single contiguous shared SRAM block, zero pointers, 0-CAS (no LDREX/STREX required),
//      pluggable Mailbox doorbell hook.
// 2. Linux / POSIX multi-process zero-copy IPC (`shm_open` + `mmap` + `fork()`).

namespace {

struct IpcSample {
  uint32_t seq;
  int32_t value;
};

constexpr size_t kMcuLine = 32u;
constexpr size_t kMcuSpscBytes = zeroring::ShmSpscRing<IpcSample, kMcuLine>::RequiredBufferBytes(16);
alignas(kMcuLine) std::byte g_shared_sram_nc[kMcuSpscBytes]{};

uint32_t g_mailbox_irqs = 0u;
void SimulatedMailboxIrq(void*) noexcept { ++g_mailbox_irqs; }

}  // namespace

int main() {
  // Part 1: Multi-Core MCU Shared SRAM pattern (0-CAS, zero heap, pluggable Mailbox doorbell)
  {
    auto core0_ring =
        zeroring::ShmSpscRing<IpcSample, kMcuLine>::CreateInPlace(g_shared_sram_nc, sizeof(g_shared_sram_nc), 16);
    auto core1_ring =
        zeroring::ShmSpscRing<IpcSample, kMcuLine>::AttachExisting(g_shared_sram_nc, sizeof(g_shared_sram_nc));
    if (!core0_ring || !core1_ring) {
      std::printf("SHM init/attach failed!\n");
      return 1;
    }

    zeroring::ShmSpscRing<IpcSample, kMcuLine>::Producer prod(core0_ring, zeroring::ShmDoorbell{&SimulatedMailboxIrq},
                                                              zeroring::ShmDoorbellMode::kOnWaiter);
    zeroring::ShmSpscRing<IpcSample, kMcuLine>::Consumer cons(core1_ring);

    for (uint32_t i = 1; i <= 8u; ++i) {
      (void)prod.try_push(IpcSample{i, static_cast<int32_t>(i * 100)});
    }
    uint32_t count = 0;
    int32_t sum = 0;
    if (auto b = cons.try_read()) {
      while (auto ch = b.next()) {
        for (size_t i = 0; i < ch.size; ++i) {
          sum += ch.data[i].value;
          ++count;
        }
      }
      b.release();
    }
    std::printf("[InterCore SRAM] rx=%u sum=%d total_bytes=%u mailbox_irqs=%u\n", static_cast<unsigned>(count),
                static_cast<int>(sum), static_cast<unsigned>(core0_ring.total_bytes()),
                static_cast<unsigned>(g_mailbox_irqs));
  }

#if defined(__unix__) || defined(__APPLE__)
  // Part 2: Real Linux/POSIX multi-process zero-copy IPC via shm_open + mmap + fork()
  {
    constexpr size_t kCap = 64;
    constexpr size_t kBytes = zeroring::ShmSpscRing<IpcSample, 64>::RequiredBufferBytes(kCap);
    const std::string name = "/zr_example_ipc_" + std::to_string(static_cast<long>(::getpid()));
    zeroring::PosixShmRegion::UnlinkNamed(name.c_str());

    auto reg = zeroring::PosixShmRegion::CreateNamed(name.c_str(), kBytes, /*unlink_on_destroy=*/true);
    auto parent_ring = zeroring::ShmSpscRing<IpcSample, 64>::CreateInPlace(reg.data(), reg.size(), kCap);
    if (!reg || !parent_ring) {
      std::printf("PosixShmRegion creation failed!\n");
      return 1;
    }

    const pid_t pid = ::fork();
    if (pid < 0) {
      std::printf("fork() failed!\n");
      return 1;
    }
    if (pid == 0) {
      auto child_reg = zeroring::PosixShmRegion::OpenNamed(name.c_str(), kBytes);
      auto child_ring = zeroring::ShmSpscRing<IpcSample, 64>::AttachExisting(child_reg.data(), child_reg.size());
      zeroring::ShmSpscRing<IpcSample, 64>::Producer prod(child_ring);
      for (uint32_t i = 1; i <= 100u; ++i) {
        while (!prod.try_push(IpcSample{i, static_cast<int32_t>(i * 2)})) {
          ::sched_yield();
        }
      }
      prod.notify_close();
      ::_exit(0);
    }

    zeroring::ShmSpscRing<IpcSample, 64>::Consumer cons(parent_ring);
    uint32_t got = 0;
    int64_t sum = 0;
    while (got < 100u) {
      IpcSample s{};
      if (cons.try_pop(s)) {
        sum += s.value;
        ++got;
      } else {
        ::sched_yield();
      }
    }
    int status = 0;
    ::waitpid(pid, &status, 0);
    std::printf("[PosixSHM IPC] child_exit=%d rx=%u sum=%lld\n", WIFEXITED(status) ? WEXITSTATUS(status) : -1,
                static_cast<unsigned>(got), static_cast<long long>(sum));
  }
#endif

  return 0;
}

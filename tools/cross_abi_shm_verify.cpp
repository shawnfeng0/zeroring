#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>

#include "zeroring/posix_shm.h"
#include "zeroring/shm_ring.h"

namespace {

constexpr size_t kOffSpsc = 0x0000u;
constexpr size_t kLenSpsc = 0x1000u;
constexpr size_t kOffPubSub = 0x1000u;
constexpr size_t kLenPubSub = 0x1000u;
constexpr size_t kOffLatest = 0x2000u;
constexpr size_t kLenLatest = 0x1000u;
constexpr size_t kOffFrame = 0x3000u;
constexpr size_t kLenFrame = 0x2000u;
constexpr size_t kOffSlot = 0x5000u;
constexpr size_t kLenSlot = 0x2000u;
constexpr size_t kOffVar = 0x7000u;
constexpr size_t kLenVar = 0x2000u;
constexpr size_t kTotalFileBytes = 0x9000u;

int RunWrite(const char* path) {
  auto region = zeroring::PosixShmRegion::CreateFile(path, kTotalFileBytes, /*unlink_on_destroy=*/false);
  if (!region.valid()) {
    std::fprintf(stderr, "CreateFile failed: %s\n", path);
    return 1;
  }
  auto* base = static_cast<std::byte*>(region.data());

  // 1. ShmSpscRing
  auto spsc = zeroring::ShmSpscRing<uint32_t, 64>::CreateInPlace(base + kOffSpsc, kLenSpsc, 16u);
  if (!spsc.valid()) return 2;
  {
    zeroring::ShmSpscRing<uint32_t, 64>::Producer p(spsc);
    for (uint32_t i = 1u; i <= 5u; ++i) {
      if (!p.try_push(0x1000u + i)) return 3;
    }
  }

  // 2. ShmPubSubRing
  auto pubsub = zeroring::ShmPubSubRing<uint32_t, 64>::CreateInPlace(base + kOffPubSub, kLenPubSub, 512u);
  if (!pubsub.valid()) return 4;
  {
    zeroring::ShmPubSubRing<uint32_t, 64>::Publisher pub(pubsub);
    const uint32_t batch[3] = {0xAA01u, 0xAA02u, 0xAA03u};
    if (!pub.try_publish_batch(batch, 3u)) return 5;
  }

  // 3. ShmLatestSlot
  auto latest = zeroring::ShmLatestSlot<uint32_t, 64>::CreateInPlace(base + kOffLatest, kLenLatest);
  if (!latest.valid()) return 6;
  latest.write(0xCAFEBABEu);

  // 4. ShmFramePool
  zeroring::ShmFramePoolOptions fopt{64u, 4u, 64u, 2u};
  auto fpool = zeroring::ShmFramePool<uint32_t, 64>::CreateInPlace(base + kOffFrame, kLenFrame, fopt);
  if (!fpool.valid()) return 7;
  {
    zeroring::ShmFramePool<uint32_t, 64>::Writer w(fpool, 101u);
    const uint32_t payload[2] = {0x11223344u, 0x55667788u};
    if (!w.try_publish(payload, sizeof(payload), 0x42u)) return 8;
  }

  // 5. ShmMpmcSlotRing
  zeroring::ShmMpmcSlotOptions sopt{};
  sopt.payload_size = 16u;
  sopt.queue_depth = 4u;
  sopt.max_tracked_consumers = 4u;
  auto sring = zeroring::ShmMpmcSlotRing<uint32_t, 64>::CreateInPlace(base + kOffSlot, kLenSlot, sopt);
  if (!sring.valid()) return 9;
  {
    zeroring::ShmMpmcSlotRing<uint32_t, 64>::Writer w(sring, 102u);
    const uint32_t payload[4] = {10u, 20u, 30u, 40u};
    if (!w.try_publish(payload, 0x77u)) return 10;
  }

  // 6. ShmMpmcVarRing
  zeroring::ShmMpmcVarOptions vopt{};
  vopt.arena_bytes = 512u;
  vopt.max_payload_bytes = 64u;
  vopt.queue_depth = 4u;
  vopt.max_readers = 4u;
  vopt.max_tracked_consumers = 4u;
  auto vring = zeroring::ShmMpmcVarRing<uint32_t, 64>::CreateInPlace(base + kOffVar, kLenVar, vopt);
  if (!vring.valid()) return 11;
  {
    zeroring::ShmMpmcVarRing<uint32_t, 64>::Writer w(vring, 103u);
    const char msg[] = "cross_abi_32_64_ok";
    if (!w.try_publish(msg, static_cast<uint32_t>(sizeof(msg)), 0x99u)) return 12;
  }

  std::printf("[cross_abi_shm_verify] WRITE OK (sizeof(void*)=%zu)\n", sizeof(void*));
  return 0;
}

int RunRead(const char* path) {
  auto region = zeroring::PosixShmRegion::OpenFile(path, kTotalFileBytes);
  if (!region.valid()) {
    std::fprintf(stderr, "OpenFile failed: %s\n", path);
    return 20;
  }
  auto* base = static_cast<std::byte*>(region.data());

  // 1. ShmSpscRing
  auto spsc = zeroring::ShmSpscRing<uint32_t, 64>::AttachExisting(base + kOffSpsc, kLenSpsc);
  if (!spsc.valid() || spsc.inspect().readable != 5u) return 21;
  {
    zeroring::ShmSpscRing<uint32_t, 64>::Consumer c(spsc);
    for (uint32_t i = 1u; i <= 5u; ++i) {
      uint32_t v = 0u;
      if (!c.try_pop(v) || v != (0x1000u + i)) return 22;
    }
  }

  // 2. ShmPubSubRing (AttachReadOnly!)
  auto pubsub = zeroring::ShmPubSubRing<uint32_t, 64>::AttachReadOnly(base + kOffPubSub, kLenPubSub);
  if (!pubsub.valid() || !pubsub.inspect().read_only) return 23;
  {
    zeroring::ShmPubSubRing<uint32_t, 64>::Subscriber sub(pubsub, zeroring::SubscribeStart::kOldestAvailable);
    uint32_t out[4]{};
    auto rr = sub.try_read(out, 4u);
    if (!rr || rr.count != 3u || out[0] != 0xAA01u || out[1] != 0xAA02u || out[2] != 0xAA03u) return 24;
  }

  // 3. ShmLatestSlot (AttachReadOnly!)
  auto latest = zeroring::ShmLatestSlot<uint32_t, 64>::AttachReadOnly(base + kOffLatest, kLenLatest);
  if (!latest.valid() || !latest.inspect().has_value || latest.inspect().published_seq != 1u) return 25;
  {
    uint32_t v = 0u;
    if (!latest.try_read(v) || v != 0xCAFEBABEu) return 26;
  }

  // 4. ShmFramePool
  auto fpool = zeroring::ShmFramePool<uint32_t, 64>::AttachExisting(base + kOffFrame, kLenFrame);
  if (!fpool.valid() || fpool.inspect().published_count != 1u) return 27;
  {
    zeroring::ShmFramePool<uint32_t, 64>::Reader r(fpool, zeroring::SubscribeStart::kOldestAvailable);
    auto v = r.try_take();
    if (!v.valid() || v.meta() != 0x42u || v.size() != 8u) return 28;
    uint32_t got[2]{};
    std::memcpy(got, v.data(), sizeof(got));
    if (got[0] != 0x11223344u || got[1] != 0x55667788u) return 29;
  }

  // 5. ShmMpmcSlotRing
  auto sring = zeroring::ShmMpmcSlotRing<uint32_t, 64>::AttachExisting(base + kOffSlot, kLenSlot);
  if (!sring.valid() || sring.inspect().published_count != 1u) return 30;
  {
    zeroring::ShmMpmcSlotRing<uint32_t, 64>::Reader r(
        sring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable));
    uint32_t got[4]{};
    zeroring::ShmMpmcSlotRing<uint32_t, 64>::SampleInfo info{};
    if (!r.try_take(got, &info) || info.meta != 0x77u || got[0] != 10u || got[3] != 40u) return 31;
  }

  // 6. ShmMpmcVarRing
  auto vring = zeroring::ShmMpmcVarRing<uint32_t, 64>::AttachExisting(base + kOffVar, kLenVar);
  if (!vring.valid() || vring.inspect().published_count != 1u) return 32;
  {
    zeroring::ShmMpmcVarRing<uint32_t, 64>::Reader r(
        vring, zeroring::ShmMpmcReaderOptions::Standalone(zeroring::SubscribeStart::kOldestAvailable));
    auto v = r.try_take();
    if (!v.valid() || v.meta() != 0x99u || v.size() != 19u) return 33;
    if (std::memcmp(v.data(), "cross_abi_32_64_ok", 19u) != 0) return 34;
  }

  std::printf("[cross_abi_shm_verify] READ OK (sizeof(void*)=%zu)\n", sizeof(void*));
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  std::string mode;
  std::string path;
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg.rfind("--mode=", 0) == 0) {
      mode = arg.substr(7);
    } else if (arg.rfind("--path=", 0) == 0) {
      path = arg.substr(7);
    }
  }
  if (path.empty() || (mode != "write" && mode != "read")) {
    std::fprintf(stderr, "Usage: %s --mode=write|read --path=<shm_file>\n", argv[0]);
    return 64;
  }
  return (mode == "write") ? RunWrite(path.c_str()) : RunRead(path.c_str());
}

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <unordered_map>

#include "zeroring/dma_ring.h"

namespace {

constexpr size_t kSimLineBytes = 32u;

struct alignas(kSimLineBytes) DmaFrame64 {
  uint32_t seq;
  uint32_t tag;
  std::array<uint8_t, 56> payload;
};
static_assert(sizeof(DmaFrame64) == 64u);
static_assert((sizeof(DmaFrame64) % kSimLineBytes) == 0u);

// =============================================================================
// Host 32-Byte Write-Back D-Cache Simulator
// =============================================================================
// Models a Cortex-M7 / M55 / M85 32 B Write-Back D-Cache over a real memory
// region:
//   - CPU reads/writes go through the cache (writes mark lines dirty without
//     updating backing RAM until `clean` / `clean_invalidate` / dirty eviction).
//   - DMA reads/writes bypass the cache and access backing RAM directly.
//   - `simulate_dirty_eviction()` flushes any dirty lines to RAM (modeling
//     cache capacity conflict evicting a stale dirty line over incoming DMA).
//   - `simulate_speculative_prefetch(addr, len)` loads RAM into clean cache
//     lines (modeling Cortex-M7 speculative read-ahead before DMA finishes).
class WriteBackDCache32 {
 public:
  struct Line {
    bool valid{false};
    bool dirty{false};
    std::array<uint8_t, kSimLineBytes> data{};
  };

  static WriteBackDCache32*& Active() noexcept {
    static WriteBackDCache32* inst = nullptr;
    return inst;
  }

  void bind_region(void* ram_base, size_t ram_bytes, const void* forbidden_ctrl_addr) noexcept {
    ram_base_ = reinterpret_cast<uintptr_t>(ram_base);
    ram_bytes_ = ram_bytes;
    ctrl_line_ = reinterpret_cast<uintptr_t>(forbidden_ctrl_addr) & ~(kSimLineBytes - 1u);
    lines_.clear();
    clean_calls = 0u;
    invalidate_calls = 0u;
    clean_invalidate_calls = 0u;
    touched_ctrl_line = false;
    Active() = this;
  }

  void unbind() noexcept {
    if (Active() == this) Active() = nullptr;
  }

  void cpu_write(void* addr, const void* src, size_t len) noexcept {
    const uintptr_t base = reinterpret_cast<uintptr_t>(addr);
    const auto* in = static_cast<const uint8_t*>(src);
    for (size_t i = 0u; i < len; ++i) {
      const uintptr_t a = base + i;
      const uintptr_t line_addr = a & ~(kSimLineBytes - 1u);
      Line& line = ensure_loaded(line_addr);
      line.data[a - line_addr] = in[i];
      line.dirty = true;
    }
  }

  void cpu_read(const void* addr, void* dst, size_t len) noexcept {
    const uintptr_t base = reinterpret_cast<uintptr_t>(addr);
    auto* out = static_cast<uint8_t*>(dst);
    for (size_t i = 0u; i < len; ++i) {
      const uintptr_t a = base + i;
      const uintptr_t line_addr = a & ~(kSimLineBytes - 1u);
      Line& line = ensure_loaded(line_addr);
      out[i] = line.data[a - line_addr];
    }
  }

  // DMA writes directly to backing RAM, bypassing D-Cache.
  void dma_write_ram(void* addr, const void* src, size_t len) noexcept { std::memcpy(addr, src, len); }

  // DMA reads directly from backing RAM, bypassing D-Cache.
  void dma_read_ram(const void* addr, void* dst, size_t len) noexcept { std::memcpy(dst, addr, len); }

  // Models random cache-set conflict evicting all dirty lines back to RAM.
  void simulate_dirty_eviction() noexcept {
    for (auto& kv : lines_) {
      if (kv.second.valid && kv.second.dirty) {
        std::memcpy(reinterpret_cast<void*>(kv.first), kv.second.data.data(), kSimLineBytes);
        kv.second.dirty = false;
        kv.second.valid = false;
      }
    }
  }

  // Models Cortex-M7/M55 speculative prefetch pulling RAM into D-Cache lines.
  void simulate_speculative_prefetch(const void* addr, size_t len) noexcept {
    const uintptr_t start = reinterpret_cast<uintptr_t>(addr) & ~(kSimLineBytes - 1u);
    const uintptr_t end = (reinterpret_cast<uintptr_t>(addr) + len + kSimLineBytes - 1u) & ~(kSimLineBytes - 1u);
    for (uintptr_t line_addr = start; line_addr < end; line_addr += kSimLineBytes) {
      (void)ensure_loaded(line_addr);
    }
  }

  void clean(void* addr, size_t len) noexcept {
    ++clean_calls;
    for_each_line(addr, len, [&](uintptr_t line_addr) noexcept {
      auto it = lines_.find(line_addr);
      if (it != lines_.end() && it->second.valid && it->second.dirty) {
        std::memcpy(reinterpret_cast<void*>(line_addr), it->second.data.data(), kSimLineBytes);
        it->second.dirty = false;
      }
    });
  }

  void invalidate(void* addr, size_t len) noexcept {
    ++invalidate_calls;
    for_each_line(addr, len, [&](uintptr_t line_addr) noexcept {
      auto it = lines_.find(line_addr);
      if (it != lines_.end()) {
        it->second.valid = false;
        it->second.dirty = false;
      }
    });
  }

  void clean_invalidate(void* addr, size_t len) noexcept {
    ++clean_invalidate_calls;
    for_each_line(addr, len, [&](uintptr_t line_addr) noexcept {
      auto it = lines_.find(line_addr);
      if (it != lines_.end()) {
        if (it->second.valid && it->second.dirty) {
          std::memcpy(reinterpret_cast<void*>(line_addr), it->second.data.data(), kSimLineBytes);
        }
        it->second.valid = false;
        it->second.dirty = false;
      }
    });
  }

  uint32_t clean_calls{0u};
  uint32_t invalidate_calls{0u};
  uint32_t clean_invalidate_calls{0u};
  bool touched_ctrl_line{false};

 private:
  Line& ensure_loaded(uintptr_t line_addr) noexcept {
    auto& line = lines_[line_addr];
    if (!line.valid) {
      std::memcpy(line.data.data(), reinterpret_cast<const void*>(line_addr), kSimLineBytes);
      line.valid = true;
      line.dirty = false;
    }
    return line;
  }

  template <typename Fn>
  void for_each_line(void* addr, size_t len, Fn&& fn) noexcept {
    const uintptr_t start = reinterpret_cast<uintptr_t>(addr) & ~(kSimLineBytes - 1u);
    const uintptr_t end = (reinterpret_cast<uintptr_t>(addr) + len + kSimLineBytes - 1u) & ~(kSimLineBytes - 1u);
    for (uintptr_t line_addr = start; line_addr < end; line_addr += kSimLineBytes) {
      if (line_addr == ctrl_line_) {
        touched_ctrl_line = true;
      }
      fn(line_addr);
    }
  }

  uintptr_t ram_base_{0u};
  size_t ram_bytes_{0u};
  uintptr_t ctrl_line_{0u};
  std::unordered_map<uintptr_t, Line> lines_;
};

struct SimDCacheOps {
  static void clean(void* addr, size_t bytes) noexcept {
    if (auto* c = WriteBackDCache32::Active()) c->clean(addr, bytes);
  }
  static void invalidate(void* addr, size_t bytes) noexcept {
    if (auto* c = WriteBackDCache32::Active()) c->invalidate(addr, bytes);
  }
  static void clean_invalidate(void* addr, size_t bytes) noexcept {
    if (auto* c = WriteBackDCache32::Active()) c->clean_invalidate(addr, bytes);
  }
};

DmaFrame64 MakeFrame(uint32_t seq, uint8_t fill_byte) noexcept {
  DmaFrame64 f{};
  f.seq = seq;
  f.tag = seq ^ 0xA55A1234u;
  f.payload.fill(fill_byte);
  return f;
}

TEST(DmaDCacheRingTest, AlignmentAndControlBlockCacheLineIsolation) {
  zeroring::StaticDmaSpscRing<DmaFrame64, 8u, zeroring::NoOpCacheOps, kSimLineBytes> static_ring;
  ASSERT_TRUE(static_ring->valid());
  ASSERT_EQ(static_ring->capacity(), 8u);

  const uintptr_t arena_start = reinterpret_cast<uintptr_t>(static_ring.arena().data());
  const uintptr_t arena_end = arena_start + static_ring.arena().total_bytes();
  const uintptr_t ctrl_addr = reinterpret_cast<uintptr_t>(static_ring->control_address());

  ASSERT_EQ(arena_start % kSimLineBytes, 0u);
  ASSERT_EQ(arena_end % kSimLineBytes, 0u);
  ASSERT_EQ(ctrl_addr % kSimLineBytes, 0u);

  // Control block must never share a 32 B D-Cache line with any DMA frame.
  const uintptr_t ctrl_line = ctrl_addr & ~(kSimLineBytes - 1u);
  for (size_t i = 0u; i < 8u; ++i) {
    const uintptr_t frame_addr = reinterpret_cast<uintptr_t>(&static_ring.arena().data()[i]);
    ASSERT_EQ(frame_addr % kSimLineBytes, 0u);
    ASSERT_NE(ctrl_line, frame_addr & ~(kSimLineBytes - 1u));
    ASSERT_NE(ctrl_line, (frame_addr + kSimLineBytes) & ~(kSimLineBytes - 1u));
  }

  // Reject invalid attachments (null, unaligned, non-power-of-two, capacity < 2).
  zeroring::DmaSpscRing<DmaFrame64, zeroring::NoOpCacheOps, kSimLineBytes> raw_ring;
  ASSERT_FALSE(raw_ring.attach(nullptr, 8u));
  ASSERT_FALSE(raw_ring.attach(static_ring.arena().data(), 1u));
  ASSERT_FALSE(raw_ring.attach(static_ring.arena().data(), 6u));
  alignas(kSimLineBytes) uint8_t raw_buf[sizeof(DmaFrame64) * 4u + kSimLineBytes]{};
  auto* unaligned = reinterpret_cast<DmaFrame64*>(raw_buf + 4u);
  ASSERT_FALSE(raw_ring.attach(unaligned, 4u));
  ASSERT_FALSE(raw_ring.valid());
}

TEST(DmaDCacheRingTest, RxDmaWriteBackDirtyEvictionAndSpeculativePrefetchControlComparison) {
  // 1. Negative control: NoOpCacheOps corrupts RX frames under dirty eviction & speculative prefetch.
  {
    zeroring::StaticDmaSpscRing<DmaFrame64, 4u, zeroring::NoOpCacheOps, kSimLineBytes> ring;
    WriteBackDCache32 cache;
    cache.bind_region(ring.arena().data(), ring.arena().total_bytes(), ring->control_address());

    // 1a. Dirty eviction corrupts incoming RX DMA frame when pre-DMA clean_invalidate is missing.
    const DmaFrame64 poison = MakeFrame(999u, 0xDEu);
    cache.cpu_write(&ring.arena().data()[0], &poison, sizeof(DmaFrame64));

    auto dma_lease = ring->try_acquire_rx_dma();
    ASSERT_TRUE(dma_lease.valid());
    const DmaFrame64 fresh = MakeFrame(1u, 0x42u);
    cache.dma_write_ram(dma_lease.raw_ptr(), &fresh, sizeof(DmaFrame64));
    cache.simulate_dirty_eviction();  // Stale dirty CPU line clobbers fresh DMA RAM!
    dma_lease.commit();

    auto cpu_lease = ring->try_read_rx();
    ASSERT_TRUE(cpu_lease.valid());
    DmaFrame64 observed{};
    cache.cpu_read(cpu_lease.data(), &observed, sizeof(DmaFrame64));
    ASSERT_NE(observed.seq, fresh.seq);
    ASSERT_EQ(observed.seq, poison.seq);
    cpu_lease.release();

    // 1b. Speculative prefetch returns stale pre-DMA RAM when post-DMA invalidate is missing.
    const DmaFrame64 pre_dma = MakeFrame(777u, 0xAAu);
    cache.dma_write_ram(&ring.arena().data()[1], &pre_dma, sizeof(DmaFrame64));
    auto dma_lease2 = ring->try_acquire_rx_dma();
    ASSERT_TRUE(dma_lease2.valid());
    cache.simulate_speculative_prefetch(dma_lease2.raw_ptr(), sizeof(DmaFrame64));
    const DmaFrame64 fresh2 = MakeFrame(2u, 0x55u);
    cache.dma_write_ram(dma_lease2.raw_ptr(), &fresh2, sizeof(DmaFrame64));
    dma_lease2.commit();

    auto cpu_lease2 = ring->try_read_rx();
    ASSERT_TRUE(cpu_lease2.valid());
    DmaFrame64 observed2{};
    cache.cpu_read(cpu_lease2.data(), &observed2, sizeof(DmaFrame64));
    ASSERT_NE(observed2.seq, fresh2.seq);
    ASSERT_EQ(observed2.seq, pre_dma.seq);
    cpu_lease2.release();
    cache.unbind();
  }

  // 2. Positive verification: SimDCacheOps guarantees 100% bit-exact RX under BOTH hazards.
  {
    zeroring::StaticDmaSpscRing<DmaFrame64, 8u, SimDCacheOps, kSimLineBytes> ring;
    WriteBackDCache32 cache;
    cache.bind_region(ring.arena().data(), ring.arena().total_bytes(), ring->control_address());

    constexpr uint32_t kFrames = 200u;
    for (uint32_t i = 1u; i <= kFrames; ++i) {
      // Dirty the upcoming slot in CPU D-Cache before DMA acquires it.
      const DmaFrame64 poison = MakeFrame(0xBAD00000u + i, 0xEEu);
      cache.cpu_write(&ring.arena().data()[(i - 1u) & 7u], &poison, sizeof(DmaFrame64));

      auto dma_lease = ring->try_acquire_rx_dma();
      ASSERT_TRUE(dma_lease.valid());

      // Speculative prefetch BEFORE DMA finishes + dirty eviction AFTER DMA writes RAM.
      cache.simulate_speculative_prefetch(dma_lease.raw_ptr(), sizeof(DmaFrame64));
      const DmaFrame64 expected = MakeFrame(i, static_cast<uint8_t>((i * 37u) & 0xFFu));
      cache.dma_write_ram(dma_lease.raw_ptr(), &expected, sizeof(DmaFrame64));
      cache.simulate_dirty_eviction();
      dma_lease.commit();

      auto cpu_lease = ring->try_read_rx();
      ASSERT_TRUE(cpu_lease.valid());
      DmaFrame64 got{};
      cache.cpu_read(cpu_lease.data(), &got, sizeof(DmaFrame64));
      ASSERT_EQ(std::memcmp(&got, &expected, sizeof(DmaFrame64)), 0);
      cpu_lease.release();
    }

    ASSERT_EQ(cache.clean_invalidate_calls, kFrames);
    ASSERT_EQ(cache.invalidate_calls, kFrames);
    ASSERT_EQ(cache.clean_calls, 0u);
    ASSERT_FALSE(cache.touched_ctrl_line);
    cache.unbind();
  }
}

TEST(DmaDCacheRingTest, TxDmaWriteBackDirtyCacheControlComparison) {
  // 1. Negative control: NoOpCacheOps leaves CPU writes stranded in D-Cache; TX DMA reads stale RAM.
  {
    zeroring::StaticDmaSpscRing<DmaFrame64, 4u, zeroring::NoOpCacheOps, kSimLineBytes> ring;
    WriteBackDCache32 cache;
    cache.bind_region(ring.arena().data(), ring.arena().total_bytes(), ring->control_address());

    const DmaFrame64 stale = MakeFrame(0x1111u, 0x11u);
    cache.dma_write_ram(&ring.arena().data()[0], &stale, sizeof(DmaFrame64));

    auto tx_cpu = ring->try_reserve_tx();
    ASSERT_TRUE(tx_cpu.valid());
    const DmaFrame64 fresh = MakeFrame(42u, 0x99u);
    cache.cpu_write(tx_cpu.data(), &fresh, sizeof(DmaFrame64));
    tx_cpu.commit();

    auto tx_dma = ring->try_acquire_tx_dma();
    ASSERT_TRUE(tx_dma.valid());
    DmaFrame64 ram_seen{};
    cache.dma_read_ram(tx_dma.raw_ptr(), &ram_seen, sizeof(DmaFrame64));
    ASSERT_NE(ram_seen.seq, fresh.seq);
    ASSERT_EQ(ram_seen.seq, stale.seq);
    tx_dma.release();
    cache.unbind();
  }

  // 2. Positive verification: SimDCacheOps cleans every TX frame before DMA reads backing RAM.
  {
    zeroring::StaticDmaSpscRing<DmaFrame64, 8u, SimDCacheOps, kSimLineBytes> ring;
    WriteBackDCache32 cache;
    cache.bind_region(ring.arena().data(), ring.arena().total_bytes(), ring->control_address());

    constexpr uint32_t kFrames = 200u;
    for (uint32_t i = 1u; i <= kFrames; ++i) {
      auto tx_cpu = ring->try_reserve_tx();
      ASSERT_TRUE(tx_cpu.valid());
      const DmaFrame64 expected = MakeFrame(i, static_cast<uint8_t>((i * 53u) & 0xFFu));
      cache.cpu_write(tx_cpu.data(), &expected, sizeof(DmaFrame64));
      tx_cpu.commit();

      auto tx_dma = ring->try_acquire_tx_dma();
      ASSERT_TRUE(tx_dma.valid());
      DmaFrame64 ram_seen{};
      cache.dma_read_ram(tx_dma.raw_ptr(), &ram_seen, sizeof(DmaFrame64));
      ASSERT_EQ(std::memcmp(&ram_seen, &expected, sizeof(DmaFrame64)), 0);
      tx_dma.release();
    }

    ASSERT_EQ(cache.clean_calls, kFrames);
    ASSERT_EQ(cache.invalidate_calls, 0u);
    ASSERT_EQ(cache.clean_invalidate_calls, 0u);
    ASSERT_FALSE(cache.touched_ctrl_line);
    cache.unbind();
  }
}

TEST(DmaDCacheRingTest, LeaseCancelMoveSemanticsFullEmptyAndClose) {
  zeroring::StaticDmaSpscRing<DmaFrame64, 4u, zeroring::CmsisDCacheOps, kSimLineBytes> ring;
  ASSERT_TRUE(ring->empty());
  ASSERT_FALSE(ring->full());

  // Cancel does not publish.
  {
    auto r = ring->try_acquire_rx_dma();
    ASSERT_TRUE(r.valid());
    auto r2 = std::move(r);
    ASSERT_FALSE(r.valid());
    ASSERT_TRUE(r2.valid());
    r2.cancel();
    ASSERT_FALSE(r2.valid());
  }
  ASSERT_TRUE(ring->empty());

  // Fill to capacity = 4 via TX leases, verify full(), move-assign, then close() and drain.
  for (uint32_t i = 1u; i <= 4u; ++i) {
    auto tx = ring->try_reserve_tx();
    ASSERT_TRUE(tx.valid());
    decltype(tx) tx_moved;
    tx_moved = std::move(tx);
    ASSERT_FALSE(tx.valid());
    ASSERT_TRUE(tx_moved.valid());
    *tx_moved = MakeFrame(i, static_cast<uint8_t>(i));
    tx_moved.commit();
  }
  ASSERT_TRUE(ring->full());
  ASSERT_EQ(ring->size_approx(), 4u);
  ASSERT_FALSE(ring->try_reserve_tx().valid());

  ring->close();
  ASSERT_TRUE(ring->is_closed());
  ASSERT_FALSE(ring->try_acquire_rx_dma().valid());

  for (uint32_t i = 1u; i <= 4u; ++i) {
    auto dma = ring->try_acquire_tx_dma();
    ASSERT_TRUE(dma.valid());
    ASSERT_EQ(dma.data()->seq, i);
    dma.release();
  }
  ASSERT_TRUE(ring->empty());
  ASSERT_FALSE(ring->try_acquire_tx_dma().valid());
}

TEST(DmaDCacheRingTest, SingleInFlightDoubleLeaseGuardPreventsAliasing) {
  zeroring::StaticDmaSpscRing<DmaFrame64, 4u, zeroring::NoOpCacheOps, kSimLineBytes> ring;

  // RX DMA double-acquire must fail while first lease is active, and succeed after commit/cancel.
  {
    auto r1 = ring->try_acquire_rx_dma();
    ASSERT_TRUE(r1.valid());
    auto r2 = ring->try_acquire_rx_dma();
    ASSERT_FALSE(r2.valid());
    r1.cancel();

    auto r3 = ring->try_acquire_rx_dma();
    ASSERT_TRUE(r3.valid());
    *r3.data() = MakeFrame(11u, 0x11u);
    r3.commit();
  }

  // RX CPU double-read must fail while first lease is active, and succeed after release.
  {
    auto c1 = ring->try_read_rx();
    ASSERT_TRUE(c1.valid());
    ASSERT_EQ(c1->seq, 11u);
    auto c2 = ring->try_read_rx();
    ASSERT_FALSE(c2.valid());
    c1.release();
    ASSERT_TRUE(ring->empty());
  }

  // TX CPU double-reserve & TX DMA double-acquire must fail while active.
  {
    auto t1 = ring->try_reserve_tx();
    ASSERT_TRUE(t1.valid());
    auto t2 = ring->try_reserve_tx();
    ASSERT_FALSE(t2.valid());
    *t1 = MakeFrame(22u, 0x22u);
    t1.commit();

    auto d1 = ring->try_acquire_tx_dma();
    ASSERT_TRUE(d1.valid());
    ASSERT_EQ(d1.data()->seq, 22u);
    auto d2 = ring->try_acquire_tx_dma();
    ASSERT_FALSE(d2.valid());
    d1.release();
    ASSERT_TRUE(ring->empty());
  }
}

}  // namespace

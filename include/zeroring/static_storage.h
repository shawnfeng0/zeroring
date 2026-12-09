#pragma once

#include <stddef.h>

#include <cassert>
#include <cstddef>
#include <cstdint>

#include "core/config.h"
#include "core/math.h"
#include "core/types.h"
#if ZERORING_HAS_EXCEPTIONS
#include <stdexcept>
#endif
#include <type_traits>

#include "chunk_pool.h"
#include "mpmc_ring.h"
#include "mpsc_ring.h"
#include "pubsub_ring.h"
#include "sharded_mpsc_ring.h"
#include "slot_pubsub_ring.h"
#include "spsc_ring.h"

namespace zeroring {

// Portable minimum alignment for static SRAM / external arena buffers.
// Ensures both cache-line separation on SMP hosts and alignof(max_align_t)
// compatibility when ZERORING_SINGLE_CORE=1 is tested on 64-bit hosts.
inline constexpr size_t kStaticArenaAlign =
    (kCacheLineSize > alignof(max_align_t)) ? kCacheLineSize : alignof(max_align_t);

namespace detail {

constexpr size_t StaticMaxAlign(size_t a, size_t b) noexcept { return a > b ? a : b; }

template <typename RingT, typename = void>
struct StaticRingAlignHelper {
  static constexpr size_t value = kStaticArenaAlign;
};

template <typename RingT>
struct StaticRingAlignHelper<RingT, std::void_t<typename RingT::value_type>> {
  static constexpr size_t value = StaticMaxAlign(kStaticArenaAlign, alignof(typename RingT::value_type));
};

template <typename RingT>
inline constexpr size_t kStaticRingDefaultAlign = StaticRingAlignHelper<RingT>::value;

}  // namespace detail

/**
 * @brief Aligned zero-heap static byte storage for binding to any ring's `external_buffer`.
 */
template <size_t BufferBytes, size_t Alignment = kStaticArenaAlign>
class StaticArena {
  static_assert(BufferBytes > 0u, "zeroring::StaticArena BufferBytes must be > 0");
  static_assert(core::IsPowerOfTwo(Alignment), "zeroring::StaticArena Alignment must be power of two");
  static_assert(Alignment >= alignof(max_align_t), "zeroring::StaticArena Alignment must be >= alignof(max_align_t)");

 public:
  static constexpr size_t kBytes = BufferBytes;
  static constexpr size_t kAlignment = Alignment;

  StaticArena() noexcept = default;
  StaticArena(const StaticArena&) = delete;
  StaticArena& operator=(const StaticArena&) = delete;

  std::byte* data() noexcept { return storage_; }
  const std::byte* data() const noexcept { return storage_; }
  static constexpr size_t size() noexcept { return BufferBytes; }
  static constexpr size_t alignment() noexcept { return Alignment; }

  template <typename RingT>
  typename RingT::Options bind(typename RingT::Options opt) {
    const size_t need = RingT::RequiredBufferBytes(opt);
    if (ZERORING_UNLIKELY(need > BufferBytes)) {
      ZERORING_THROW(std::invalid_argument, "zeroring::StaticArena buffer smaller than RequiredBufferBytes");
    }
    opt.external_buffer = storage_;
    opt.external_bytes = BufferBytes;
    return opt;
  }

 private:
  alignas(Alignment) std::byte storage_[BufferBytes];
};

/**
 * @brief Zero-heap static-storage wrapper bundling an aligned `StaticArena` and `RingT`
 *        in a single stack or static/global object with safe construction & destruction order.
 *
 * Works with every native engine (`SpscRing`, `MpscRing`, `ShardedMpscRing`,
 * `MpmcRing`, `PubSubRing`, `ChunkPool`, `ZeroCopyBroadcast`).
 * Eliminates manual `alignas` / `RequiredBufferBytes` / `external_buffer` boilerplate and
 * requires zero dynamic heap allocation (`malloc` / `operator new` / `std::shared_ptr`).
 */
template <typename RingT, size_t BufferBytes, size_t Alignment = detail::kStaticRingDefaultAlign<RingT>>
class StaticRing {
 public:
  using ring_type = RingT;
  using Options = typename RingT::Options;

  static constexpr size_t kArenaBytes = BufferBytes;
  static constexpr size_t kArenaAlignment = Alignment;

  explicit StaticRing(Options opt = Options{}) : arena_(), ring_(arena_.template bind<RingT>(opt)) {}

  ~StaticRing() noexcept = default;

  StaticRing(const StaticRing&) = delete;
  StaticRing& operator=(const StaticRing&) = delete;
  StaticRing(StaticRing&&) = delete;
  StaticRing& operator=(StaticRing&&) = delete;

  RingT& ring() noexcept { return ring_; }
  const RingT& ring() const noexcept { return ring_; }
  RingT& get() noexcept { return ring_; }
  const RingT& get() const noexcept { return ring_; }

  RingT& operator*() noexcept { return ring_; }
  const RingT& operator*() const noexcept { return ring_; }
  RingT* operator->() noexcept { return &ring_; }
  const RingT* operator->() const noexcept { return &ring_; }

  operator RingT&() noexcept { return ring_; }
  operator const RingT&() const noexcept { return ring_; }

  static constexpr size_t arena_bytes() noexcept { return BufferBytes; }
  static constexpr size_t arena_alignment() noexcept { return Alignment; }

 private:
  // Declaration order guarantees `arena_` is initialized before `ring_` and destroyed after `ring_`.
  StaticArena<BufferBytes, Alignment> arena_;
  RingT ring_;
};

// =============================================================================
// Compile-Time Exact-Sized Zero-Heap Convenience Wrappers
// =============================================================================

namespace detail {

template <typename RingT, typename OptionsT, size_t BufferBytes, size_t Alignment = kStaticRingDefaultAlign<RingT>>
class ExactStaticRingBase {
 public:
  using ring_type = RingT;
  using Options = OptionsT;

  static constexpr size_t kArenaBytes = BufferBytes;
  static constexpr size_t kArenaAlignment = Alignment;

  ExactStaticRingBase(const ExactStaticRingBase&) = delete;
  ExactStaticRingBase& operator=(const ExactStaticRingBase&) = delete;
  ExactStaticRingBase(ExactStaticRingBase&&) = delete;
  ExactStaticRingBase& operator=(ExactStaticRingBase&&) = delete;

  RingT& ring() noexcept { return ring_; }
  const RingT& ring() const noexcept { return ring_; }
  RingT& get() noexcept { return ring_; }
  const RingT& get() const noexcept { return ring_; }

  RingT& operator*() noexcept { return ring_; }
  const RingT& operator*() const noexcept { return ring_; }
  RingT* operator->() noexcept { return &ring_; }
  const RingT* operator->() const noexcept { return &ring_; }

  operator RingT&() noexcept { return ring_; }
  operator const RingT&() const noexcept { return ring_; }

  static constexpr size_t arena_bytes() noexcept { return BufferBytes; }
  static constexpr size_t arena_alignment() noexcept { return Alignment; }

 protected:
  explicit ExactStaticRingBase(OptionsT normalized_opt)
      : arena_(), ring_(arena_.template bind<RingT>(normalized_opt)) {}

  ~ExactStaticRingBase() noexcept = default;

 private:
  StaticArena<BufferBytes, Alignment> arena_;
  RingT ring_;
};

}  // namespace detail

template <typename T, size_t Capacity>
class StaticSpscRing
    : public detail::ExactStaticRingBase<SpscRing<T>, SpscOptions, SpscRing<T>::StaticRequiredBytes(Capacity)> {
  using Base = detail::ExactStaticRingBase<SpscRing<T>, SpscOptions, SpscRing<T>::StaticRequiredBytes(Capacity)>;

 public:
  using Producer = typename SpscRing<T>::Producer;
  using Consumer = typename SpscRing<T>::Consumer;

  explicit StaticSpscRing(SpscOptions opt = SpscOptions{}) : Base(NormalizeOpt(opt)) {}

 private:
  static SpscOptions NormalizeOpt(SpscOptions opt) noexcept {
    opt.capacity = Capacity;
    return opt;
  }
};

template <typename T, size_t CapacityBytes>
class StaticMpscRing
    : public detail::ExactStaticRingBase<MpscRing<T>, MpscOptions, MpscRing<T>::StaticRequiredBytes(CapacityBytes)> {
  using Base = detail::ExactStaticRingBase<MpscRing<T>, MpscOptions, MpscRing<T>::StaticRequiredBytes(CapacityBytes)>;

 public:
  using Producer = typename MpscRing<T>::Producer;
  using Consumer = typename MpscRing<T>::Consumer;

  explicit StaticMpscRing(MpscOptions opt = MpscOptions{}) : Base(NormalizeOpt(opt)) {}

 private:
  static MpscOptions NormalizeOpt(MpscOptions opt) noexcept {
    opt.capacity_bytes = Base::kArenaBytes;
    opt.capacity = 0u;
    return opt;
  }
};

template <typename T, size_t CapacityBytes, size_t InlineGroups = 1>
class StaticMpmcRing
    : public detail::ExactStaticRingBase<MpmcRing<T, InlineGroups>, MpmcOptions,
                                         MpmcRing<T, InlineGroups>::StaticRequiredBytes(CapacityBytes)> {
  using RingT = MpmcRing<T, InlineGroups>;
  using Base = detail::ExactStaticRingBase<RingT, MpmcOptions, RingT::StaticRequiredBytes(CapacityBytes)>;

 public:
  using Producer = typename RingT::Producer;
  using Consumer = typename RingT::Consumer;
  using Subscriber = typename RingT::Subscriber;

  explicit StaticMpmcRing(MpmcOptions opt = MpmcOptions{}) : Base(NormalizeOpt(opt)) {}

 private:
  static MpmcOptions NormalizeOpt(MpmcOptions opt) noexcept {
    opt.capacity_bytes = Base::kArenaBytes;
    opt.capacity = 0u;
    return opt;
  }
};

template <typename T, size_t ShardCapacity, size_t MaxProducers = 16>
class StaticShardedMpscRing : public detail::ExactStaticRingBase<ShardedMpscRing<T, MaxProducers>, ShardedMpscOptions,
                                                                 ShardedMpscRing<T, MaxProducers>::StaticRequiredBytes(
                                                                     ShardCapacity, MaxProducers)> {
  using RingT = ShardedMpscRing<T, MaxProducers>;
  using Base =
      detail::ExactStaticRingBase<RingT, ShardedMpscOptions, RingT::StaticRequiredBytes(ShardCapacity, MaxProducers)>;

 public:
  using Producer = typename RingT::Producer;
  using Consumer = typename RingT::Consumer;

  explicit StaticShardedMpscRing(ShardedMpscOptions opt = ShardedMpscOptions{}) : Base(NormalizeOpt(opt)) {}

 private:
  static ShardedMpscOptions NormalizeOpt(ShardedMpscOptions opt) noexcept {
    opt.shard_capacity = ShardCapacity;
    if (opt.num_shards == 0u || opt.num_shards > MaxProducers) {
      opt.num_shards = MaxProducers;
    }
    return opt;
  }
};

template <typename T, size_t CapacityBytes, bool MultiProducer = false>
class StaticPubSubRing
    : public detail::ExactStaticRingBase<PubSubRing<T, MultiProducer>, PubSubOptions,
                                         PubSubRing<T, MultiProducer>::StaticRequiredBytes(CapacityBytes)> {
  static_assert(CapacityBytes > 0u, "zeroring::StaticPubSubRing requires CapacityBytes > 0");
  using RingT = PubSubRing<T, MultiProducer>;
  using Base = detail::ExactStaticRingBase<RingT, PubSubOptions, RingT::StaticRequiredBytes(CapacityBytes)>;

 public:
  using Publisher = typename RingT::Publisher;
  using Subscriber = typename RingT::Subscriber;

  explicit StaticPubSubRing(PubSubOptions opt = PubSubOptions{}) : Base(NormalizeOpt(opt)) {}

 private:
  static PubSubOptions NormalizeOpt(PubSubOptions opt) noexcept {
    opt.capacity_bytes = CapacityBytes;
    opt.capacity = 0u;
    return opt;
  }
};

template <typename T, size_t Capacity>
class StaticSlotPubSubRing
    : public detail::ExactStaticRingBase<
          SlotPubSubRing<T, false>, SlotPubSubOptions, SlotPubSubRing<T, false>::StaticRequiredBytes(Capacity),
          detail::StaticMaxAlign(detail::kStaticRingDefaultAlign<SlotPubSubRing<T, false>>, alignof(T))> {
  static_assert(Capacity > 0u, "zeroring::StaticSlotPubSubRing requires Capacity > 0");
  using RingT = SlotPubSubRing<T, false>;
  using Base =
      detail::ExactStaticRingBase<RingT, SlotPubSubOptions, RingT::StaticRequiredBytes(Capacity),
                                  detail::StaticMaxAlign(detail::kStaticRingDefaultAlign<RingT>, alignof(T))>;

 public:
  using Publisher = typename RingT::Publisher;
  using Subscriber = typename RingT::Subscriber;

  explicit StaticSlotPubSubRing(SlotPubSubOptions opt = SlotPubSubOptions{}) : Base(NormalizeOpt(opt)) {}

 private:
  static SlotPubSubOptions NormalizeOpt(SlotPubSubOptions opt) noexcept {
    opt.capacity = Capacity;
    return opt;
  }
};

template <size_t SlotCount, size_t GranuleBytes = 32u>
class StaticByteSlotPubSubRing
    : public detail::ExactStaticRingBase<ByteSlotPubSubRing, SlotPubSubOptions,
                                         ByteSlotPubSubRing::StaticRequiredBytes(SlotCount, GranuleBytes)> {
  static_assert(SlotCount > 0u, "zeroring::StaticByteSlotPubSubRing requires SlotCount > 0");
  static_assert(GranuleBytes >= 8u, "zeroring::StaticByteSlotPubSubRing requires GranuleBytes >= 8");
  using RingT = ByteSlotPubSubRing;
  using Base =
      detail::ExactStaticRingBase<RingT, SlotPubSubOptions, RingT::StaticRequiredBytes(SlotCount, GranuleBytes)>;

 public:
  using Publisher = typename RingT::Publisher;
  using Subscriber = typename RingT::Subscriber;

  explicit StaticByteSlotPubSubRing(SlotPubSubOptions opt = SlotPubSubOptions{}) : Base(NormalizeOpt(opt)) {}

 private:
  static SlotPubSubOptions NormalizeOpt(SlotPubSubOptions opt) noexcept {
    opt.capacity = SlotCount;
    opt.granule_bytes = GranuleBytes;
    return opt;
  }
};

template <typename T, size_t ChunkCount, size_t ChunkElements = 1, size_t PayloadAlignment = 0>
class StaticChunkPool
    : public detail::ExactStaticRingBase<ChunkPool<T>, ChunkPoolOptions,
                                         ChunkPool<T>::StaticRequiredBytes(ChunkCount, ChunkElements, PayloadAlignment),
                                         detail::StaticMaxAlign(
                                             detail::kStaticRingDefaultAlign<ChunkPool<T>>,
                                             PayloadAlignment == 0u ? kStaticArenaAlign : PayloadAlignment)> {
  using PoolT = ChunkPool<T>;
  using Base = detail::ExactStaticRingBase<
      PoolT, ChunkPoolOptions, PoolT::StaticRequiredBytes(ChunkCount, ChunkElements, PayloadAlignment),
      detail::StaticMaxAlign(detail::kStaticRingDefaultAlign<PoolT>,
                             PayloadAlignment == 0u ? kStaticArenaAlign : PayloadAlignment)>;

 public:
  using ChunkLease = typename PoolT::ChunkLease;
  using SharedChunk = typename PoolT::SharedChunk;

  explicit StaticChunkPool(ChunkPoolOptions opt = ChunkPoolOptions{}) : Base(NormalizeOpt(opt)) {}

 private:
  static ChunkPoolOptions NormalizeOpt(ChunkPoolOptions opt) noexcept {
    opt.chunk_count = ChunkCount;
    opt.chunk_elements = ChunkElements;
    opt.payload_alignment = PayloadAlignment;
    return opt;
  }
};

template <typename T, size_t RingCapacity, size_t ExtraChunks = 4, size_t ChunkElements = 1,
          size_t PayloadAlignment = 0>
class StaticZeroCopyBroadcast
    : public detail::ExactStaticRingBase<
          ZeroCopyBroadcast<T>, ZeroCopyBroadcastOptions,
          ZeroCopyBroadcast<T>::StaticRequiredBytes(RingCapacity, ExtraChunks, ChunkElements, PayloadAlignment),
          detail::StaticMaxAlign(detail::kStaticRingDefaultAlign<ZeroCopyBroadcast<T>>,
                                 PayloadAlignment == 0u ? kStaticArenaAlign : PayloadAlignment)> {
  using TopicT = ZeroCopyBroadcast<T>;
  using Base = detail::ExactStaticRingBase<
      TopicT, ZeroCopyBroadcastOptions,
      TopicT::StaticRequiredBytes(RingCapacity, ExtraChunks, ChunkElements, PayloadAlignment),
      detail::StaticMaxAlign(detail::kStaticRingDefaultAlign<TopicT>,
                             PayloadAlignment == 0u ? kStaticArenaAlign : PayloadAlignment)>;

 public:
  using Options = ZeroCopyBroadcastOptions;
  using ChunkLease = typename TopicT::ChunkLease;
  using SharedChunk = typename TopicT::SharedChunk;
  using Subscriber = typename TopicT::Subscriber;

  explicit StaticZeroCopyBroadcast(Options opt = Options{}) : Base(NormalizeOpt(opt)) {}

 private:
  static Options NormalizeOpt(Options opt) noexcept {
    opt.ring_capacity = RingCapacity;
    opt.extra_chunks = ExtraChunks;
    opt.chunk_elements = ChunkElements;
    opt.payload_alignment = PayloadAlignment;
    return opt;
  }
};

}  // namespace zeroring

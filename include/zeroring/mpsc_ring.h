#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>

#include "core/config.h"
#if ZERORING_HAS_EXCEPTIONS
#include <stdexcept>
#endif
#include <type_traits>
#include <utility>

#include "core/concepts.h"
#include "core/frame_common.h"
#include "core/math.h"
#include "core/notify_hooks.h"
#include "core/shared_handle.h"
#include "core/storage.h"
#include "core/sync.h"
#include "core/types.h"

namespace zeroring {

/**
 * @brief Lock-free Multi-Producer, Wait-Free Single-Consumer inline-framed ring.
 *
 * Designed specifically for low-RAM embedded Linux & Cortex-M3/M4 RTOS logging,
 * telemetry, and variable-length event aggregation:
 *  - Single contiguous power-of-two byte arena (`ArenaBuffer`) with **zero**
 *    separate `SlotMeta[]` array — eliminates payload/descriptor ratio memory waste.
 *  - Strictly 32-bit lock-free atomics (`write_pos_`, `read_pos_`, and 4-byte inline
 *    frame headers) — 100% native `LDREX`/`STREX` on 32-bit ARM Cortex-M3/M4/M7
 *    with zero `__atomic_*_8` library calls.
 *  - Aeron-inspired consumer release-zeroing (`memset(0)` before `read_pos_` release):
 *    every free byte in the arena is guaranteed `0x00` (`kStateFree`), preventing
 *    arbitrary binary payload bytes from ever spoofing a header on subsequent laps.
 *  - Supports both variable-length byte streams (`T = std::byte`, `uint8_t`, `char`)
 *    and typed POD / non-trivial / move-only C++ objects (`T`).
 */
template <typename T = std::byte>
class MpscRing {
 public:
  static_assert(std::is_destructible_v<T>, "zeroring::MpscRing<T> requires destructible T");

  using value_type = T;
  using Options = MpscOptions;
  using RawBytes = zeroring::RawBytes;
  using Chunk = zeroring::Chunk<T>;

  using Geo = detail::FrameGeometry<T>;

  static constexpr size_t kHeaderBytes = Geo::kHeaderBytes;
  static constexpr size_t kFrameAlign = Geo::kFrameAlign;
  static constexpr size_t kPayloadOffset = Geo::kPayloadOffset;
  static constexpr uint32_t kMaxBufferBytes = uint32_t{1} << 29;  // 512 MiB (safe 30-bit skip + 32-bit wrap)
  static constexpr uint32_t kMaxBatchFrames = 64;

 private:
  static constexpr uint32_t kStateMask = detail::kFrameKindMask;
  static constexpr uint32_t kPayloadMask = detail::kFramePayloadMask;
  static constexpr uint32_t kStateFree = detail::kFrameKindFree;
  static constexpr uint32_t kStateCommitted = detail::kFrameKindData;
  static constexpr uint32_t kStateSkip = detail::kFrameKindSkip;

 public:
  using Reservation = detail::FrameReservation<MpscRing, T>;

  // ---------------------------------------------------------------------------
  // Batch (value-type, zero heap allocation, move-only RAII)
  // ---------------------------------------------------------------------------
  class ZERORING_NODISCARD Batch {
   public:
    Batch() noexcept = default;
    Batch(const Batch&) = delete;
    Batch& operator=(const Batch&) = delete;

    Batch(Batch&& other) noexcept
        : ring_(other.ring_),
          consumer_active_(other.consumer_active_),
          start_pos_(other.start_pos_),
          end_pos_(other.end_pos_),
          cursor_pos_(other.cursor_pos_),
          first_skip_elems_(other.first_skip_elems_),
          total_items_(other.total_items_),
          count_release_stat_(other.count_release_stat_) {
      other.ring_ = nullptr;
      other.consumer_active_ = nullptr;
      other.start_pos_ = 0;
      other.end_pos_ = 0;
      other.cursor_pos_ = 0;
      other.first_skip_elems_ = 0;
      other.total_items_ = 0;
      other.count_release_stat_ = false;
    }

    Batch& operator=(Batch&& other) noexcept {
      if (this != &other) {
        release();
        ring_ = other.ring_;
        consumer_active_ = other.consumer_active_;
        start_pos_ = other.start_pos_;
        end_pos_ = other.end_pos_;
        cursor_pos_ = other.cursor_pos_;
        first_skip_elems_ = other.first_skip_elems_;
        total_items_ = other.total_items_;
        count_release_stat_ = other.count_release_stat_;
        other.ring_ = nullptr;
        other.consumer_active_ = nullptr;
        other.start_pos_ = 0;
        other.end_pos_ = 0;
        other.cursor_pos_ = 0;
        other.first_skip_elems_ = 0;
        other.total_items_ = 0;
        other.count_release_stat_ = false;
      }
      return *this;
    }

    ~Batch() noexcept { release(); }

    explicit operator bool() const noexcept { return ring_ != nullptr; }
    size_t size() const noexcept { return total_items_; }

    Chunk next() noexcept {
      if (ZERORING_UNLIKELY(ring_ == nullptr)) return {};
      return ring_->arena_.template next_chunk<Chunk>(cursor_pos_, end_pos_, ring_->mask_, &first_skip_elems_);
    }

    template <typename Fn>
    void for_each(Fn&& fn) {
      while (auto ch = next()) {
        for (T& elem : ch) {
          fn(elem);
        }
      }
    }

    template <typename Fn>
    void consume_all(Fn&& fn) {
      for_each(static_cast<Fn&&>(fn));
      release();
    }

    void release() noexcept {
      if (ring_ == nullptr) return;
      MpscRing* const r = ring_;

      r->arena_.destroy_frames_in_span(start_pos_, end_pos_, r->capacity_bytes_, r->mask_);

      // Aeron-style release-zeroing: wipe consumed headers + payload bytes BEFORE publishing read_pos_.
      r->zero_wrapped_range(start_pos_, end_pos_ - start_pos_);
      r->read_pos_.store(end_pos_, std::memory_order_release);

      if (ZERORING_UNLIKELY(r->notify_.has_hooks())) {
        r->notify_.notify_space();
      }
      if (ZERORING_UNLIKELY(r->stats_enabled_ && count_release_stat_)) {
        r->stats_.spsc_on_release();
      }

      if (consumer_active_ != nullptr) {
        *consumer_active_ = false;
      }
      ring_ = nullptr;
      consumer_active_ = nullptr;
      start_pos_ = 0;
      end_pos_ = 0;
      cursor_pos_ = 0;
      first_skip_elems_ = 0;
      total_items_ = 0;
      count_release_stat_ = false;
    }

   private:
    friend class MpscRing;

    Batch(MpscRing* ring, bool* consumer_active, uint32_t start_pos, uint32_t end_pos, size_t total_items,
          bool count_release_stat = true, uint32_t first_skip_elems = 0) noexcept
        : ring_(ring),
          consumer_active_(consumer_active),
          start_pos_(start_pos),
          end_pos_(end_pos),
          cursor_pos_(start_pos),
          first_skip_elems_(first_skip_elems),
          total_items_(total_items),
          count_release_stat_(count_release_stat) {}

    MpscRing* ring_{nullptr};
    bool* consumer_active_{nullptr};
    uint32_t start_pos_{0};
    uint32_t end_pos_{0};
    uint32_t cursor_pos_{0};
    uint32_t first_skip_elems_{0};
    size_t total_items_{0};
    bool count_release_stat_{false};
  };

  // ---------------------------------------------------------------------------
  // Producer (Multi-Producer, Lock-Free single 32-bit CAS)
  // ---------------------------------------------------------------------------
  class Producer {
   public:
    explicit Producer(const std::shared_ptr<MpscRing>& ring) noexcept : raw_(ring.get()) {}

    explicit Producer(MpscRing& ring) noexcept : raw_(&ring) {}

    ~Producer() = default;
    Producer(const Producer&) = delete;
    Producer& operator=(const Producer&) = delete;
    Producer(Producer&&) = delete;
    Producer& operator=(Producer&&) = delete;

    bool valid() const noexcept { return raw_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    Reservation try_reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0)) return {};
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(count > r.max_frame_elements_ || r.closed_.load(std::memory_order_relaxed))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return {};
      }

      const uint32_t elem_count = static_cast<uint32_t>(count);
      const uint32_t fb = r.frame_bytes(elem_count);

      uint32_t frame_pos = 0;
      if (!claim_frame(r, fb, frame_pos)) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return {};
      }

      if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_ok();
      return Reservation(raw_, frame_pos, elem_count, fb);
    }

    Reservation reserve(size_t count) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || count > raw_->max_frame_elements_)) {
        return {};
      }
      return raw_->notify_.template wait_space_forever<Reservation>([&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    Reservation reserve_for(size_t count, std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || count > raw_->max_frame_elements_)) {
        return {};
      }
      return raw_->notify_.template wait_space_for<Reservation>(timeout, [&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    Reservation reserve_until(size_t count, std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || count == 0 || count > raw_->max_frame_elements_)) {
        return {};
      }
      return raw_->notify_.template wait_space_until<Reservation>(deadline, [&]() noexcept { return try_reserve(count); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    template <typename... Args>
    ZERORING_NODISCARD bool try_emplace(Args&&... args) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                 std::is_nothrow_constructible_v<T, Args...>) {
      auto r = try_reserve(1);
      if (!r) return false;
      detail::EmplaceAndCommitReservation<T>(r, std::forward<Args>(args)...);
      return true;
    }

    template <typename... Args>
    void emplace(Args&&... args) {
      auto r = reserve(1);
      if (!r) return;
      detail::EmplaceAndCommitReservation<T>(r, std::forward<Args>(args)...);
    }

    ZERORING_NODISCARD bool try_push(const T& value) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                              std::is_nothrow_copy_constructible_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return try_push_trivial(value);
      } else {
        return try_emplace(value);
      }
    }

    ZERORING_NODISCARD bool try_push(T&& value) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                         std::is_nothrow_move_constructible_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        return try_push_trivial(std::move(value));
      } else {
        return try_emplace(std::move(value));
      }
    }

    ZERORING_NODISCARD bool try_push_batch(const T* values,
                                           size_t count) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                                  std::is_nothrow_copy_constructible_v<T>) {
      if constexpr (!std::is_trivially_copyable_v<T> && !std::is_copy_constructible_v<T>) {
        (void)values;
        (void)count;
        return false;
      } else {
        if (ZERORING_UNLIKELY(raw_ == nullptr || values == nullptr || count == 0)) return false;
        auto& r = *raw_;
        if (ZERORING_UNLIKELY(count > r.max_frame_elements_ || r.closed_.load(std::memory_order_relaxed))) {
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
          return false;
        }

        const uint32_t elem_count = static_cast<uint32_t>(count);
        const uint32_t fb = r.frame_bytes(elem_count);
        uint32_t frame_pos = 0;
        if (!claim_frame(r, fb, frame_pos)) {
          if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
          return false;
        }
        const uint32_t frame_off = frame_pos & r.mask_;

        detail::CopyConstructRange(r.payload_at(frame_off), values, count, [&]() noexcept {
          r.store_header(frame_off, kStateSkip | fb, std::memory_order_release);
          r.notify_.notify_data();
        });
        r.store_header(frame_off, kStateCommitted | elem_count, std::memory_order_release);
        r.maybe_notify_publish(frame_pos, frame_pos + fb);
        if (ZERORING_UNLIKELY(r.stats_enabled_)) {
          r.stats_.on_reserve_ok();
          r.stats_.on_commit(elem_count);
        }
        return true;
      }
    }

    // Variable-length raw byte-stream convenience helpers (enabled when sizeof(T) == 1 && trivially copyable).
    ZERORING_NODISCARD bool try_write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "try_write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      return try_push_batch(static_cast<const T*>(src), bytes);
    }

    bool write_bytes_for(const void* src, size_t bytes, std::chrono::nanoseconds timeout) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "write_bytes_for requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(raw_ == nullptr || src == nullptr || bytes == 0 || bytes > raw_->max_frame_elements_)) {
        return false;
      }
      return raw_->notify_.template wait_space_for<bool>(timeout, [&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    void write_bytes(const void* src, size_t bytes) noexcept {
      static_assert(sizeof(T) == 1 && std::is_trivially_copyable_v<T>,
                    "write_bytes requires byte-like element type (std::byte, uint8_t, char)");
      if (ZERORING_UNLIKELY(raw_ == nullptr || src == nullptr || bytes == 0 || bytes > raw_->max_frame_elements_)) {
        return;
      }
      (void)raw_->notify_.template wait_space_forever<bool>([&]() noexcept { return try_write_bytes(src, bytes); },
          [&]() noexcept { return raw_->closed_.load(std::memory_order_acquire); }, &raw_->stats_);
    }

    template <typename Pod>
    ZERORING_NODISCARD bool try_write_pod(const Pod& pod) noexcept {
      static_assert(std::is_trivially_copyable_v<Pod>, "try_write_pod requires trivially copyable Pod");
      return try_write_bytes(&pod, sizeof(Pod));
    }

    void push(const T& value) { emplace(value); }
    void push(T&& value) { emplace(std::move(value)); }

    bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept { return flush_for(timeout); }

    bool flush_for(std::chrono::nanoseconds timeout) noexcept { return raw_ != nullptr && raw_->flush(timeout); }

   private:
    bool claim_frame(MpscRing& r, uint32_t fb, uint32_t& out_pos) noexcept {
      uint32_t wp = r.write_pos_.load(std::memory_order_relaxed);
      uint32_t rp = r.read_pos_.load(std::memory_order_acquire);
      while (true) {
        const uint32_t used = wp - rp;
        if (ZERORING_UNLIKELY(used > r.capacity_bytes_)) {
          rp = r.read_pos_.load(std::memory_order_acquire);
          wp = r.write_pos_.load(std::memory_order_relaxed);
          continue;
        }

        const uint32_t free_bytes = r.capacity_bytes_ - used;
        const uint32_t offset = wp & r.mask_;
        const uint32_t to_end = r.capacity_bytes_ - offset;

        if (ZERORING_LIKELY(fb <= to_end)) {
          if (ZERORING_UNLIKELY(free_bytes < fb)) {
            const uint32_t fresh_rp = r.read_pos_.load(std::memory_order_acquire);
            if (fresh_rp != rp) {
              rp = fresh_rp;
              wp = r.write_pos_.load(std::memory_order_relaxed);
              continue;
            }
            if (ZERORING_UNLIKELY(r.notify_watermark_mask_ != 0u)) {
              r.notify_.notify_data();
            }
            return false;
          }
          const auto cas_order = r.enable_shrink_on_commit_ ? std::memory_order_acquire : std::memory_order_relaxed;
          if (ZERORING_LIKELY(r.write_pos_.compare_exchange_weak(wp, wp + fb, cas_order, std::memory_order_relaxed))) {
            out_pos = wp;
            return true;
          }
          zeroring::CpuRelax();
          continue;
        }

        // Wrap path: fb > to_end (offset > 0, to_end < capacity_bytes_).
        const uint32_t total_claim = to_end + fb;
        if (ZERORING_LIKELY(total_claim <= free_bytes)) {
          const auto cas_order = r.enable_shrink_on_commit_ ? std::memory_order_acquire : std::memory_order_relaxed;
          if (ZERORING_LIKELY(
                  r.write_pos_.compare_exchange_weak(wp, wp + total_claim, cas_order, std::memory_order_relaxed))) {
            r.store_header(offset, kStateSkip | to_end, std::memory_order_release);
            out_pos = wp + to_end;
            return true;
          }
          zeroring::CpuRelax();
          continue;
        }

        const uint32_t fresh_rp = r.read_pos_.load(std::memory_order_acquire);
        if (fresh_rp != rp) {
          rp = fresh_rp;
          wp = r.write_pos_.load(std::memory_order_relaxed);
          continue;
        }

        // Huge frame (> capacity_bytes_ / 2) where fb > offset: geometrically cannot wrap until
        // consumer crosses the buffer boundary. Emit standalone SKIP if [offset, capacity_bytes_) is free.
        if (ZERORING_UNLIKELY(total_claim > r.capacity_bytes_ && to_end <= free_bytes)) {
          if (r.write_pos_.compare_exchange_weak(wp, wp + to_end, std::memory_order_acquire,
                                                 std::memory_order_relaxed)) {
            r.store_header(offset, kStateSkip | to_end, std::memory_order_release);
            if (ZERORING_UNLIKELY(r.notify_.has_hooks())) {
              r.notify_.notify_data();
            }
            return false;
          }
          zeroring::CpuRelax();
          continue;
        }

        if (ZERORING_UNLIKELY(r.notify_watermark_mask_ != 0u)) {
          r.notify_.notify_data();
        }
        return false;
      }
    }

    template <typename U>
    bool try_push_trivial(U&& value) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr)) return false;
      auto& r = *raw_;
      if (ZERORING_UNLIKELY(r.closed_.load(std::memory_order_relaxed))) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return false;
      }

      constexpr uint32_t kOneElemBytes = FrameBytesConst(1u);
      uint32_t frame_pos = 0;
      if (!claim_frame(r, kOneElemBytes, frame_pos)) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.on_reserve_fail();
        return false;
      }
      const uint32_t frame_off = frame_pos & r.mask_;

      *r.payload_at(frame_off) = std::forward<U>(value);
      r.store_header(frame_off, kStateCommitted | 1u, std::memory_order_release);
      r.maybe_notify_publish(frame_pos, frame_pos + kOneElemBytes);
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.on_reserve_ok();
        r.stats_.on_commit(1);
      }
      return true;
    }

    MpscRing* raw_{nullptr};
  };

  // ---------------------------------------------------------------------------
  // Consumer (Single-Consumer, Wait-Free 0-CAS)
  // ---------------------------------------------------------------------------
  class Consumer {
   public:
    explicit Consumer(const std::shared_ptr<MpscRing>& ring) noexcept : raw_(ring.get()) {}

    explicit Consumer(MpscRing& ring) noexcept : raw_(&ring) {}

    ~Consumer() noexcept { release_pending(); }

    Consumer(const Consumer&) = delete;
    Consumer& operator=(const Consumer&) = delete;
    Consumer(Consumer&&) = delete;
    Consumer& operator=(Consumer&&) = delete;

    bool valid() const noexcept { return raw_ != nullptr; }
    explicit operator bool() const noexcept { return valid(); }

    Batch try_read() noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return {};

      // If try_pop partially consumed a multi-element frame, hand out the remaining slice seamlessly.
      if (ZERORING_UNLIKELY(pend_idx_ != 0u)) {
        const uint32_t rem = pend_count_ - pend_idx_;
        const uint32_t skip = pend_idx_;
        const uint32_t start = pend_start_;
        const uint32_t end = start + raw_->frame_bytes(pend_count_);
        pend_idx_ = 0u;
        pend_count_ = 0u;
        external_batch_active_ = true;
        return Batch(raw_, &external_batch_active_, start, end, rem, true, skip);
      }

      auto& r = *raw_;
      uint32_t rp = r.read_pos_.load(std::memory_order_relaxed);
      uint32_t first_hdr = 0;
      if (!advance_past_skips(r, rp, first_hdr)) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_empty();
        return {};
      }

      const uint32_t first_count = first_hdr & kPayloadMask;
      size_t total_items = first_count;
      uint32_t scan = rp + r.frame_bytes(first_count);
      uint32_t frames = 1;

      while (frames < kMaxBatchFrames && (scan - rp) < r.capacity_bytes_) {
        const uint32_t off = scan & r.mask_;
        const uint32_t hdr = r.load_header(off, std::memory_order_acquire);
        const uint32_t state = hdr & kStateMask;
        if (state == kStateCommitted) {
          const uint32_t c = hdr & kPayloadMask;
          total_items += c;
          scan += r.frame_bytes(c);
          ++frames;
          continue;
        }
        if (state == kStateSkip) {
          scan += (hdr & kPayloadMask);
          continue;
        }
        break;  // kStateFree
      }

      external_batch_active_ = true;
      if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_ok(total_items);
      return Batch(raw_, &external_batch_active_, rp, scan, total_items, true, 0);
    }

    Batch read() noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return {};
      return raw_->notify_.template wait_data_forever<Batch>([&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    Batch read_for(std::chrono::nanoseconds timeout) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return {};
      return raw_->notify_.template wait_data_for<Batch>(timeout, [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    Batch read_until(std::chrono::steady_clock::time_point deadline) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return {};
      return raw_->notify_.template wait_data_until<Batch>(deadline, [&]() noexcept { return try_read(); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    template <typename WakePred>
    Batch pop_batch_for(std::chrono::nanoseconds timeout, WakePred&& wake_pred) noexcept {
      if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return {};
      bool woke_by_pred = false;
      auto batch = raw_->notify_.template wait_data_for<Batch>(timeout, [&]() noexcept { return try_read(); },
          [&]() noexcept {
            if (is_drained_and_closed()) return true;
            if (static_cast<bool>(wake_pred())) {
              woke_by_pred = true;
              return true;
            }
            return false;
          },
          &raw_->stats_);
      if (!batch && woke_by_pred) {
        batch = try_read();
      }
      return batch;
    }

    ZERORING_NODISCARD bool try_pop(T& out) noexcept(ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> ||
                                                     std::is_nothrow_move_assignable_v<T>) {
      if (ZERORING_UNLIKELY(raw_ == nullptr || external_batch_active_)) return false;

      if (try_consume_pending(out)) {
        return true;
      }

      auto& r = *raw_;
      uint32_t rp = r.read_pos_.load(std::memory_order_relaxed);
      uint32_t hdr = 0;
      if (!advance_past_skips(r, rp, hdr)) {
        if (ZERORING_UNLIKELY(r.stats_enabled_)) r.stats_.spsc_on_read_empty();
        return false;
      }

      const uint32_t count = hdr & kPayloadMask;
      const uint32_t off = rp & r.mask_;
      const uint32_t fb = r.frame_bytes(count);

      if (ZERORING_LIKELY(count == 1u)) {
        T* elem = r.payload_at(off);
        if constexpr (std::is_trivially_copyable_v<T>) {
          out = *elem;
        } else {
          out = std::move(*elem);
          detail::DestroyOne(elem);
        }
        r.zero_bytes(off, fb);
        r.read_pos_.store(rp + fb, std::memory_order_release);
        if (ZERORING_UNLIKELY(r.notify_.has_hooks())) {
          r.notify_.notify_space();
        }
        if (ZERORING_UNLIKELY(r.stats_enabled_)) {
          r.stats_.spsc_on_read_ok(1);
          r.stats_.spsc_on_release();
        }
        return true;
      }

      // Multi-element frame: consume element 0 and stash remaining elements in 12B cursor.
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.spsc_on_read_ok(count);
      }
      T* elems = r.payload_at(off);
      assign_move_out(out, elems[0]);
      pend_start_ = rp;
      pend_idx_ = 1u;
      pend_count_ = count;
      return true;
    }

    bool pop_for(T& out, std::chrono::nanoseconds timeout) noexcept(
        ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> || std::is_nothrow_move_assignable_v<T>) {
      if (ZERORING_UNLIKELY(external_batch_active_)) return false;
      if (try_consume_pending(out)) return true;
      if (raw_ == nullptr) return false;
      return raw_->notify_.template wait_data_for<bool>(timeout,
          [&]() noexcept(noexcept(try_pop(out))) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

    void pop(T& out) {
      if (ZERORING_UNLIKELY(external_batch_active_)) return;
      if (try_consume_pending(out)) return;
      if (raw_ == nullptr) return;
      (void)raw_->notify_.template wait_data_forever<bool>([&]() noexcept(noexcept(try_pop(out))) { return try_pop(out); },
          [&]() noexcept { return is_drained_and_closed(); }, &raw_->stats_);
    }

   private:
    // Advances `rp` past any leading SKIP frames, immediately zeroing & releasing them.
    // Returns true with `out_first_hdr` set to the `kStateCommitted` header at updated `rp`,
    // or false if no committed frame is currently available.
    static bool advance_past_skips(MpscRing& r, uint32_t& rp, uint32_t& out_first_hdr) noexcept {
      uint32_t scan = rp;
      while ((scan - rp) < r.capacity_bytes_) {
        const uint32_t off = scan & r.mask_;
        const uint32_t hdr = r.load_header(off, std::memory_order_acquire);
        const uint32_t state = hdr & kStateMask;
        if (ZERORING_LIKELY(state == kStateCommitted)) {
          if (ZERORING_UNLIKELY(scan != rp)) {
            r.zero_wrapped_range(rp, scan - rp);
            r.read_pos_.store(scan, std::memory_order_release);
            if (ZERORING_UNLIKELY(r.notify_.has_hooks())) {
              r.notify_.notify_space();
            }
            rp = scan;
          }
          out_first_hdr = hdr;
          return true;
        }
        if (ZERORING_UNLIKELY(state == kStateSkip)) {
          scan += (hdr & kPayloadMask);
          continue;
        }
        break;  // kStateFree
      }

      if (ZERORING_UNLIKELY(scan != rp)) {
        r.zero_wrapped_range(rp, scan - rp);
        r.read_pos_.store(scan, std::memory_order_release);
        if (ZERORING_UNLIKELY(r.notify_.has_hooks())) {
          r.notify_.notify_space();
        }
        rp = scan;
      }
      return false;
    }

    static void assign_move_out(T& out, T& src) noexcept(ZERORING_HAS_EXCEPTIONS == 0 ||
                                                         std::is_trivially_copyable_v<T> ||
                                                         std::is_nothrow_move_assignable_v<T>) {
      if constexpr (std::is_trivially_copyable_v<T>) {
        out = src;
      } else {
        out = std::move(src);
      }
    }

    void release_pending() noexcept {
      if (pend_idx_ == 0u || raw_ == nullptr) return;
      auto& r = *raw_;
      const uint32_t fb = r.frame_bytes(pend_count_);
      const uint32_t end = pend_start_ + fb;
      if constexpr (!std::is_trivially_destructible_v<T>) {
        r.arena_.destroy_frames_in_span(pend_start_, end, r.capacity_bytes_, r.mask_);
      }
      r.zero_wrapped_range(pend_start_, fb);
      r.read_pos_.store(end, std::memory_order_release);
      pend_idx_ = 0u;
      pend_count_ = 0u;
      if (ZERORING_UNLIKELY(r.notify_.has_hooks())) {
        r.notify_.notify_space();
      }
      if (ZERORING_UNLIKELY(r.stats_enabled_)) {
        r.stats_.spsc_on_release();
      }
    }

    bool try_consume_pending(T& out) noexcept(ZERORING_HAS_EXCEPTIONS == 0 || std::is_trivially_copyable_v<T> ||
                                              std::is_nothrow_move_assignable_v<T>) {
      if (pend_idx_ == 0u || raw_ == nullptr) return false;
      T* elems = raw_->payload_at(pend_start_ & raw_->mask_);
      assign_move_out(out, elems[pend_idx_]);
      ++pend_idx_;
      if (pend_idx_ == pend_count_) {
        release_pending();
      }
      return true;
    }

    bool is_drained_and_closed() const noexcept {
      auto& r = *raw_;
      return pend_idx_ == 0u && r.closed_.load(std::memory_order_acquire) &&
             r.write_pos_.load(std::memory_order_acquire) == r.read_pos_.load(std::memory_order_acquire);
    }

    MpscRing* raw_{nullptr};
    uint32_t pend_start_{0};
    uint32_t pend_idx_{0};    // 0 = no pending multi-element frame
    uint32_t pend_count_{0};
    bool external_batch_active_{false};
  };

  // ---------------------------------------------------------------------------
  // Factory & Lifecycle
  // ---------------------------------------------------------------------------
  static constexpr uint32_t FrameBytesConst(uint32_t elem_count) noexcept { return Geo::FrameBytesConst(elem_count); }

  static constexpr size_t StaticRequiredBytes(size_t capacity_bytes) noexcept {
    const size_t min_frame = static_cast<size_t>(FrameBytesConst(1u));
    const size_t min_arena = (kFrameAlign * 2u) > min_frame ? (kFrameAlign * 2u) : min_frame;
    const size_t req = capacity_bytes > min_arena ? capacity_bytes : min_arena;
    return static_cast<size_t>(core::RoundUpPowOfTwo(static_cast<uint32_t>(req)));
  }

  static size_t RequiredBufferBytes(const MpscOptions& options = MpscOptions{}) {
    return NormalizeCapacityBytes(options);
  }

  using SharedProducer = SharedHandle<MpscRing, Producer>;
  using SharedConsumer = SharedHandle<MpscRing, Consumer>;

  static std::shared_ptr<MpscRing> Create(const MpscOptions& options = MpscOptions{}) {
    return std::shared_ptr<MpscRing>(new MpscRing(options));
  }

  explicit MpscRing(const MpscOptions& options = MpscOptions{})
      : capacity_bytes_(NormalizeCapacityBytes(options)),
        mask_(capacity_bytes_ - 1u),
        max_frame_elements_(Geo::ComputeMaxFrameElements(capacity_bytes_)),
        enable_shrink_on_commit_(options.enable_shrink_on_commit),
        notify_watermark_mask_(NormalizeWatermarkMask(options.notify_watermark_bytes, capacity_bytes_)),
        stats_enabled_(options.telemetry != TelemetryLevel::kOff),
        arena_(options.memory, capacity_bytes_, options.external_buffer, options.external_bytes),
        notify_(options.notify_hooks),
        stats_(options.telemetry) {}

  ~MpscRing() noexcept {
    arena_.destroy_frames_in_span(read_pos_.load(std::memory_order_relaxed), write_pos_.load(std::memory_order_relaxed),
                                  capacity_bytes_, mask_);
  }

  MpscRing(const MpscRing&) = delete;
  MpscRing& operator=(const MpscRing&) = delete;

  void close() noexcept {
    const bool was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    if (!was_closed) {
      notify_.notify_all();
    }
  }

  bool is_closed() const noexcept { return closed_.load(std::memory_order_acquire); }
  bool empty() const noexcept {
    return write_pos_.load(std::memory_order_acquire) == read_pos_.load(std::memory_order_acquire);
  }
  size_t capacity_bytes() const noexcept { return capacity_bytes_; }
  size_t max_frame_elements() const noexcept { return max_frame_elements_; }
  QueueStats stats() const noexcept { return stats_.snapshot(); }

  void set_notify_hooks(const NotifyHooks* hooks) noexcept { notify_.set(hooks); }
  const NotifyHooks* notify_hooks() const noexcept { return notify_.get(); }

  bool flush(std::chrono::nanoseconds timeout = std::chrono::seconds(1)) noexcept {
    std::atomic_thread_fence(std::memory_order_release);
    notify_.notify_data();
    uint32_t target = write_pos_.load(std::memory_order_acquire);
    return notify_.template wait_space_for<bool>(timeout,
        [&]() noexcept {
          const uint32_t wp = write_pos_.load(std::memory_order_acquire);
          if (ZERORING_UNLIKELY(core::IsPosBehind(wp, target))) {
            target = wp;
          }
          return !core::IsPosBehind(read_pos_.load(std::memory_order_acquire), target);
        },
        []() noexcept { return false; }, nullptr);
  }

  void notify_consumers() noexcept { notify_.notify_data(); }
  void notify_producers() noexcept { notify_.notify_space(); }
  void notify() noexcept { notify_.notify_all(); }

 private:
  ZERORING_TEST_HOOK_FRIEND
  friend Reservation;

  uint32_t arena_mask() const noexcept { return mask_; }

  // Uncontended Shrink-on-Commit / Cancel tail rewind: reclaims unused reserved bytes
  // immediately without emitting a trailing SKIP frame. Strictly zeroes the rewound
  // payload region before rewinding `write_pos_` to uphold the Aeron zero-arena invariant.
  bool try_shrink_frame_tail(uint32_t frame_pos, uint32_t reserved_bytes, uint32_t used_bytes) noexcept {
    if (!enable_shrink_on_commit_) {
      return false;
    }
    const uint32_t claim_end = frame_pos + reserved_bytes;
    if (write_pos_.load(std::memory_order_relaxed) != claim_end) {
      return false;
    }
    const uint32_t frame_off = frame_pos & mask_;
    if (used_bytes == 0u) {
      // Leave [frame_off, frame_off + kPayloadOffset) untouched (already 0 and polled by consumer).
      if (reserved_bytes > static_cast<uint32_t>(kPayloadOffset)) {
        zero_bytes(frame_off + static_cast<uint32_t>(kPayloadOffset),
                   reserved_bytes - static_cast<uint32_t>(kPayloadOffset));
      }
    } else {
      zero_bytes(frame_off + used_bytes, reserved_bytes - used_bytes);
    }
    uint32_t expected = claim_end;
    const uint32_t shrunk_end = frame_pos + used_bytes;
    if (write_pos_.compare_exchange_strong(expected, shrunk_end, std::memory_order_acq_rel,
                                           std::memory_order_relaxed)) {
      if (ZERORING_UNLIKELY(notify_.has_hooks())) {
        notify_.notify_space();
      }
      return true;
    }
    return false;
  }

  void on_frame_committed(uint32_t committable) noexcept {
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_data();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_.on_commit(committable);
    }
  }

  void on_frame_cancelled() noexcept {
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      notify_.notify_data();
    }
    if (ZERORING_UNLIKELY(stats_enabled_)) {
      stats_.on_cancel();
    }
  }

  static uint32_t NormalizeCapacityBytes(const MpscOptions& opt) {
    const size_t min_arena = std::max<size_t>(kFrameAlign * 2u, static_cast<size_t>(FrameBytesConst(1u)));
    return Geo::NormalizeCapacityBytes(
        opt.capacity_bytes, opt.capacity, min_arena, kMaxBufferBytes, "zeroring::MpscRing capacity overflows size_t",
        "zeroring::MpscRing default overflows", "zeroring::MpscRing capacity_bytes exceeds 512 MiB limit");
  }

  uint32_t frame_bytes(uint32_t elem_count) const noexcept { return FrameBytesConst(elem_count); }
  T* payload_at(uint32_t frame_offset) const noexcept { return arena_.payload_at(frame_offset); }
  uint32_t load_header(uint32_t byte_offset, std::memory_order order) const noexcept {
    return arena_.load_header(byte_offset, order);
  }
  void store_header(uint32_t byte_offset, uint32_t value, std::memory_order order) noexcept {
    arena_.store_header(byte_offset, value, order);
  }
  void zero_bytes(uint32_t byte_offset, uint32_t byte_len) noexcept { arena_.zero_bytes(byte_offset, byte_len); }
  void zero_wrapped_range(uint32_t start_pos, uint32_t len) noexcept {
    arena_.zero_wrapped_range(start_pos, len, capacity_bytes_, mask_);
  }

  static uint32_t NormalizeWatermarkMask(size_t watermark_bytes, uint32_t cap_bytes) noexcept {
    if (watermark_bytes == 0u) return 0u;
    const size_t half = static_cast<size_t>(cap_bytes) / 2u;
    const size_t clamped = watermark_bytes > half ? half : watermark_bytes;
    uint32_t pow2 = 1u;
    while ((static_cast<size_t>(pow2) << 1u) <= clamped) {
      pow2 <<= 1u;
    }
    return ~(pow2 - 1u);
  }

  void maybe_notify_publish(uint32_t prev_pos, uint32_t next_pos) noexcept {
    if (ZERORING_UNLIKELY(notify_.has_hooks())) {
      if (ZERORING_LIKELY(notify_watermark_mask_ == 0u) ||
          ((next_pos & notify_watermark_mask_) != (prev_pos & notify_watermark_mask_))) {
        notify_.notify_data();
      }
    }
  }

  const uint32_t capacity_bytes_;
  const uint32_t mask_;
  const size_t max_frame_elements_;
  const bool enable_shrink_on_commit_;
  const uint32_t notify_watermark_mask_;
  const bool stats_enabled_;
  std::atomic<bool> closed_{false};
  detail::FrameArena<T> arena_;

  // Producer-contended hot line (single 32-bit CAS cursor).
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> write_pos_{0};

  // Consumer-owned release cursor (isolated cache line).
  ZERORING_CACHELINE_ALIGN std::atomic<uint32_t> read_pos_{0};

  detail::NotifyHookHelper notify_{};
  detail::AtomicStats stats_;
};

using ByteMpscRing = MpscRing<std::byte>;

}  // namespace zeroring

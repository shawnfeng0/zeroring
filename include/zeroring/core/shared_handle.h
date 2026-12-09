#pragma once

#include <memory>
#include <utility>

namespace zeroring {

/**
 * @brief Optional `std::shared_ptr` lifetime-extending wrapper for any zeroring handle.
 *
 * Default ring handles (`Producer`, `Consumer`, `Publisher`, `Subscriber`) store only a
 * lightweight non-owning raw pointer (`8B` on 64-bit, `4B` on 32-bit MCU) with zero
 * atomic refcount overhead. Wrap any handle in `SharedHandle` (or use the per-ring
 * aliases `SharedProducer` / `SharedConsumer` / `SharedPublisher` / `SharedSubscriber`)
 * whenever you want the handle itself to keep a `Ring::Create()` `std::shared_ptr` alive.
 *
 * Destruction order guarantee: `ring_` is declared BEFORE `handle_`, so C++ always
 * destroys `handle_` (detaching from the ring) BEFORE releasing `ring_`.
 */
template <typename RingT, typename HandleT>
class SharedHandle {
 public:
  template <typename... Args>
  explicit SharedHandle(std::shared_ptr<RingT> ring, Args&&... args) noexcept
      : ring_(std::move(ring)), handle_(ring_, std::forward<Args>(args)...) {}

  ~SharedHandle() = default;
  SharedHandle(const SharedHandle&) = delete;
  SharedHandle& operator=(const SharedHandle&) = delete;
  SharedHandle(SharedHandle&&) = delete;
  SharedHandle& operator=(SharedHandle&&) = delete;

  HandleT* operator->() noexcept { return &handle_; }
  const HandleT* operator->() const noexcept { return &handle_; }
  HandleT& operator*() noexcept { return handle_; }
  const HandleT& operator*() const noexcept { return handle_; }
  HandleT& get() noexcept { return handle_; }
  const HandleT& get() const noexcept { return handle_; }
  const std::shared_ptr<RingT>& ring() const noexcept { return ring_; }

  bool valid() const noexcept { return static_cast<bool>(handle_); }
  explicit operator bool() const noexcept { return valid(); }

 private:
  std::shared_ptr<RingT> ring_;
  HandleT handle_;
};

}  // namespace zeroring

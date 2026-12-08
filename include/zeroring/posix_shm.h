#pragma once

#if defined(__unix__) || defined(__APPLE__)

#include <fcntl.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "detail/shm_common.h"
#if defined(__linux__)
#include <linux/futex.h>
#include <sys/syscall.h>
#include <time.h>
#endif
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <string>
#include <utility>

namespace zeroring {

/**
 * @brief Optional POSIX/Linux/macOS RAII shared-memory mapping helper for `ShmSpscRing`,
 *        `ShmPubSubRing`, and `ShmLatestSlot`.
 *
 * Kept strictly separate from `shm_ring.h` so MCU / bare-metal / RTOS builds never pull in
 * `<sys/mman.h>` or `<fcntl.h>`.
 *
 * Hardening guarantees:
 *  - Preallocates physical backing pages (`posix_fallocate` on Linux, `F_PREALLOCATE` on macOS)
 *    before `mmap` so tmpfs/filesystem exhaustion fails fast at creation instead of raising `SIGBUS`.
 *  - Applies `O_CLOEXEC` / `FD_CLOEXEC` (no fd leaks across `exec`) and `O_NOFOLLOW` + `S_ISREG`
 *    on file-backed mappings (blocks symlink/FIFO redirection attacks).
 *  - Supports `PROT_READ`-only inspection mappings (`OpenNamedReadOnly`, `OpenFileReadOnly`) with
 *    mutable `data()` returning `nullptr` so read-only callers cannot fault on accidental writes.
 */
class ZERORING_NODISCARD PosixShmRegion {
 public:
  PosixShmRegion() noexcept = default;
  PosixShmRegion(const PosixShmRegion&) = delete;
  PosixShmRegion& operator=(const PosixShmRegion&) = delete;

  PosixShmRegion(PosixShmRegion&& other) noexcept
      : addr_(other.addr_),
        size_(other.size_),
        fd_(other.fd_),
        name_(std::move(other.name_)),
        unlink_on_destroy_(other.unlink_on_destroy_),
        unlink_is_path_(other.unlink_is_path_),
        read_only_(other.read_only_) {
    other.addr_ = nullptr;
    other.size_ = 0u;
    other.fd_ = -1;
    other.unlink_on_destroy_ = false;
    other.unlink_is_path_ = false;
    other.read_only_ = false;
  }

  PosixShmRegion& operator=(PosixShmRegion&& other) noexcept {
    if (this != &other) {
      close();
      addr_ = other.addr_;
      size_ = other.size_;
      fd_ = other.fd_;
      name_ = std::move(other.name_);
      unlink_on_destroy_ = other.unlink_on_destroy_;
      unlink_is_path_ = other.unlink_is_path_;
      read_only_ = other.read_only_;
      other.addr_ = nullptr;
      other.size_ = 0u;
      other.fd_ = -1;
      other.unlink_on_destroy_ = false;
      other.unlink_is_path_ = false;
      other.read_only_ = false;
    }
    return *this;
  }

  ~PosixShmRegion() noexcept { close(); }

  static PosixShmRegion CreateNamed(const char* name, size_t bytes, bool unlink_on_destroy = false,
                                    mode_t mode = 0600) noexcept {
    if (name == nullptr || name[0] == '\0' || bytes == 0u ||
        bytes > static_cast<size_t>(std::numeric_limits<off_t>::max())) {
      return {};
    }
    int base_flags = O_RDWR;
#if defined(__linux__) && defined(O_NOFOLLOW)
    base_flags |= O_NOFOLLOW;
#endif
    bool created_new = false;
    int fd = -1;
    for (int attempt = 0; attempt < 3 && fd < 0; ++attempt) {
      created_new = true;
      do {
        fd = ::shm_open(name, base_flags | O_CREAT | O_EXCL, mode);
      } while (fd < 0 && errno == EINTR);
      if (fd < 0) {
        if (errno != EEXIST) return {};
        created_new = false;
        do {
          fd = ::shm_open(name, base_flags, mode);
        } while (fd < 0 && errno == EINTR);
        if (fd < 0) {
          if (errno == ENOENT) continue;  // Transient unlink race; retry creation.
          return {};
        }
      }
    }
    if (fd < 0) return {};
    EnsureCloexec(fd);
    struct stat st {};
    if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)) {
      ::close(fd);
      if (created_new) ::shm_unlink(name);
      return {};
    }
    if (!PreallocateBackingPages(fd, bytes, /*is_named_shm=*/true)) {
      ::close(fd);
      if (created_new) ::shm_unlink(name);
      return {};
    }
    void* ptr = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
      ::close(fd);
      if (created_new) ::shm_unlink(name);
      return {};
    }
    return make_region_safe(ptr, bytes, fd, name, unlink_on_destroy && created_new, /*unlink_is_path=*/false,
                            /*read_only=*/false, created_new);
  }

  static PosixShmRegion OpenNamed(const char* name, size_t min_bytes = 0u) noexcept {
    return open_named_impl(name, min_bytes, /*read_only=*/false);
  }

  static PosixShmRegion OpenNamedReadOnly(const char* name, size_t min_bytes = 0u) noexcept {
    return open_named_impl(name, min_bytes, /*read_only=*/true);
  }

  static PosixShmRegion CreateFile(const char* path, size_t bytes, bool unlink_on_destroy = false,
                                   mode_t mode = 0600) noexcept {
    if (path == nullptr || path[0] == '\0' || bytes == 0u ||
        bytes > static_cast<size_t>(std::numeric_limits<off_t>::max())) {
      return {};
    }
    int base_flags = O_RDWR;
#ifdef O_CLOEXEC
    base_flags |= O_CLOEXEC;
#endif
#ifdef O_NOFOLLOW
    base_flags |= O_NOFOLLOW;
#endif
    bool created_new = false;
    int fd = -1;
    for (int attempt = 0; attempt < 3 && fd < 0; ++attempt) {
      created_new = true;
      do {
        fd = ::open(path, base_flags | O_CREAT | O_EXCL, mode);
      } while (fd < 0 && errno == EINTR);
      if (fd < 0) {
        if (errno != EEXIST) return {};
        created_new = false;
        do {
          fd = ::open(path, base_flags, mode);
        } while (fd < 0 && errno == EINTR);
        if (fd < 0) {
          if (errno == ENOENT) continue;  // Transient unlink race; retry creation.
          return {};
        }
      }
    }
    if (fd < 0) return {};
    EnsureCloexec(fd);
    struct stat st {};
    if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)) {
      ::close(fd);
      if (created_new) ::unlink(path);
      return {};
    }
    if (!PreallocateBackingPages(fd, bytes, /*is_named_shm=*/false)) {
      ::close(fd);
      if (created_new) ::unlink(path);
      return {};
    }
    void* ptr = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
      ::close(fd);
      if (created_new) ::unlink(path);
      return {};
    }
    return make_region_safe(ptr, bytes, fd, path, unlink_on_destroy && created_new, /*unlink_is_path=*/true,
                            /*read_only=*/false, created_new);
  }

  static PosixShmRegion OpenFile(const char* path, size_t min_bytes = 0u) noexcept {
    return open_file_impl(path, min_bytes, /*read_only=*/false);
  }

  static PosixShmRegion OpenFileReadOnly(const char* path, size_t min_bytes = 0u) noexcept {
    return open_file_impl(path, min_bytes, /*read_only=*/true);
  }

  static PosixShmRegion CreateAnonymousShared(size_t bytes) noexcept {
    if (bytes == 0u) return {};
#if defined(MAP_ANONYMOUS)
    constexpr int kAnonFlag = MAP_ANONYMOUS;
#else
    constexpr int kAnonFlag = MAP_ANON;
#endif
    void* ptr = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED | kAnonFlag, -1, 0);
    if (ptr == MAP_FAILED) return {};
    return PosixShmRegion(ptr, bytes, -1, "", false, false, false);
  }

  static bool UnlinkNamed(const char* name) noexcept { return name != nullptr && ::shm_unlink(name) == 0; }

  static bool UnlinkFile(const char* path) noexcept { return path != nullptr && ::unlink(path) == 0; }

  void close() noexcept {
    if (addr_ != nullptr && size_ > 0u) {
      ::munmap(addr_, size_);
    }
    if (fd_ >= 0) {
      ::close(fd_);
    }
    if (unlink_on_destroy_ && !name_.empty()) {
      if (unlink_is_path_) {
        ::unlink(name_.c_str());
      } else {
        ::shm_unlink(name_.c_str());
      }
    }
    addr_ = nullptr;
    size_ = 0u;
    fd_ = -1;
    name_.clear();
    unlink_on_destroy_ = false;
    unlink_is_path_ = false;
    read_only_ = false;
  }

  explicit operator bool() const noexcept { return addr_ != nullptr; }
  bool valid() const noexcept { return addr_ != nullptr; }
  bool is_read_only() const noexcept { return read_only_; }
  int fd() const noexcept { return fd_; }
  void* data() noexcept { return read_only_ ? nullptr : addr_; }
  const void* data() const noexcept { return addr_; }
  const void* const_data() const noexcept { return addr_; }
  size_t size() const noexcept { return size_; }

 private:
  static void EnsureCloexec(int fd) noexcept {
    const int flags = ::fcntl(fd, F_GETFD);
    if (flags >= 0 && (flags & FD_CLOEXEC) == 0) {
      (void)::fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
    }
  }

  static bool FtruncateRetry(int fd, off_t length) noexcept {
    int rc = 0;
    do {
      rc = ::ftruncate(fd, length);
    } while (rc != 0 && errno == EINTR);
    return rc == 0;
  }

  static bool PreallocateBackingPages(int fd, size_t bytes, bool is_named_shm) noexcept {
    if (bytes == 0u || bytes > static_cast<size_t>(std::numeric_limits<off_t>::max())) return false;
    struct stat st {};
    if (::fstat(fd, &st) != 0) return false;
    const size_t cur_size = (st.st_size > 0) ? static_cast<size_t>(st.st_size) : 0u;
#if defined(__linux__)
    (void)is_named_shm;
    // Never shrink an already-sufficient region, but still fallocate pre-existing sparse files.
    if (cur_size >= bytes && st.st_blocks >= 0 &&
        static_cast<uint64_t>(st.st_blocks) * 512ULL >= static_cast<uint64_t>(bytes)) {
      return true;
    }
    int rc = 0;
    do {
      rc = ::posix_fallocate(fd, 0, static_cast<off_t>(bytes));
    } while (rc == EINTR);
    if (rc == 0) {
      return true;
    }
    if (rc == EOPNOTSUPP || rc == EINVAL) {
      return cur_size >= bytes ? true : FtruncateRetry(fd, static_cast<off_t>(bytes));
    }
    return false;
#elif defined(__APPLE__)
    // Never shrink an already-sufficient region (avoids SIGBUS for live peers and macOS EINVAL on shm_open).
    if (cur_size >= bytes) {
      return true;
    }
    if (!is_named_shm) {
      const size_t delta = bytes - cur_size;
      fstore_t store{};
      store.fst_flags = F_ALLOCATECONTIG;
      store.fst_posmode = F_PEOFPOSMODE;
      store.fst_offset = 0;
      store.fst_length = static_cast<off_t>(delta);
      if (::fcntl(fd, F_PREALLOCATE, &store) == -1) {
        store.fst_flags = F_ALLOCATEALL;
        if (::fcntl(fd, F_PREALLOCATE, &store) == -1) {
          if (errno == ENOSPC || errno == EDQUOT || errno == EFBIG) {
            return false;
          }
          // Non-supporting filesystems may return ENOTSUP or EINVAL; fall through to ftruncate.
        }
      }
    }
    return FtruncateRetry(fd, static_cast<off_t>(bytes));
#else
    (void)is_named_shm;
    if (cur_size >= bytes) {
      return true;
    }
    return FtruncateRetry(fd, static_cast<off_t>(bytes));
#endif
  }

  static PosixShmRegion make_region_safe(void* ptr, size_t bytes, int fd, const char* name, bool unlink_on_destroy,
                                         bool unlink_is_path, bool read_only, bool unlink_on_oom) noexcept {
    std::string owned_name;
    if (unlink_on_destroy && name != nullptr && name[0] != '\0') {
#if ZERORING_HAS_EXCEPTIONS
      try {
        owned_name.assign(name);
      } catch (...) {
        ::munmap(ptr, bytes);
        if (fd >= 0) ::close(fd);
        if (unlink_on_oom) {
          if (unlink_is_path) {
            ::unlink(name);
          } else {
            ::shm_unlink(name);
          }
        }
        return {};
      }
#else
      (void)unlink_on_oom;
      owned_name.assign(name);
#endif
    }
    return PosixShmRegion(ptr, bytes, fd, std::move(owned_name), unlink_on_destroy, unlink_is_path, read_only);
  }

  static PosixShmRegion open_named_impl(const char* name, size_t min_bytes, bool read_only) noexcept {
    if (name == nullptr || name[0] == '\0') return {};
    int open_flags = read_only ? O_RDONLY : O_RDWR;
#if defined(__linux__) && defined(O_NOFOLLOW)
    open_flags |= O_NOFOLLOW;
#endif
    int fd = -1;
    do {
      fd = ::shm_open(name, open_flags, 0);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) return {};
    EnsureCloexec(fd);
    return map_existing_fd(fd, name, min_bytes, /*unlink_is_path=*/false, read_only);
  }

  static PosixShmRegion open_file_impl(const char* path, size_t min_bytes, bool read_only) noexcept {
    if (path == nullptr || path[0] == '\0') return {};
    int open_flags = read_only ? O_RDONLY : O_RDWR;
#ifdef O_CLOEXEC
    open_flags |= O_CLOEXEC;
#endif
#ifdef O_NOFOLLOW
    open_flags |= O_NOFOLLOW;
#endif
    int fd = -1;
    do {
      fd = ::open(path, open_flags);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) return {};
    EnsureCloexec(fd);
    return map_existing_fd(fd, path, min_bytes, /*unlink_is_path=*/true, read_only);
  }

  static PosixShmRegion map_existing_fd(int fd, const char* name, size_t min_bytes, bool unlink_is_path,
                                        bool read_only) noexcept {
    struct stat st {};
    if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size <= 0 ||
        static_cast<uint64_t>(st.st_size) > static_cast<uint64_t>(std::numeric_limits<size_t>::max())) {
      ::close(fd);
      return {};
    }
    const size_t mapped = static_cast<size_t>(st.st_size);
    if (mapped < min_bytes) {
      ::close(fd);
      return {};
    }
    const int prot = read_only ? PROT_READ : (PROT_READ | PROT_WRITE);
    void* ptr = ::mmap(nullptr, mapped, prot, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
      ::close(fd);
      return {};
    }
    return make_region_safe(ptr, mapped, fd, name, /*unlink_on_destroy=*/false, unlink_is_path, read_only,
                            /*unlink_on_oom=*/false);
  }

  PosixShmRegion(void* addr, size_t size, int fd, std::string name, bool unlink_on_destroy, bool unlink_is_path,
                 bool read_only) noexcept
      : addr_(addr),
        size_(size),
        fd_(fd),
        name_(std::move(name)),
        unlink_on_destroy_(unlink_on_destroy),
        unlink_is_path_(unlink_is_path),
        read_only_(read_only) {}

  void* addr_{nullptr};
  size_t size_{0u};
  int fd_{-1};
  std::string name_{};
  bool unlink_on_destroy_{false};
  bool unlink_is_path_{false};
  bool read_only_{false};
};

#if defined(__linux__)

// -----------------------------------------------------------------------------
// Linux Cross-Process Zero-Spin Futex Helpers for SHM Wake Bells
// -----------------------------------------------------------------------------
// Works across BOTH separate processes sharing `MAP_SHARED` SHM (uses shared
// `FUTEX_WAIT`/`FUTEX_WAKE`, not `*_PRIVATE`) AND threads in the same process.
//
// Typical zero-spin Linux IPC usage:
//   Writer:  Ring::Writer w(ring, pid, zeroring::MakeShmFutexDoorbell(ring.wake_bell()),
//                           zeroring::ShmDoorbellMode::kOnWaiter);
//   Reader:  if (r.wait_for_data(zeroring::MakeShmFutexWaiter(std::chrono::milliseconds(50)))) {
//              auto view = r.try_take();
//            }

namespace detail {
inline long ShmLinuxFutexWake(uint32_t* addr, int max_wake) noexcept {
#if defined(SYS_futex)
  return ::syscall(SYS_futex, addr, FUTEX_WAKE, max_wake, nullptr, nullptr, 0);
#elif defined(SYS_futex_time64)
  return ::syscall(SYS_futex_time64, addr, FUTEX_WAKE, max_wake, nullptr, nullptr, 0);
#else
  (void)addr;
  (void)max_wake;
  errno = ENOSYS;
  return -1;
#endif
}

inline long ShmLinuxFutexWait(uint32_t* addr, uint32_t expected, const int64_t* slice_ns) noexcept {
  if (slice_ns == nullptr) {
#if defined(SYS_futex)
    return ::syscall(SYS_futex, addr, FUTEX_WAIT, expected, nullptr, nullptr, 0);
#elif defined(SYS_futex_time64)
    return ::syscall(SYS_futex_time64, addr, FUTEX_WAIT, expected, nullptr, nullptr, 0);
#else
    (void)addr;
    (void)expected;
    errno = ENOSYS;
    return -1;
#endif
  }
  const int64_t ns = *slice_ns;
#if defined(SYS_futex_time64)
  if constexpr (sizeof(long) == 4u && sizeof(time_t) == 8u) {
    struct timespec ts {};
    ts.tv_sec = static_cast<time_t>(ns / 1000000000LL);
    ts.tv_nsec = static_cast<long>(ns % 1000000000LL);
    const long rc = ::syscall(SYS_futex_time64, addr, FUTEX_WAIT, expected, &ts, nullptr, 0);
    if (rc == 0 || errno != ENOSYS) {
      return rc;
    }
  }
#endif
#if defined(SYS_futex)
  if constexpr (sizeof(long) == 4u && sizeof(time_t) == 8u) {
    struct LegacyTimespec32 {
      int32_t tv_sec;
      int32_t tv_nsec;
    } ts32{};
    ts32.tv_sec = static_cast<int32_t>(ns / 1000000000LL);
    ts32.tv_nsec = static_cast<int32_t>(ns % 1000000000LL);
    return ::syscall(SYS_futex, addr, FUTEX_WAIT, expected, &ts32, nullptr, 0);
  } else {
    struct timespec ts {};
    ts.tv_sec = static_cast<time_t>(ns / 1000000000LL);
    ts.tv_nsec = static_cast<long>(ns % 1000000000LL);
    return ::syscall(SYS_futex, addr, FUTEX_WAIT, expected, &ts, nullptr, 0);
  }
#elif defined(SYS_futex_time64)
  struct timespec ts {};
  ts.tv_sec = static_cast<time_t>(ns / 1000000000LL);
  ts.tv_nsec = static_cast<long>(ns % 1000000000LL);
  return ::syscall(SYS_futex_time64, addr, FUTEX_WAIT, expected, &ts, nullptr, 0);
#else
  (void)addr;
  (void)expected;
  errno = ENOSYS;
  return -1;
#endif
}
}  // namespace detail

inline void ShmFutexWake(std::atomic<uint32_t>* bell, int max_wake = INT_MAX) noexcept {
  if (bell == nullptr || max_wake <= 0) return;
  (void)detail::ShmLinuxFutexWake(reinterpret_cast<uint32_t*>(bell), max_wake);
}

inline bool ShmFutexWaitForever(std::atomic<uint32_t>* bell, uint32_t expected) noexcept {
  if (bell == nullptr) return false;
  while (true) {
    const long rc = detail::ShmLinuxFutexWait(reinterpret_cast<uint32_t*>(bell), expected, nullptr);
    if (rc == 0) return true;
    const int err = errno;
    if (err == EAGAIN) return true;
    if (err == EINTR) {
      if (bell->load(std::memory_order_acquire) != expected) return true;
      continue;
    }
    return false;
  }
}

inline bool ShmFutexWait(std::atomic<uint32_t>* bell, uint32_t expected, std::chrono::nanoseconds timeout) noexcept {
  if (bell == nullptr) return false;
  if (timeout <= std::chrono::nanoseconds::zero()) {
    return bell->load(std::memory_order_acquire) != expected;
  }

  const auto start = std::chrono::steady_clock::now();
  std::chrono::nanoseconds remain = timeout;
  while (remain > std::chrono::nanoseconds::zero()) {
    constexpr int64_t kMaxSliceNs = int64_t{86400} * 1000000000LL;
    const int64_t rem_ns = remain.count();
    const bool clamped = rem_ns > kMaxSliceNs;
    const int64_t slice_ns = clamped ? kMaxSliceNs : rem_ns;

    const long rc = detail::ShmLinuxFutexWait(reinterpret_cast<uint32_t*>(bell), expected, &slice_ns);
    if (rc == 0) return true;
    const int err = errno;
    if (err == EAGAIN) return true;
    if (err == ETIMEDOUT) {
      if (!clamped) return bell->load(std::memory_order_acquire) != expected;
    } else if (err != EINTR) {
      return false;
    }
    if (bell->load(std::memory_order_acquire) != expected) return true;
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start);
    if (elapsed >= timeout) return false;
    remain = timeout - elapsed;
  }
  return bell->load(std::memory_order_acquire) != expected;
}

inline ShmDoorbell MakeShmFutexDoorbell(std::atomic<uint32_t>* bell) noexcept {
  if (bell == nullptr) return {};
  return ShmDoorbell{
      [](void* ctx) noexcept { ShmFutexWake(static_cast<std::atomic<uint32_t>*>(ctx)); },
      static_cast<void*>(bell),
  };
}

struct ShmFutexWaiter {
  std::chrono::nanoseconds timeout{0};
  bool forever{false};

  bool operator()(std::atomic<uint32_t>* bell, uint32_t expected) const noexcept {
    return forever ? ShmFutexWaitForever(bell, expected) : ShmFutexWait(bell, expected, timeout);
  }
};

inline ShmFutexWaiter MakeShmFutexWaiter(std::chrono::nanoseconds timeout) noexcept {
  return ShmFutexWaiter{timeout, false};
}

inline ShmFutexWaiter MakeShmFutexWaiterForever() noexcept {
  return ShmFutexWaiter{std::chrono::nanoseconds::zero(), true};
}

namespace detail {
inline std::chrono::steady_clock::time_point ShmSafeAddDeadline(std::chrono::steady_clock::time_point now,
                                                                std::chrono::nanoseconds timeout) noexcept {
  if (timeout <= std::chrono::nanoseconds::zero()) return now;
  const auto max_tp = std::chrono::steady_clock::time_point::max();
  const auto headroom = std::chrono::duration_cast<std::chrono::nanoseconds>(max_tp - now);
  if (timeout >= headroom) return max_tp;
  return now + timeout;
}

inline std::chrono::nanoseconds ShmRemainingUntil(std::chrono::steady_clock::time_point deadline) noexcept {
  const auto now = std::chrono::steady_clock::now();
  if (now >= deadline) return std::chrono::nanoseconds::zero();
  return std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now);
}

template <typename Reader, typename Arg0>
auto ShmTryTakeViewOneArg(Reader& reader, ShmTakeStatus& st, Arg0&& arg0) noexcept {
  if constexpr (std::is_convertible_v<Arg0, ShmTakeStatus*>) {
    ShmTakeStatus* user_status = arg0;
    auto view = reader.try_take(&st);
    if (user_status != nullptr) *user_status = st;
    return view;
  } else {
    return reader.try_take(std::forward<Arg0>(arg0));
  }
}

template <typename Reader, typename... ExtraArgs>
auto ShmTryTakeViewWithStatus(Reader& reader, ShmTakeStatus& st, ExtraArgs&&... extra) noexcept {
  st = ShmTakeStatus::kEmpty;
  if constexpr (sizeof...(ExtraArgs) == 0u) {
    return reader.try_take(&st);
  } else if constexpr (sizeof...(ExtraArgs) == 1u) {
    return ShmTryTakeViewOneArg(reader, st, std::forward<ExtraArgs>(extra)...);
  } else {
    return reader.try_take(std::forward<ExtraArgs>(extra)...);
  }
}

template <typename Reader, typename Arg0, typename Arg1>
bool ShmTryTakeCopyTwoArgs(Reader& reader, void* dst, ShmTakeStatus& st, Arg0&& arg0, Arg1&& arg1) noexcept {
  if constexpr (std::is_convertible_v<Arg1, ShmTakeStatus*>) {
    ShmTakeStatus* user_status = arg1;
    const bool ok = reader.try_take(dst, std::forward<Arg0>(arg0), &st);
    if (user_status != nullptr) *user_status = st;
    return ok;
  } else {
    return reader.try_take(dst, std::forward<Arg0>(arg0), std::forward<Arg1>(arg1));
  }
}

template <typename Reader, typename... ExtraArgs>
bool ShmTryTakeCopyWithStatus(Reader& reader, void* dst, ShmTakeStatus& st, ExtraArgs&&... extra) noexcept {
  st = ShmTakeStatus::kEmpty;
  if constexpr (sizeof...(ExtraArgs) == 0u) {
    return reader.try_take(dst, nullptr, &st);
  } else if constexpr (sizeof...(ExtraArgs) == 1u) {
    return reader.try_take(dst, std::forward<ExtraArgs>(extra)..., &st);
  } else if constexpr (sizeof...(ExtraArgs) == 2u) {
    return ShmTryTakeCopyTwoArgs(reader, dst, st, std::forward<ExtraArgs>(extra)...);
  } else {
    return reader.try_take(dst, std::forward<ExtraArgs>(extra)...);
  }
}
}  // namespace detail

// -----------------------------------------------------------------------------
// Deadline-Monotonic Linux Futex Blocking Helpers for SHM Readers & Writers
// -----------------------------------------------------------------------------
// Eliminate boilerplate `while (!try_take()) wait_for_data(...)` loops and guarantee
// that spurious wakeups or competing-group steals never reset the caller's timeout.

// Zero-copy View readers (`ShmFramePool::Reader`, `ShmMpmcVarRing::Reader`).
template <typename Reader, typename... ExtraArgs>
ZERORING_NODISCARD auto ShmTakeUntil(Reader& reader, std::chrono::steady_clock::time_point deadline,
                                     ExtraArgs&&... extra) noexcept
    -> decltype(reader.try_take(std::forward<ExtraArgs>(extra)...)) {
  for (;;) {
    ShmTakeStatus st = ShmTakeStatus::kEmpty;
    if (auto view = detail::ShmTryTakeViewWithStatus(reader, st, extra...)) {
      return view;
    }
    if (st != ShmTakeStatus::kEmpty) {
      return {};
    }
    const auto rem = detail::ShmRemainingUntil(deadline);
    if (rem <= std::chrono::nanoseconds::zero()) {
      return detail::ShmTryTakeViewWithStatus(reader, st, extra...);
    }
    if (!reader.wait_for_data(MakeShmFutexWaiter(rem))) {
      return detail::ShmTryTakeViewWithStatus(reader, st, extra...);
    }
  }
}

template <typename Reader, typename... ExtraArgs>
ZERORING_NODISCARD auto ShmTakeFor(Reader& reader, std::chrono::nanoseconds timeout, ExtraArgs&&... extra) noexcept
    -> decltype(reader.try_take(std::forward<ExtraArgs>(extra)...)) {
  return ShmTakeUntil(reader, detail::ShmSafeAddDeadline(std::chrono::steady_clock::now(), timeout),
                      std::forward<ExtraArgs>(extra)...);
}

template <typename Reader, typename... ExtraArgs,
          std::enable_if_t<
              !std::is_same_v<decltype(std::declval<Reader&>().try_take(std::declval<ExtraArgs>()...)), bool>, int> = 0>
ZERORING_NODISCARD auto ShmTakeBlocking(Reader& reader, ExtraArgs&&... extra) noexcept
    -> decltype(reader.try_take(std::forward<ExtraArgs>(extra)...)) {
  for (;;) {
    ShmTakeStatus st = ShmTakeStatus::kEmpty;
    if (auto view = detail::ShmTryTakeViewWithStatus(reader, st, extra...)) {
      return view;
    }
    if (st != ShmTakeStatus::kEmpty) {
      return {};
    }
    if (!reader.wait_for_data(MakeShmFutexWaiterForever())) {
      return detail::ShmTryTakeViewWithStatus(reader, st, extra...);
    }
  }
}

// Copy-out slot readers (`ShmMpmcSlotRing::Reader`).
template <typename Reader, typename... ExtraArgs>
ZERORING_NODISCARD bool ShmTakeUntil(Reader& reader, void* dst, std::chrono::steady_clock::time_point deadline,
                                     ExtraArgs&&... extra) noexcept {
  for (;;) {
    ShmTakeStatus st = ShmTakeStatus::kEmpty;
    if (detail::ShmTryTakeCopyWithStatus(reader, dst, st, extra...)) {
      return true;
    }
    if (st != ShmTakeStatus::kEmpty) {
      return false;
    }
    const auto rem = detail::ShmRemainingUntil(deadline);
    if (rem <= std::chrono::nanoseconds::zero()) {
      return detail::ShmTryTakeCopyWithStatus(reader, dst, st, extra...);
    }
    if (!reader.wait_for_data(MakeShmFutexWaiter(rem))) {
      return detail::ShmTryTakeCopyWithStatus(reader, dst, st, extra...);
    }
  }
}

template <typename Reader, typename... ExtraArgs>
ZERORING_NODISCARD bool ShmTakeFor(Reader& reader, void* dst, std::chrono::nanoseconds timeout,
                                   ExtraArgs&&... extra) noexcept {
  return ShmTakeUntil(reader, dst, detail::ShmSafeAddDeadline(std::chrono::steady_clock::now(), timeout),
                      std::forward<ExtraArgs>(extra)...);
}

template <typename Reader, typename... ExtraArgs>
ZERORING_NODISCARD bool ShmTakeBlocking(Reader& reader, void* dst, ExtraArgs&&... extra) noexcept {
  for (;;) {
    ShmTakeStatus st = ShmTakeStatus::kEmpty;
    if (detail::ShmTryTakeCopyWithStatus(reader, dst, st, extra...)) {
      return true;
    }
    if (st != ShmTakeStatus::kEmpty) {
      return false;
    }
    if (!reader.wait_for_data(MakeShmFutexWaiterForever())) {
      return detail::ShmTryTakeCopyWithStatus(reader, dst, st, extra...);
    }
  }
}

// `ShmSpscRing::Consumer` blocking pop helpers.
template <typename Consumer, typename T>
ZERORING_NODISCARD bool ShmPopUntil(Consumer& cons, T& out, std::chrono::steady_clock::time_point deadline) noexcept {
  if (!cons.valid()) return false;
  for (;;) {
    if (cons.try_pop(out)) return true;
    const auto rem = detail::ShmRemainingUntil(deadline);
    if (rem <= std::chrono::nanoseconds::zero()) return cons.try_pop(out);
    if (!cons.wait_for_data(MakeShmFutexWaiter(rem))) return cons.try_pop(out);
  }
}

template <typename Consumer, typename T>
ZERORING_NODISCARD bool ShmPopFor(Consumer& cons, T& out, std::chrono::nanoseconds timeout) noexcept {
  return ShmPopUntil(cons, out, detail::ShmSafeAddDeadline(std::chrono::steady_clock::now(), timeout));
}

template <typename Consumer, typename T>
ZERORING_NODISCARD bool ShmPopBlocking(Consumer& cons, T& out) noexcept {
  if (!cons.valid()) return false;
  for (;;) {
    if (cons.try_pop(out)) return true;
    if (!cons.wait_for_data(MakeShmFutexWaiterForever())) return cons.try_pop(out);
  }
}

// `ShmPubSubRing::Subscriber` blocking read helpers.
template <typename Subscriber, typename T>
ZERORING_NODISCARD auto ShmReadUntil(Subscriber& sub, T* out, size_t max_count,
                                     std::chrono::steady_clock::time_point deadline) noexcept
    -> decltype(sub.try_read(out, max_count)) {
  if (!sub.valid() || (max_count > 0u && out == nullptr)) return {};
  for (;;) {
    auto res = sub.try_read(out, max_count);
    if (res || res.truncated) return res;
    const auto rem = detail::ShmRemainingUntil(deadline);
    if (rem <= std::chrono::nanoseconds::zero()) return sub.try_read(out, max_count);
    if (!sub.wait_for_data(MakeShmFutexWaiter(rem))) return sub.try_read(out, max_count);
  }
}

template <typename Subscriber, typename T>
ZERORING_NODISCARD auto ShmReadFor(Subscriber& sub, T* out, size_t max_count, std::chrono::nanoseconds timeout) noexcept
    -> decltype(sub.try_read(out, max_count)) {
  return ShmReadUntil(sub, out, max_count, detail::ShmSafeAddDeadline(std::chrono::steady_clock::now(), timeout));
}

template <typename Subscriber, typename T>
ZERORING_NODISCARD auto ShmReadBlocking(Subscriber& sub, T* out,
                                        size_t max_count) noexcept -> decltype(sub.try_read(out, max_count)) {
  if (!sub.valid() || (max_count > 0u && out == nullptr)) return {};
  for (;;) {
    auto res = sub.try_read(out, max_count);
    if (res || res.truncated) return res;
    if (!sub.wait_for_data(MakeShmFutexWaiterForever())) return sub.try_read(out, max_count);
  }
}

// `ShmSpscRing::Producer` blocking push helpers.
template <typename Producer, typename T>
ZERORING_NODISCARD bool ShmPushUntil(Producer& prod, const T& value,
                                     std::chrono::steady_clock::time_point deadline) noexcept {
  if (!prod.valid()) return false;
  for (;;) {
    if (prod.try_push(value)) return true;
    const auto rem = detail::ShmRemainingUntil(deadline);
    if (rem <= std::chrono::nanoseconds::zero()) return prod.try_push(value);
    if (!prod.wait_for_space(1u, MakeShmFutexWaiter(rem))) return prod.try_push(value);
  }
}

template <typename Producer, typename T>
ZERORING_NODISCARD bool ShmPushFor(Producer& prod, const T& value, std::chrono::nanoseconds timeout) noexcept {
  return ShmPushUntil(prod, value, detail::ShmSafeAddDeadline(std::chrono::steady_clock::now(), timeout));
}

template <typename Producer, typename T>
ZERORING_NODISCARD bool ShmPushBlocking(Producer& prod, const T& value) noexcept {
  if (!prod.valid()) return false;
  for (;;) {
    if (prod.try_push(value)) return true;
    if (!prod.wait_for_space(1u, MakeShmFutexWaiterForever())) return prod.try_push(value);
  }
}

// `ShmMpmcSlotRing::Writer` blocking publish & reserve helpers.
template <typename Writer, typename... MetaArgs>
ZERORING_NODISCARD auto ShmPublishUntil(
    Writer& writer, const void* data, std::chrono::steady_clock::time_point deadline,
    const MetaArgs&... meta) noexcept -> decltype(writer.wait_for_space(MakeShmFutexWaiterForever()), bool{}) {
  if (!writer.valid() || data == nullptr) return false;
  for (;;) {
    if (writer.try_publish(data, meta...)) return true;
    const auto rem = detail::ShmRemainingUntil(deadline);
    if (rem <= std::chrono::nanoseconds::zero()) return writer.try_publish(data, meta...);
    if (!writer.wait_for_space(MakeShmFutexWaiter(rem))) return writer.try_publish(data, meta...);
  }
}

template <typename Writer, typename... MetaArgs>
ZERORING_NODISCARD auto ShmPublishFor(Writer& writer, const void* data, std::chrono::nanoseconds timeout,
                                      const MetaArgs&... meta) noexcept
    -> decltype(writer.wait_for_space(MakeShmFutexWaiterForever()), bool{}) {
  return ShmPublishUntil(writer, data, detail::ShmSafeAddDeadline(std::chrono::steady_clock::now(), timeout), meta...);
}

template <typename Writer, typename... MetaArgs>
ZERORING_NODISCARD auto ShmPublishBlocking(Writer& writer, const void* data, const MetaArgs&... meta) noexcept
    -> decltype(writer.wait_for_space(MakeShmFutexWaiterForever()), bool{}) {
  if (!writer.valid() || data == nullptr) return false;
  for (;;) {
    if (writer.try_publish(data, meta...)) return true;
    if (!writer.wait_for_space(MakeShmFutexWaiterForever())) return writer.try_publish(data, meta...);
  }
}

// `ShmMpmcVarRing::Writer` blocking publish helpers (payload pointer + byte length).
template <typename Writer, typename... MetaArgs>
ZERORING_NODISCARD auto ShmPublishUntil(Writer& writer, const void* data, size_t size,
                                        std::chrono::steady_clock::time_point deadline,
                                        const MetaArgs&... meta) noexcept
    -> decltype(writer.wait_for_space(uint32_t{}, MakeShmFutexWaiterForever()), bool{}) {
  if (!writer.valid() || (size > 0u && data == nullptr)) return false;
  if constexpr (sizeof(size_t) > sizeof(uint32_t)) {
    if (size > 0xFFFFFFFFu) return false;
  }
  const auto sz32 = static_cast<uint32_t>(size);
  for (;;) {
    if (writer.try_publish(data, sz32, meta...)) return true;
    const auto rem = detail::ShmRemainingUntil(deadline);
    if (rem <= std::chrono::nanoseconds::zero()) return writer.try_publish(data, sz32, meta...);
    if (!writer.wait_for_space(sz32, MakeShmFutexWaiter(rem))) return writer.try_publish(data, sz32, meta...);
  }
}

template <typename Writer, typename... MetaArgs>
ZERORING_NODISCARD auto ShmPublishFor(Writer& writer, const void* data, size_t size, std::chrono::nanoseconds timeout,
                                      const MetaArgs&... meta) noexcept
    -> decltype(writer.wait_for_space(uint32_t{}, MakeShmFutexWaiterForever()), bool{}) {
  return ShmPublishUntil(writer, data, size, detail::ShmSafeAddDeadline(std::chrono::steady_clock::now(), timeout),
                         meta...);
}

template <typename Writer, typename... MetaArgs>
ZERORING_NODISCARD auto ShmPublishBlocking(Writer& writer, const void* data, size_t size,
                                           const MetaArgs&... meta) noexcept
    -> decltype(writer.wait_for_space(uint32_t{}, MakeShmFutexWaiterForever()), bool{}) {
  if (!writer.valid() || (size > 0u && data == nullptr)) return false;
  if constexpr (sizeof(size_t) > sizeof(uint32_t)) {
    if (size > 0xFFFFFFFFu) return false;
  }
  const auto sz32 = static_cast<uint32_t>(size);
  for (;;) {
    if (writer.try_publish(data, sz32, meta...)) return true;
    if (!writer.wait_for_space(sz32, MakeShmFutexWaiterForever())) return writer.try_publish(data, sz32, meta...);
  }
}

// `ShmMpmcSlotRing::Writer` blocking reserve helpers.
template <typename Writer>
ZERORING_NODISCARD auto ShmReserveUntil(Writer& writer, std::chrono::steady_clock::time_point deadline) noexcept
    -> decltype(writer.try_reserve()) {
  if (!writer.valid()) return {};
  for (;;) {
    if (auto res = writer.try_reserve()) return res;
    const auto rem = detail::ShmRemainingUntil(deadline);
    if (rem <= std::chrono::nanoseconds::zero()) return writer.try_reserve();
    if (!writer.wait_for_space(MakeShmFutexWaiter(rem))) return writer.try_reserve();
  }
}

template <typename Writer>
ZERORING_NODISCARD auto ShmReserveFor(Writer& writer,
                                      std::chrono::nanoseconds timeout) noexcept -> decltype(writer.try_reserve()) {
  return ShmReserveUntil(writer, detail::ShmSafeAddDeadline(std::chrono::steady_clock::now(), timeout));
}

template <typename Writer>
ZERORING_NODISCARD auto ShmReserveBlocking(Writer& writer) noexcept -> decltype(writer.try_reserve()) {
  if (!writer.valid()) return {};
  for (;;) {
    if (auto res = writer.try_reserve()) return res;
    if (!writer.wait_for_space(MakeShmFutexWaiterForever())) return writer.try_reserve();
  }
}

// `ShmMpmcVarRing::Writer` & `ShmSpscRing::Producer` sized blocking reserve helpers.
template <typename Writer, typename SizeT>
ZERORING_NODISCARD auto ShmReserveUntil(Writer& writer, SizeT count_or_bytes,
                                        std::chrono::steady_clock::time_point deadline) noexcept
    -> decltype(writer.try_reserve(count_or_bytes)) {
  if (!writer.valid()) return {};
  for (;;) {
    if (auto res = writer.try_reserve(count_or_bytes)) return res;
    const auto rem = detail::ShmRemainingUntil(deadline);
    if (rem <= std::chrono::nanoseconds::zero()) return writer.try_reserve(count_or_bytes);
    if (!writer.wait_for_space(count_or_bytes, MakeShmFutexWaiter(rem))) return writer.try_reserve(count_or_bytes);
  }
}

template <typename Writer, typename SizeT>
ZERORING_NODISCARD auto ShmReserveFor(Writer& writer, SizeT count_or_bytes, std::chrono::nanoseconds timeout) noexcept
    -> decltype(writer.try_reserve(count_or_bytes)) {
  return ShmReserveUntil(writer, count_or_bytes, detail::ShmSafeAddDeadline(std::chrono::steady_clock::now(), timeout));
}

template <typename Writer, typename SizeT>
ZERORING_NODISCARD auto ShmReserveBlocking(Writer& writer, SizeT count_or_bytes) noexcept
    -> decltype(writer.try_reserve(count_or_bytes)) {
  if (!writer.valid()) return {};
  for (;;) {
    if (auto res = writer.try_reserve(count_or_bytes)) return res;
    if (!writer.wait_for_space(count_or_bytes, MakeShmFutexWaiterForever())) return writer.try_reserve(count_or_bytes);
  }
}

#endif  // defined(__linux__)

}  // namespace zeroring

#endif  // defined(__unix__) || defined(__APPLE__)

#!/usr/bin/env python3

import argparse
import shutil
from pathlib import Path


EXCLUDES = {
    ".git",
    "build",
    "build_tsan",
    "cmake-build-debug",
    "bench/results",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Prepare an apples-to-apples source tree before the v3 SPSC micro-optimization package")
    parser.add_argument("--src", required=True, help="source workspace path")
    parser.add_argument("--dst", required=True, help="destination directory to create")
    return parser.parse_args()


def should_ignore(rel_path: str) -> bool:
    return rel_path in EXCLUDES or any(rel_path.startswith(prefix + "/") for prefix in EXCLUDES)


def copy_tree(src: Path, dst: Path) -> None:
    if dst.exists():
        shutil.rmtree(dst)
    dst.mkdir(parents=True, exist_ok=True)
    for path in src.rglob("*"):
        rel = path.relative_to(src).as_posix()
        if should_ignore(rel):
            continue
        target = dst / rel
        if path.is_dir():
            target.mkdir(parents=True, exist_ok=True)
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)


def revert_micro_optimizations(header_path: Path) -> None:
    text = header_path.read_text()

    def replace_once(old: str, new: str, label: str) -> None:
        nonlocal text
        if old not in text:
            raise RuntimeError(f"expected snippet {label} not found while reverting micro-optimization in {header_path}")
        text = text.replace(old, new, 1)

    replace_once(
        '''    // Written by producer at commit; read by consumer to detect available data.\n    alignas(64) std::atomic<uint32_t> in{0};\n    // Written by consumer at release; read by producer to detect free space.\n    alignas(64) std::atomic<uint32_t> out{0};\n    // Wrap sentinel: the pre-wrap in_ value saved by the producer so the\n    // consumer knows where the "old block" ends (matches legacy last_).\n    alignas(64) std::atomic<uint32_t> last{0};\n    alignas(64) std::atomic<bool> closed{false};\n''',
        '''    // Written by producer at commit; read by consumer to detect available data.\n    alignas(64) std::atomic<uint32_t> in{0};\n    // Wrap sentinel: the pre-wrap in_ value saved by the producer so the\n    // consumer knows where the "old block" ends (matches legacy last_).\n    std::atomic<uint32_t> last{0};\n\n    // Written by consumer at release; read by producer to detect free space.\n    alignas(64) std::atomic<uint32_t> out{0};\n    std::atomic<bool> closed{false};\n''',
        "cacheline-layout",
    )
    replace_once(
        '''\n  static bool ShouldCheckDeadline(const SharedState& s, size_t spins) noexcept {\n    if (spins == 0) {\n      return true;\n    }\n    constexpr size_t kSpinDeadlineCheckMask = 31;  // every 32 spin/yield iterations\n    switch (s.wait_strategy) {\n      case WaitStrategy::kBusySpin:\n      case WaitStrategy::kYield:\n        return (spins & kSpinDeadlineCheckMask) == 0;\n      case WaitStrategy::kPark:\n        return true;\n      case WaitStrategy::kHybridSpinThenPark:\n      default: {\n        const size_t hybrid_threshold =\n            static_cast<size_t>(s.spin_limit) + static_cast<size_t>(s.yield_after);\n        if (spins < hybrid_threshold) {\n          return (spins & kSpinDeadlineCheckMask) == 0;\n        }\n        return true;\n      }\n    }\n  }\n\n  static bool DeadlineReached(const SharedState& s,\n                              std::chrono::steady_clock::time_point deadline,\n                              size_t spins) noexcept {\n    if (!ShouldCheckDeadline(s, spins)) {\n      return false;\n    }\n    return std::chrono::steady_clock::now() >= deadline;\n  }\n''',
        "\n",
        "deadline-helper",
    )
    replace_once(
        "if (!queue_ || count == 0) return {};\n  auto shared = queue_->shared_;\n",
        "if (!queue_ || count == 0) return {};\n",
        "reserve-for-shared-local",
    )
    replace_once(
        "if (shared->closed.load(std::memory_order_acquire) ||\n        DeadlineReached(*shared, deadline, spins))\n      return {};\n    PauseBriefly(shared, spins);\n",
        "if (queue_->shared_->closed.load(std::memory_order_acquire) ||\n        std::chrono::steady_clock::now() >= deadline)\n      return {};\n    PauseBriefly(queue_->shared_, spins);\n",
        "reserve-for-deadline-check",
    )
    replace_once(
        '''  if constexpr (std::is_nothrow_constructible_v<T, Args...>) {\n    r.emplace_back(std::forward<Args>(args)...);\n  } else {\n    try {\n      r.emplace_back(std::forward<Args>(args)...);\n    } catch (...) {\n      r.cancel();\n      return false;\n    }\n  }\n''',
        '''  try {\n    r.emplace_back(std::forward<Args>(args)...);\n  } catch (...) {\n    r.cancel();\n    return false;\n  }\n''',
        "try-emplace-nothrow",
    )
    replace_once(
        "if (!queue_) return {};\n  auto shared = queue_->shared_;\n",
        "if (!queue_) return {};\n",
        "read-for-shared-local",
    )
    replace_once(
        "    auto& s = *shared;\n",
        "    auto& s = *queue_->shared_;\n",
        "read-for-shared-deref",
    )
    replace_once(
        "        DeadlineReached(s, deadline, spins))\n      return {};\n    PauseBriefly(shared, spins);\n",
        "        std::chrono::steady_clock::now() >= deadline)\n      return {};\n    PauseBriefly(queue_->shared_, spins);\n",
        "read-for-deadline-check",
    )
    replace_once(
        "if (!queue_) return false;\n  auto shared = queue_->shared_;\n",
        "if (!queue_) return false;\n",
        "pop-for-shared-local",
    )
    replace_once(
        "        DeadlineReached(s, deadline, spins))\n      return false;\n    PauseBriefly(shared, spins);\n",
        "        std::chrono::steady_clock::now() >= deadline)\n      return false;\n    PauseBriefly(queue_->shared_, spins);\n",
        "pop-for-deadline-check",
    )
    replace_once(
        "    auto& s = *shared;\n",
        "    auto& s = *queue_->shared_;\n",
        "pop-for-shared-deref",
    )

    header_path.write_text(text)


def main() -> int:
    args = parse_args()
    src = Path(args.src).resolve()
    dst = Path(args.dst).resolve()
    copy_tree(src, dst)
    revert_micro_optimizations(dst / "include/zeroring/queue/v3_spsc_lockfree_impl.h")
    print(dst)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


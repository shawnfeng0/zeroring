# TODO
项目长期遗留工作清单。新增条目请在每项写清楚：**背景、根因、建议方案、验收标准**。完成后移除条目并在 commit 中说明。
---
# Agent Testing Rules
1. 把所有的测试断言都使用 `ASSERT_*` 而不是 `EXPECT_*`。只要错一个数据，就意味着整体逻辑不对了，应该立即失败并排查。
2. 每次运行测试命令（如 `./build/tests/zeroring_tests`）时，都必须使用 `timeout` 命令设置超时（例如 `timeout 30 ./build/tests/zeroring_tests ...`），以免死锁导致测试卡住不返回。

# Optimization Roadmap



## 4. 支持泛型对象生命周期与非 Trivially Copyable 类型
**背景**: 当前无论是 `mpmc`、`mpmc_slot` 还是 `spsc`，都限制 `T` 必须是可平凡复制的 (`static_assert(std::is_trivially_copyable_v<T>)`)，因此无法直接存取 `std::string`、`std::shared_ptr` 等复杂对象。
**根因**: 现有队列 API 围绕连续数组指针 / `DataPacket` 直接暴露底层存储，底层默认对象可被字节化移动或覆盖，没有显式管理 Construction / Destruction 生命周期。
**建议方案**: 提供一个高阶对象 API 包装层，或在 Storage 内部改用 Placement New / 显式析构管理；必要时拆分“纯字节化高速路径”和“对象生命周期管理路径”，避免影响 trivially-copyable 热路径性能。
**验收标准**: 能向队列中 push/pop 包含 `std::string` 或 `std::shared_ptr` 的复杂对象；新增生命周期测试，并通过 ASAN/TSAN 或等价内存/并发检查。


## 5. `VarSlotMq` Consumer Release 串行化热点拆解
**背景**: 当前读侧热点不再是旧 `consumer_state_.tail / descriptor_state_.tail`，而是 `VarSlotMq` 的 `release_seq_` 与 `AdvanceRelease()`；多 consumer release 时会集中竞争同一个回收前沿。
**根因**: `Release()` 通过 per-descriptor released bit 标记完成，但 payload/descriptors 的实际回收仍必须沿 `release_seq_` 连续推进。简单地让非前沿 release 只置位、只有 `packet.sequence_ == release_seq_` 才调用 `AdvanceRelease()`，在短 A/B 中导致 `varslot_compare reserve=1 4x4` 稳定超时，说明前沿推进存在被遗漏或严重延迟的并发窗口，不能直接保留。
  - 2026-05-01 实验记录：尝试过单 advancer + pending request 的 `release_seq_` drain 串行化，`release_frontier_progress` / VarSlot 全量 / TSAN targeted 均通过，短矩阵无超时；但 benchmark 结果 mixed，`reserve=1 4x4` 与 logging 有收益，`reserve=16 4x4` 吞吐约 -15%，暂不保留。
**建议方案**: 重新设计 release 推进触发条件，确保任何释放前沿的线程或后续可见事件都能可靠推进 `release_seq_`；可评估 bounded retry、CAS 失败后重检、轻量 helper/steal、或把“是否需要推进”编码到更明确的状态位中，避免每次无效扫描但不能丢失回收进度。
**验收标准**: 新增/保留乱序 release 回归测试；`MpmcVarSlotRingTest.*` 全部通过；短矩阵 `4x4/8x8` release contention 与变量日志场景无超时，并在吞吐或 p99 上呈现可重复正收益后才删除本项。


## 6. Producer 全局 Claim 热点分散
**背景**: `zeroring::mpmc` 当前所有 producer 都会竞争 `producer_state_.state`，而业界领先实现通常通过 per-slot 或 per-producer 局部化状态减少集中 CAS。
**根因**: Reserve 路径依赖单个全局原子来同时分配 byte ring 与 descriptor ring 位置，多生产者时容易形成共享热点。
**建议方案**: 评估 producer 局部缓存、分段 claim、或拆分 byte/descriptor 分配状态，降低所有生产者争抢同一原子的频率。
**验收标准**: `4x1`、`4x4` benchmark 中 producer contention 场景吞吐有可观提升，并保持现有正确性测试通过。



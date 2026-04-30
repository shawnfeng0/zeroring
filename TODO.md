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



## 6. Producer 全局 Claim 热点分散
**背景**: `zeroring::mpmc` 当前所有 producer 都会竞争 `producer_state_.state`，而业界领先实现通常通过 per-slot 或 per-producer 局部化状态减少集中 CAS。
**根因**: Reserve 路径依赖单个全局原子来同时分配 byte ring 与 descriptor ring 位置，多生产者时容易形成共享热点。
**当前进展**: 
- 当前真实热点分析确认：
  - `VarSlotMq`: `prod_seq_`, `payload_head_`, `payload_tail_`
  - `SlotMq`: `head_`
- 已新增 `bench/producer_claim_compare.cpp` benchmark 来量化 claim 重试。
- 已尝试 `VarSlotMq` payload preflight，结果 mixed/负向（`reserve=1 4x1 -53.1%`, `reserve=8 4x4 -48.1%` 等），不予保留。
- 阶段结论：`VarSlotMq` 在大 reserve 下通常比 `SlotMq` 强；`reserve=1/2` producer-heavy 场景仍有高 p99/吞吐问题。
**建议方案**: 后续优化不应直接改热路径，需先基于 benchmark 明确目标 case。继续评估更窄的 producer 局部缓存、分段 claim。
**验收标准**: `producer_claim_compare` 的 `4x1`、`4x4` 场景吞吐提升无回退，并保持现有正确性测试通过。
**阶段结论**: `VarSlotMq` 在 `reserve >= 4` 的 producer contention 场景整体优于 `SlotMq`；简单的 payload-space preflight 实验在部分场景有改善，但在 `4x1`/`4x4` 等矩阵出现明显吞吐回退，暂不保留。
**建议方案**: 继续评估更窄的 producer 局部缓存、分段 claim、或拆分 byte/descriptor 分配状态，避免在每次 Reserve 前额外增加全局 payload head/tail 读。
**验收标准**: `producer_claim_compare` 的 `4x1`、`4x4`、`8x1` contention 场景吞吐有可观提升，`reserve_failures` 不上升，并保持现有正确性测试通过。



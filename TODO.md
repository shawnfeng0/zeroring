# TODO
项目长期遗留工作清单。新增条目请在每项写清楚：**背景、根因、建议方案、验收标准**。完成后移除条目并在 commit 中说明。
---
# Agent Testing Rules
1. 把所有的测试断言都使用 `ASSERT_*` 而不是 `EXPECT_*`。只要错一个数据，就意味着整体逻辑不对了，应该立即失败并排查。
2. 每次运行测试命令（如 `./build/tests/zeroring_tests`）时，都必须使用 `timeout` 命令设置超时（例如 `timeout 30 ./build/tests/zeroring_tests ...`），以免死锁导致测试卡住不返回。

# Optimization Roadmap

## 12. v3 SPSC 微优化执行清单（2026-05-02）
**背景**: v3 `spsc_fixed` 已具备较强吞吐，但 `compat` 路径与超时等待路径仍有微观热损耗，适合做低风险热路径打磨。
**根因**: 高频循环中存在多余 `steady_clock::now()` 调用、可免异常分支未拆分、共享状态字段布局仍有伪共享风险。
**建议方案（按顺序执行）**:
- [x] 第 1 步：`reserve_for/read_for/pop_for` 的 deadline 检查节流（spin/yield 阶段降频检查，park 阶段保持每轮检查）。
- [x] 第 2 步：`try_emplace` 增加 `is_nothrow_constructible` 快路径，避免不必要异常框架成本。
- [x] 第 3 步：`SharedState` 热计数器字段重新布局，强化 `in/out/last/closed` 缓存行隔离。
- [x] 第 4 步：补跑 `v3_spsc_optimizer_bench`（重点关注 `compat` 与 threaded case）。
- [x] 第 5 步：把结果与结论追加到 `bench/PERFORMANCE_LOG.md`。
- [x] 第 6 步：针对 `threaded compat` 波动做长跑参数扫描，并产出 `quick scan` / `stable re-check` 证据。
- [ ] 第 7 步：补充函数级画像（优先 `xctrace`，当前环境下 `xcrun xctrace` 不可用；已落地 `sample` 自动化脚本，但当前对 `v3_spsc_optimizer_bench` 的 attach 仍受权限限制）。
- [ ] 第 8 步：在画像完成前，不修改公共默认值；若后续要改默认 wait 参数，必须同时给出 CPU/吞吐/稳定性三项证据。
**当前产物**:
- `bench/results/v3_spsc_micro_opt_compare_20260502.csv`
- `bench/results/v3_spsc_micro_opt_compare_20260502.md`
- `bench/results/v3_spsc_wait_sweep_20260502.csv`
- `bench/results/v3_spsc_wait_sweep_20260502.md`
- `bench/results/v3_spsc_threaded_compat_profile_20260502_121321_bench.txt`
- `bench/results/v3_spsc_threaded_compat_profile_20260502_121321.md`
**验收标准**:
- 正确性: `v3` 相关测试通过（含 `v3_spsc_lockfree_test` 与语义契约测试）。
- 性能: 在同参数下，`v3_batch_compat` 不回退；`v3_batch_threaded_compat` 若仍未稳定 `>=1.0`，必须输出参数扫描与画像证据链。
- 可维护性: 代码无语义变更，timeout/close 语义保持一致。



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
**建议方案**: 后续优化不应直接改热路径，需先基于 benchmark 明确目标 case；继续评估更窄的 producer 局部缓存、分段 claim，或拆分 byte/descriptor 分配状态。
**验收标准**: `producer_claim_compare` 的 `4x1`、`4x4`、`8x1` contention 场景吞吐有可观提升且无回退，`reserve_failures` 不上升，并保持现有正确性测试通过。


## 7. SPSC 单实现收敛与 legacy 退役
**背景**: 当前存在 `legacy spsc::Mq`（`include/zeroring/queue/spsc_ring.h`）与 `v3 spsc_fixed lockfree` 两套 SPSC 实现，维护与验证成本较高。近期 benchmark 显示 v3 在语义对齐（compat）口径已接近或超过 legacy。
**根因**: 历史上 v3 为支持对象生命周期与 RAII 语义而引入，与 legacy 并行演进；缺少明确的退役门槛与阶段化计划，导致两套实现长期并存。
**建议方案**:
- 阶段 1（冻结 legacy）:
  - 停止给 `legacy spsc::Mq` 增加功能，仅允许修复正确性缺陷。
  - 保留 legacy 作为对照基线与回归锚点。
- 阶段 2（默认切换到 v3）:
  - 新代码路径统一使用 v3 SPSC API。
  - benchmark 输出继续同时保留 `legacy` 与 `v3_batch_compat`，至少观察一段稳定窗口。
- 阶段 3（退役）:
  - 达成门槛后移除公开依赖并逐步删除 legacy 入口。
  - 将保留的 legacy 专项测试替换为 v3 等价语义测试。
**验收标准**:
- 正确性: `zeroring_tests` 全通过，且 SPSC 相关测试在主分支连续无回退。
- 性能: 长时参数下 `batch_ratio_v3_compat_over_legacy >= 1.0` 且 `batch_threaded_ratio_v3_compat_over_legacy >= 1.0` 在多次回归中可复现。
- 生态: 无业务路径再直接依赖 `include/zeroring/queue/spsc_ring.h`。
- 文档: 退役策略、基准命令、门槛结果已固化到 `bench/PERFORMANCE_LOG.md` 与 `docs`。


## 8. SPSC threaded compat 性能画像（先定位热点再改）
**背景**: `threaded compat` 场景仍有波动，且吞吐对调度行为敏感，盲目微调容易误判收益。
**根因**: 当前缺少统一的热点证据链（自旋耗时、调度切换、缓存失配占比）。
**建议方案**:
- 在 macOS 优先使用 Instruments（Time Profiler / System Trace）做采样。
- 若环境允许，补充 `dtrace`/`sample` 的函数级证据。
- 将热点分类为：busy-wait、context switch、cache/memory stalls，并落表。
**验收标准**: 产出一份可复现画像报告（命令、样本、热点占比、结论），并给出前 3 个改动优先级。


## 9. v3 等待策略参数化（spin/yield/backoff 可配置）
**背景**: 当前等待策略相对固定，不同机器和部署环境下最优点不同。
**根因**: 缺乏运行时可调参数，无法按核数、负载、功耗约束选择策略。
**建议方案**:
- 在 `v3::QueueOptions` 增加等待策略配置（如 `spin_limit`、`yield_after`、`backoff_mode`）。
- 保持默认值与当前行为兼容，避免无意回退。
- 在 benchmark 中暴露参数并记录最优区间。
**验收标准**: 至少两种机器配置下可复现“调参优于默认”的案例，且正确性测试无回退。


## 10. 线程亲和与核拓扑实验（threaded 波动治理）
**背景**: threaded 指标波动显著，调度/迁核噪声可能淹没代码改动收益。
**根因**: benchmark 当前未系统控制 producer/consumer 核绑定与拓扑关系。
**建议方案**:
- 增加可选亲和参数（如 producer/consumer 绑核策略）。
- 在支持平台上比较同核/异核/跨簇（或等价拓扑）场景。
- 区分“代码收益”和“调度收益”。
**验收标准**: 输出亲和实验矩阵与推荐默认策略，threaded 指标方差明显下降。


## 11. Batch::read/next 分支扁平化（wrap 走慢路径）
**背景**: `Batch::read()/next()` 在 common path 上仍有分支与状态推进开销。
**根因**: wrap 与 non-wrap 路径共享流程，导致热路径分支预测压力增大。
**建议方案**:
- 将 non-wrap 单块读取路径进一步内联化和扁平化。
- 将 wrap 双块路径收敛到慢路径分支，减少常态路径判断。
- 用 long-run benchmark 验证 `v3_batch_threaded_compat` 的稳定收益。
**验收标准**: `threaded compat` 吞吐或稳定性有可复现提升，且 API 语义不变。



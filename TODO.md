# TODO
项目长期遗留工作清单。新增条目请在每项写清楚：**背景、根因、建议方案、验收标准**。完成后移除条目并在 commit 中说明。
---
# Agent Testing Rules
1. 把所有的测试断言都使用 `ASSERT_*` 而不是 `EXPECT_*`。只要错一个数据，就意味着整体逻辑不对了，应该立即失败并排查。
2. 每次运行测试命令（如 `./build/tests/zeroring_tests`）时，都必须使用 `timeout` 命令设置超时（例如 `timeout 30 ./build/tests/zeroring_tests ...`），以免死锁导致测试卡住不返回。

# Optimization Roadmap

## 1. 缓存行对齐的自适应优化（消灭硬编码 `64` 字节伪共享）
**背景**: 基准测试表明目前队列的单核或多核吞吐量在 2M - 10M 级别，远低于无锁队列应有的 50M+ 表现。现在的实现中有 `uint8_t pad[64]`。
**根因**: Apple Silicon 及很多现代 ARM 架构的 L1 Cache Line 为 128 字节，硬编码的 64 字节和 `alignas(64)` 无法避免 False Sharing。生产者和消费者的竞争依然发生在同一缓存行。
**建议方案**: 定义一套跨平台的并发缓存对齐宏（如推断 `std::hardware_destructive_interference_size` 或在 macOS ARM 下固定 128）。不仅对结构内字段进行 `alignas(CACHE_LINE)` 分离，更系统性地隔离 producer_state 和 consumer_state。
**验收标准**: 跑 benchmark 对比吞吐量提升。

## 2. 消费者批量扫描路径优化
**背景**: `Read()` 读取 Descriptor 会在线性 `while (count < 1024)` 中一条条 load `seq`.
**根因**: MPMC 会产生大量的 Cache Miss 和竞争停顿，读包数量越大，等待停顿越多。
**建议方案**: 实现分块装载或者以指令级 SIMD 并行判定就绪。若过度耗时，至少减小单次扫描的竞争。
**验收标准**: MPMC 基准测试在高 contention 下有提升。

## 3. 阻塞等待策略 (Wait Strategy) 的细化机制
**背景**: 使用 `LiteNotifier` 虽然简化了等待和唤醒，但在超高并发测试时其 CondVar 唤醒带来了 syscall 开销导致 P99 延迟偏高。
**根因**: 锁、通知以及 yield 混合使用效率低下。`yield()` 在竞争线程多于核数时反而剧烈降速。
**建议方案**: 引入 `YieldingWaitStrategy`、`SpinWaitStrategy` 和 `BlockingWaitStrategy`，并在模板层由用户决定，低延迟跑分改用 Spin/Yield 组合。
**验收标准**: 提供无 syscall 开销的跑分指标，P99 和吞吐量大幅改善。

## 4. 类型约束与 Trivially Copyable 的泛型特化升级
**背景**: `static_assert(std::is_trivially_copyable_v<T>)` 限制了包含复杂对象（如 `std::string`）的存取。
**根因**: 底层依赖 `memcpy`。
**建议方案**: 通过 Placement New / Destructor 调用，或者拆分纯字节化存储跟对象内存池，增加对复杂类型的支持。
**验收标准**: 新增复杂类型测试，正常无内存泄漏。

## 5. Consumer Release 串行化热点拆解
**背景**: 与 `rigtorp::MPMCQueue`、`moodycamel::concurrentqueue` 的结构对比显示，`zeroring::mpmc` 的读侧不仅有 descriptor 扫描成本，回收阶段也被 `descriptor_state_.tail` 严格串行化。
**根因**: `Consumer::Release()` 需要等待前序消费者完成后才能推进 `consumer_state_.tail` / `descriptor_state_.tail`，高竞争下会形成单点排队。
**建议方案**: 重新设计 descriptor 回收与 byte tail 推进策略，尽量把“claim 并行、release 串行”的结构改成更局部的可并发回收，至少减少严格 turn-taking 的等待时间。
**验收标准**: `4x4` contention benchmark 吞吐提升，且 `p99` 延迟下降；不引入计数错误或数据竞争。

## 6. Producer 全局 Claim 热点分散
**背景**: `zeroring::mpmc` 当前所有 producer 都会竞争 `producer_state_.state`，而业界领先实现通常通过 per-slot 或 per-producer 局部化状态减少集中 CAS。
**根因**: Reserve 路径依赖单个全局原子来同时分配 byte ring 与 descriptor ring 位置，多生产者时容易形成共享热点。
**建议方案**: 评估 producer 局部缓存、分段 claim、或拆分 byte/descriptor 分配状态，降低所有生产者争抢同一原子的频率。
**验收标准**: `4x1`、`4x4` benchmark 中 producer contention 场景吞吐有可观提升，并保持现有正确性测试通过。

## 7. `SlotMq`: `256B 1x1` 容量敏感性与专用 Microbenchmark
**背景**: 当前 benchmark 显示 `SlotMq` 在大部分高竞争场景 (e.g. 16B 4x4, 64B 4x1) 已经超越 `rigtorp` 基线，唯独在 `256B 1x1` 大 payload 单并发场景下落后 (约 73% of rigtorp)。
**根因**: 为了解决 Apple Silicon 上的伪共享问题，`SlotMq` 的 slot 采用了 128 字节硬对齐。对于 256B message，`SlotMq` 的单个 slot 会膨胀到 384B（基线为 320B）。在默认 64K 大容量下，整体 working-set 更大，导致 CPU 缓存和 TLB Miss 增加。
**建议方案**: 编写专门针对 `SlotMq` 及其基线的 capacity 敏感度压测，扫描 256 ~ 65536 多档容量下的单核大负载吞吐变化，定量确认工作集的转折点。
**验收标准**: 产出明确的测试数据报告，定位造成差距的精确容量边界，为后续重构提供基准对比。

## 8. `SlotMq`: 元数据与 Payload 分离存储 (SoA 布局)
**背景**: 承接前述 `256B 1x1` 的性能回退，过大的单一 slot 会降低 `turn` 状态扫描的局部性。
**根因**: 当前 `SlotMq` 采用 Array of Structures (AoS) 布局，`turn` / `count` / `storage` 绑在同一个结构体中。大 payload 时，多个连续的 `turn` 分散在稀疏的 cacheline 中，导致消费者顺序扫描与状态验证时 Cache Miss 极高。
**建议方案**: 将元数据 (`turn` 与 `count` 数组) 和 Payload (数据数组) 在内存布局上分离 (Structure of Arrays)。这样消费者批量探测 `turn` 时，可以在一个 cacheline 加载更多 slot 状态。
**验收标准**: `256B 1x1` 场景吞吐追平或超越 `rigtorp`，且中小 payload contention 场景不发生退化。

## 9. `SlotMq`: 唤醒机制 (Notify) 频率优化
**背景**: 目前 `SlotMq` 在每次 `Commit()` 和 `Release()` 结束时都会毫无条件地调用 `notify_all()`。
**根因**: 虽然 `LiteNotifier` 内部有一层判断，但在热路径和高吞吐 (无真实等待) 情况下，多余的内存屏障、原子变量读取或是 CondVar 获取仍会带来不可忽视的无用开销。
**建议方案**: 引入细粒度或启发式的唤醒避免策略。可以暴露参数让高吞吐场景只依赖 Spin/Yield，或是仅在观测到 `waiters > 0` 且跨越状态边界时去触发真正的 notify。
**验收标准**: Microbench 测试中，在 P99 Latency 不退化的前提下，空转唤醒导致的吞吐损耗显著降低。
<<<<<<< HEAD
**建议方案**: 分别基于 `VarSlotMq` 和 `zeroring::mpmc::Mq` 编写日志库风格 benchmark 用例，模拟多线程持续写日志；消息大小覆盖 `64B`、`128B`、`256B`（必要时可加入随机混合分布），输出吞吐、`p50/p99` 延迟及不同生产者/消费者配置下的对比结果。
**验收标准**: 产出可重复执行的专项 benchmark 与结果报告，明确 `VarSlotMq` 和 `mpmc` 在日志写入场景（`64B`~`256B`）下的性能差距与适用建议。

## 15. `VarSlotMq`：去锁化 Reservation 协议探索实施与优化
**背景**: 当前 `VarSlotMq::Reserve()` 使用 ticket-lock 串行化，形成全局竞争点。在经历上一阶段的 Relacy 模型验证后，我们已经确定了一套由 `FREE -> RESERVED -> PUBLISHED / CANCELLED` 组成的安全去锁状态机。
**根因**: 必须用无锁协议彻底平替 ticket-lock，并在实现中处理 payload capacity 分配失败情况下的 CANCELLED 中止回滚，保证按序消费不受影响。
**建议方案**: 移除 `TryAcquireReserveLock`，修改 `turn` 状态的表示（状态粒度 × 4）；以 `CAS(prod_seq_)` 判断 queue_full 来分配 sequence，随后 `CAS(payload_head_)` 分配数据区。如果数据区由于碎片化或用尽而分配失败，把 meta 改为 CANCELLED 从而避免阻塞后续 sequence。
**验收标准**: 运行 `./build/tests/zeroring_tests` 并保证 `mpmc_varslot_ring_test` 正常通过，性能不退化并且去除 ticket-lock。
**已完成结果 (2026-04-28)**: 
- 实现了 O(1) 的 AdvanceRelease (Fail-fast CAS)。
- VarSlotMq 在去锁后 4x1/4x4 场景吞吐超过 14.5M ops/s (16 Bytes)，达到无锁变长 MPMC 极高水准。

>>>>>>> 63746aa (perf(varslotmq): finalize lock-free reservation path)

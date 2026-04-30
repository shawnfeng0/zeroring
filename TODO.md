# TODO
项目长期遗留工作清单。新增条目请在每项写清楚：**背景、根因、建议方案、验收标准**。完成后移除条目并在 commit 中说明。
---
# Agent Testing Rules
1. 把所有的测试断言都使用 `ASSERT_*` 而不是 `EXPECT_*`。只要错一个数据，就意味着整体逻辑不对了，应该立即失败并排查。
2. 每次运行测试命令（如 `./build/tests/zeroring_tests`）时，都必须使用 `timeout` 命令设置超时（例如 `timeout 30 ./build/tests/zeroring_tests ...`），以免死锁导致测试卡住不返回。

# Optimization Roadmap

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


## 10. `SlotMq/SpscMq`: 引入底层 CPU 预取指令 (Hardware Prefetching)
**背景**: 在现在的基准测试中，我们已经解耦了元数据 `turn` 和 `data`，极大地提高了缓存命中率。但对于极高吞吐下的延迟要求，CPU 仍然需要串行等待数据加载。
**根因**: 当 Consumer 检查到 `turn` 就绪时，接着才去读取 `data`，这两步访问内存是强依赖且异地的（SoA结构）。在内存级并行度 (MLP) 上，没有给硬件足够的时间去提前把 `data` Cache Line 抓取过来。
**建议方案**: 在 Producer 计算出预留的目标 `head`、和 Consumer 刚探测到当前 `tail` 仍属于己方管辖时，立即调用 `__builtin_prefetch(&data[head + lookahead], 1, 1)` 等软件预取指令。
**验收标准**: P99 延迟在高吞吐 `1x1` 或 `4x4` 模型下发生进一步右移或下降，吞吐在 `256B` 时有进一步提升。

## 11. 支持泛型的对象生命周期管理与非 Trivially Copyable 支持
**背景**: 当前无论是 `mpmc` 还是优化的 `mpmc_slot` 以及 `spsc`，都限制存取的对象必须是可平凡复制的 (`static_assert(std::is_trivially_copyable_v<T>)`)。
**根因**: 出于性能极致压榨的考虑，目前系统完全围绕着连续数组指针的偏移或直接引用暴露（Data Packet），且没有分离对象的 Construction 和 Destruction。
**建议方案**: 提供一个高阶 API 包装层或者在 Storage 内部改用 Placement New / 显式析构管理。可以使用 RingBuffer 作为 Object Pool，Producer 获取未初始化或已析构的内存，Consumer 负责就地消费并调用析构。
**验收标准**: 能够向队列中 push 和 pop 包含 `std::string` 或 `std::shared_ptr` 的复杂对象且 Valgrind/Asan 内存泄漏检测通过。

## 12. SPSC 专属特优版 (本地缓存/降级元数据)
**背景**: Single Producer Single Consumer (SPSC) 是最快的拓扑模型，但现有的底层机制为了兼容多核抢占，依然留有较多的防御和原子开销。
**根因**: 现在的 `mpmc_slot` 的确可以跑 1x1，原生 `spsc` 虽然没有 CAS 但仍在频读原子变量。SPSC 场景本质上不需要 CAS 和复杂的 turn 仲裁，因为数据生产消费天然存在单向独立性。
**建议方案**: 为单收单发模型编写高度定制的影子缓存指针 (Shadow Head/Tail)。Producer 缓存 consumer_tail 以减少对读核的跨向窃听，Consumer 同理。甚至结合 SoA 可以把同步开销降到纳秒级别。
**验收标准**: `spsc` 单核通信测试吞吐量达到理论物理内存带宽极限。




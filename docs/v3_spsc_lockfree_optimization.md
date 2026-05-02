# V3 SPSC Lock-free Optimization Plan

## Current Status (May 1, 2026 - Phase 1B Complete)

> Profiling-backed rationale for recent hot-path edits is tracked in
> `docs/profiling/v3_spsc_hotspots_20260502.md`.

V3 API 已实现为**mutex/condition_variable 的正确性实现**：
- ✅ 完整的 API 表面（Reservation/Batch RAII）
- ✅ 对象生命周期管理（lazy construction，explicit destruction）
- ✅ 完整的行为契约测试（73 tests passing）
- ✅ `spsc_fixed` trait 设备支持基于 mutex 的 queue
- ✅ 4 个 SPSC lock-free 基线测试（验证不同场景）
- ✅ 基准基础设施（v3_spsc_optimizer_bench.cpp）
- ✅ v3_spsc_lockfree_v2.h：简化计数模型实现（WIP，defer）
- ✅ v3_spsc_hybrid.h：混合方法实现（启用 atomic counters + CV）（WIP，defer）
## Target: Performance Parity

目标是将 SPSC `traits::spsc_fixed` 优化为与遗留的 `zeroring::spsc::Mq` 相当的性能水平，同时保持 V3 语义和 API。

### Performance Baseline (v3_spsc_optimizer_bench.cpp)

已创建基准测试来比较：
- **BM_Legacy_SPSC_Push_Pop**: 单个 push+pop 循环（legacy SPSC）
- **BM_V3_SPSC_Mutex_Push_Pop**: 单个 push+pop 循环（v3 mutex 版）
- **BM_Legacy_SPSC_Batch_RPC**: 64 元素批处理（legacy SPSC）
- **BM_V3_SPSC_Mutex_Batch_RPC**: 64 元素批处理（v3 mutex 版）

### Optimization Strategy

#### Phase 1: Lock-free Counters (Current Attempt)
替换 mutex 和条件变量为原子操作：
- 使用 `std::atomic<uint32_t>` 对于 head/tail/claimed/used 计数器
- 对于 SPSC，生产者只修改 tail；消费者只修改 head（无竞争）
- 缓存消费者 head 和生产者 tail，仅在必要时重新加载

#### Phase 2: 可选的缓存行填充和对齐
- 在热点计数器之间应用 64 字节填充以避免假共享
- 对齐关键结构以最大化缓存效率

#### Phase 3: 可选的自旋-然后-停泊等待策略
- 对于 reserve_for/read_for，使用 spin → yield → 陷入操作系统休眠序列
- 在 LiteNotifier 中切割为 WaitStrategy 选择

## Implementation Notes


### Semantic Guarantees Maintained

锁自由优化**必须**保留所有 v3 合约：

1. **Reserve is claim-only**
   - 没有对象在 reserve() 上构造
   - Reservation::emplace_back() 执行构造
   - Reservation::commit() 使对象对消费者可见

2. **Commit publishes prefix only**
   - 部分提交意味着只有 [0, count) 对消费者可见
   - 未提交的元素在 cancel() 或 release() 上销毁

3. **Batch release is only reclamation boundary**
   - 消费者只有在显式调用 batch.release() 时才回收槽

4. **Timeout semantics**
   - 所有 reserve_for/read_for 在超时时返回 false/empty
   - 没有异常，没有阻塞

5. **raw_objects() usage**
   - 调用者可以通过 raw_bytes()/raw_objects() 直接写入存储
   - commit(count) 必须支持这种模式  
   - 不依赖构造跟踪实现提交/取消逻辑

### Lock-free Primitives

对于 SPSC，我们可以使用简化的原子操作：
```cpp
// Producer side (no contention with consumer)
tail.store(new_tail, memory_order_release);
used.fetch_add(addend, memory_order_release);

// Consumer side (no contention with producer)  
head.store(new_head, memory_order_release);
used.fetch_sub(subtrahend, memory_order_release);
```

关键观察：
- 单一生产者不需要 CAS 或比较交换
- 内存顺序可以是 _release（发行人-订户关系）

## Files Modified / Created

- `tests/v3_spsc_lockfree_test.cc`: 新的基线测试（73 测试通过）
- `bench/v3_spsc_optimizer_bench.cpp`: 新的性能基准
- `include/zeroring/queue/v3_spsc_lockfree_impl.h`: V1 lock-free 尝试（WIP, defer）
- `include/zeroring/queue/v3_spsc_lockfree_v2.h`: 简化计数模型（WIP, defer）
- `include/zeroring/queue/v3_spsc_hybrid.h`: 混合方法实现（WIP, defer）
- **生产使用**：`include/zeroring/queue/v3_queue.h` (mutex-based, all tests pass)

## Lessons Learned (Updated)

### V1 Attempt Issues
初步的 lock-free 特化尝试遇到了计数器状态管理的问题...

### V2 Attempt (Simplified Model)
第二尝试采用了更接近 legacy spsc::Mq 的简化计数模型（head/tail only）：

1. **Capacity Rounding**
   - meta_capacity=1 被四舍五入到 2（最小的 2 的幂）
   - 但 options 仍然持有 1，导致 SharedState 初始化时不匹配
   - **解决方案**：在 Create() 中使用实际计算的容量

2. **Read Active Flag**
   - 使用单个布尔标志来控制读活动
   - 但在批量/单元消费之间的相互作用过于简单
   - **关键观察**：需要更精细的活动跟踪或完全不同的模型

3. **Timeout Semantics**
   - reserve_for() 需要在真实超时时返回 false
   - 当队列满时，reserve_for(1ms) 必须等待完整的超时周期
   - **问题**：微调 sleep_for 间隔与精确超时之间的平衡

### V3 Attempt (Hybrid - Atomic Counters + CV)
第三尝试采用了更平衡的混合方法：使用 atomic<uint32_t> 处理 head/tail/claimed/used，但保留 CV 用于等待：

1. **Tail Update Timing**
   - 在 reserve() 中立即更新 tail（允许多个连续 reserve）
   - 但这引入了与 claimed 计数的复杂交互
   - **发现**：claimed - used 会因为 tail 在 reserve 时更新而产生不一致

2. **Claimed/Used Coherence**
   - reserve() 增加 claimed 并更新 tail
   - commit() 从 claimed 移到 used
   - 但 timeout 的检查条件变得微妙：`available = capacity - (claimed + used)`
   - **问题**：此检查与 CV 等待条件之间的竞态条件

3. **No Clear Win Over Mutex**
   - 混合方法避免了在 reserve/pop 上的 mutex 锁争用
   - 但仍需在 commit/release/close 上锁定 CV
   - **结论**：追求 ~20% 收益但引入了大量复杂性和风险

## Next Steps (Recommended Order, Final)

### ✅ RECOMMENDED: Keep Mutex Implementation
基于试验结果，**推荐保留当前的 mutex/CV 实现**：

1. **Why It's Good Enough**
   - 73/73 测试通过，行为完全正确
   - CV 等待在实践中不是真正的瓶颈（SPSC 不争用）
   - 代码简单、可维护、可理解
   - 部署简单，无需对 lock-free 的深入知识

2. **Profiling Data Before Optimization**
   - 运行 `v3_spsc_optimizer_bench.cpp` 验证 mutex 负担
   - 如果 perf 满足要求（大多数情况下会），**停止**
   - 优化未测量的瓶颈是浪费

3. **Conditions for Future Optimization**
   - 仅在基准显示 mutex 时间 > 总时间 20% 时考虑
   - 仅在轮廓显示 CV 等待是真正的争用点时
   - 这种情况在实际 SPSC 中很少见

### ⏸️ DEFER: Further Hybrid Investigation (If Needed)
如果基准清楚显示 mutex 开销，重新访问混合方法：

1. **Key Insight for Next Attempt**
   - 不要在 reserve() 中更新 tail：保留为"提议"计数器
   - 仅在 commit() 时"发布" tail（通过数据竞态屏障）
   - 这避免了 claimed 的交互混乱

2. **Alternative: Per-CPU Batching**
   - 如果 SPSC 竞争显著（多核），考虑批量预留/释放
   - 减少 atomic 操作频率
   - 这比完全 lock-free 更简单

### ✗ NOT RECOMMENDED: MPMC Lock-free Yet
- MPMC 需要 CAS，复杂性指数级增长
- 除非基准表明 MPMC 争用是 CPU 时间的主因
- 等待 hybrid SPSC 成功后重新考虑

## References

- `include/zeroring/queue/spsc_ring.h`: Legacy lock-free 实现
- `docs/v3_api_state_machine.md`: V3 语义契约
- 现有 v3 测试：确保所有都通过（目前 73/73）

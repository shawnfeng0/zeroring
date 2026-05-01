# V3 SPSC Lock-free Optimization Plan

## Current Status (May 1, 2026 - Updated)

V3 API 已实现为**mutex/condition_variable 的正确性实现**：
- ✅ 完整的 API 表面（Reservation/Batch RAII）
- ✅ 对象生命周期管理（lazy construction，explicit destruction）
- ✅ 完整的行为契约测试（73 tests passing）
- ✅ `spsc_fixed` trait 设备支持基于 mutex 的 queue
- ✅ 4 个 SPSC lock-free 基线测试（验证不同场景）
- ✅ 基准基础设施（v3_spsc_optimizer_bench.cpp）
- ✅ v3_spsc_lockfree_v2.h：简化计数模型实现（WIP，defer)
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

## Files Modified

- `tests/v3_spsc_lockfree_test.cc`: 新的基线测试（73 测试通过）
- `bench/v3_spsc_optimizer_bench.cpp`: 新的性能基准
- `include/zeroring/queue/v3_spsc_lockfree_impl.h`: WIP lock-free specialization (currently disabled, needs refinement)
- `include/zeroring/queue/v3_spsc_lockfree_v2.h`: Simplified model attempt（WIP，defer for now）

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

### Next Steps (Recommended Order, Revised)

#### Phase 1A: Understand Read Semantics (Priority)
互斥版本中的 read_claim_active 标志如何与批量/单元消费交互？
- 检查读取声明释放时的精确计时
- 验证超时在全容量情况下的行为
- **提示**：可能需要细粒度的每批活跃跟踪，而不是全局标志

#### Phase 1B: Hybrid Approach (Alternative)
不要尝试完全无锁的 SPSC。改为混合：
- 使用 atomics 对 head/tail 计数（低争用）
- 保留 CV 用于超时等待（简化）
- 这给出了 ~80% 的 lock-free 优势，复杂度降低

#### Phase 2: Profiling (Conditional)
- 运行 v3_spsc_optimizer_bench 对标互斥体 vs 混合体
- 仅在基准显示有意义的改进时继续
- 考虑针对工作负载的具体优化（内存序、缓存对齐）

#### Phase 3: Graduation (Optional)
- 如果单试 SPSC lock-free，将应用于 mpmc_fixed
- MPMC 需要 CAS 和更复杂的同步

## References

- `include/zeroring/queue/spsc_ring.h`: Legacy lock-free 实现
- `docs/v3_api_state_machine.md`: V3 语义契约
- 现有 v3 测试：确保所有都通过（目前 73/73）


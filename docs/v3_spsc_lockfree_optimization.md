# V3 SPSC Lock-free Optimization Plan

## Current Status (May 1, 2026)

V3 API 已实现为**mutex/condition_variable 的正确性实现**：
- ✅ 完整的 API 表面（Reservation/Batch RAII）
- ✅ 对象生命周期管理（lazy construction，explicit destruction）
- ✅ 完整的行为契约测试（73 tests passing）
- ✅ `spsc_fixed` trait 设备支持基于 mutex 的 queue
- ✅ 4 个 SPSC lock-free 基线测试（验证不同场景）
- ✅ 基准基础设施（v3_spsc_optimizer_bench.cpp）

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

## Lessons Learned

### Counter Management Complexity

初步的 lock-free 特化尝试遇到了计数器状态管理的问题：

1. **Claim-vs-Used Tracking**: V3 区分 "claimed"（已预留但未提交）和 "used"（已发布但未排放）
   - 这需要在 reserve 时更新 tail
   - 但这也意味着部分提交可能导致"空槽孔"

2. **Partial Commit Support**: V3 允许 commit(2) 当 reserve(3)，留下最后一个未提交
   - 这需要正确的 claimed/used 簿记
   - 互斥版本通过持有单个锁简化了这一点

3. **raw_objects() Direct Access**: 当调用者绕过 emplace_back() 直接写入时
   - constructed[] 数组无法跟踪
   - commit() 必须不依赖于构造计数

### Next Steps (Recommended Order)

#### 1. Simplify Counter Model
- 不要区分 claimed 和 used
- 改为单一"live"计数器（已发布但未排放）
- 使 reserve（）更新 tail 但 claimed 为 0
- 在 commit（）中递增 used
- 这匹配遗留的 spsc::Mq 模型更接近

#### 2. Ensure Memory Ordering
- 充分 acquire/release 对于生产者写入 → 消费者读取
- 在 MacOS 上测试（可以有更强的内存模型）
- 使用内置原子 fence 进行同步点

#### 3. Profile Against Legacy
- 运行 v3_spsc_optimizer_bench.cpp 与启用的 lock-free
- 比较 push/pop 和批量吞吐量
- 寻找缓存行填充 / NUMA 优化的机会

#### 4. Graduate to MPMC (Optional)
- MPMC 比 SPSC 复杂（多个生产者竞争 tail）
- 需要 CAS 或其他同步原语
- 可以作为后续项目

## References

- `include/zeroring/queue/spsc_ring.h`: Legacy lock-free 实现
- `docs/v3_api_state_machine.md`: V3 语义契约
- 现有 v3 测试：确保所有都通过（目前 73/73）


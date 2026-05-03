# VarSlotMqV2 迁移指南

## 概述

本文档指导如何从 VarSlotMq (V1) 迁移到 VarSlotMqV2 (V2)。主要变更是将两个参数的初始化改为单一 `total_capacity` 参数。

## 关键变更总结

| 方面 | V1 (VarSlotMq) | V2 (VarSlotMqV2) |
|------|---|---|
| **初始化** | `CreateWithLayout(meta_slots, payload_slots)` | `Create(total_capacity)` |
| **内存布局** | 分离的 meta 数组和 payload 数组 | 连续分配，BipBuffer 风格 |
| **分界点** | 无（固定大小） | `meta_last_` 原子变量 |
| **参数数量** | 2 个参数 | 1 个参数 |
| **灵活性** | 需要预知 meta/payload 比例 | 自动平衡，未来可动态调整 |

## 迁移步骤

### 1. 更新头文件

**V1:**
```cpp
#include "zeroring/queue/mpmc_varslot_ring.h"
using VarSlotQueue = zeroring::mpmc::VarSlotMq<uint32_t>;
```

**V2:**
```cpp
#include "zeroring/queue/mpmc_varslot_ring_v2.h"
using VarSlotQueue = zeroring::mpmc::VarSlotMqV2<uint32_t>;
```

### 2. 更新队列创建

**V1 - 需要分别指定 meta 和 payload 大小：**
```cpp
// meta_slots=64, payload_slots=128 → 总共 ~40KB (假设 uint32_t)
auto mq = VarSlotMq<uint32_t>::CreateWithLayout(
    /*meta_slots*/ 64,      // SlotMeta 数组大小
    /*payload_slots*/ 128   // 数据元素数组大小
);
```

**V2 - 单一总容量参数：**
```cpp
// total_capacity=256 → 32个meta + 224个payload (自动分配)
auto mq = VarSlotMqV2<uint32_t>::Create(
    /*total_capacity*/ 256  // 总元素数
);
```

#### 转换公式

将 V1 的 `meta_slots` 和 `payload_slots` 转换为 V2 的 `total_capacity`：

```
V2_total_capacity = V1_meta_slots * sizeof(SlotMeta) / sizeof(T) + V1_payload_slots
```

例子（对于 `uint32_t`，SlotMeta 大小为 16 字节）：
```cpp
// V1: meta_slots=64, payload_slots=128
// SlotMeta: 16 bytes
// uint32_t: 4 bytes
// V1_meta_in_uint32_terms = 64 * 16 / 4 = 256
// V2_total = 256 + 128 = 384

// V2:
auto mq = VarSlotMqV2<uint32_t>::Create(384);
```

### 3. 更新 Producer/Consumer 创建

**V1 和 V2 保持一致：**
```cpp
auto producer = std::make_shared<VarSlotQueue::Producer>(mq);
auto consumer = std::make_shared<VarSlotQueue::Consumer>(mq);
```

### 4. 保持业务代码不变

Producer 和 Consumer 的 API 基本相同：

```cpp
// Reserve - 相同
auto reservation = producer->Reserve(size);
auto reservation = producer->ReserveOrWait(size);
auto reservation = producer->ReserveOrWaitFor(size, timeout);

// Commit - 相同
producer->Commit(reservation, real_size);

// Read - 相同
auto batch = consumer->Read();
auto batch = consumer->ReadOrWait(timeout);

// Release - 相同
consumer->Release(batch);

// Pop/Push - 相同
producer->Push(value);
consumer->Pop(value);
```

## 具体迁移示例

### 示例 1: 日志系统从 V1 到 V2

**V1 版本：**
```cpp
class LoggingSystem {
 public:
  LoggingSystem() {
    // 假设日志系统估计需要 128 个元数据槽和 1024 个有效载荷
    mq_ = VarSlotMq<uint8_t>::CreateWithLayout(
        /*meta_slots*/ 128,
        /*payload_slots*/ 1024
    );
    producer_ = std::make_shared<VarSlotMq<uint8_t>::Producer>(mq_);
    consumer_ = std::make_shared<VarSlotMq<uint8_t>::Consumer>(mq_);
  }
  
 private:
  std::shared_ptr<VarSlotMq<uint8_t>> mq_;
  std::shared_ptr<VarSlotMq<uint8_t>::Producer> producer_;
  std::shared_ptr<VarSlotMq<uint8_t>::Consumer> consumer_;
};
```

**V2 版本：**
```cpp
class LoggingSystem {
 public:
  LoggingSystem() {
    // 转换: meta=128槽 (128*16/1=2048 bytes) + payload=1024 bytes = 3072 bytes
    // 用 uint8_t 表示: 3072 个元素
    mq_ = VarSlotMqV2<uint8_t>::Create(
        /*total_capacity*/ 3072
    );
    producer_ = std::make_shared<VarSlotMqV2<uint8_t>::Producer>(mq_);
    consumer_ = std::make_shared<VarSlotMqV2<uint8_t>::Consumer>(mq_);
  }
  
 private:
  std::shared_ptr<VarSlotMqV2<uint8_t>> mq_;
  std::shared_ptr<VarSlotMqV2<uint8_t>::Producer> producer_;
  std::shared_ptr<VarSlotMqV2<uint8_t>::Consumer> consumer_;
};
```

### 示例 2: 性能基准测试迁移

**V1：**
```cpp
TEST(VarSlotBench, SmallMessages) {
  const auto queue = VarSlotMq<uint8_t>::CreateWithLayout(
      /*meta_slots*/ 64,
      /*payload_slots*/ 512
  );
  // ... 基准测试代码
}
```

**V2：**
```cpp
TEST(VarSlotBench, SmallMessages) {
  // 转换: 64 * 16 / 1 + 512 = 1536 字节 (uint8_t)
  const auto queue = VarSlotMqV2<uint8_t>::Create(
      /*total_capacity*/ 1536
  );
  // ... 基准测试代码保持不变
}
```

## 注意事项

### 1. 元数据槽数调整

V2 当前使用固定的预分配槽数 `kInitialMetaSlots = 64`。

如果需要不同的 meta 槽数：
- **增加**: 提高 `total_capacity` 中相应部分
- **减少**: 降低 `total_capacity`

实际 metadata 槽数由 `ComputeMetaSlots()` 返回，基于 `meta_last_` 边界。

### 2. 性能特性

V2 应该与 V1 有相似或更好的性能特性，因为：
- 相同的核心锁无算法
- 相同的序列号管理
- 相同的 BipBuffer 风格的 wrap-around 处理
- 单一连续分配可能更优化缓存

### 3. 内存对齐

V2 遵循相同的对齐策略：
```cpp
const size_t alignment = std::max(alignof(T), alignof(SlotMeta));
```

### 4. 测试建议

迁移时建议验证：

1. **功能等价性**：相同的输入应产生相同的输出
2. **并发性**：多线程场景的正确性
3. **Wrap-around**：数据包跨越缓冲区边界的情况
4. **性能**：基准测试结果应无明显下降

## 常见问题

### Q1: 如何确定合适的 total_capacity？

**A:** 使用以下公式：
```
total_capacity = (meta_slots * sizeof(SlotMeta)) / sizeof(T) + payload_slots
```

或者从需求反推：
```
payload_slots_available ≈ total_capacity - (kInitialMetaSlots * 16 / sizeof(T))
```

### Q2: V1 和 V2 可以混用吗？

**A:** 不建议。如果需要支持两个版本，使用不同的类型名或命名空间，例如：
```cpp
using LogQueueV1 = zeroring::mpmc::VarSlotMq<uint8_t>;
using LogQueueV2 = zeroring::mpmc::VarSlotMqV2<uint8_t>;
```

### Q3: 如何处理已有系统中大量 V1 代码？

**A:** 建议分阶段迁移：
1. 新的模块优先使用 V2
2. 为 V1 创建一个适配层（wrapper）调用 V2
3. 逐步将现有模块迁移到 V2

### Q4: V2 是否向后兼容 V1？

**A:** 否。这是一个破坏性改变，需要代码更新。但 API 层面变化最小（主要是创建时的参数）。

## 性能预期

基于新设计的分析，V2 应该达到：

- **吞吐量**: 与 V1 相同或更好（单一分配可能减少内存碎片）
- **延迟**: 与 V1 相同（核心路径不变）
- **内存使用**: 与 V1 相同或略更好（动态分配的潜力）

## 后续优化方向

1. **动态 meta 扩展**: 如果遇到 meta 槽不足，自动扩展
2. **自适应分割**: 根据实际使用模式自动调整 meta_last_ 边界
3. **NUMA 感知**: 在多 socket 系统上优化分配

## 更新日志

- **2026-05-02**: 初版，包含完整迁移指南和示例



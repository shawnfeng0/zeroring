# VarSlotMqV2 重新设计方案

## 问题描述

原始 VarSlotMq 的设计不符合预期：
1. 需要同时指定 `meta_slots` 和 `payload_slots` 两个参数
2. 元数据数组大小固定，可能浪费内存或不足
3. 无法动态调整 payload 和 metadata 的比例

## 解决方案：BipBuffer 风格的双端增长

### 核心设计思路

采用类似 SPSC 中 BipBuffer 算法的思想，使用单一的 `total_capacity` 参数：

```
┌─────────────────────────────────────────────────────────┐
│                      Total Buffer                       │
├──────────────────────────┬──────────────────────────────┤
│   Payload Area           │      MetaSlot Area           │
│   (从前往后增长)         │       (从后往前增长)         │
├──────────────────────────┼──────────────────────────────┤
│                          ↑                              │
│          payload_head     meta_last_ 标志               │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

### 关键改进

#### 1. 单一参数化初始化
```cpp
// 旧 API
auto mq = VarSlotMq::CreateWithLayout(meta_slots=64, payload_slots=128);

// 新 API  
auto mq = VarSlotMqV2::Create(total_capacity=128);
```

#### 2. `meta_last_` 作为 BipBuffer 分界点

类似 SPSC 的 `last_` 指针，`meta_last_` 标记 payload 和 metadata 的分界点：

- **初始值**: `meta_last_ = total_capacity_`（所有空间初始为 payload）
- **payload 区域**: `[0, meta_last_)`
- **metadata 区域**: 从 `meta_last_` 往后增长（虽然本版本中预分配固定数量）
- **语义**: 当 wrap-around 时更新，类似 SPSC 的 wrap 行为

#### 3. 内存布局

单一连续分配：
```cpp
// 物理内存布局
arena_:
  [0 ... payload_bytes)        : T[total_capacity_]  // Payload
  [payload_bytes ... end)       : SlotMeta[]          // Metadata (预分配 kInitialMetaSlots)
```

#### 4. 序列号映射

元数据槽索引计算与原始版本保持一致，但基于动态计算的槽数：

```cpp
uint32_t ComputeMetaSlots() const {
  auto last = meta_last_.load(std::memory_order_acquire);
  // BipBuffer 边界逻辑
  if (last >= static_cast<uint32_t>(total_capacity_)) {
    return 0;  // 无可用 meta 槽
  }
  return kInitialMetaSlots;  // 当前版本返回预分配的固定值
}

size_t meta_slot_idx(uint32_t sequence) const {
  uint32_t meta_slots = ComputeMetaSlots();
  if (meta_slots == 0) return 0;
  const size_t raw = static_cast<size_t>(sequence) % meta_slots;
  return (meta_slots - 1) - raw;  // 从后往前索引
}

uint32_t meta_turn(uint32_t sequence) const {
  uint32_t meta_slots = ComputeMetaSlots();
  if (meta_slots == 0) return 0;
  return sequence / meta_slots;  // 完整周期计数
}
```

### 与 BipBuffer 的关联

SPSC BipBuffer 中的 `last_` 用途：
- 标记 wrap-around 时的分界点
- 防止两个缓冲区块重叠

VarSlotMqV2 中的 `meta_last_` 用途：
- 标记 payload 和 metadata 的分界点
- 在未来可扩展为动态增长 metadata 区域
- 保留与 SPSC 一致的语义

## API 变化

### 创建队列

```cpp
// 原始 API
auto mq = VarSlotMq::CreateWithLayout(
  /*meta_slots*/ 64, 
  /*payload_slots*/ 128
);

// 新 API
auto mq = VarSlotMqV2::Create(
  /*total_capacity*/ 128  // 自动分配 64 个 meta 槽，~ 64 个 payload 元素
);
```

### 使用方式保持兼容

Producer / Consumer 的 API 基本不变：
```cpp
auto producer = std::make_shared<VarSlotMqV2::Producer>(mq);
auto consumer = std::make_shared<VarSlotMqV2::Consumer>(mq);

auto reservation = producer.Reserve(size);
if (reservation) {
  // ... 使用数据
  producer.Commit(reservation, real_size);
}
```

## 实现细节

### 内存分配策略

- **初始分配**: 一次性分配 `total_capacity * sizeof(T) + kInitialMetaSlots * sizeof(SlotMeta)`
- **对齐**: 遵循 `std::max(alignof(T), alignof(SlotMeta))`
- **预分配**: `kInitialMetaSlots = 64`（可调）

### 容量配置

- 总容量需为 2 的幂次（通过 `CheckedRoundUpPowOfTwo`）
- Max capacity: `2^31` 元素（同原版本）

### Notify 机制

- `LiteNotifier` 用于 producer/consumer 间的唤醒
- 行为与原版本一致

## 优势

1. **简化 API**: 单一参数代替两个参数
2. **灵活内存**: 预为未来的动态 metadata 增长做准备
3. **一致性**: 与 SPSC BipBuffer 思想对齐
4. **后向兼容性**: 核心算法逻辑不变，只改变参数化方式

## 后续扩展方向

1. **动态 metadata 增长**: 实现真正的 meta_slots 动态扩展，而非固定预分配
2. **内存使用优化**: 根据实际使用情况调整 meta_last_ 边界
3. **性能微调**: Profile 并优化 cache line 对齐和访问模式

## 测试建议

- 验证单参数初始化
- 确保 metadata 轮转逻辑正确
- 对比性能（应无明显差异）
- 验证 wrap-around 行为
- 多线程并发压力测试



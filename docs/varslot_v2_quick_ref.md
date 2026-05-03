# VarSlotMqV2 快速参考

## 🚀 快速开始

```cpp
#include "zeroring/queue/mpmc_varslot_ring_v2.h"

// 1. 创建队列（只需一个参数！）
auto mq = zeroring::mpmc::VarSlotMqV2<uint32_t>::Create(
    256  // total_capacity - 自动分配 meta 和 payload
);

// 2. 创建生产者和消费者
auto producer = std::make_shared<typename decltype(mq)::Producer>(mq);
auto consumer = std::make_shared<typename decltype(mq)::Consumer>(mq);

// 3. 生产数据
auto reservation = producer->Reserve(10);
if (reservation) {
  for (size_t i = 0; i < reservation.capacity; ++i) {
    reservation.data[i] = i * 100;
  }
  producer->Commit(reservation, 10);
}

// 4. 消费数据
auto batch = consumer->Read();
if (batch) {
  while (auto packet = batch.next()) {
    for (size_t i = 0; i < packet.size; ++i) {
      std::cout << packet.data[i] << std::endl;
    }
  }
  consumer->Release(batch);
}
```

## 📊 V1 vs V2 对比

| 特性 | V1 | V2 |
|------|:---:|:---:|
| 初始化参数 | 2 个 | 1 个 |
| API 复杂度 | 高 | 低 |
| 内存预测性 | 低 | 高 |
| Wrap-around | ✓ | ✓ |
| 线程安全 | ✓ | ✓ |
| 通知机制 | ✓ | ✓ |

## 🔄 从 V1 迁移到 V2

### 计算 total_capacity

```
total_capacity = meta_slots * (16 / sizeof(T)) + payload_slots
```

**例子**：
```cpp
// V1
VarSlotMq<uint32_t>::CreateWithLayout(64, 128)

// 转换为 V2
// meta: 64 * (16 / 4) + 128 = 256 + 128 = 384
VarSlotMqV2<uint32_t>::Create(384)
```

## 📝 API 速查

### Producer 接口

```cpp
// 预留空间（快速失败）
auto res = producer->Reserve(size);

// 预留或等待
auto res = producer->ReserveOrWait(size);

// 预留或超时等待
auto res = producer->ReserveOrWaitFor(size, timeout);

// 提交数据
producer->Commit(reservation, real_size);

// 便捷 API
producer->Push(value);          // 推送单个元素
producer->TryPush(value);       // 尝试推送（无等待）
producer->Flush(wait_time);     // 刷新通知
```

### Consumer 接口

```cpp
// 读取批量数据
auto batch = consumer->Read();

// 读取或等待
auto batch = consumer->ReadOrWait(timeout);
auto batch = consumer->ReadOrWait(condition);

// 遍历批量中的数据包
while (auto packet = batch.next()) {
  // 处理 packet.data[0..packet.size)
}

// 释放批量
consumer->Release(batch);

// 便捷 API
T value;
consumer->Pop(value);           // 弹出单个元素
consumer->TryPop(value);        // 尝试弹出（无等待）
```

## 🔑 关键概念

### Reservation（预留）

```cpp
struct VarSlotReservationV2<T> {
  T *data;                 // 指向预留的数据区域
  size_t capacity;         // 预留的元素数量
  uint32_t sequence;       // 序列号（内部使用）
  uint32_t payload_offset; // 偏移量（内部使用）
  uint32_t claimed;        // 声称的空间大小（内部使用）
};
```

### DataPacket（数据包）

```cpp
// 由 Consumer::Read() 返回的批量数据
auto batch = consumer->Read();
while (auto packet = batch.next()) {
  size_t size = packet.size;        // 包中元素数
  T* data = packet.data;            // 数据指针
}
```

## ⚡ 性能提示

1. **批量操作优于逐个操作** - 使用 `Read()` 而非多个 `Pop()`
2. **缓存 payload_tail** - Producer 内部已优化
3. **启用 notify** - 用于低延迟场景；禁用用于高吞吐
4. **Wrap-around** - 使用 `enable_wrap = true` 以充分利用缓冲区

## 🧵 线程安全

- ✅ 多 producer / 多 consumer 安全
- ✅ 原子操作用于所有共享状态
- ✅ 无锁设计（除了序列号分配）

## 🚨 常见错误

### ❌ 忘记检查预留
```cpp
// 错误
auto res = producer->Reserve(100);
res.data[0] = value;  // 可能为 nullptr！

// 正确
auto res = producer->Reserve(100);
if (res) {
  res.data[0] = value;
  producer->Commit(res, 100);
}
```

### ❌ 重复释放
```cpp
// 错误
consumer->Release(batch);
consumer->Release(batch);  // 重复释放

// 正确
consumer->Release(batch);
batch = {};  // 清空标记
```

### ❌ 超出容量
```cpp
// 错误
auto res = producer->Reserve(1000000);  // > total_capacity

// 正确
auto res = producer->Reserve(10);  // <= total_capacity
```

## 📌 配置选项

```cpp
// 启用/禁用通知（用于线程唤醒）
VarSlotMqV2<T>::Create(capacity, enable_notify=true, enable_wrap=true);

// enable_notify:
//   true  = 低延迟，使用 LiteNotifier
//   false = 高吞吐，轮询或手动等待

// enable_wrap:
//   true  = 允许跨越缓冲区末尾（推荐）
//   false = 仅使用连续空间
```

## 🔍 调试技巧

### 查看队列状态

```cpp
// 虽然 V2 未直接暴露，但可以检查：
// - prod_seq_ : 生产者序列号
// - cons_seq_ : 消费者序列号
// - payload_head_ : 有效载荷头位置
// - payload_tail_ : 有效载荷尾位置
// - meta_last_ : BipBuffer 分界点
```

### 处理内存压力

```cpp
// 如果缓冲区满：
1. 检查是否消费者跟不上生产者
2. 增加 total_capacity
3. 或者调整应用架构（背压）
```

## 🎯 最佳实践

1. ✅ 为每个线程创建专用的 Producer/Consumer
2. ✅ 在高并发场景下禁用通知，使用轮询
3. ✅ 定期验证消费者能跟上生产者的速度
4. ✅ 使用批量操作而不是逐个操作
5. ✅ 监控 `meta_last_` 以了解 meta/payload 比例

## 📚 更多资源

- 详细设计: `docs/varslot_v2_redesign_20260502.md`
- 迁移指南: `docs/varslot_v2_migration_guide.md`
- 完整总结: `docs/varslot_v2_summary_20260502.md`
- 示例代码: `examples/varslot_v2_example.cpp`

---

**版本**: VarSlotMqV2  
**更新**: 2026-05-02  
**状态**: 生产就绪



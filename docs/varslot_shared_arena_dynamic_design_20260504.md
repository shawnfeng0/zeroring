# VarSlotMq 共享 Arena 动态容量设计分析

**日期**: 2026-05-04  
**主题**: 让 `payload` 与 `metadata` 共用同一块总内存预算，避免动态写入场景中一边先满、一边空闲造成浪费。

## 1. 背景与目标

现有 `VarSlotMq` V2 已经把 V1 的两个独立参数简化为单个 `total_capacity`，并把对象内存压缩为单次连续分配。但当前实现仍然会在构造时把容量静态切分为：

```text
payload_capacity = X
meta_capacity    = Y
```

即使 `X` 和 `Y` 是自动推导出来的，它们仍然是两个固定池。动态写入时，如果消息大小分布偏离推导假设，就会出现：

```text
metadata 满了，但 payload 还有大量空白
或
payload 满了，但 metadata 还有大量空白
```

本次设计目标是把 `VarSlotMq` 从“固定 payload 区 + 固定 meta 区”升级为：

```text
总 Arena 预算驱动的 variable-size bounded queue
```

队列满的定义应该是：

```text
总预算不足以容纳下一条消息的 metadata + payload
```

而不是某个静态子区域先耗尽。

## 2. 当前实现的问题

当前实现中的核心问题是 `ComputeCapacities()` 仍然在构造阶段静态推导两个区域：

```cpp
payload_capacity_(ComputeCapacities(total_capacity).payload),
meta_capacity_(ComputeCapacities(total_capacity).meta),
```

这意味着 `total_capacity` 实际上更像是“payload 预算”，然后实现再额外推导 metadata 预算。以 `T = uint8_t` 为例，如果假设平均消息为 32 bytes：

```text
payload_capacity = 65536 bytes
meta_capacity    = 65536 / 32 descriptors
meta_bytes       = 2048 * 16 = 32768 bytes
actual allocation ≈ 98304 bytes
```

这不是真正的“65536 bytes 由 payload 和 metadata 共享”，而是静态追加了 metadata 区域。

### 小消息浪费案例

```text
total payload capacity = 65536 bytes
metadata capacity      = 2048 descriptors
message size           = 1 byte
```

写入约 2048 条 1-byte 消息后：

```text
metadata 已耗尽
payload 只用了约 2048 bytes
剩余 payload 约 63488 bytes 无法利用
```

### 大消息浪费案例

如果为了小消息预留大量 metadata，那么大消息 workload 又会反过来使 payload 先满，而 metadata 留下大量空槽。

结论：只要 `payload_capacity` 与 `meta_capacity` 是固定比例切分，就无法根治动态消息大小导致的容量浪费。

## 3. 需要区分的两个“动态”概念

### 3.1 可以动态变化：物理边界

目标中的物理布局可以是：

```text
arena begin                                                arena end
│                                                              │
▼                                                              ▼
┌──────────────────────┬────────────────┬─────────────────────┐
│ payload grows upward │    free gap    │ metadata grows down  │
└──────────────────────┴────────────────┴─────────────────────┘
                       ↑                ↑
                 payload frontier   metadata frontier
```

`payload` 和 `metadata` 可以从两端向中间增长，直到 free gap 被消耗。

### 3.2 不应随意动态变化：sequence 到 metadata slot 的映射

当前无锁 MPMC 逻辑依赖稳定映射：

```cpp
slot = sequence % meta_capacity;
turn = sequence / meta_capacity;
```

如果 `meta_capacity` 在存在 in-flight 消息时变化，同一个 `sequence` 会映射到不同 slot/turn，消费者可能读错槽或等待永远不会出现的 turn。

因此，动态共享 Arena 的正确方向不是简单地让 `meta_capacity_` 随着 `meta_last_` 变化，而是要保证：

1. sequence 映射在消息生命周期内稳定；或者
2. 不再用 `sequence % dynamic_capacity` 作为 metadata 寻址方式。

## 4. 可落地方案

## 4.1 方案 A：双端增长 + 稳定 metadata 寻址

保持用户最初设想的物理形态：

```text
payload 从前往后增长
metadata 从后往前增长
两者共享一个 free gap
```

但需要满足以下约束。

### 约束 A1：metadata slot 映射不能依赖当前 active metadata 数量

不能使用：

```cpp
sequence % active_meta_slots
```

可选办法：

- 固定一个最大 descriptor ring，只动态激活 backing memory；
- 或者只在队列完全 empty/quiescent 时切换 metadata epoch/capacity；
- 或者 producer 分配 descriptor 后把 descriptor index 作为消息的一部分发布给 consumer。

### 约束 A2：metadata 扩展不能覆盖活跃 payload

metadata frontier 向低地址移动时必须检查目标范围是否仍被活跃 payload 占用。如果会覆盖活跃 payload，则这次 reserve 应返回“满”。这时的满才是真正的总 Arena 满。

### 约束 A3：payload wrap 必须避开 metadata 区

payload reserve 不能继续简单使用固定 `payload_capacity_`。当写指针接近 metadata frontier 时：

- 如果剩余连续空间足够，正常写；
- 如果不足且允许 wrap，则填充尾部 padding，回到 0；
- 如果 wrap 后仍会碰到活跃 payload 或 metadata，则返回满。

### 约束 A4：对象生命周期必须重新处理

如果同一块 raw memory 未来可能在不同时间作为 `T` 或 `SlotMeta` 使用，就不能在构造函数里提前构造整段 `T[]`。

必须改为：

- raw byte arena；
- payload 按需 placement-new / destroy；
- metadata 按需 placement-new / destroy；
- 对 `uint8_t`、`std::byte` 等 trivial 类型走低成本快路径。

### 优缺点

优点：

- 最贴近“payload 从前往后，meta 从后往前”的原始设计；
- 可以维持较好的空间分离；
- 满时更接近总预算耗尽。

缺点：

- MPMC 下实现复杂；
- 需要稳定 descriptor 映射或 epoch 切换；
- 需要处理 payload wrap 与 metadata frontier 的碰撞；
- 对复杂 `T` 的对象生命周期成本更高。

## 4.2 方案 B：统一 Record Ring

将每条消息表示为：

```text
[RecordHeader][payload bytes]
```

其中 `RecordHeader` 承担当前 `SlotMeta` 的职责：

```cpp
struct RecordHeader {
  std::atomic<uint32_t> turn;
  uint32_t size;
  uint32_t claimed;
  uint32_t flags;
};
```

布局变为：

```text
arena begin                                             arena end
│                                                           │
▼                                                           ▼
┌───────────────┬───────────────┬───────────────┬──────────┐
│ header+data   │ header+data   │ header+data   │ free/wrap│
└───────────────┴───────────────┴───────────────┴──────────┘
```

每条消息实际消耗：

```text
sizeof(RecordHeader) + payload_size + alignment/padding
```

因此小消息自然多消耗 metadata 比例，大消息自然多消耗 payload 比例，满时就是总 Arena 无法容纳下一条完整 record。

### 优点

- 真正单 Arena；
- 没有静态 meta/payload 比例；
- 不需要动态修改 `meta_capacity`；
- 小消息、大消息、混合消息都按真实消耗计费；
- 满时自然表示总预算耗尽。

### 缺点

- 物理形态不再是“双端增长”；
- header 与 payload 混排，缓存行为需要重新 benchmark；
- 需要重写 reserve/commit/read/release 状态机；
- MPMC wrap padding 和发布顺序必须严格测试。

## 4.3 方案 C：页级动态共享

把 Arena 切为固定 page，例如 4KB：

```text
page 0: payload
page 1: payload
page 2: metadata
page 3: free
...
```

运行时根据 workload 将 free page 分配为 payload page 或 metadata page。

### 优点

- 比 byte-level 双端边界更容易保证安全；
- 可以限制碎片到 page 内；
- 更容易做统计与扩展。

### 缺点

- 引入 page allocator；
- 延迟和实现复杂度增加；
- 仍然存在页内碎片；
- 对极致低延迟场景可能不如固定布局。

## 5. 推荐方向

当前推荐先探索 **方案 B：统一 Record Ring**。

理由：

1. 它最直接满足“metadata 与 payload 同时占满总预算”的目标；
2. 避免动态改变 `sequence % capacity` 的安全问题；
3. 实现复杂度低于真正的 MPMC 双端动态边界；
4. 满的语义最清晰：没有空间容纳下一条 `header + payload`。

如果必须保留“双端增长”的物理形态，则应该在第二阶段探索方案 A，并明确接受更高的状态机复杂度。

## 6. 实验验收标准

后续实现无论采用哪个方案，都必须补充以下测试。

### 6.1 小消息容量利用率

```text
capacity = 64KB
message_size = 1 byte
持续 reserve/commit 到失败
要求失败时总 Arena 利用率接近 metadata + payload 的真实消耗，而不是 payload 大量空闲
```

### 6.2 大消息容量利用率

```text
capacity = 64KB
message_size = 4KB
持续写入到失败
要求不会因为 metadata 静态预留过多导致 payload 提前失败
```

### 6.3 混合消息容量利用率

```text
message_size ∈ {1, 64, 512, 4096}
随机写入
验证容量消耗与 sum(header + payload + padding) 接近
```

### 6.4 wrap-around 正确性

```text
写到尾部
触发 padding
wrap 到 0
继续写/读
验证数据顺序与大小正确
```

### 6.5 MPMC 竞争正确性

```text
4P/4C、8P/8C、16P/16C
随机 payload size
验证无丢失、无重复、无越界、无死锁
```

### 6.6 Sanitizer

至少运行：

```bash
timeout 30 ./build_tsan/tests/zeroring_tests
```

并确保没有 data race 报告。

## 7. 当前实现与文档的一致性说明

截至本设计文档创建时，当前 `VarSlotMq` 仍是静态推导 `payload_capacity_` 和 `meta_capacity_` 的实现。之前的内存优化改善了固定比例，但并未彻底完成共享 Arena 目标。

后续实验应优先验证：

```text
总预算是否按 header + payload 的真实消耗耗尽
```

而不是继续调优固定 `metadata : payload` 比例。


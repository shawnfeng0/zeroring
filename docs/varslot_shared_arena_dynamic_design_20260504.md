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

### 当前实现进度（2026-05-04 夜）

工作区里的 `VarSlotMq` 已经**放弃方案 B**，并切到方案 A 的第一阶段实现：

- 元数据重新回到 **独立 `SlotMeta` descriptor**，不再把 header 混排进 payload 字节区；
- arena 仍然是**单一总预算**，payload 使用前部，metadata 使用尾部；
- 当前阶段采用 **empty epoch retune**：仅在队列完全 empty 时，根据下一轮首个 reserve 大小重算 `meta_capacity_ / payload_capacity_` 边界；
- `SlotMeta` 当前为 **24 bytes/descriptor**：`turn + payload_offset + claim_offset + claim_limit + size + claimed(released bit)`；release 状态放在 `claimed` 高位，避免 `payload_offset == 0` 与 released flag 复用同一个字段。
- payload 继续按需 placement-new / destroy，避免把 metadata 字节解释为 payload 头；
- 已通过定向测试验证：基础 API、partial commit、对象生命周期、MPMC smoke、以及 empty-epoch 下的小消息/大消息重新调优路径均可工作；
- 已新增 A 方案防回退护栏：payload 脏字节不能伪造发布、非 empty epoch 不能移动 metadata frontier、empty epoch 可在大/小消息 workload 间多轮 retune；
- 已钉住 phase-1 边界语义：不可能容纳的请求会被 `ReserveOrWait*` 立即拒绝，未提交的前序 descriptor 会保持 FIFO 可见性阻塞，partial commit 释放时回收完整 claimed payload span；
- 已验证 release 会唤醒被容量阻塞的 producer，且多轮 empty-epoch retune 后 FIFO 顺序仍从干净 descriptor epoch 重新开始；
- 已补充 A phase-2 前置护栏：wrap 时尾部 gap 作为 claimed span 随消息一起回收，非 empty epoch 内 descriptor pressure 不会在线扩展 metadata frontier，失败的 empty-epoch retune 不会破坏后续较小请求；
- `SlotMeta` 位于 raw arena 尾部，当前实现已显式 placement-new / destroy metadata 对象，避免后续 frontier retune 时依赖 atomic 对象的隐式生命周期；
- 已继续补充 A phase-2 前置护栏：claimed-but-unreleased batch 不算 empty epoch，非平凡对象跨多轮 retune 生命周期保持平衡，`ReadOrWait` 不能跳过尚未 commit 的 FIFO 前序 descriptor；
- 已明确当前 phase 1 边界：非 empty epoch 内即使 payload 高地址空间看似空闲，也**不会**在线移动 metadata frontier；只有完全 released 后的 empty epoch 才允许 retune。

### Phase 2 决策点：是否在线扩展 metadata frontier

下一步如果要从 phase 1 的 `empty-epoch retune` 进入真正的“非空 epoch 内动态共享”，必须先选定协议。原因是：

1. 当前 descriptor 寻址为 `sequence % meta_capacity_`；
2. 如果在非空 epoch 内直接改变 `meta_capacity_`，活跃 descriptor 的物理地址会改变，consumer/release 可能读错 metadata；
3. 如果在线缩小 payload frontier，`payload_head_ % payload_capacity_bytes_` 的物理解释也可能改变，wrap 语义会被破坏；
4. 因此 phase 2 不能只是“把边界往前挪”，必须同时解决 metadata 稳定寻址和 payload logical-to-physical 映射稳定性。

可选路线：

#### 路线 2A：固定虚拟 descriptor ring + 动态构造 backing slots

- 初始化时确定 `max_meta_capacity_`，所有 turn/index 都使用这个固定容量；
- metadata frontier 只控制哪些物理 `SlotMeta` 已 placement-new / active；
- 在线扩展时只新增更低地址的 metadata slots，不改变既有 descriptor 的 index/turn；
- 仍需定义 payload frontier 缩小时的安全条件，例如仅当当前 payload logical window 不跨越新 frontier，且 active payload offsets 全部低于新 frontier。

优点：descriptor 映射稳定，最接近真正在线扩展。
代价：需要引入 `max_meta_capacity_ / active_meta_capacity_` 双层状态，以及 payload frontier 缩小的额外不变量。

#### 路线 2B：mini-epoch / quiescent frontier switch

- 非空 epoch 内不移动现有 frontier；
- 当 producer 发现 descriptor pressure 时，标记“下一个 mini-epoch 需要更多 metadata”；
- 等 `prod_seq_ == cons_seq_ == release_seq_` 或满足更弱的 quiescent 条件后再切 frontier；
- 本质是比 phase 1 更自动的 retune，但仍不在活跃 descriptor/payload 上在线迁移。

优点：正确性最接近当前实现，风险低。
代价：不能解决单个长活跃 epoch 内 metadata 不足的问题，只能在边界自动切换。

#### 路线 2C：保持 phase 1，承认 empty-epoch retune 是设计边界

- 当前实现已经满足稳定 metadata、单 arena 总预算、按 workload epoch 自适应；
- 不再追求非空 epoch 内在线移动 frontier；
- 后续重点转向性能、benchmark 和 API 文档。

优点：最稳，当前测试已覆盖较完整。
代价：某个 epoch 内 workload 形态突变时，可能等到 drain empty 后才能重新分配 meta/payload 比例。

当前代码和测试保持在 **路线 2C / phase 1 完整实现** 的状态。继续实现 phase 2 前，需要先决定采用 2A、2B，还是接受 2C 作为最终边界。

### 2A 当前推进状态（2026-05-04 夜）

已开始推进路线 2A，并完成第一块可运行切片：

- 代码中已经拆出 `virtual_meta_capacity_` 与 `active_meta_capacity_`；
- descriptor 的 `index / turn` 计算改为使用 `virtual_meta_capacity_`；
- producer admission 仍使用 `active_meta_capacity_`；
- empty epoch retune 后二者先以相同值启动，保持 phase 1 兼容；
- 在非 empty epoch 内，如果 producer 遇到 descriptor pressure，且要偷出的 payload frontier 区间不覆盖任何 active payload span，则可以在线 placement-new 更多 tail-side `SlotMeta` backing slots，并增加 `active_meta_capacity_`；
- 如果新的 metadata frontier 会覆盖 active payload span，则 reserve 失败，等待 release 或下一 empty epoch retune。
- 每条 descriptor 记录 payload claim 的物理起点与 claim 当时的 payload frontier，因此 wrapped record 的高地址 tail gap 也会被视为 active claimed span，不能被 online metadata grow 覆盖。
- producer / consumer 热路径不再依赖 `reserve_mutex_ / metadata_mutex_ / release_mutex_` 或 `CpuRelax` 自旋退避；普通 `Reserve()/Read()/Release()` 以单次 CAS 尝试推进，失败快速返回给上层重试/等待策略。
- empty-epoch retune 与 online metadata grow 使用原子 topology epoch + in-flight operation 计数做低频协调；在引入 `release_cleanup_seq_` 后，`Release()` 继续受 topology `OperationGuard` 约束，但额外的 release in-flight 计数已收掉，topology admission 仅依赖 operation gate 与 cleanup frontier。
- 对 topology/release handshake 做过 acquire/release / acq_rel 局部降级评估，但 Relacy 能构造 producer claim window 与 release admission 被 topology 漏看的反例；当前实现因此保留 `seq_cst` 顺序作为正确性边界。
- 非绑定的 fast-path 过滤（例如 `EmptyEpoch()` 对 empty state 的预检查）仍可使用 acquire 读取；真正决定 topology admission 的握手仍集中在 `TryBeginTopologyChange()` 与 `Release()` 的 guard 上。
- `release_cleanup_seq_` 的 Phase A/Phase B 收敛已实现：`AdvanceRelease()` 在 metadata/payload cleanup 可见后推进 cleanup frontier，`EmptyEpoch()` 与 active payload overlap 扫描已切换到 cleanup frontier；同时 `release_operations_inflight_` / `ReleaseOperationGuard` 已移除，topology gate 只保留 `OperationGuard` 这一层。
- notifier wait predicate 必须保持 side-effect-free：不能在 `LiteNotifier::wait_for()` predicate 内调用 `Reserve()/Read()/ReadOne()`，因为这些函数会 claim descriptor；之前的 MPMC liveness 卡死就是 predicate 内 `Read()` 成功 claim 后被外层循环覆盖，导致 packet 永远不 release。
- payload admission 会先做 side-effect-free preflight，再 claim descriptor；普通容量失败不发布 tombstone，只有极少数 descriptor 已 claim 后的 payload-head CAS 竞争失败才发布 empty descriptor 以保持 FIFO 可推进。

当前已通过测试覆盖：

- descriptor pressure 下安全在线扩 metadata；
- 在线扩 metadata 后，旧 descriptor 的 turn/index 映射保持可读；
- frontier 会覆盖 active payload 时必须拒绝；
- frontier 会覆盖 wrapped claim 的 tail gap 时必须拒绝；
- no-wrap tail fragment 导致的 reserve 拒绝不能留下不可见 descriptor 阻塞 FIFO；
- MPMC notify smoke 在无锁/无自旋路径下不会因为 wait predicate 泄漏 descriptor ownership 而卡住；
- wrap tail gap、partial commit、claimed-but-unreleased batch、非平凡对象生命周期等 phase 1 护栏继续成立。

继续做真正在线扩展时，会遇到一个新的必要子决策：**payload logical-to-physical 映射是否重写**。

原因：如果 active metadata frontier 在线向低地址移动，就等价于缩小 payload 可用物理上界。当前 payload ring 使用：

```text
physical_offset = payload_logical_offset % payload_capacity_bytes_
```

因此非 empty epoch 内直接改变 `payload_capacity_bytes_` 会改变已有 logical offset 的物理解释。要安全实现 2A，下一步必须二选一：

1. **重写 payload allocator / logical mapping**：让每个 payload span 的物理 offset 在分配后完全独立于后续 frontier 变化；
2. **限制在线 metadata grow 条件**：只在当前 payload logical window 可安全归一化、且不会改变任何 active span 物理解释时移动 frontier。

当前代码已选择第 2 种策略的保守版本：**受限在线 metadata grow**。

- 不重写 payload logical mapping；
- 每次 grow 前扫描 active descriptors，确认 `[new_payload_frontier, old_payload_frontier)` 不与 active payload span 相交；
- grow 只影响后续 payload allocation，已分配 span 的物理 `payload_offset` 不变；
- 如果无法证明安全，则拒绝本次 reserve。

这不是最激进的“任意时刻迁移 frontier”，但已经实现了真正的非 empty epoch 内 metadata backing slot 在线激活，并且保持 active payload 不被覆盖。

当前阶段更适合定义为：

```text
stable-metadata shared-arena (phase 1)
```

它解决了方案 B 中最关键的正确性疑虑：消费者不再需要从可能含有旧 payload 脏数据的位置直接解释 `RecordHeader`。

当前仍有明确边界：

1. metadata / payload 边界**只在 empty epoch** 重调；
2. 同一非空 epoch 内，不尝试动态改变 metadata 槽数；
3. 后续若要进一步逼近“真正动态双端增长”，仍需在 A1/A2/A3 约束下继续演进状态机。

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

当前推荐方向改为：**方案 A：双端增长 + 稳定 metadata 寻址**。

理由：

1. 它避免了方案 B 中 `header` 落入旧 payload 脏字节区时的协议风险；
2. 消费者始终从稳定 descriptor 读取发布状态，而不是直接解释 payload 区；
3. 方案 A 第一阶段（empty epoch retune）已经能在不引入额外 publish cursor 的前提下给出更稳的正确性边界；
4. 后续即使继续增强动态共享，也更容易围绕 descriptor / payload 分离的模型演进。

方案 B 可以保留为一次有价值的实验记录，但不再作为主线实现方向。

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

截至 2026-05-05，当前 `VarSlotMq` 已落地方案 A 主线：

- 单次 raw arena 分配，`payload` 从低地址增长，metadata 从高地址向低地址激活；
- `total_capacity` 作为共享总预算，descriptor 与 payload 共同消耗该预算；
- `virtual_meta_capacity_` 保持 sequence 到 metadata slot 的稳定映射；
- `active_meta_capacity_` 与 `payload_capacity_bytes_` 在安全边界内动态调整；
- empty epoch retune 用于根据下一次 request 重新选择 metadata/payload 比例；
- topology change 通过 producer/consumer/read/release operation guard 与 release in-flight guard 避免和 metadata 重构并发；`Release()` 在 odd epoch 会短暂让出并重试，而不是静默越过 topology gate。

已补充并通过的关键验收包括：

- 小消息按 `metadata + payload` 总预算耗尽，而不是固定 metadata 池提前耗尽；
- 大消息 retune 后释放更多 payload 空间；
- mixed payload wrap-around 正确性；
- 2P/2C、4P/4C exactly-once 压力测试，检查无丢失、无重复、无伪造；
- mixed payload exactly-once 压力测试，检查 payload size 与内容完整性；
- TSAN 全量 CTest、20x focused fresh-process TSAN，以及包含 topology/release gate 的 strict Relacy model 验证。

后续若继续增强，重点应从“固定 `metadata : payload` 比例调优”转为：更高 fanout / 更大随机 payload / 更长时间的 soak 测试；若还想继续降低同步成本，需要先引入不同于当前双门闩的 handshake（例如显式 release cleanup frontier），否则 topology/release gate 仍应保持 `seq_cst`。相关预研见：`docs/release_cleanup_frontier_preresearch_20260505.md`。


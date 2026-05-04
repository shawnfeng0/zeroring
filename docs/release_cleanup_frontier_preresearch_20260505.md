# VarSlot `release_cleanup_frontier` 预研（2026-05-05）

## 目标

评估是否引入显式的 cleanup 完成前沿（例如 `release_cleanup_seq_`），把“逻辑上已 release”和“metadata / payload reclaim 已 cleanup 完成”拆开，从而降低当前 topology / release 双门闩协议的复杂度。

当前结论：**值得继续，但建议先作为结构性改造方向，而不是直接替换现有实现。**

补充状态（2026-05-05 晚些时候）：最小 Phase A 已落地——实现中已新增 `release_cleanup_seq_`，并将 `EmptyEpoch()` / active payload overlap 的物理安全判定迁到 cleanup frontier；但现有 topology / release guard 仍完整保留，guard 精简尚未开始。

---

## 当前实现的关键事实

当前 `VarSlotMq` 中：

- `release_seq_` 会在 `AdvanceRelease()` 中先 CAS 推进；
- 推进后才做：
  - `payload_tail_` 回收
  - `meta.payload_offset / claim_offset / claim_limit / claimed / turn` 清理
- 为了避免 `RetuneForEmptyEpoch()` / online metadata grow 与 release cleanup 并发，现状依赖：
  - `OperationGuard`
  - `ReleaseOperationGuard`
  - `topology_epoch_`
  - `operations_inflight_`
  - `release_operations_inflight_`

这套协议已通过 TSAN / Relacy 验证，但 topology/release admission handshake 经 Relacy 评估后仍需要 `seq_cst`。

---

## 为什么需要 cleanup frontier

当前最大的语义耦合点是：

- `release_seq_` 表示“逻辑上可视为已 release”；
- 但它**不等于**“对应 metadata/payload reclaim 已经 cleanup 完成”。

因此 empty epoch / topology retune / active payload overlap 等逻辑，不能只看 `release_seq_`。

这也是当前必须额外维护 `release_operations_inflight_` 并在 topology change 前后做全序 gate 的根因之一。

---

## 提议：拆出 `release_cleanup_seq_`

新增一个单调前沿：

- `release_seq_`
  - 逻辑 release frontier
  - 表示 FIFO 上已经 release 到哪，允许 `Size()` 等逻辑视图快速前进
- `release_cleanup_seq_`
  - cleanup frontier
  - 只有在以下动作都完成后才推进：
    - `payload_tail_` 已回收相应 claimed bytes
    - metadata slot 已 reset / `turn` 已回到 free

### 关键不变量

应满足：

```text
release_cleanup_seq_ <= release_seq_ <= cons_seq_ <= prod_seq_
```

以及：

```text
payload_tail_ / metadata free-turn 只对应到 release_cleanup_seq_
```

---

## 预期受益

### 1. empty epoch 判定更语义化

当前：

```text
prod_seq == release_seq && cons_seq == release_seq && no cleanup inflight
```

未来可改为：

```text
prod_seq == release_cleanup_seq && cons_seq == release_cleanup_seq
```

也就是说，empty epoch 不再靠“当前没人正在 cleanup”这种动态条件推断，而是靠 cleanup 完成前沿直接表达。

### 2. active payload overlap 扫描边界更正确

当前 `ActivePayloadOverlaps()` 是从 `release_seq_` 开始扫；
如果未来彻底依赖 cleanup frontier，那么它更自然应该从：

```text
release_cleanup_seq_
```

开始扫，因为只有 cleanup frontier 之后的 descriptor 才仍代表 active payload / metadata 占用。

### 3. 为降低 topology gate 成本提供更真实的空间

这次已经验证：

- 在当前双门闩协议形状不变的前提下，继续抠 memory order 收益很小；
- `seq_cst` 一降就会被 Relacy 打出反例。

若引入 cleanup frontier，未来优化空间会来自：

- 改变协议结构
- 而不是继续硬抠 `seq_cst -> acq_rel/acquire`

---

## 最小迁移方案（建议分阶段）

### Phase A：只引入 frontier，不删现有 guard

新增：

- `std::atomic<uint32_t> release_cleanup_seq_{0};`

并在 `AdvanceRelease()` 中改成两阶段：

1. `release_seq_` 先前进到“逻辑 released”位置；
2. 每完成一个 descriptor 的 payload reclaim + metadata reset，再推进 `release_cleanup_seq_`。

此阶段先不删除：

- `release_operations_inflight_`
- `OperationGuard`
- topology `seq_cst` gate

目的只是把语义分层建立起来。

### Phase B：把判定逻辑迁到 cleanup frontier

优先迁移：

- `EmptyEpoch()`
- `ActivePayloadOverlaps()`
- online metadata grow / empty-epoch retune 的“物理安全边界”判断

### Phase C：重新评估 guard 是否可简化

当 `release_cleanup_seq_` 已覆盖所有“物理 cleanup 完成”语义后，再重新回答：

- `release_operations_inflight_` 是否仍必要？
- topology gate 是否还能收窄？
- 哪些位置的 `seq_cst` 可以安全缩减？

---

## 需要同步调整的代码点

如果真正实现该方案，下列位置都要重审：

- `EmptyEpoch()`
- `ActivePayloadOverlaps()`
- `ClaimOverlapsActivePayload()`
- `RetuneForEmptyEpoch()`
- `MaybeRetuneForRequest()`
- `AdvanceRelease()`
- `DrainLiveObjects()`
- 可能还包括 `Size()` 是否继续使用 `release_seq_`

### 对 `Size()` 的建议

`Size()` 是否用 `release_seq_` 还是 `release_cleanup_seq_`，取决于想表达：

- **逻辑 occupancy**：继续用 `release_seq_`
- **物理仍占 arena 的 occupancy**：用 `release_cleanup_seq_`

建议默认保留现有语义，用 `release_seq_` 表示逻辑 size；
把 topology / reclaim 安全判断迁到 `release_cleanup_seq_`。

---

## 新增的 Relacy 目标模型

本次预研新增了一个目标模型：

- `VarSlotReleaseCleanupFrontierRetuneModel`

它验证的不是“当前实现已经这么做”，而是“拟议语义是否自洽”：

- `release_seq` 可以先于 cleanup 前进；
- 但 topology retune 只在 `release_cleanup_seq` 达到 empty frontier 时进入；
- 一旦 retune 进入，必须已经观察到：
  - `payload_tail` 已推进
  - metadata cleanup 已完成

这为后续真正实现 `release_cleanup_seq_` 提供了一个最小目标行为基线。

---

## 当前结论

### 值得继续

因为它直接解决的是：

- “逻辑 release frontier” 与 “cleanup 完成 frontier” 混在一起的问题

这比继续抠 memory order 更可能真正降低协议复杂度。

### 但不建议直接一把改完

因为它会影响：

- reclaim 线性化点
- active payload 扫描边界
- retune / grow 安全条件
- 现有 TSAN / Relacy 护栏

更合理的路径是：

1. 先引入 `release_cleanup_seq_`；
2. 保持现有 guard 不动；
3. 用模型和测试把 frontier 语义站稳；
4. 再评估能否删减 `release_operations_inflight_` 或局部收窄 topology gate。

# VarSlotMq 去锁方案探索

## 背景

`VarSlotMq` 当前在 `Reserve()` 路径中使用全局 reservation try-lock（`reserve_next_ticket_` / `reserve_serving_ticket_`）来串行化：

- `prod_seq_` 的 descriptor 分配
- `payload_head_` 的 payload span 分配
- wrap / pad / claimed 的一致性计算

这保证了正确性，但也把 producer 热路径收敛到了一个全局竞争点，尤其在：

- 小 reserve size（1 / 2 / 4）
- 多 producer（8P / 16P）

场景下会成为显著热点。

## 当前锁承担的职责

锁保护的是一个“小事务”：

1. 读取当前 `prod_seq_`
2. 校验对应 meta slot 处于可重用 turn
3. 读取 `payload_head_` / `payload_tail_`
4. 计算：
   - `payload_offset`
   - `actual`
   - `pad`
   - `claimed`
5. 原子地推进：
   - `payload_head_`
   - `prod_seq_`

关键点：`sequence` 与 `payload span` 必须成对分配，不能出现“拿到了 descriptor 但没有合法 payload”或者“payload 区间被交叉占用”的中间态。

## 去锁的必要条件

如果去掉全局锁，新的协议至少要同时满足：

1. **descriptor 唯一性**
   - 每个 producer 拿到唯一 `sequence`
2. **payload span 唯一性**
   - 每个 producer 拿到唯一、不重叠的 `[offset, offset + claimed)`
3. **descriptor / payload 配对一致**
   - `sequence N` 最终发布的必须是它自己申请到的那段 payload
4. **失败可恢复**
   - 抢到 sequence 但因 payload 不足而失败时，不能留下永久卡死的 meta slot
5. **release 顺序正确**
   - `payload_tail_` 仍必须按 `sequence` 严格有序推进

## 候选方案

### 方案 A：128-bit 联合状态 CAS

把 `(prod_seq_, payload_head_)` 合并成一个原子状态，使用一次 CAS 同时推进。

#### 优点
- 语义最干净
- 不需要全局锁
- 不会出现 descriptor / payload 分离更新

#### 风险
- 依赖 128-bit CAS 的平台/编译器支持
- macOS / Apple Silicon 上 lock-free 可用性需要单独确认
- 实际工程兼容性最差

#### 结论
不作为第一优先级。

---

### 方案 B：descriptor 先 claim，meta 引入 `RESERVED -> PUBLISHED` 状态机

思路：

1. producer 先 `fetch_add(prod_seq_)` 获取唯一 `sequence`
2. 等待对应 meta slot 进入 `FREE`
3. CAS / store 将 meta 置为 `RESERVED`
4. 无锁地竞争 `payload_head_`
5. 成功后写入 `payload_offset/size/pad/claimed`
6. 最后把 meta 状态从 `RESERVED` 发布为 `PUBLISHED`
7. consumer 仅消费 `PUBLISHED` descriptor

#### 优点
- 不依赖 128-bit CAS
- 能真正去掉全局 reservation 锁
- 协议清晰，可逐步建模验证

#### 风险
- 需要完整处理中途失败和取消逻辑
- 如果前序 descriptor 长时间停留在 `RESERVED`，可能形成 head-of-line blocking
- release 协议要重新与 descriptor 状态机关联

#### 当前判断
这是最现实的去锁方向，也是推荐的主探索路线。

---

### 方案 C：不完全去锁，只减少抢锁频率（producer quota / local cache）

思路：每个 producer 一次领取一批 sequence + payload quota，后续小包直接从本地切分。

#### 优点
- 性价比最高
- 不改变现有正确性模型
- 小包吞吐通常收益最大

#### 风险
- 不是彻底去锁
- 本地 quota 和 wrap 的处理更复杂

#### 结论
如果目标是性能而不是“语义上的无锁”，这是更务实的路线。

## 推荐探索顺序

### Phase 1：把协议讲清楚（当前阶段）

- 明确 meta 生命周期状态机
- 定义 release 与 state transition 的关系
- 列出失败路径 / 恢复路径

### Phase 2：先做模型验证，再写生产代码

优先在 `relacy/` 里建模，验证以下不变量：

- 不丢消息
- 不重复消息
- 不交叉 payload span
- 不出现永久不可回收 descriptor
- 不出现 release_seq_ / payload_tail_ 卡死

建议新增一个专用模型，例如：

- `relacy/relacy_varslot_lockfree_model.cpp`

### Phase 3：原型实现（实验分支）

建议不要直接改当前稳定 `VarSlotMq`，而是：

- 新增实验类或编译期开关
- 保留现有 ticket-lock 版本作为基线

建议原型命名示例：

- `VarSlotMqLockFreePrototype`
- 或 `#define ZERORING_VARSLOT_EXPERIMENTAL_LOCKFREE`

### Phase 4：验证顺序

1. 现有 `mpmc_varslot_ring_test.cc` 全通过
2. 新增针对 `RESERVED` / 发布 / 取消路径的压力测试
3. 跑 `8x8 size=1..64` 重复 benchmark
4. 跑单消费者和大 size 场景确认没有回归

## 需要新增的状态机草案

建议把当前 `turn` 语义拆成更明确的阶段：

- `FREE`
- `RESERVED`
- `PUBLISHED`
- `CANCELLED`（保留 sequence，但表示本次 payload claim 失败）
- `RELEASED` / `REUSABLE`

如果不想显式增加枚举字段，也可以继续复用 turn parity，但要在文档中明确：

- 哪个 turn 表示“被 sequence 占有但尚未发布”
- 哪个 turn 表示“可读”
- 哪个 turn 表示“已释放可重用”

## 关键开放问题

1. **抢到 sequence 后 payload 不足怎么办？**
   - 推荐显式进入 `CANCELLED`，并由 consumer 按序 drain 掉 `CANCELLED` 条目后继续前进，避免永久 HOL。
   - busy wait 或长期保留 `RESERVED` 都会放大 head-of-line blocking 风险。
2. **wrap 失败是否允许重算 claimed？**
3. **consumer 是否要跳过 RESERVED 条目？**
   - 如果不能跳过，会形成 head-of-line blocking
   - 如果可以跳过，顺序语义会更复杂
4. **release_seq_ 是否仍然只看严格连续 published+released？**
5. **是否需要 per-producer fallback buffer / local ticket？**

## 当前建议

在没有模型验证前，不要直接删除现有全局 reservation 锁。

最合理的下一步是：

1. 先为 lock-free 协议写一版状态机文档
2. 在 `relacy/` 中建模
3. 只有模型稳定后，才进入原型实现

这样可以避免重演此前 `prod_seq_` 绕过锁导致 meta turn 被破坏的 bug。


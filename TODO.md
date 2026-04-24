# TODO

项目长期遗留工作清单。新增条目请在每项写清楚：**背景、根因、建议方案、验收标准**。完成后移除条目并在 commit 中说明。

---

## MPMC: 消除丢失消费者的投机读取竞争（descriptor ring 重构）

**状态**：已知问题，功能正确，TSan 报告残留竞争。

**背景**：
`include/zeroring/queue/mpmc_ring.h` 的 `Consumer::Read()` 在执行 `cons_head_` CAS 之前，需要读取槽内的 `Header::reserved_size` 以计算要认领的字节数。当多个消费者并发时：

1. 消费者 C2 读取槽 S 的 `valid()` 和 `reserved_size`
2. C2 的 CAS 丢给 C1
3. C1 完成 Release（memset + set_size(0)），推进 `cons_tail_`
4. 生产者 P2 acquire-load `cons_tail_`，复用槽 S，写入新的 `reserved_size` 并 memcpy payload
5. TSan 标记：C2 之前那次 `reserved_size` 读取 与 P2 的 payload memcpy 在同一字节范围上无 happens-before 边

这是 **C++ 内存模型定义下的真实数据竞争**，不是 TSan 误报。关键点：失败的 CAS（即使是 `memory_order_acquire`）在 C++11 内存模型下不产生 synchronizes-with 边，因此 C2 投机读取的那几个字节永远无法与 P2 的后续写入建立 HB 顺序。

**根因**：`packet_size = sizeof(Header) + align8(reserved_size)` 依赖于从**可被回收的内存**里读出的值。失败的认领者触碰了可能被交接的字节。

**受影响测试**（TSan 下触发警告，功能全部通过）：
- `MpmcRingTest.spmc_2_consumers`
- `MpmcRingTest.mpmc_heavy_contention`
- `MpmcRingTest.small_buffer_mpmc`

**已尝试但失败的修复**：
- single-packet Read()：改成一次只认领一个包以消除 `CheckRealSize` 的多包行走竞争。**破坏了 `discard_packet` 测试依赖的「一次 Read 返回多包」公开语义**，且即使单包仍有投机读取问题。已回滚。
- 更换内存序（relaxed → acquire 在 `reserved_size` 读取上）：失败 CAS 不产生 synchronizes-with，无法建立所需的 HB 边。

**推荐方案**（Oracle 分析结论）：
引入独立的**定长 descriptor ring**，Vyukov 风格的 `seq` 原子变量承载包元数据 `{base_index, span, payload_size}`。

核心思路：
1. 字节 ring 继续用于存放 payload 本身（现有 `prod_head_` / `prod_last_` / `cons_tail_` 预留逻辑保留）
2. 新增 descriptor ring（定长 N 个槽，N ≥ `ring_bytes / sizeof(Header)`，即最坏情况同时在途的最小包数）
3. 生产者：字节 ring 预留 payload → 填充字节 → 在 descriptor ring 认领一槽并发布 `seq.store(ready, release)`
4. 消费者：先在 descriptor ring 用 Vyukov seq 协议认领一槽 → 读取 `{base_index, size}` → 返回 payload 指针；**消费者不再从 payload 字节里读包大小**
5. Release：照常 memset payload（如保留该行为），按字节认领顺序严格推进 `cons_tail_`，最后 bump descriptor 的 `seq` 给生产者复用
6. 可考虑同时把 `prod_head_` / `cons_head_` 等逻辑计数器升到 64 位避免 ABA

**为什么彻底解决问题**：消费者的认领协议只在 descriptor ring 上操作（`seq` atomic + 定长槽），不再触碰会被回收重用的 payload 字节。payload 字节的可见性由 descriptor 的 release/acquire 全覆盖。失败的认领者不会读任何 payload 字节。

**预估工作量**：中等，1–2 天。会改动 MPMC 公开 API 形态（`DataPacket` / `PacketGroup` 的语义），MPSC/SPSC 不受影响。

**验收标准**：
- TSan 下 33/33 全绿（不是功能通过，是 TSan 零警告）
- 保持 `Consumer::Read()` 的现有语义：一次调用可返回多个已 commit 的包（`discard_packet` 测试不需改动）
- 保持 lock-free 特性：Reserve/Read 非阻塞，Commit 无等待
- GCC / Clang / ASan+UBSan 全绿
- 添加 TSan CI 任务并让该任务红灯=阻塞合并

**关联上下文**：
- 已提交的两行补丁（commit `cd1c796`）修复了 Release 的 release-sequence 链断裂 + `reserved_size.store(0)` 污染。是本次重构的前置条件，不要回退。
- MPSC 不需要改动：单消费者没有跨消费者链和失败认领路径。

---

## TSan CI 任务

**状态**：阻塞于上面的 descriptor ring 重构。

descriptor ring 落地、TSan 全绿后，在 `.github/workflows/ci.yml` 追加一个 `-fsanitize=thread` 的作业（镜像现有 ASan+UBSan 作业的结构即可）。在此之前不加，避免把 TSan 降级成"警告模式"导致新竞争引入时 CI 仍然绿灯。

# TODO

项目长期演进清单。新增条目请在每项写清楚：**背景、根因、建议方案、验收标准**。完成后移除条目并在 commit 中说明。

---

# Agent Testing Rules

1. 所有测试断言必须使用 `ASSERT_*` 而不是 `EXPECT_*`。只要错一个数据，就意味着整体逻辑有问题，应立即失败并排查。
2. 每次运行测试命令（如 `./build/tests/zeroring_tests`）时，都必须使用 `timeout` 设置超时，避免并发死锁导致挂起。

---

# Roadmap

## 1. [暂缓 / 短期不考虑] Windows / MSVC 支持
**背景**: 短期聚焦 Linux / macOS / 嵌入式 RTOS，暂不考虑 Windows / MSVC 适配（主要差异在 `__attribute__`、`__builtin_expect`、`_mm_pause`、`alignas` 等编译器原语）。
**建议方案**: 远期按需补齐 MSVC 编译器宏适配并在 CI 增加 `windows-latest` job。
**验收标准**: MSVC C++17/C++20 构建并 100% 通过全部 `ctest` 用例。

## 2. [低优先级] 极高核数 MPMC 分段 Claim 探索（核亲和基准、claim 复用与 SHM MPMC 热路径已落地）
**背景**: 已完成 `--pin` CPU 核亲和基准（含跨 `fork` 初始核集捕获修复）、`MpmcRing::claim_frame()` 循环优化，以及 `ShmMpmcSlotRing` / `ShmMpmcVarRing` 的 `ShmNeverDeadPred` 零锁退避、`ctz32` 位图扫描与移除热路径冗余 `floor_seq` CAS；若未来面向 16+ 核超大规模 8P8C 极小消息高争用，可进一步评估分段/局部缓存 claim 策略。
**建议方案**: 基于 `--pin` 稳定画像评估分段/局部缓存 claim 策略。
**验收标准**: `4x4` / `8x8` 高争用吞吐可复现提升且不增加 `reserve_failures`，全量测试与 Relacy 严格模式零回归。

## 3. [中长期 / D3] SHM 跨进程非信任对端（Adversarial Peer）加固与同进程多成员竞争组细粒度崩溃恢复
**背景**: 当前 6 个 SHM 引擎面向**可信协同对端（trusted cooperative peers）**，已内置完整的防御性边界校验（`AttachExisting` 栈快照防 TOCTOU、布局/对齐/溢出重算、读者本地 `off`/`len` 传递、有界自旋上限、`SIGKILL` 死亡进程回收、只读 `PROT_READ` 隔离等），但尚未覆盖拥有读写权限的恶意对端（adversarial RW peer）以及单进程多成员竞争组内的细粒度崩溃追踪。
**根因**: (1) 任何拥有共享内存 `PROT_READ | PROT_WRITE` 权限的对端理论上可伪造 `owner_id`、持续霸占表锁或并发篡改控制面字段；(2) `ShmConsumerTable` 组表目前按组统计 `members` 计数而非为每个成员记录独立 `owner_id`，进程异常死亡时仅按每组扣减 1 成员，同进程在同一组内绑定多个 Reader 时需上层按端点数显式调用或依赖 per-endpoint 元数据。
**建议方案**:
- 若需隔离非信任写端，引入双区控制/数据分离（单写单读只读视图 + 受信 Broker 中转，类似 Iceoryx RouDi 模式）或每对端独立 `shm_open` 权限控制；
- 在 `ShmConsumerTable` 扩展可选 per-endpoint `owner_id` 槽位以支持同进程多成员精确回收与跨进程表锁持有者心跳超时强抢。
**验收标准**: 新增恶意字节注入（fuzzing / bit-flip）与同进程多成员 `SIGKILL` / 表锁心跳超时恢复测试，确保受信进程永不越界访存、永不死锁。

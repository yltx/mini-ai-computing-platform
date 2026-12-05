# AI 辅助开发说明

本文档按照题目第五部分要求，如实说明本项目研发过程中 AI 工具的使用范围、发现并纠偏的不合理实现细节，以及确保核心工程质量的验证闭环。

---

## 1. 使用了哪些 AI 工具？

- **Kilo CLI（AI Coding Agent）**：用于需求拆解、代码骨架编写、自动化测试用例生成、静态检查修复以及文档结构化整理。

---

## 2. AI 主要协助了哪些工作？

1. **需求分析与边界梳理**：围绕题目必做五项任务与选做方向 A/B，梳理状态机合法转换矩阵、幂等语义以及前后端 DTO 契约。
2. **前后端模块编码**：
   - 后端基于 `FastAPI + SQLite (WAL)` 生成事务管理层、调度策略模块（`FIFO` / `Best-Fit` / `Best-Fit + Aging`）、多副本 Lease 租约管理、启动对账器 `ClusterReconciler` 及 REST/SSE/Metrics 接口。
   - 前端按 `Types / Adapter / Model / Controller / View` 分层架构编写严格类型 TypeScript 代码与暗色/亮色双主题 SCSS 样式。
3. **测试套件与基准模拟构建**：编写覆盖 6 大核心业务场景、24 线程并发提交防超卖、并发完成/取消竞争、多副本租约接管以及离散事件调度对比评测的自动化测试。
4. **云原生设计与交付文档整理**：协助编写 Kubernetes `batch/v1 Job` YAML 示例、Pending 故障排查手册与 `README.md`。

---

## 3. 遇到的不合理方案或代码缺陷，以及发现与处理过程

在开发与端到端实测过程中，共拦截并修正了 **4 处典型的工程方案与实现细节缺陷**：

### 案例一：用节点整数计数器加减法管理 GPU 余量 vs 物理卡槽归属模型（设计阶段拦截）
- **问题现象**：最直观的初版方案是在 `nodes` 表中维护一个 `free_gpus: int` 字段，分配时执行 `free_gpus -= gpu_count`，完成或取消时执行 `free_gpus += gpu_count`。
- **隐患分析**：整数增减缺乏物理资源归属绑定。一旦在复杂异常分支、手工数据库修复或并发重入场景下多执行了一次释放，就会把 `node-a` 的空闲卡数算成 `5/4`（超物理上限）甚至误释放其他正在运行任务的配额；同时无法表达具体分配了哪几张物理卡（`GPU-0..3`）。
- **修正方案**：建立独立的 `gpu_slots(node_id, slot_index, allocated_task_id)` 物理卡槽表，主键约束 `(node_id, slot_index)`。分配时仅更新 `WHERE allocated_task_id IS NULL`，释放时仅更新 `WHERE allocated_task_id = ?`。配合任务状态机幂等判断与 CAS 版本号（`version`），从数据结构根源上消除了“重复释放”和“一卡多用”的可能性。

### 案例二：虚拟时钟基准测试中 Python `0.0 or fallback` 假值陷阱（自动化测试拦截）
- **问题现象**：在编写多调度策略离散事件对比模拟（`scheduler/benchmark.py`）时，初版统计任务等待时间写成了 `(t.started_at or current_time) - t.created_at`。
- **发现过程**：运行 `pytest` 校验基准测试不变量时发现断言失败，打印指标后观察到 `max_wait_sec` 异常等于整个轨迹的 `makespan_sec`（例如 `46.0s`）。定位发现虚拟时钟从 `t = 0.0` 起步，首批在 `0.0s` 立即启动的种子任务 `t.started_at == 0.0`，在 Python 中 `0.0` 为布尔假值（Falsy），触发了 `or current_time` 分支，导致 0 秒等待的任务被错误记为等待了全程时间。
- **修正方案**：严格改为显式空值判断 `t.started_at if t.started_at is not None else current_time`，并在 `test_scheduling_policies.py` 中固化了 `makespan`、利用率和 4-GPU 大任务等待时间的定量断言。

### 案例三：高频实时状态刷新导致前端表单输入被重置（架构阶段预防与约束）
- **问题现象**：带有 SSE 实时推送或定时轮询的控制台页面，如果每次收到新集群快照都对整个页面根容器执行全量模板覆盖渲染，会导致用户正在输入一半的任务名称、GPU 数量下拉选择或搜索框焦点被强制清空复位。
- **处理方式**：沿用桌面客户端分层架构经验，在 `DashboardView` 中严格隔离静态交互外壳（`mountShell` 仅挂载一次表单与搜索控件，并使用单一 `AbortController` 委托事件防止重复绑定）与动态数据投影区域（仅增量更新 KPI 卡片、节点卡槽拓扑与任务表格行），同时在 `PlatformModel` 中引入单调递增的 `cluster_revision` 版本栅栏，丢弃乱序到达的过期 HTTP 响应。

### 案例四：SQLite `PRAGMA synchronous` 连接级作用域与短连接句柄开销（无头浏览器 E2E 实测拦截）
- **问题现象**：使用无头浏览器（Headless Edge + CDP）点击页面“策略对比评测”按钮实测时，发现离散事件评测弹窗等待了约 `3.1s` 才返回结果。
- **根因定位**：初版 `DatabaseManager` 仅在 `initialize()` 初始化连接中执行了 `PRAGMA synchronous = NORMAL`，而每次读写调用都新建并关闭 `sqlite3.Connection`。由于 SQLite 的 `journal_mode=WAL` 持久化在库头、但 `synchronous` 属于**单连接级（Per-Connection）**配置，后续短连接全部回退到 `FULL` 硬件刷盘模式，且在 Windows NTFS 上频繁创建/销毁文件句柄与重建 `.db-wal` 映射带来显著延迟。
- **修正方案**：将 `PRAGMA synchronous = NORMAL` 下沉至 `_connect()` 连接工厂，并引入基于 `threading.local()` 的线程级连接复用与统一 `close()` 回收机制。基准评测耗时由 `3.14s` 降至 **`0.176s`**（提速约 18 倍），全量 `pytest` 套件耗时由 `13.15s` 降至 **`0.82s`**。

---

## 4. 如何确保项目的核心功能正确？

本项目不依赖主观肉眼观察作为唯一依据，而是通过四层确定性验证确保核心逻辑正确：

1. **数据库约束与事务不变量（底层防线）**：
   - SQLite 开启 `WAL` 与 `foreign_keys = ON`，使用显式 `BEGIN IMMEDIATE` 串行化写事务，结合 `tasks.version` 乐观锁 CAS 更新与 `gpu_slots` 主键归属约束，确保状态变更、卡槽绑定/释放、事件落库及等待队列重调度在同一原子事务内全部成功或全部回滚（All-or-Nothing）。
2. **后端自动化测试矩阵（`pytest` 10 组核心与压力测试）**：
   - `test_core_scenarios.py`：逐一验证题目必测的 6 大场景（4卡落 `node-a`、2卡落 `node-b`、1卡排队、完成后自动唤醒、重复完成/取消零副作用及跨终态 `409` 拦截、非法参数/超单机上限 `5` 卡拦截/跨节点 `1+1` 碎片禁止拆分/`404` 处理）。
   - `test_concurrency_and_recovery.py`：通过 `threading.Barrier` 驱动 24 线程同时提交任务验证零超卖、8 线程并发竞争同一任务的 `complete/cancel`、双实例 Lease 租约到期自动接管，以及模拟数据库孤儿卡槽/残缺分配后的启动 `reconcile()` 自愈测试。
   - `test_scheduling_policies.py`：验证 Best-Fit 防碎片能力、25 秒老化后目标节点预留防饥饿机制，以及三策略对比评测指标。
3. **前端类型与领域单测验证（`tsc --noEmit` + `vitest` + `vite build`）**：
   - 开启 TypeScript `strict` / `noImplicitAny` 全量零错误编译；通过 Vitest 验证客户端 `cluster_revision` 防过期污染、筛选投影、API 错误码解析与 HTML 转义防注入。
4. **真实进程启动与无头浏览器（Headless Edge + CDP）端到端验收**：
   - 实际拉起 Uvicorn 服务托管静态前端与后端 API，通过真实浏览器 DOM 渲染、SSE 事件流监听、表单提交异常拦截、点击完成唤醒排队任务、事件时间线抽屉及多策略对比弹窗截图完成全链路实测。

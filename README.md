# Mini AI Computing Platform（迷你智算平台）

面向大模型训练、多模态微调与 Agent 推理评测场景设计的轻量级 **GPU 任务管理与资源调度平台**。提供从 Web 可视化控制台、事务级防超卖调度引擎、多策略防饥饿算法评测到云原生 Kubernetes 演进方案的完整工程闭环。

---

## 一、核心特性概览

### 1. 必做核心能力（100% 覆盖）
- **物理级 GPU 卡槽建模**：内置默认集群 `node-a (4 × GPU)` 与 `node-b (2 × GPU)`，精确到单张物理卡槽（`GPU-0` .. `GPU-N`）记录任务绑定关系，从数据模型层面杜绝**单卡多用超卖**与**跨节点拆分**。
- **有限状态机与幂等保护**：严格管理 `QUEUED`、`RUNNING`、`COMPLETED`、`CANCELED` 四态流转；重复执行完成/取消保持 HTTP 幂等（释放 `0` 张 GPU），跨终态非法流转（如取消已完成任务、完成排队中任务）精准返回 `409 Conflict`。
- **释放即重调度（Atomic Release & Reschedule）**：任务完成或取消时，在同一个数据库写事务内原子释放物理卡槽并立即扫描唤醒等待队列中的任务。
- **全链路可视化 Web 控制台**：支持任务提交（含快速预设与参数校验）、实时 GPU 节点卡槽拓扑展示、任务筛选/搜索、排队阻塞原因诊断、任务事件审计抽屉以及完成/取消操作。

### 2. 选做深入方向：方向 A（分布式并发一致性与故障恢复）+ 方向 B（防碎片与防饥饿调度评测）
1. **高并发防超卖（`BEGIN IMMEDIATE` + 卡槽原子条件更新）**：消除隐式读锁升级死锁与竞态窗口，经 24 线程栅栏同步并发压测验证零超额分配。
2. **多副本防重复调度（DB Lease 租约选举 + `epoch` 栅栏 + 任务 `version` 乐观锁 CAS）**：通过 `scheduler_leases` 表维护主调度器租约与递增纪元 `epoch`，备副本在主租约有效期内静默待命，主副本故障超时后自动接管；所有任务状态迁移均校验 `WHERE task_id = ? AND status = ? AND version = ?`。
3. **持久化与服务重启自动对账自愈（SQLite WAL + `ClusterReconciler`）**：服务启动及手动触发时自动执行三步对账——回收终态任务残留的孤儿卡槽、修复卡槽数不匹配的异常运行任务并重新入队、触发等待队列补调度。
4. **Best-Fit + Priority Aging + 目标节点预留防饥饿策略**：内置 `fifo`、`best_fit`、`best_fit_aging` 三种可切换策略，并提供离散事件模拟基准测试接口与可视化对比弹窗。
5. **生产级可观测性**：提供 `/api/v1/health` 健康探针、Prometheus 文本格式 `/api/v1/metrics` 指标暴露以及 `/api/v1/events/stream` SSE 实时状态推送。

---

## 二、系统架构与技术选型

```text
┌─────────────────────────────────────────────────────────────────────────┐
│                     Frontend Web Console (TypeScript + SCSS)            │
│                                                                         │
│  [DashboardView (DOM/SCSS)] <── ViewObject ── [PlatformModel (Rev栅栏)]  │
│              │                                        ▲                 │
│         User Intents                            Typed DTOs / SSE        │
│              ▼                                        │                 │
│       [AppController] ──> [ApiClient] ──> [ApiAdapter / SseAdapter]     │
└───────────────────────────────────────────────────────┼─────────────────┘
                                                        │ REST + SSE
                                                        ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                     Backend Control Plane (Python FastAPI)              │
│                                                                         │
│  [FastAPI Routes (/api/v1/*, /health, /metrics, /events/stream)]        │
│                              │                                          │
│                              ▼                                          │
│  [SchedulerEngine] ──┬── [StateMachine (FSM & Idempotency)]             │
│                      ├── [Placement Policies (Best-Fit + Aging)]        │
│                      ├── [SchedulerLeaseManager (Leader Epoch Fencing)] │
│                      └── [ClusterReconciler (Crash Recovery)]           │
│                              │                                          │
│                              ▼  Explicit BEGIN IMMEDIATE Transactions   │
│         [SQLite WAL: gpu_nodes / gpu_slots / tasks / task_events]       │
└─────────────────────────────────────────────────────────────────────────┘
```

### 技术选型与工程取舍

| 层级 | 技术选型 | 取舍理由 |
|---|---|---|
| **后端框架** | Python 3.12 + FastAPI + Pydantic v2 | 贴合 AI 智算平台研发主流生态；`StrictInt` 等严格 Schema 校验可在入口精准拦截浮点/布尔等非法参数，原生异步良好支撑 SSE 实时流。 |
| **持久化存储** | SQLite（开启 `WAL` + 外键约束 + `BEGIN IMMEDIATE`） | 相比纯内存字典：天然支持服务重启状态恢复与跨进程文件级事务隔离；相比强依赖外部 MySQL/Redis：面试官在普通开发机上**零中间件配置即可一键启动复现**。 |
| **前端架构** | Strict TypeScript + SCSS + Vite（`Types / Adapter / Model / Controller / View` 五层解耦） | 不堆砌重型状态库，生产包仅 ~15 KB（gzip）；Model 层零 DOM 依赖可在 Node 环境直接单测，单调 `cluster_revision` 栅栏与局部 DOM 渲染彻底避免实时刷新重置用户表单输入。 |
| **测试工具** | Pytest + HTTPX (`ASGITransport`) + Vitest | 前后端均具备毫秒至秒级确定性自动化回归能力，无需依赖脆弱的外部浏览器环境。 |

---

## 三、调度策略设计说明与定量评测

在 `node-a (4 GPUs)` + `node-b (2 GPUs)` 异构节点容量下，默认采用 **`best_fit_aging`（最佳适配 + 老化提权 + 防饥饿目标节点预留）**：

1. **为什么节点选择用 Best-Fit 而非 First-Fit？**
   - 当集群全空时若先提交一个 `2-GPU` 任务：First-Fit 会将其放入 `node-a`（导致 `node-a` 剩 2 卡、`node-b` 剩 2 卡），此时若紧接着提交一个 `4-GPU` 大模型训练任务，明明集群共空闲 4 卡却因跨节点碎片被迫排队。
   - **Best-Fit** 计算 `min(free_gpus - gpu_count)`，会将 `2-GPU` 任务精准打包进 `node-b`（剩余 0 碎片），完整保留 `node-a` 的 4 卡连续空间，`4-GPU` 任务到达后立即可跑，集群利用率达 `100%`。
2. **为什么队列调度需要 Aging 与目标节点预留？**
   - **纯 `FIFO`** 存在队首阻塞（Head-of-Line Blocking）：队首一个 `4-GPU` 任务等待期间，后续 `1-GPU` 小任务即便 `node-b` 空闲也无法回填执行。
   - **纯贪心 `Best-Fit`** 存在大任务饥饿：当 `node-a` 上交错运行多个 `1-GPU` 短任务且不断有新 `1-GPU` 任务到达时，每次释放 1 张卡都会被新小任务抢走，`4-GPU` 训练任务被无限期饿死。
   - **`Best-Fit + Aging`** 按 `score = priority_weight + wait_sec * aging_rate` 动态提权；当大任务等待未超阈值（默认 20s）时允许小任务安全回填提升吞吐；一旦超过防饥饿阈值，仅为该大任务锁定**单台**最接近排空的目标大节点（如 `node-a`）停止接纳新小任务，而其他节点（`node-b`）仍可继续并发消化 `1~2 GPU` 任务。

### 内置基准测试实测数据（`POST /api/v1/scheduler/benchmark`）
在包含长时 2 卡推理、4 卡分布式训练及连续 8 组 1 卡 Agent 评测流的 14 任务标准轨迹下：

| 调度策略 | 总完成耗时 (Makespan) | 集群平均利用率 | 平均等待时间 | 最大尾部等待 | 4-GPU 大任务等待时间 |
|---|---:|---:|---:|---:|---:|
| `fifo` (First-Fit + 严格队首序) | 62.0s | 75.3% | 17.57s | 33.0s | 30.0s |
| `best_fit` (贪心最佳适配回填) | 58.0s | 80.5% | **3.29s** | 36.0s | 36.0s *(发生饥饿)* |
| **`best_fit_aging` (默认策略)** | **56.0s** | **83.3%** | 8.14s | **24.0s** | **24.0s** *(消除饥饿)* |

---

## 四、本地快速启动方式

### 环境要求
- **Python**：`>= 3.11`（推荐 3.12）
- **Node.js**：`>= 20`（含 `npm`）

### 方式一：一键脚本启动（推荐，单端口托管前后端）

**Windows (PowerShell)**：
```powershell
.\scripts\start.ps1
```

**Linux / macOS (Bash)**：
```bash
chmod +x scripts/start.sh
./scripts/start.sh
```
启动后浏览器访问：**`http://127.0.0.1:8000`**（同时可在 `http://127.0.0.1:8000/docs` 查看交互式 OpenAPI 文档）。

### 方式二：前后端分离开发模式

1. **启动后端 API 服务（终端 1）**：
   ```bash
   cd backend
   python -m venv .venv
   # Windows: .venv\Scripts\pip install -e ".[dev]"
   # Linux/macOS: .venv/bin/pip install -e ".[dev]"
   # 启动服务：
   .venv/bin/uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
   ```
2. **启动前端 Vite 开发服务器（终端 2）**：
   ```bash
   cd frontend
   npm install
   npm run dev
   ```
   浏览器访问 **`http://127.0.0.1:5173`**（`/api` 请求自动代理至 `127.0.0.1:8000`）。

### 方式三：Docker 容器化启动（可选）
```bash
docker compose up --build
```
访问 **`http://127.0.0.1:8000`**，SQLite 数据持久化挂载于命名卷 `aicp_sqlite_data`。

---

## 五、自动化测试与代码质量验证

### 1. 运行后端自动化测试与静态检查
覆盖全部 6 大必测业务场景、24 线程并发提交防超卖、并发完成/取消竞争、多副本 Lease 租约故障接管、服务重启 `ClusterReconciler` 孤儿卡槽自愈以及多策略对比基准：
```bash
cd backend
# Windows: .\.venv\Scripts\pytest -v && .\.venv\Scripts\ruff check app tests
.venv/bin/pytest -v
.venv/bin/ruff check app tests
```

### 2. 运行前端单元测试、严格类型检查与构建验证
```bash
cd frontend
npm test
npm run build
```

---

## 六、核心 API 一览

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/api/v1/cluster` | 查询集群汇总指标、调度策略、Leader 租约状态及各节点 GPU 卡槽实时占用详情 |
| `POST` | `/api/v1/tasks` | 提交 GPU 任务（支持 `name`、`gpu_count`、`priority`、`workload_type`、`auto_complete_sec`） |
| `GET` | `/api/v1/tasks` | 查询任务列表（支持 `status`、`priority`、`search` 过滤，自动附带排队阻塞原因） |
| `GET` | `/api/v1/tasks/{task_id}` | 查询单个任务详情及完整状态机审计事件流（`SUBMITTED` / `SCHEDULED` / `COMPLETED` 等） |
| `POST` | `/api/v1/tasks/{task_id}/complete` | 完成运行中任务，原子释放绑定卡槽并触发排队任务自动重调度（幂等安全） |
| `POST` | `/api/v1/tasks/{task_id}/cancel` | 取消排队或运行中任务，按状态安全回收资源并触发重调度（幂等安全） |
| `PUT` | `/api/v1/cluster/policy` | 在线切换调度算法（`best_fit_aging` / `best_fit` / `fifo`） |
| `POST` | `/api/v1/cluster/reconcile` | 手动触发一次集群状态一致性对账与自愈 |
| `POST` | `/api/v1/scheduler/benchmark` | 运行三策略离散事件定量对比基准测试 |
| `GET` | `/api/v1/events/stream` | SSE 实时事件流（集群状态修订号 `cluster_revision` 变更推送） |
| `GET` | `/api/v1/health` · `/api/v1/metrics` | 健康检查探针与 Prometheus 监控指标暴露 |

---

## 七、专项设计文档索引

- **Kubernetes GPU 集群接入设计与 YAML 清单说明（任务四）**：[`docs/kubernetes-design.md`](docs/kubernetes-design.md)
  - 配套 K8s YAML 示例：[`deploy/k8s/gpu-training-job.yaml`](deploy/k8s/gpu-training-job.yaml)、[`deploy/k8s/platform-deployment.yaml`](deploy/k8s/platform-deployment.yaml)
- **AI 辅助开发过程、缺陷纠偏与验证说明（第五部分）**：[`docs/ai-collaboration.md`](docs/ai-collaboration.md)

---

## 八、已知限制与下一步演进计划

1. **单机 SQLite 存储边界**：
   - *现状与局限*：当前采用本地 SQLite WAL 文件持久化，可在单宿主机重启、多线程及同机多进程场景下保证 ACID 一致性，但不支持跨物理机的无共享多副本部署（Kubernetes `Deployment` 默认需配置 `replicas: 1` 挂载 RWO 卷）。
   - *下一步思路*：将存储访问层切换为 **PostgreSQL / TiDB**（复用相同的 `gpu_slots` 唯一约束、`FOR UPDATE` 行锁与 `tasks.version` CAS 语义），并结合 Kubernetes `coordination.k8s.io/v1 Lease` 实现跨节点多副本高可用选主。
2. **模拟执行器边界**：
   - *现状与局限*：当前通过手动触发完成/取消或定时器模拟任务生命周期，未真正拉起隔离容器进程与采集真实硬件显存温度。
   - *下一步思路*：按 `docs/kubernetes-design.md` 接入 Kubernetes `batch/v1 Job` 与 `SharedInformer` 状态监听，并集成 **NVIDIA DCGM Exporter + Prometheus** 采集真实 SM 算力利用率与显存水位。
3. **高级拓扑与多机分布式训练扩展**：
   - *下一步思路*：在节点模型中补充 NVLink / PCIe Switch 亲和性矩阵与多机 Gang Scheduling 组调度支持，适配大规模多机多卡视频生成大模型预训练需求。

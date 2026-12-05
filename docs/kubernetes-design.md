# Kubernetes GPU 集群接入架构设计说明（任务四）

本文档说明如何将当前 **Mini AI Computing Platform** 的单机模拟执行层平滑演进为对接真实 **Kubernetes GPU 集群** 的控制面（Control Plane），并逐项回答题目要求的五个核心工程问题。配套可直接查阅的 YAML 清单位于 [`../deploy/k8s/gpu-training-job.yaml`](../deploy/k8s/gpu-training-job.yaml)。

---

## 整体演进架构图

```text
┌────────────────────────────────────────────────────────────────────────────┐
│                   Mini AI Computing Platform (平台控制面)                   │
│                                                                            │
│  [REST / SSE API] ──> [配额准入 & 优先级/防饥饿队列 (Queue & Admission)]   │
│                                │                     ▲                     │
│                       达到出队准入条件                │ 状态对账与回写        │
│                                ▼                     │                     │
│                     [K8s Job Builder]       [SharedInformer + WorkQueue]   │
└────────────────────────────────┼─────────────────────┼─────────────────────┘
                                 │ Create / Delete     │ List-Watch Events
                                 ▼                     │
┌────────────────────────────────────────────────────────────────────────────┐
│                         Kubernetes Control Plane                           │
│                                                                            │
│              [kube-apiserver]  <──────────>  [etcd]                        │
│                     │                                                      │
│                     ▼ Pod Pending -> Filter / Score / Bind                 │
│              [kube-scheduler] (或 Volcano / Kueue 批处理调度器)             │
└─────────────────────┼──────────────────────────────────────────────────────┘
                      │ Bind Pod to Node
                      ▼
┌────────────────────────────────────────────────────────────────────────────┐
│                     GPU Worker Nodes (node-a / node-b)                     │
│                                                                            │
│  [kubelet] ──(gRPC Allocate)──> [NVIDIA k8s-device-plugin DaemonSet]       │
│      │                                 │                                   │
│      ▼                                 ▼ 注入 NVIDIA_VISIBLE_DEVICES       │
│  [Container Runtime (containerd + nvidia-container-toolkit)] ──> GPU 0..N  │
└────────────────────────────────────────────────────────────────────────────┘
```

---

## 1. 如何将模拟任务转换为 Kubernetes Pod 或 Job？

在智算平台场景下，不同类型的工作负载应映射为不同粒度的 Kubernetes 原生或扩展工作负载对象，**不应直接裸建孤立 `Pod`**：

| 平台任务类型 | 推荐 K8s 资源对象 | 选择原因 |
|---|---|---|
| 单机训练 / 离线推理 / Agent 批量评测 | **`batch/v1 Job`** | 原生支持完成态追踪（`Succeeded`）、失败重试上限（`backoffLimit`）、最大执行超时保护（`activeDeadlineSeconds`）以及完成后自动垃圾回收（`ttlSecondsAfterFinished`）；裸 `Pod` 一旦宿主机驱逐或异常退出无法受控管理生命周期。 |
| 多机多卡分布式训练（DDP / FSDP / DeepSpeed） | **Kubeflow `PyTorchJob` / Volcano `Job`** | 需要 Gang Scheduling（All-or-Nothing 成组调度，避免部分 Worker 启动而其余 Worker Pending 造成死锁空转）以及自动注入 `MASTER_ADDR`、`RANK`、`WORLD_SIZE`。 |
| 常驻在线推理服务 | **`apps/v1 Deployment` + `Service`** | 面向长周期无状态服务，需要滚动升级、Readiness 探针摘流与副本扩缩容（HPA）。 |

### 平台字段到 `batch/v1 Job` 的映射关系
- `task.task_id` (`task-0001`) $\rightarrow$ `metadata.labels["aicp.io/task-id"]` 与确定性对象名（保证创建幂等：重复下发遇到 `409 AlreadyExists` 可安全幂等收敛）。
- `task.gpu_count` (`4`) $\rightarrow$ `spec.template.spec.containers[0].resources.requests["nvidia.com/gpu"]` 与 `limits["nvidia.com/gpu"]`，同时渲染启动参数 `--nproc_per_node=4`。
- `task.auto_complete_sec` / 最大运行时长 $\rightarrow$ `spec.activeDeadlineSeconds`。
- **任务取消操作 (`CANCELED`)** $\rightarrow$ 调用 `DeleteNamespacedJob` 并指定 `propagationPolicy: Background`（或 `Foreground`），级联终止并清理底层运行中的 Pod，促使 Kubelet 立即回收 GPU。
- **共享内存细节 (`/dev/shm`)**：视频生成与多模态大模型训练中，PyTorch `DataLoader` 多进程与单机多卡 NCCL 通信强依赖 `/dev/shm`，而容器默认 `/dev/shm` 仅 `64MB`，极易触发 `Bus error` 崩溃。转换器默认挂载 `emptyDir: { medium: Memory, sizeLimit: 16Gi }` 到 `/dev/shm`。

---

## 2. GPU 资源如何声明和分配？

### 2.1 宿主机侧资源发现（NVIDIA Device Plugin）
1. GPU 节点需安装 NVIDIA 驱动、`nvidia-container-toolkit`，并以 `DaemonSet` 方式运行 **`k8s-device-plugin`**。
2. Device Plugin 通过 kubelet 的 Device Plugin gRPC 接口注册扩展资源 **`nvidia.com/gpu`**，向 `Node.status.allocatable` 上报该节点健康可用的整卡数量（例如 `node-a: 4`，`node-b: 2`），并通过 GFD（GPU Feature Discovery）自动打上卡型标签（如 `nvidia.com/gpu.product=NVIDIA-A100-SXM4-80GB`）。

### 2.2 任务侧资源声明规则
在 Pod 模板的 `resources` 中声明：
```yaml
resources:
  requests:
    cpu: "16"
    memory: "64Gi"
    nvidia.com/gpu: "4"
  limits:
    cpu: "32"
    memory: "128Gi"
    nvidia.com/gpu: "4"
```
Kubernetes 对扩展资源（Extended Resources）强制执行三条硬规则：
1. **`limits` 与 `requests` 必须相等**（或仅写 `limits`，K8s 默认将 `requests` 设为相同值），不支持 GPU 资源的超卖（Overcommit）。
2. **仅支持正整数声明**：原生 `nvidia.com/gpu` 以整张物理卡为最小分配粒度，天然满足本项目“一个 GPU 同一时刻只能分配给一个任务”的独占约束。
3. **单 Pod 天然不跨节点拆分**：Kubernetes 中 `Pod` 是最小原子调度单元，单个 Pod 申请 `nvidia.com/gpu: "4"` 时，`kube-scheduler` 只会筛选单节点 `Allocatable - Requested >= 4` 的节点，天然满足“单任务不跨节点拆分 GPU”的约束。

### 2.3 绑定与容器隔离执行链路
当 `kube-scheduler` 将 Pod 绑定至 `node-a` 后，`node-a` 上的 `kubelet` 调用本地 NVIDIA Device Plugin 的 `Allocate(devices)` RPC，挑选具体的物理 GPU UUID（例如卡 0~3），并通过环境变量 `NVIDIA_VISIBLE_DEVICES` 与容器设备挂载（`/dev/nvidia0`..`3`）注入容器。容器内进程仅能看到被分配的 GPU，无法越权访问同节点其他任务的显卡。

*(注：若未来需要支持轻量推理任务的单卡切分，可在硬件层启用 A100/H100 **MIG**，或在集群层引入 **HAMi / GPUShare** 扩展调度器管理显存百分比与算力配额。)*

---

## 3. Pod 一直处于 `Pending` 状态时，应该如何排查？

`Pending` 表示 Pod 已被 APIServer 持久化，但尚未被调度绑定到具体节点，或已在节点拉起容器前受阻。标准工程排查链路如下：

### 第一步：查看调度事件（定位 90% 的根因）
执行 `kubectl describe pod <pod-name> -n ai-workloads`，重点检查底部 `Events` 中的 `FailedScheduling` 原因：

1. **可用 GPU 数量或单机连续度不足（`0/2 nodes are available: 2 Insufficient nvidia.com/gpu`）**
   - 检查集群总余量与**节点碎片**：例如 `node-a` 剩 1 卡、`node-b` 剩 1 卡，总空闲 2 卡，但任务申请单 Pod `2` 卡，无法跨节点拼凑。
   - 使用 `kubectl describe node node-a` 核对 `Allocated resources` 区块中 `nvidia.com/gpu` 的实际占用 Pod，排查是否有已完成但未设置清理策略的僵尸 Pod 占卡。
2. **污点与容忍度不匹配（`node(s) had untolerated taint {nvidia.com/gpu: NoSchedule}`）**
   - 生产智算集群通常会给昂贵的 GPU 节点打上 `NoSchedule` 污点防止普通监控/业务 CPU Pod 误入。核查 Job 模板是否遗漏对应的 `tolerations`。
3. **节点标签 / 亲和性约束不匹配（`didn't match Pod's node affinity/selector`）**
   - 检查 `nodeSelector` 请求的卡型（如 `NVIDIA-A100-SXM4-80GB`）是否与节点真实标签（`kubectl get nodes --show-labels`）一致。
4. **CPU / 内存 / 临时存储伴随资源不足（`Insufficient memory` / `Insufficient cpu`）**
   - 常见隐蔽问题：节点虽然还剩 1 张空闲 GPU，但前序任务申请了过高的宿主机内存或 CPU `requests`，导致剩余 CPU/内存不足以容纳新 Pod。
5. **GPU 节点插件故障导致 `Allocatable` 归零**
   - 若 `kubectl get node node-a -o jsonpath='{.status.allocatable.nvidia\.com/gpu}'` 返回 `0` 或为空，检查 `kube-system` 下 `nvidia-device-plugin-daemonset` Pod 日志及宿主机 `nvidia-smi` 是否掉卡（Xid 硬件错误）。
6. **存储卷或配额阻塞**
   - 若挂载数据集 `PersistentVolumeClaim` 处于 `Pending`（StorageClass 无法动态供给或跨可用区拓扑冲突），或命名空间 `ResourceQuota` 达到上限，Pod 也会停留在 `Pending`。

---

## 4. 平台如何获取 Kubernetes 中任务的真实运行状态？

生产平台**严禁**对每个运行中的任务启动独立循环去高频轮询 `GET /apis/batch/v1/namespaces/.../jobs/{name}`，否则当并发任务达数千个时会直接打垮 `kube-apiserver`。标准方案是 **List-Watch 事件驱动（SharedInformer）+ 周期对账（Reconciler）**：

1. **主链路：基于 Label Selector 的 SharedInformer（List-Watch）**
   - 平台控制面启动时，使用 Kubernetes Client SDK 监听带有 `app.kubernetes.io/managed-by=mini-aicp` 标签的 `Job` 与 `Pod` 资源：
     1. 首次建立连接执行一次 `List` 获取全量快照与 `resourceVersion`；
     2. 随后基于 HTTP Chunked / HTTP2 长连接发起 `Watch(resourceVersion)`，实时接收 `ADDED`、`MODIFIED`、`DELETED` 增量事件；
     3. 本地维护内存只读缓存（Indexer/Store），事件经去重后将 `task_id` 推入限速工作队列（WorkQueue）。
2. **状态映射状态机（避免粗粒度 Phase 误判）**
   - `QUEUED`：平台侧排队尚未下发 K8s，或 Job 已创建但关联 Pod `status.phase == Pending` 且未分配 `nodeName`。
   - `RUNNING`：关联 Pod 已绑定 `spec.nodeName` 且主容器进入 `state.running`（同时回填真实落点 `assigned_node = pod.spec.nodeName`）。
   - `COMPLETED`：`Job.status.conditions` 出现 `type == Complete && status == True`（容器退出码 `0`）。
   - `FAILED`（扩展异常态）：`Job.status.conditions` 出现 `type == Failed && status == True`；同时解析 Pod `containerStatuses[0].lastState.terminated.reason`（精准识别 **`OOMKilled`**、**`Error`**、镜像拉取失败 **`ImagePullBackOff`** 等根因展示给算法工程师）。
   - `CANCELED`：用户在平台主动发起取消，平台记录终态并幂等删除 K8s Job。
3. **兜底防丢事件链路：周期 Resync 对账**
   - 若控制面重启或网络闪断导致短暂事件中断，平台内置的 `Reconciler`（对应本项目中已实现的 `ClusterReconciler`）按固定周期（如 60 秒）比对平台数据库中处于非终态（`QUEUED` / `RUNNING`）的任务与 Informer 本地缓存，确保最终强一致。

---

## 5. 目前的模拟调度逻辑与 Kubernetes Scheduler 分别负责什么？

接入真实 Kubernetes 后，平台并不是简单废弃全部自有调度逻辑，而是演进为业界智算平台（如 PAI、Volcano、Kueue 体系）标准的 **“两级调度架构（Two-Level Scheduling）”**：

| 维度 | 平台控制面调度层（Mini AICP Queue Manager） | Kubernetes 集群调度器（`kube-scheduler` / Volcano） |
|---|---|---|
| **核心定位** | **作业级（Job/Queue Level）宏观准入与排队编排** | **容器级（Pod/Node Level）微观硬件匹配与绑定** |
| **核心职责** | 1. **多租户配额与准入控制**：校验用户组配额、任务参数合法性、最大单机规格限制。<br>2. **优先级与 Aging 防饥饿排队**：管理跨项目任务优先级，控制何时将等待队列中的任务准入（Admit）下发到 K8s，防止海量小任务饿死大模型训练作业，也避免一次性向 APIServer 倾倒上万个 Pending Pod。<br>3. **业务可观测性与排队诊断**：向 Web 前端输出业务语义化的排队原因、审计时间线与预计等待提示。 | 1. **实时节点谓词过滤（Filter）**：基于集群实时心跳、CPU/内存/GPU 余量、污点容忍、PVC 拓扑过滤候选节点。<br>2. **硬件拓扑优选打分（Score）**：执行 Bin-packing（等价于 Best-Fit 减少碎片）或 Spread 打分，结合 Topology Manager 对齐 NUMA 节点与 NVLink 拓扑。<br>3. **原子绑定（Bind）**：在 etcd 中完成 Pod 到 `Node` 的无冲突原子绑定，驱动目标节点 `kubelet` 拉起容器。 |
| **数据真相源** | 平台业务数据库（任务元数据、租户、历史审计、排队队列） | Kubernetes `etcd`（节点实时存活态、Pod 真实资源占用） |

**为什么不能把所有排队任务一次性全部丢给原生默认 `kube-scheduler`？**
原生 `kube-scheduler` 面向单 Pod 逐个调度设计，缺乏跨作业的公平队列、Aging 老化提权以及多卡作业防饥饿预留能力（若大量 Pending Pod 堆积在集群内，会频繁触发无效的调度重试循环 `SchedulingCycle` 并加剧大任务饥饿）。因此，由平台控制面负责**“何时准入出队（Admission & Anti-Starvation Queueing）”**，再交由 Kubernetes Scheduler（或配合 CNCF **Kueue** / **Volcano**）完成**“落在哪台物理节点与哪几张 GPU 卡（Placement & Binding）”**，是职责最清晰、扩展性最强的工业级边界。

---

## 6. Kubernetes YAML 清单示例

完整示例清单已存放在仓库目录：
- GPU 训练任务 `batch/v1 Job` 示例：[`deploy/k8s/gpu-training-job.yaml`](../deploy/k8s/gpu-training-job.yaml)
- 平台控制面自身 `Deployment + Service + PVC` 部署示例：[`deploy/k8s/platform-deployment.yaml`](../deploy/k8s/platform-deployment.yaml)

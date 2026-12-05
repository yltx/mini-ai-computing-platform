/**
 * Authoritative client-side domain state model (zero DOM dependencies).
 * Enforces monotonic cluster_revision fencing against out-of-order async responses.
 */

import type {
  ClusterSnapshotDto,
  DashboardViewObject,
  NodeCardViewObject,
  NoticeBannerViewObject,
  PolicyBenchmarkItemDto,
  TaskDetailResponseDto,
  TaskDto,
  TaskListResponseDto,
  TaskPriority,
  TaskRowViewObject,
  TaskStatus,
  WorkloadType,
} from '../types/platform';

const STATUS_LABELS: Record<TaskStatus, string> = {
  QUEUED: 'QUEUED · 等待资源',
  RUNNING: 'RUNNING · 运行中',
  COMPLETED: 'COMPLETED · 已完成',
  CANCELED: 'CANCELED · 已取消',
};

const PRIORITY_LABELS: Record<TaskPriority, string> = {
  HIGH: '高优 (HIGH)',
  NORMAL: '标准 (NORMAL)',
  LOW: '低优 (LOW)',
};

const WORKLOAD_LABELS: Record<WorkloadType, string> = {
  training: '模型训练',
  inference: '在线推理',
  'agent-eval': 'Agent 评测',
};

function formatTimestamp(epochSeconds: number): string {
  const date = new Date(epochSeconds * 1000);
  const hh = String(date.getHours()).padStart(2, '0');
  const mm = String(date.getMinutes()).padStart(2, '0');
  const ss = String(date.getSeconds()).padStart(2, '0');
  return `${hh}:${mm}:${ss}`;
}

export class PlatformModel {
  private currentRevision = 0;
  private cluster: ClusterSnapshotDto = {
    cluster_revision: 0,
    instance_id: 'connecting...',
    policy: 'best_fit_aging',
    lease: {
      lease_name: 'primary-gpu-scheduler',
      holder_id: '-',
      epoch: 0,
      expires_at: 0,
      is_leader: false,
    },
    summary: {
      total_nodes: 2,
      ready_nodes: 2,
      total_gpus: 6,
      used_gpus: 0,
      free_gpus: 6,
      utilization_pct: 0,
      queued_tasks: 0,
      running_tasks: 0,
      completed_tasks: 0,
      canceled_tasks: 0,
      schedule_cycles_total: 0,
      reconcile_runs_total: 0,
    },
    nodes: [],
  };

  private tasks: TaskDto[] = [];
  private statusFilter: TaskStatus | 'ALL' = 'ALL';
  private searchQuery = '';
  private streamConnected = false;
  private notice: NoticeBannerViewObject | null = null;
  private selectedDetail: TaskDetailResponseDto | null = null;
  private benchmarkItems: PolicyBenchmarkItemDto[] | null = null;
  private benchmarkLoading = false;

  get revision(): number {
    return this.currentRevision;
  }

  get selectedTaskId(): string | null {
    return this.selectedDetail?.task.task_id ?? null;
  }

  applySnapshotPair(
    cluster: ClusterSnapshotDto,
    taskList: TaskListResponseDto,
    force = false,
  ): boolean {
    const incomingRevision = Math.max(cluster.cluster_revision, taskList.cluster_revision);
    if (!force && incomingRevision < this.currentRevision) {
      return false;
    }

    this.currentRevision = incomingRevision;
    this.cluster = cluster;
    this.tasks = taskList.tasks;

    if (this.selectedDetail) {
      const refreshed = this.tasks.find(t => t.task_id === this.selectedDetail?.task.task_id);
      if (refreshed) {
        this.selectedDetail = {
          task: refreshed,
          events: this.selectedDetail.events,
        };
      } else {
        this.selectedDetail = null;
      }
    }
    return true;
  }

  setStatusFilter(filter: TaskStatus | 'ALL'): void {
    this.statusFilter = filter;
  }

  setSearchQuery(query: string): void {
    this.searchQuery = query;
  }

  setStreamConnected(connected: boolean): void {
    this.streamConnected = connected;
  }

  setNotice(notice: NoticeBannerViewObject | null): void {
    this.notice = notice;
  }

  setSelectedDetail(detail: TaskDetailResponseDto | null): void {
    this.selectedDetail = detail;
  }

  setBenchmarkLoading(loading: boolean): void {
    this.benchmarkLoading = loading;
  }

  setBenchmarkResults(items: PolicyBenchmarkItemDto[] | null): void {
    this.benchmarkItems = items;
    this.benchmarkLoading = false;
  }

  toViewObject(): DashboardViewObject {
    const nodes: NodeCardViewObject[] = this.cluster.nodes.map(node => ({
      nodeId: node.node_id,
      gpuModel: node.gpu_model,
      status: node.status,
      usedGpus: node.used_gpus,
      freeGpus: node.free_gpus,
      totalGpus: node.total_gpus,
      usageRatioPct:
        node.total_gpus > 0 ? Math.round((node.used_gpus / node.total_gpus) * 100) : 0,
      slots: node.slots.map(slot => ({
        slotLabel: `GPU-${slot.slot_index}`,
        occupied: slot.allocated_task_id !== null,
        taskId: slot.allocated_task_id,
        taskName: slot.allocated_task_name,
        workloadBadge: slot.workload_type
          ? (WORKLOAD_LABELS[slot.workload_type as WorkloadType] ?? slot.workload_type)
          : null,
      })),
    }));

    const needle = this.searchQuery.trim().toLowerCase();
    const filteredTasks = this.tasks.filter(task => {
      if (this.statusFilter !== 'ALL' && task.status !== this.statusFilter) {
        return false;
      }
      if (needle) {
        return (
          task.name.toLowerCase().includes(needle) ||
          task.task_id.toLowerCase().includes(needle)
        );
      }
      return true;
    });

    const taskRows: TaskRowViewObject[] = filteredTasks.map(task => {
      let placementText = '未分配';
      if (task.assigned_node) {
        const slotList = task.assigned_gpus.map(idx => `GPU-${idx}`).join(', ');
        placementText = `${task.assigned_node} [${slotList}]`;
      }

      let diagnosticText = '—';
      if (task.status === 'QUEUED') {
        diagnosticText = task.queue_reason ?? '等待空闲 GPU 资源';
      } else if (task.status === 'RUNNING') {
        diagnosticText = task.auto_complete_sec
          ? `运行中（预设 ${task.auto_complete_sec}s 自动完成）`
          : '独占运行中（等待完成或取消指令）';
      } else if (task.status === 'COMPLETED') {
        diagnosticText = '已完成并释放全部绑定 GPU';
      } else if (task.status === 'CANCELED') {
        diagnosticText = task.assigned_node
          ? '运行中取消，已回收绑定 GPU'
          : '排队期取消，未占用物理 GPU';
      }

      return {
        taskId: task.task_id,
        name: task.name,
        gpuSpecText: `${task.gpu_count} × GPU`,
        priority: task.priority,
        priorityLabel: PRIORITY_LABELS[task.priority],
        workloadLabel: WORKLOAD_LABELS[task.workload_type],
        status: task.status,
        statusLabel: STATUS_LABELS[task.status],
        placementText,
        diagnosticText,
        createdAtText: formatTimestamp(task.created_at),
        canComplete: task.status === 'RUNNING',
        canCancel: task.status === 'QUEUED' || task.status === 'RUNNING',
        isSelected: this.selectedDetail?.task.task_id === task.task_id,
      };
    });

    const lease = this.cluster.lease;
    const leaderText =
      lease.epoch > 0
        ? `Leader: ${lease.holder_id} (Epoch #${lease.epoch})`
        : 'Leader 选举初始化中';

    return {
      clusterRevision: this.currentRevision,
      instanceId: this.cluster.instance_id,
      policy: this.cluster.policy,
      leaderText,
      streamConnected: this.streamConnected,
      summary: this.cluster.summary,
      nodes,
      tasks: taskRows,
      totalTaskCount: this.tasks.length,
      statusFilter: this.statusFilter,
      searchQuery: this.searchQuery,
      notice: this.notice,
      selectedDetail: this.selectedDetail,
      benchmarkItems: this.benchmarkItems,
      benchmarkLoading: this.benchmarkLoading,
    };
  }
}

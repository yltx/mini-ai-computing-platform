/**
 * API DTOs, Domain State Models, and ViewObjects for Mini AI Computing Platform.
 * Strictly separates wire contracts from UI presentation ViewObjects.
 */

export type TaskStatus = 'QUEUED' | 'RUNNING' | 'COMPLETED' | 'CANCELED';
export type TaskPriority = 'LOW' | 'NORMAL' | 'HIGH';
export type WorkloadType = 'training' | 'inference' | 'agent-eval';
export type SchedulingPolicy = 'best_fit_aging' | 'best_fit' | 'fifo';
export type NodeStatus = 'READY' | 'CORDONED';
export type ThemeMode = 'dark' | 'light';

export interface ApiErrorEnvelopeDto {
  error?: {
    code?: string;
    message?: string;
  };
}

export interface GpuSlotDto {
  slot_index: number;
  allocated_task_id: string | null;
  allocated_task_name: string | null;
  workload_type: string | null;
  allocated_at: number | null;
}

export interface GpuNodeDto {
  node_id: string;
  total_gpus: number;
  used_gpus: number;
  free_gpus: number;
  gpu_model: string;
  status: NodeStatus;
  slots: GpuSlotDto[];
}

export interface LeaseDto {
  lease_name: string;
  holder_id: string;
  epoch: number;
  expires_at: number;
  is_leader: boolean;
}

export interface ClusterSummaryDto {
  total_nodes: number;
  ready_nodes: number;
  total_gpus: number;
  used_gpus: number;
  free_gpus: number;
  utilization_pct: number;
  queued_tasks: number;
  running_tasks: number;
  completed_tasks: number;
  canceled_tasks: number;
  schedule_cycles_total: number;
  reconcile_runs_total: number;
}

export interface ClusterSnapshotDto {
  cluster_revision: number;
  instance_id: string;
  policy: SchedulingPolicy;
  lease: LeaseDto;
  summary: ClusterSummaryDto;
  nodes: GpuNodeDto[];
}

export interface TaskDto {
  seq_id: number;
  task_id: string;
  name: string;
  gpu_count: number;
  priority: TaskPriority;
  workload_type: WorkloadType;
  status: TaskStatus;
  assigned_node: string | null;
  assigned_gpus: number[];
  auto_complete_sec: number | null;
  version: number;
  created_at: number;
  started_at: number | null;
  finished_at: number | null;
  updated_at: number;
  queue_reason: string | null;
}

export interface TaskEventDto {
  event_id: number;
  task_id: string;
  event_type: string;
  from_status: string | null;
  to_status: string;
  detail: string;
  created_at: number;
}

export interface SubmitTaskRequestDto {
  name: string;
  gpu_count: number;
  priority: TaskPriority;
  workload_type: WorkloadType;
  auto_complete_sec: number | null;
}

export interface SubmitTaskResponseDto {
  task: TaskDto;
  cluster_revision: number;
}

export interface TaskListResponseDto {
  tasks: TaskDto[];
  cluster_revision: number;
}

export interface TaskDetailResponseDto {
  task: TaskDto;
  events: TaskEventDto[];
}

export interface TransitionResponseDto {
  task: TaskDto;
  idempotent_noop: boolean;
  released_gpus: number;
  scheduled_task_ids: string[];
  cluster_revision: number;
}

export interface ReconcileReportDto {
  orphan_slots_released: number;
  inconsistent_running_tasks_healed: number;
  tasks_scheduled: number;
  cluster_revision: number;
}

export interface PolicyBenchmarkItemDto {
  policy: string;
  makespan_sec: number;
  avg_wait_sec: number;
  max_wait_sec: number;
  large_job_wait_sec: number;
  avg_utilization_pct: number;
}

export interface BenchmarkResponseDto {
  cluster_spec: Record<string, number>;
  workload_count: number;
  results: PolicyBenchmarkItemDto[];
}

/* ── ViewObjects consumed exclusively by View layer ── */

export type NoticeTone = 'info' | 'success' | 'warning' | 'error';

export interface NoticeBannerViewObject {
  tone: NoticeTone;
  code?: string;
  message: string;
}

export interface SlotViewObject {
  slotLabel: string;
  occupied: boolean;
  taskId: string | null;
  taskName: string | null;
  workloadBadge: string | null;
}

export interface NodeCardViewObject {
  nodeId: string;
  gpuModel: string;
  status: NodeStatus;
  usedGpus: number;
  freeGpus: number;
  totalGpus: number;
  usageRatioPct: number;
  slots: SlotViewObject[];
}

export interface TaskRowViewObject {
  taskId: string;
  name: string;
  gpuSpecText: string;
  priority: TaskPriority;
  priorityLabel: string;
  workloadLabel: string;
  status: TaskStatus;
  statusLabel: string;
  placementText: string;
  diagnosticText: string;
  createdAtText: string;
  canComplete: boolean;
  canCancel: boolean;
  isSelected: boolean;
}

export interface TaskDetailViewObject {
  task: TaskDto;
  events: TaskEventDto[];
}

export interface DashboardViewObject {
  clusterRevision: number;
  instanceId: string;
  policy: SchedulingPolicy;
  leaderText: string;
  streamConnected: boolean;
  summary: ClusterSummaryDto;
  nodes: NodeCardViewObject[];
  tasks: TaskRowViewObject[];
  totalTaskCount: number;
  statusFilter: TaskStatus | 'ALL';
  searchQuery: string;
  notice: NoticeBannerViewObject | null;
  selectedDetail: TaskDetailViewObject | null;
  benchmarkItems: PolicyBenchmarkItemDto[] | null;
  benchmarkLoading: boolean;
}

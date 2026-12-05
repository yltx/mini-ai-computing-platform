/**
 * Strongly typed backend API client built on HttpTransport.
 */

import type { HttpTransport } from '../adapter/ApiAdapter';
import type {
  BenchmarkResponseDto,
  ClusterSnapshotDto,
  ReconcileReportDto,
  SchedulingPolicy,
  SubmitTaskRequestDto,
  SubmitTaskResponseDto,
  TaskDetailResponseDto,
  TaskListResponseDto,
  TransitionResponseDto,
} from '../types/platform';

export class ApiClient {
  private readonly transport: HttpTransport;

  constructor(transport: HttpTransport) {
    this.transport = transport;
  }

  getClusterSnapshot(): Promise<ClusterSnapshotDto> {
    return this.transport.request<ClusterSnapshotDto>('GET', '/api/v1/cluster');
  }

  listTasks(): Promise<TaskListResponseDto> {
    return this.transport.request<TaskListResponseDto>('GET', '/api/v1/tasks');
  }

  submitTask(payload: SubmitTaskRequestDto): Promise<SubmitTaskResponseDto> {
    return this.transport.request<SubmitTaskResponseDto>('POST', '/api/v1/tasks', payload);
  }

  getTaskDetail(taskId: string): Promise<TaskDetailResponseDto> {
    return this.transport.request<TaskDetailResponseDto>(
      'GET',
      `/api/v1/tasks/${encodeURIComponent(taskId)}`,
    );
  }

  completeTask(taskId: string): Promise<TransitionResponseDto> {
    return this.transport.request<TransitionResponseDto>(
      'POST',
      `/api/v1/tasks/${encodeURIComponent(taskId)}/complete`,
    );
  }

  cancelTask(taskId: string): Promise<TransitionResponseDto> {
    return this.transport.request<TransitionResponseDto>(
      'POST',
      `/api/v1/tasks/${encodeURIComponent(taskId)}/cancel`,
    );
  }

  updatePolicy(policy: SchedulingPolicy): Promise<ClusterSnapshotDto> {
    return this.transport.request<ClusterSnapshotDto>('PUT', '/api/v1/cluster/policy', {
      policy,
    });
  }

  reconcileCluster(): Promise<ReconcileReportDto> {
    return this.transport.request<ReconcileReportDto>('POST', '/api/v1/cluster/reconcile');
  }

  resetDemoState(): Promise<ClusterSnapshotDto> {
    return this.transport.request<ClusterSnapshotDto>('POST', '/api/v1/cluster/reset');
  }

  runBenchmark(): Promise<BenchmarkResponseDto> {
    return this.transport.request<BenchmarkResponseDto>(
      'POST',
      '/api/v1/scheduler/benchmark',
      undefined,
      30000,
    );
  }
}

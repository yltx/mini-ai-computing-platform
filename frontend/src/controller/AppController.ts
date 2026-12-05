/**
 * Composition root Controller coordinating Model, Adapters, and View.
 */

import { ApiRequestError, createHttpTransport } from '../adapter/ApiAdapter';
import { createSseSubscription, type SseSubscription } from '../adapter/SseAdapter';
import { browserStorageStore } from '../adapter/StorageAdapter';
import { ApiClient } from '../model/ApiClient';
import { PlatformModel } from '../model/PlatformModel';
import type {
  SchedulingPolicy,
  SubmitTaskRequestDto,
  TaskStatus,
} from '../types/platform';
import { DashboardView } from '../view/DashboardView';
import { applyTheme, loadSavedTheme, toggleThemeMode } from '../view/theme';

export class AppController {
  private readonly model: PlatformModel;
  private readonly api: ApiClient;
  private readonly view: DashboardView;
  private sseSub: SseSubscription | null = null;
  private fallbackTimer: ReturnType<typeof setInterval> | null = null;
  private refreshInFlight = false;
  private refreshQueued = false;
  private disposed = false;

  constructor(rootElement: HTMLElement) {
    this.model = new PlatformModel();
    this.api = new ApiClient(createHttpTransport(''));
    this.view = new DashboardView(rootElement, {
      onSubmitTask: payload => void this.handleSubmitTask(payload),
      onValidationError: message => {
        this.model.setNotice({
          tone: 'error',
          code: 'CLIENT_VALIDATION',
          message,
        });
        this.render();
      },
      onCompleteTask: taskId => void this.handleCompleteTask(taskId),
      onCancelTask: taskId => void this.handleCancelTask(taskId),
      onSelectTask: taskId => void this.handleSelectTask(taskId),
      onCloseDetail: () => {
        this.model.setSelectedDetail(null);
        this.render();
      },
      onFilterChange: status => {
        this.model.setStatusFilter(status);
        this.render();
      },
      onSearchChange: query => {
        this.model.setSearchQuery(query);
        this.render();
      },
      onPolicyChange: policy => void this.handlePolicyChange(policy),
      onReconcile: () => void this.handleReconcile(),
      onRunBenchmark: () => void this.handleRunBenchmark(),
      onCloseBenchmark: () => {
        this.model.setBenchmarkResults(null);
        this.render();
      },
      onResetDemo: () => void this.handleResetDemo(),
      onDismissNotice: () => {
        this.model.setNotice(null);
        this.render();
      },
      onToggleTheme: () => {
        const nextTheme = toggleThemeMode(browserStorageStore);
        this.view.updateThemeButton(nextTheme);
      },
    });
  }

  async init(): Promise<void> {
    const initialTheme = loadSavedTheme(browserStorageStore);
    applyTheme(initialTheme);
    this.view.mountShell(initialTheme);
    this.render();

    await this.refreshState(true);

    this.sseSub = createSseSubscription('/api/v1/events/stream', {
      onClusterUpdated: incomingRevision => {
        if (incomingRevision > this.model.revision) {
          void this.refreshState(false);
        }
      },
      onConnectionChange: connected => {
        if (this.disposed) {
          return;
        }
        this.model.setStreamConnected(connected);
        this.render();
      },
    });

    this.fallbackTimer = setInterval(() => {
      if (!this.disposed) {
        void this.refreshState(false);
      }
    }, 4000);
  }

  dispose(): void {
    if (this.disposed) {
      return;
    }
    this.disposed = true;
    this.sseSub?.dispose();
    this.sseSub = null;
    if (this.fallbackTimer !== null) {
      clearInterval(this.fallbackTimer);
      this.fallbackTimer = null;
    }
    this.view.dispose();
  }

  private render(): void {
    if (!this.disposed) {
      this.view.render(this.model.toViewObject());
    }
  }

  private async refreshState(force: boolean): Promise<void> {
    if (this.refreshInFlight) {
      this.refreshQueued = true;
      return;
    }
    this.refreshInFlight = true;
    try {
      const [cluster, taskList] = await Promise.all([
        this.api.getClusterSnapshot(),
        this.api.listTasks(),
      ]);
      const applied = this.model.applySnapshotPair(cluster, taskList, force);
      if (applied && this.model.selectedTaskId) {
        const detail = await this.api.getTaskDetail(this.model.selectedTaskId);
        this.model.setSelectedDetail(detail);
      }
      this.render();
    } catch (err) {
      if (force) {
        this.presentError(err);
      }
    } finally {
      this.refreshInFlight = false;
      if (this.refreshQueued && !this.disposed) {
        this.refreshQueued = false;
        void this.refreshState(false);
      }
    }
  }

  private async handleSubmitTask(payload: SubmitTaskRequestDto): Promise<void> {
    this.view.setSubmitting(true);
    try {
      const resp = await this.api.submitTask(payload);
      this.view.resetSubmitTaskName();

      if (resp.task.status === 'RUNNING') {
        const gpus = resp.task.assigned_gpus.map(i => `GPU-${i}`).join(', ');
        this.model.setNotice({
          tone: 'success',
          code: 'SCHEDULED',
          message: `任务 ${resp.task.task_id}（${resp.task.name}）已立即分配至 ${resp.task.assigned_node} [${gpus}] 运行。`,
        });
      } else {
        this.model.setNotice({
          tone: 'warning',
          code: 'QUEUED_FOR_RESOURCES',
          message: `任务 ${resp.task.task_id}（${resp.task.name}）已进入等待队列：${resp.task.queue_reason ?? '当前集群空闲 GPU 不足'}。`,
        });
      }
      await this.refreshState(true);
    } catch (err) {
      this.presentError(err);
    } finally {
      this.view.setSubmitting(false);
    }
  }

  private async handleCompleteTask(taskId: string): Promise<void> {
    try {
      const resp = await this.api.completeTask(taskId);
      if (resp.idempotent_noop) {
        this.model.setNotice({
          tone: 'info',
          code: 'IDEMPOTENT_NOOP',
          message: `任务 ${taskId} 已处于 COMPLETED 终态，本次重复完成操作已幂等忽略（释放 0 张 GPU）。`,
        });
      } else {
        const woken =
          resp.scheduled_task_ids.length > 0
            ? `；自动唤醒等待任务：${resp.scheduled_task_ids.join(', ')}`
            : '';
        this.model.setNotice({
          tone: 'success',
          code: 'TASK_COMPLETED',
          message: `任务 ${taskId} 已完成，释放 ${resp.released_gpus} 张 GPU${woken}。`,
        });
      }
      await this.refreshState(true);
    } catch (err) {
      this.presentError(err);
    }
  }

  private async handleCancelTask(taskId: string): Promise<void> {
    try {
      const resp = await this.api.cancelTask(taskId);
      if (resp.idempotent_noop) {
        this.model.setNotice({
          tone: 'info',
          code: 'IDEMPOTENT_NOOP',
          message: `任务 ${taskId} 已处于 CANCELED 终态，本次重复取消操作已幂等忽略（释放 0 张 GPU）。`,
        });
      } else {
        const woken =
          resp.scheduled_task_ids.length > 0
            ? `；自动唤醒等待任务：${resp.scheduled_task_ids.join(', ')}`
            : '';
        this.model.setNotice({
          tone: 'info',
          code: 'TASK_CANCELED',
          message: `任务 ${taskId} 已取消，释放 ${resp.released_gpus} 张 GPU${woken}。`,
        });
      }
      await this.refreshState(true);
    } catch (err) {
      this.presentError(err);
    }
  }

  private async handleSelectTask(taskId: string): Promise<void> {
    try {
      const detail = await this.api.getTaskDetail(taskId);
      this.model.setSelectedDetail(detail);
      this.render();
    } catch (err) {
      this.presentError(err);
    }
  }

  private async handlePolicyChange(policy: SchedulingPolicy): Promise<void> {
    try {
      await this.api.updatePolicy(policy);
      this.model.setNotice({
        tone: 'info',
        code: 'POLICY_UPDATED',
        message: `调度器策略已切换为 ${policy}，并已完成等待队列重评估。`,
      });
      await this.refreshState(true);
    } catch (err) {
      this.presentError(err);
    }
  }

  private async handleReconcile(): Promise<void> {
    try {
      const report = await this.api.reconcileCluster();
      this.model.setNotice({
        tone: 'success',
        code: 'RECONCILE_OK',
        message: `集群状态对账完成：清理孤儿卡槽 ${report.orphan_slots_released} 个，修复异常运行任务 ${report.inconsistent_running_tasks_healed} 个，触发调度 ${report.tasks_scheduled} 个任务。`,
      });
      await this.refreshState(true);
    } catch (err) {
      this.presentError(err);
    }
  }

  private async handleRunBenchmark(): Promise<void> {
    this.model.setBenchmarkLoading(true);
    this.render();
    try {
      const resp = await this.api.runBenchmark();
      this.model.setBenchmarkResults(resp.results);
      this.render();
    } catch (err) {
      this.model.setBenchmarkLoading(false);
      this.presentError(err);
    }
  }

  private async handleResetDemo(): Promise<void> {
    try {
      await this.api.resetDemoState();
      this.model.setSelectedDetail(null);
      this.model.setNotice({
        tone: 'info',
        code: 'DEMO_RESET',
        message: '已重置演示任务记录，node-a (4 GPU) 与 node-b (2 GPU) 全部恢复为空闲状态。',
      });
      await this.refreshState(true);
    } catch (err) {
      this.presentError(err);
    }
  }

  private presentError(err: unknown): void {
    if (err instanceof ApiRequestError) {
      this.model.setNotice({
        tone: 'error',
        code: err.code,
        message: err.message,
      });
    } else {
      this.model.setNotice({
        tone: 'error',
        code: 'UNEXPECTED_ERROR',
        message: err instanceof Error ? err.message : '发生未知错误',
      });
    }
    this.render();
  }
}

export type FilterSelection = TaskStatus | 'ALL';

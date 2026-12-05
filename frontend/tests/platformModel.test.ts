import { describe, expect, it, vi } from 'vitest';
import { ApiRequestError, createHttpTransport } from '../src/adapter/ApiAdapter';
import { ApiClient } from '../src/model/ApiClient';
import { PlatformModel } from '../src/model/PlatformModel';
import type { ClusterSnapshotDto, TaskListResponseDto } from '../src/types/platform';
import { escapeHtml } from '../src/view/escapeHtml';

function makeSnapshot(revision: number, usedGpus = 4): ClusterSnapshotDto {
  return {
    cluster_revision: revision,
    instance_id: 'ctrl-1',
    policy: 'best_fit_aging',
    lease: {
      lease_name: 'primary-gpu-scheduler',
      holder_id: 'ctrl-1',
      epoch: 1,
      expires_at: 1_900_000_000,
      is_leader: true,
    },
    summary: {
      total_nodes: 2,
      ready_nodes: 2,
      total_gpus: 6,
      used_gpus: usedGpus,
      free_gpus: 6 - usedGpus,
      utilization_pct: 66.7,
      queued_tasks: 1,
      running_tasks: 1,
      completed_tasks: 0,
      canceled_tasks: 0,
      schedule_cycles_total: 2,
      reconcile_runs_total: 1,
    },
    nodes: [
      {
        node_id: 'node-a',
        total_gpus: 4,
        used_gpus: 4,
        free_gpus: 0,
        gpu_model: 'NVIDIA-A100-80GB',
        status: 'READY',
        slots: [0, 1, 2, 3].map(idx => ({
          slot_index: idx,
          allocated_task_id: 'task-0001',
          allocated_task_name: 'dit-train-4g',
          workload_type: 'training',
          allocated_at: 1_700_000_000,
        })),
      },
      {
        node_id: 'node-b',
        total_gpus: 2,
        used_gpus: 0,
        free_gpus: 2,
        gpu_model: 'NVIDIA-A100-80GB',
        status: 'READY',
        slots: [0, 1].map(idx => ({
          slot_index: idx,
          allocated_task_id: null,
          allocated_task_name: null,
          workload_type: null,
          allocated_at: null,
        })),
      },
    ],
  };
}

function makeTasks(revision: number): TaskListResponseDto {
  return {
    cluster_revision: revision,
    tasks: [
      {
        seq_id: 2,
        task_id: 'task-0002',
        name: 'queued-3g-task',
        gpu_count: 3,
        priority: 'HIGH',
        workload_type: 'training',
        status: 'QUEUED',
        assigned_node: null,
        assigned_gpus: [],
        auto_complete_sec: null,
        version: 1,
        created_at: 1_700_000_010,
        started_at: null,
        finished_at: null,
        updated_at: 1_700_000_010,
        queue_reason: 'GPU 资源不足：需单节点 3 卡，当前 node-b 仅 2 卡空闲',
      },
      {
        seq_id: 1,
        task_id: 'task-0001',
        name: 'dit-train-4g',
        gpu_count: 4,
        priority: 'NORMAL',
        workload_type: 'training',
        status: 'RUNNING',
        assigned_node: 'node-a',
        assigned_gpus: [0, 1, 2, 3],
        auto_complete_sec: null,
        version: 2,
        created_at: 1_700_000_000,
        started_at: 1_700_000_000,
        finished_at: null,
        updated_at: 1_700_000_000,
        queue_reason: null,
      },
    ],
  };
}

describe('PlatformModel domain state & ViewObject projection', () => {
  it('enforces monotonic cluster_revision guard against stale out-of-order responses', () => {
    const model = new PlatformModel();
    expect(model.applySnapshotPair(makeSnapshot(5, 4), makeTasks(5))).toBe(true);
    expect(model.revision).toBe(5);

    // Out-of-order stale response (revision 3 < 5) must be ignored
    expect(model.applySnapshotPair(makeSnapshot(3, 0), makeTasks(3))).toBe(false);
    expect(model.revision).toBe(5);
    expect(model.toViewObject().summary.used_gpus).toBe(4);

    // Force refresh (e.g., after demo reset) applies regardless
    expect(model.applySnapshotPair(makeSnapshot(2, 0), makeTasks(2), true)).toBe(true);
    expect(model.revision).toBe(2);
  });

  it('projects node slots, action permissions, status filters, and search queries accurately', () => {
    const model = new PlatformModel();
    model.applySnapshotPair(makeSnapshot(6), makeTasks(6));

    const voAll = model.toViewObject();
    expect(voAll.nodes[0]?.usageRatioPct).toBe(100);
    expect(voAll.nodes[0]?.slots[0]?.occupied).toBe(true);
    expect(voAll.nodes[1]?.slots[0]?.occupied).toBe(false);
    expect(voAll.tasks).toHaveLength(2);

    const queuedRow = voAll.tasks.find(t => t.taskId === 'task-0002');
    const runningRow = voAll.tasks.find(t => t.taskId === 'task-0001');
    expect(queuedRow?.canComplete).toBe(false);
    expect(queuedRow?.canCancel).toBe(true);
    expect(runningRow?.canComplete).toBe(true);
    expect(runningRow?.canCancel).toBe(true);
    expect(runningRow?.placementText).toBe('node-a [GPU-0, GPU-1, GPU-2, GPU-3]');

    model.setStatusFilter('QUEUED');
    expect(model.toViewObject().tasks.map(t => t.taskId)).toEqual(['task-0002']);

    model.setStatusFilter('ALL');
    model.setSearchQuery('dit-train');
    expect(model.toViewObject().tasks.map(t => t.taskId)).toEqual(['task-0001']);
  });
});

describe('ApiAdapter & XSS escaping boundary contracts', () => {
  it('parses structured backend error envelopes into ApiRequestError', async () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          error: {
            code: 'EXCEEDS_MAX_NODE_GPUS',
            message: '请求 5 张 GPU 超过集群单节点最大容量（4 张）',
          },
        }),
        { status: 400, headers: { 'Content-Type': 'application/json' } },
      ),
    );

    const api = new ApiClient(createHttpTransport('http://localhost:8000'));
    await expect(
      api.submitTask({
        name: 'oversized-5g',
        gpu_count: 5,
        priority: 'NORMAL',
        workload_type: 'training',
        auto_complete_sec: null,
      }),
    ).rejects.toMatchObject({
      name: 'ApiRequestError',
      status: 400,
      code: 'EXCEEDS_MAX_NODE_GPUS',
    } satisfies Partial<ApiRequestError>);

    fetchSpy.mockRestore();
  });

  it('escapes HTML special characters in user-supplied strings', () => {
    expect(escapeHtml('<script>alert("x")</script>')).toBe(
      '&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;',
    );
  });
});

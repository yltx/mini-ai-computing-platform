/**
 * Dashboard View layer: renders ViewObjects into modular DOM regions while
 * strictly preserving in-progress form and search input states across live updates.
 */

import type {
  DashboardViewObject,
  NodeCardViewObject,
  PolicyBenchmarkItemDto,
  SchedulingPolicy,
  SubmitTaskRequestDto,
  TaskDetailViewObject,
  TaskPriority,
  TaskRowViewObject,
  TaskStatus,
  ThemeMode,
  WorkloadType,
} from '../types/platform';
import { escapeHtml } from './escapeHtml';

export interface DashboardViewCallbacks {
  onSubmitTask: (payload: SubmitTaskRequestDto) => void;
  onValidationError: (message: string) => void;
  onCompleteTask: (taskId: string) => void;
  onCancelTask: (taskId: string) => void;
  onSelectTask: (taskId: string) => void;
  onCloseDetail: () => void;
  onFilterChange: (status: TaskStatus | 'ALL') => void;
  onSearchChange: (query: string) => void;
  onPolicyChange: (policy: SchedulingPolicy) => void;
  onReconcile: () => void;
  onRunBenchmark: () => void;
  onCloseBenchmark: () => void;
  onResetDemo: () => void;
  onDismissNotice: () => void;
  onToggleTheme: () => void;
}

const POLICY_NAMES: Record<string, string> = {
  best_fit_aging: 'Best-Fit + Aging（防碎片 & 防饥饿）',
  best_fit: 'Greedy Best-Fit（最佳适配）',
  fifo: 'Strict FIFO（先来先服务）',
};

export class DashboardView {
  private readonly root: HTMLElement;
  private readonly cb: DashboardViewCallbacks;
  private abortCtrl: AbortController | null = null;
  private mounted = false;

  constructor(root: HTMLElement, callbacks: DashboardViewCallbacks) {
    this.root = root;
    this.cb = callbacks;
  }

  mountShell(initialTheme: ThemeMode): void {
    if (this.mounted) {
      return;
    }
    this.mounted = true;
    this.abortCtrl = new AbortController();
    const { signal } = this.abortCtrl;

    this.root.innerHTML = `
      <div class="platform-shell">
        <header class="topbar">
          <div class="topbar__brand">
            <div class="topbar__logo" aria-hidden="true">GPU</div>
            <div>
              <h1 class="topbar__title">Mini AI Computing Platform</h1>
              <p class="topbar__subtitle" id="header-meta">正在连接调度控制面...</p>
            </div>
          </div>
          <div class="topbar__actions">
            <label class="policy-picker">
              <span class="policy-picker__label">调度策略</span>
              <select id="policy-select" class="form-select form-select--compact">
                <option value="best_fit_aging">Best-Fit + Aging (默认推荐)</option>
                <option value="best_fit">Best-Fit (纯最佳适配)</option>
                <option value="fifo">FIFO (严格队列序)</option>
              </select>
            </label>
            <button type="button" class="btn btn--ghost" id="btn-benchmark">策略对比评测</button>
            <button type="button" class="btn btn--ghost" id="btn-reconcile">状态对账</button>
            <button type="button" class="btn btn--ghost btn--danger-text" id="btn-reset-demo">重置演示</button>
            <button type="button" class="btn btn--ghost" id="btn-theme-toggle">
              ${initialTheme === 'dark' ? '浅色主题' : '深色主题'}
            </button>
          </div>
        </header>

        <div id="notice-area" class="notice-area"></div>

        <section id="kpi-grid" class="kpi-grid" aria-label="集群核心指标"></section>

        <section class="panel">
          <div class="panel__header">
            <div>
              <h2 class="panel__title">GPU 节点物理卡槽拓扑</h2>
              <p class="panel__desc">单任务严格绑定同一节点连续空闲卡槽，禁止跨节点拆分与单卡超卖</p>
            </div>
            <span id="stream-badge" class="stream-badge stream-badge--offline">离线轮询中</span>
          </div>
          <div id="node-topology" class="node-grid"></div>
        </section>

        <div class="workspace-grid">
          <section class="panel workspace-grid__form">
            <div class="panel__header">
              <div>
                <h2 class="panel__title">提交 GPU 计算任务</h2>
                <p class="panel__desc">资源充足立即进入 RUNNING，不足自动进入 QUEUED 队列</p>
              </div>
            </div>

            <div class="preset-bar">
              <span class="preset-bar__label">快速填充：</span>
              <button type="button" class="chip-btn" data-preset-name="dit-video-pretrain" data-preset-gpu="4" data-preset-type="training">4卡·视频训练</button>
              <button type="button" class="chip-btn" data-preset-name="vlm-sft-2g" data-preset-gpu="2" data-preset-type="training">2卡·多模态微调</button>
              <button type="button" class="chip-btn" data-preset-name="agent-bench-1g" data-preset-gpu="1" data-preset-type="agent-eval">1卡·Agent评测</button>
            </div>

            <form id="submit-task-form" class="task-form" novalidate>
              <div class="form-field">
                <label for="task-name-input">任务名称 <span class="req">*</span></label>
                <input
                  id="task-name-input"
                  class="form-input"
                  type="text"
                  maxlength="120"
                  placeholder="例如：pixverse-dit-train-v1"
                  required
                />
              </div>

              <div class="form-row">
                <div class="form-field">
                  <label for="gpu-count-input">申请 GPU 数量 <span class="req">*</span></label>
                  <input
                    id="gpu-count-input"
                    class="form-input"
                    type="number"
                    min="1"
                    max="4"
                    step="1"
                    value="1"
                    required
                  />
                  <span class="form-hint">单节点上限：node-a (4 卡) / node-b (2 卡)</span>
                </div>

                <div class="form-field">
                  <label for="priority-select">调度优先级</label>
                  <select id="priority-select" class="form-select">
                    <option value="NORMAL" selected>标准 (NORMAL)</option>
                    <option value="HIGH">高优 (HIGH)</option>
                    <option value="LOW">低优 (LOW)</option>
                  </select>
                </div>
              </div>

              <div class="form-row">
                <div class="form-field">
                  <label for="workload-select">负载类型</label>
                  <select id="workload-select" class="form-select">
                    <option value="training" selected>大模型训练 (training)</option>
                    <option value="inference">多模态推理 (inference)</option>
                    <option value="agent-eval">Agent 评测 (agent-eval)</option>
                  </select>
                </div>

                <div class="form-field">
                  <label for="auto-sec-select">任务生命周期模式</label>
                  <select id="auto-sec-select" class="form-select">
                    <option value="" selected>手动点击完成 / 取消</option>
                    <option value="8">模拟运行 8 秒自动完成</option>
                    <option value="15">模拟运行 15 秒自动完成</option>
                    <option value="30">模拟运行 30 秒自动完成</option>
                  </select>
                </div>
              </div>

              <button type="submit" id="btn-submit-task" class="btn btn--primary btn--block">
                提交计算任务
              </button>
            </form>
          </section>

          <section class="panel workspace-grid__list">
            <div class="panel__header panel__header--wrap">
              <div>
                <h2 class="panel__title">任务队列与状态生命周期</h2>
                <p class="panel__desc" id="task-count-desc">点击任务行可查看完整状态流转事件日志</p>
              </div>
              <div class="filter-bar">
                <div class="filter-tabs" id="status-filter-tabs">
                  <button type="button" class="tab-btn tab-btn--active" data-filter="ALL">全部</button>
                  <button type="button" class="tab-btn" data-filter="RUNNING">运行中</button>
                  <button type="button" class="tab-btn" data-filter="QUEUED">排队中</button>
                  <button type="button" class="tab-btn" data-filter="COMPLETED">已完成</button>
                  <button type="button" class="tab-btn" data-filter="CANCELED">已取消</button>
                </div>
                <input
                  id="task-search-input"
                  class="form-input form-input--search"
                  type="search"
                  placeholder="搜索任务 ID 或名称..."
                />
              </div>
            </div>

            <div class="table-wrap">
              <table class="task-table">
                <thead>
                  <tr>
                    <th>任务 ID / 名称</th>
                    <th>GPU 需求</th>
                    <th>优先级</th>
                    <th>当前状态</th>
                    <th>分配节点与卡槽</th>
                    <th>排队原因 / 运行说明</th>
                    <th>操作</th>
                  </tr>
                </thead>
                <tbody id="task-tbody"></tbody>
              </table>
            </div>
          </section>
        </div>

        <aside id="detail-drawer" class="drawer-backdrop" hidden></aside>
        <div id="benchmark-modal" class="modal-backdrop" hidden></div>
      </div>
    `;

    this.bindStaticEvents(signal);
  }

  dispose(): void {
    this.abortCtrl?.abort();
    this.abortCtrl = null;
    this.mounted = false;
    this.root.innerHTML = '';
  }

  updateThemeButton(mode: ThemeMode): void {
    const btn = this.root.querySelector<HTMLButtonElement>('#btn-theme-toggle');
    if (btn) {
      btn.textContent = mode === 'dark' ? '浅色主题' : '深色主题';
    }
  }

  setSubmitting(submitting: boolean): void {
    const btn = this.root.querySelector<HTMLButtonElement>('#btn-submit-task');
    if (btn) {
      btn.disabled = submitting;
      btn.textContent = submitting ? '正在提交...' : '提交计算任务';
    }
  }

  resetSubmitTaskName(): void {
    const nameInput = this.root.querySelector<HTMLInputElement>('#task-name-input');
    if (nameInput) {
      nameInput.value = '';
    }
  }

  render(vo: DashboardViewObject): void {
    if (!this.mounted) {
      return;
    }

    const headerMeta = this.root.querySelector<HTMLElement>('#header-meta');
    if (headerMeta) {
      headerMeta.textContent = `${vo.leaderText} · Rev #${vo.clusterRevision}`;
    }

    const policySelect = this.root.querySelector<HTMLSelectElement>('#policy-select');
    if (policySelect && policySelect.value !== vo.policy) {
      policySelect.value = vo.policy;
    }

    const streamBadge = this.root.querySelector<HTMLElement>('#stream-badge');
    if (streamBadge) {
      streamBadge.textContent = vo.streamConnected ? 'SSE 实时推送已连接' : '轮询同步模式';
      streamBadge.className = vo.streamConnected
        ? 'stream-badge stream-badge--live'
        : 'stream-badge stream-badge--offline';
    }

    this.renderNotice(vo);
    this.renderKpiGrid(vo);
    this.renderNodeTopology(vo.nodes);
    this.renderFilterTabs(vo.statusFilter);
    this.renderTaskTable(vo.tasks, vo.totalTaskCount);
    this.renderDetailDrawer(vo.selectedDetail);
    this.renderBenchmarkModal(vo.benchmarkItems, vo.benchmarkLoading);
  }

  private bindStaticEvents(signal: AbortSignal): void {
    const form = this.root.querySelector<HTMLFormElement>('#submit-task-form');
    form?.addEventListener(
      'submit',
      ev => {
        ev.preventDefault();
        this.submitFormPayload();
      },
      { signal },
    );

    this.root.querySelector('.preset-bar')?.addEventListener(
      'click',
      ev => {
        const btn = (ev.target as HTMLElement).closest<HTMLButtonElement>('[data-preset-name]');
        if (!btn) {
          return;
        }
        const nameInput = this.root.querySelector<HTMLInputElement>('#task-name-input');
        const gpuInput = this.root.querySelector<HTMLInputElement>('#gpu-count-input');
        const workloadSelect = this.root.querySelector<HTMLSelectElement>('#workload-select');
        const suffix = String(Math.floor(100 + Math.random() * 900));
        if (nameInput) {
          nameInput.value = `${btn.dataset.presetName ?? 'gpu-task'}-${suffix}`;
        }
        if (gpuInput && btn.dataset.presetGpu) {
          gpuInput.value = btn.dataset.presetGpu;
        }
        if (workloadSelect && btn.dataset.presetType) {
          workloadSelect.value = btn.dataset.presetType;
        }
      },
      { signal },
    );

    this.root.querySelector<HTMLSelectElement>('#policy-select')?.addEventListener(
      'change',
      ev => {
        const val = (ev.target as HTMLSelectElement).value as SchedulingPolicy;
        this.cb.onPolicyChange(val);
      },
      { signal },
    );

    this.root.querySelector('#btn-reconcile')?.addEventListener(
      'click',
      () => this.cb.onReconcile(),
      { signal },
    );

    this.root.querySelector('#btn-benchmark')?.addEventListener(
      'click',
      () => this.cb.onRunBenchmark(),
      { signal },
    );

    this.root.querySelector('#btn-reset-demo')?.addEventListener(
      'click',
      () => {
        if (window.confirm('确认清空全部演示任务并将 node-a / node-b 恢复为空闲状态？')) {
          this.cb.onResetDemo();
        }
      },
      { signal },
    );

    this.root.querySelector('#btn-theme-toggle')?.addEventListener(
      'click',
      () => this.cb.onToggleTheme(),
      { signal },
    );

    this.root.querySelector('#status-filter-tabs')?.addEventListener(
      'click',
      ev => {
        const btn = (ev.target as HTMLElement).closest<HTMLButtonElement>('[data-filter]');
        if (!btn || !btn.dataset.filter) {
          return;
        }
        this.cb.onFilterChange(btn.dataset.filter as TaskStatus | 'ALL');
      },
      { signal },
    );

    this.root.querySelector<HTMLInputElement>('#task-search-input')?.addEventListener(
      'input',
      ev => {
        this.cb.onSearchChange((ev.target as HTMLInputElement).value);
      },
      { signal },
    );

    this.root.querySelector('#notice-area')?.addEventListener(
      'click',
      ev => {
        if ((ev.target as HTMLElement).closest('[data-dismiss-notice]')) {
          this.cb.onDismissNotice();
        }
      },
      { signal },
    );

    this.root.querySelector('#task-tbody')?.addEventListener(
      'click',
      ev => {
        const actionBtn = (ev.target as HTMLElement).closest<HTMLButtonElement>('[data-action]');
        if (actionBtn) {
          ev.stopPropagation();
          const taskId = actionBtn.dataset.taskId;
          if (!taskId) {
            return;
          }
          if (actionBtn.dataset.action === 'complete') {
            this.cb.onCompleteTask(taskId);
          } else if (actionBtn.dataset.action === 'cancel') {
            this.cb.onCancelTask(taskId);
          }
          return;
        }

        const row = (ev.target as HTMLElement).closest<HTMLTableRowElement>('tr[data-task-row]');
        if (row?.dataset.taskRow) {
          this.cb.onSelectTask(row.dataset.taskRow);
        }
      },
      { signal },
    );

    this.root.querySelector('#detail-drawer')?.addEventListener(
      'click',
      ev => {
        const target = ev.target as HTMLElement;
        if (target.id === 'detail-drawer' || target.closest('[data-close-detail]')) {
          this.cb.onCloseDetail();
        }
      },
      { signal },
    );

    this.root.querySelector('#benchmark-modal')?.addEventListener(
      'click',
      ev => {
        const target = ev.target as HTMLElement;
        if (target.id === 'benchmark-modal' || target.closest('[data-close-benchmark]')) {
          this.cb.onCloseBenchmark();
        }
      },
      { signal },
    );
  }

  private submitFormPayload(): void {
    const nameInput = this.root.querySelector<HTMLInputElement>('#task-name-input');
    const gpuInput = this.root.querySelector<HTMLInputElement>('#gpu-count-input');
    const prioritySelect = this.root.querySelector<HTMLSelectElement>('#priority-select');
    const workloadSelect = this.root.querySelector<HTMLSelectElement>('#workload-select');
    const autoSecSelect = this.root.querySelector<HTMLSelectElement>('#auto-sec-select');

    const rawName = nameInput?.value.trim() ?? '';
    if (!rawName) {
      this.cb.onValidationError('请输入有效的任务名称。');
      nameInput?.focus();
      return;
    }

    const rawGpuStr = gpuInput?.value.trim() ?? '';
    const parsedGpu = Number(rawGpuStr);
    if (!rawGpuStr || !Number.isInteger(parsedGpu)) {
      this.cb.onValidationError('申请 GPU 数量必须为整数。');
      gpuInput?.focus();
      return;
    }

    const rawAuto = autoSecSelect?.value ?? '';
    const autoSec = rawAuto ? Number(rawAuto) : null;

    // Pass integer gpu_count (including <=0 or >4 if user explicitly enters it)
    // to backend API as well when testing server-side domain validation, while catching NaN/floats upfront.
    this.cb.onSubmitTask({
      name: rawName,
      gpu_count: parsedGpu,
      priority: (prioritySelect?.value ?? 'NORMAL') as TaskPriority,
      workload_type: (workloadSelect?.value ?? 'training') as WorkloadType,
      auto_complete_sec: autoSec,
    });
  }

  private renderNotice(vo: DashboardViewObject): void {
    const container = this.root.querySelector<HTMLElement>('#notice-area');
    if (!container) {
      return;
    }
    if (!vo.notice) {
      container.innerHTML = '';
      return;
    }
    const codeTag = vo.notice.code
      ? `<span class="notice-banner__code">${escapeHtml(vo.notice.code)}</span>`
      : '';
    container.innerHTML = `
      <div class="notice-banner notice-banner--${vo.notice.tone}" role="alert">
        <div class="notice-banner__body">
          ${codeTag}
          <span>${escapeHtml(vo.notice.message)}</span>
        </div>
        <button type="button" class="notice-banner__close" data-dismiss-notice aria-label="关闭提示">×</button>
      </div>
    `;
  }

  private renderKpiGrid(vo: DashboardViewObject): void {
    const grid = this.root.querySelector<HTMLElement>('#kpi-grid');
    if (!grid) {
      return;
    }
    const s = vo.summary;
    grid.innerHTML = `
      <article class="kpi-card">
        <span class="kpi-card__label">集群总 GPU 容量</span>
        <strong class="kpi-card__value">${s.total_gpus} <small>卡</small></strong>
        <span class="kpi-card__meta">${s.ready_nodes}/${s.total_nodes} 在线节点 (node-a:4, node-b:2)</span>
      </article>
      <article class="kpi-card kpi-card--accent">
        <span class="kpi-card__label">已分配 / 空闲 GPU</span>
        <strong class="kpi-card__value">${s.used_gpus} <small>已用</small> / ${s.free_gpus} <small>空闲</small></strong>
        <span class="kpi-card__meta">实时算力利用率 ${s.utilization_pct}%</span>
      </article>
      <article class="kpi-card kpi-card--success">
        <span class="kpi-card__label">RUNNING 运行中任务</span>
        <strong class="kpi-card__value">${s.running_tasks}</strong>
        <span class="kpi-card__meta">累计调度轮次 ${s.schedule_cycles_total} 次</span>
      </article>
      <article class="kpi-card kpi-card--warning">
        <span class="kpi-card__label">QUEUED 等待队列</span>
        <strong class="kpi-card__value">${s.queued_tasks}</strong>
        <span class="kpi-card__meta">已完成 ${s.completed_tasks} · 已取消 ${s.canceled_tasks}</span>
      </article>
    `;
  }

  private renderNodeTopology(nodes: NodeCardViewObject[]): void {
    const container = this.root.querySelector<HTMLElement>('#node-topology');
    if (!container) {
      return;
    }
    if (nodes.length === 0) {
      container.innerHTML = `<div class="empty-hint">正在加载集群节点拓扑...</div>`;
      return;
    }

    container.innerHTML = nodes
      .map(node => {
        const slotsHtml = node.slots
          .map(slot => {
            if (slot.occupied) {
              return `
                <div class="gpu-slot gpu-slot--busy">
                  <div class="gpu-slot__top">
                    <span class="gpu-slot__index">${escapeHtml(slot.slotLabel)}</span>
                    <span class="gpu-slot__state">BUSY</span>
                  </div>
                  <div class="gpu-slot__task-id">${escapeHtml(slot.taskId ?? '')}</div>
                  <div class="gpu-slot__task-name" title="${escapeHtml(slot.taskName ?? '')}">
                    ${escapeHtml(slot.taskName ?? '')}
                  </div>
                </div>
              `;
            }
            return `
              <div class="gpu-slot gpu-slot--free">
                <div class="gpu-slot__top">
                  <span class="gpu-slot__index">${escapeHtml(slot.slotLabel)}</span>
                  <span class="gpu-slot__state">IDLE</span>
                </div>
                <div class="gpu-slot__idle-text">空闲可分配</div>
              </div>
            `;
          })
          .join('');

        return `
          <article class="node-card">
            <div class="node-card__header">
              <div>
                <div class="node-card__title-row">
                  <h3 class="node-card__name">${escapeHtml(node.nodeId)}</h3>
                  <span class="node-badge">${escapeHtml(node.gpuModel)}</span>
                </div>
                <p class="node-card__sub">已占用 ${node.usedGpus} / ${node.totalGpus} GPU · 剩余连续可分 ${node.freeGpus} 卡</p>
              </div>
              <strong class="node-card__pct">${node.usageRatioPct}%</strong>
            </div>
            <div class="progress-bar" role="progressbar" aria-valuenow="${node.usageRatioPct}" aria-valuemin="0" aria-valuemax="100">
              <div class="progress-bar__fill" style="width: ${node.usageRatioPct}%"></div>
            </div>
            <div class="gpu-slot-grid gpu-slot-grid--cols-${node.totalGpus >= 4 ? 4 : 2}">
              ${slotsHtml}
            </div>
          </article>
        `;
      })
      .join('');
  }

  private renderFilterTabs(activeFilter: TaskStatus | 'ALL'): void {
    const buttons = this.root.querySelectorAll<HTMLButtonElement>('#status-filter-tabs [data-filter]');
    buttons.forEach(btn => {
      const isMatch = btn.dataset.filter === activeFilter;
      btn.classList.toggle('tab-btn--active', isMatch);
    });
  }

  private renderTaskTable(tasks: TaskRowViewObject[], totalCount: number): void {
    const desc = this.root.querySelector<HTMLElement>('#task-count-desc');
    if (desc) {
      desc.textContent = `当前筛选展示 ${tasks.length} / 共 ${totalCount} 个任务（点击行查看事件时间线）`;
    }

    const tbody = this.root.querySelector<HTMLElement>('#task-tbody');
    if (!tbody) {
      return;
    }

    if (tasks.length === 0) {
      tbody.innerHTML = `
        <tr>
          <td colspan="7" class="empty-cell">
            暂无匹配任务。可在左侧填写参数或使用“快速填充”提交 4卡 / 2卡 / 1卡 任务体验完整调度链路。
          </td>
        </tr>
      `;
      return;
    }

    tbody.innerHTML = tasks
      .map(task => {
        const statusCls = `status-pill status-pill--${task.status.toLowerCase()}`;
        const prioCls = `prio-tag prio-tag--${task.priority.toLowerCase()}`;
        const rowCls = task.isSelected ? 'task-row task-row--selected' : 'task-row';

        const completeBtn = task.canComplete
          ? `<button type="button" class="btn btn--xs btn--success" data-action="complete" data-task-id="${escapeHtml(task.taskId)}">完成</button>`
          : '';
        const cancelBtn = task.canCancel
          ? `<button type="button" class="btn btn--xs btn--danger" data-action="cancel" data-task-id="${escapeHtml(task.taskId)}">取消</button>`
          : '';
        const terminalHint =
          !task.canComplete && !task.canCancel
            ? `<span class="terminal-label">已归档</span>`
            : '';

        return `
          <tr class="${rowCls}" data-task-row="${escapeHtml(task.taskId)}">
            <td>
              <div class="cell-primary">${escapeHtml(task.name)}</div>
              <div class="cell-mono">${escapeHtml(task.taskId)} · ${escapeHtml(task.workloadLabel)} · ${escapeHtml(task.createdAtText)}</div>
            </td>
            <td><span class="gpu-pill">${escapeHtml(task.gpuSpecText)}</span></td>
            <td><span class="${prioCls}">${escapeHtml(task.priorityLabel)}</span></td>
            <td><span class="${statusCls}">${escapeHtml(task.statusLabel)}</span></td>
            <td class="cell-mono">${escapeHtml(task.placementText)}</td>
            <td class="cell-diag">${escapeHtml(task.diagnosticText)}</td>
            <td class="cell-actions">
              ${completeBtn}
              ${cancelBtn}
              ${terminalHint}
            </td>
          </tr>
        `;
      })
      .join('');
  }

  private renderDetailDrawer(detail: TaskDetailViewObject | null): void {
    const drawer = this.root.querySelector<HTMLElement>('#detail-drawer');
    if (!drawer) {
      return;
    }
    if (!detail) {
      drawer.hidden = true;
      drawer.innerHTML = '';
      return;
    }

    drawer.hidden = false;
    const t = detail.task;
    const gpusText =
      t.assigned_node !== null
        ? `${t.assigned_node} [${t.assigned_gpus.map(i => `GPU-${i}`).join(', ')}]`
        : '尚未分配节点';

    const eventsHtml = detail.events
      .map(ev => {
        const ts = new Date(ev.created_at * 1000).toLocaleTimeString('zh-CN', { hour12: false });
        const transition = ev.from_status ? `${ev.from_status} → ${ev.to_status}` : `→ ${ev.to_status}`;
        return `
          <li class="timeline__item">
            <div class="timeline__head">
              <strong>${escapeHtml(ev.event_type)}</strong>
              <span class="cell-mono">${escapeHtml(transition)} · ${escapeHtml(ts)}</span>
            </div>
            <p class="timeline__detail">${escapeHtml(ev.detail)}</p>
          </li>
        `;
      })
      .join('');

    drawer.innerHTML = `
      <div class="drawer-panel" role="dialog" aria-label="任务审计详情">
        <div class="drawer-panel__header">
          <div>
            <h3 class="drawer-panel__title">${escapeHtml(t.name)}</h3>
            <p class="cell-mono">${escapeHtml(t.task_id)} · CAS Version v${t.version}</p>
          </div>
          <button type="button" class="btn btn--ghost" data-close-detail>关闭</button>
        </div>
        <div class="drawer-kv-grid">
          <div><span>当前状态</span><strong>${escapeHtml(t.status)}</strong></div>
          <div><span>GPU 规格</span><strong>${t.gpu_count} 张独占卡</strong></div>
          <div><span>优先级</span><strong>${escapeHtml(t.priority)}</strong></div>
          <div><span>节点与卡槽</span><strong>${escapeHtml(gpusText)}</strong></div>
        </div>
        <h4 class="drawer-section-title">状态机事务事件流 (${detail.events.length})</h4>
        <ol class="timeline">${eventsHtml}</ol>
      </div>
    `;
  }

  private renderBenchmarkModal(
    items: PolicyBenchmarkItemDto[] | null,
    loading: boolean,
  ): void {
    const modal = this.root.querySelector<HTMLElement>('#benchmark-modal');
    if (!modal) {
      return;
    }
    if (!loading && !items) {
      modal.hidden = true;
      modal.innerHTML = '';
      return;
    }

    modal.hidden = false;
    if (loading) {
      modal.innerHTML = `
        <div class="modal-card">
          <h3 class="modal-card__title">正在运行离散事件调度基准评测...</h3>
          <p class="panel__desc">在虚拟时钟下重放 14 组混合训练/推理负载（4卡大模型训练 + 连续 1卡 Agent 推理流）</p>
        </div>
      `;
      return;
    }

    const rowsHtml = (items ?? [])
      .map(item => {
        const highlight = item.policy === 'best_fit_aging' ? ' class="bench-row--best"' : '';
        const label = POLICY_NAMES[item.policy] ?? item.policy;
        return `
          <tr${highlight}>
            <td><strong>${escapeHtml(label)}</strong></td>
            <td>${item.makespan_sec}s</td>
            <td>${item.avg_utilization_pct}%</td>
            <td>${item.avg_wait_sec}s</td>
            <td>${item.max_wait_sec}s</td>
            <td><strong>${item.large_job_wait_sec}s</strong></td>
          </tr>
        `;
      })
      .join('');

    modal.innerHTML = `
      <div class="modal-card" role="dialog" aria-label="调度策略对比结果">
        <div class="drawer-panel__header">
          <div>
            <h3 class="modal-card__title">多调度策略定量对比基准测试</h3>
            <p class="panel__desc">相同混合负载（node-a:4卡, node-b:2卡，含长时 2卡推理 + 4卡训练 + 连续 1卡任务流）</p>
          </div>
          <button type="button" class="btn btn--ghost" data-close-benchmark>关闭</button>
        </div>
        <div class="table-wrap">
          <table class="task-table">
            <thead>
              <tr>
                <th>调度算法</th>
                <th>总完成耗时 (Makespan)</th>
                <th>集群平均利用率</th>
                <th>平均等待时间</th>
                <th>最大尾部等待</th>
                <th>4-GPU 大任务等待</th>
              </tr>
            </thead>
            <tbody>${rowsHtml}</tbody>
          </table>
        </div>
        <p class="bench-note">
          结论：<strong>FIFO</strong> 受队首大任务阻塞（HoL Blocking）及 First-Fit 节点碎片影响，总耗时最长、利用率最低；
          <strong>纯 Best-Fit</strong> 虽加快了 1 卡小任务周转，但连续到达的小任务导致 4-GPU 训练任务长期饥饿（等待 36s）；
          <strong>Best-Fit + Aging</strong> 兼顾节点防碎片打包与目标节点预留排空，取得最短总耗时与最高集群利用率，同时消除大任务饥饿。
        </p>
      </div>
    `;
  }
}

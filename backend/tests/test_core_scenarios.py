"""Automated verification of all 6 mandatory correctness scenarios (Task 3)."""

from __future__ import annotations

import pytest
from httpx import AsyncClient


@pytest.mark.asyncio
async def test_mandatory_lifecycle_and_auto_reschedule(api_client: AsyncClient) -> None:
    """Scenarios 1-4: 4-GPU -> node-a, 2-GPU -> node-b, 1-GPU -> QUEUED, complete -> auto-run."""
    # 1. Submit 4-GPU task -> allocated to node-a
    r1 = await api_client.post("/api/v1/tasks", json={"name": "dit-pretrain-4g", "gpu_count": 4})
    assert r1.status_code == 201
    t1 = r1.json()["task"]
    assert t1["status"] == "RUNNING"
    assert t1["assigned_node"] == "node-a"
    assert t1["assigned_gpus"] == [0, 1, 2, 3]

    # 2. Submit 2-GPU task -> allocated to node-b
    r2 = await api_client.post("/api/v1/tasks", json={"name": "vlm-finetune-2g", "gpu_count": 2})
    assert r2.status_code == 201
    t2 = r2.json()["task"]
    assert t2["status"] == "RUNNING"
    assert t2["assigned_node"] == "node-b"
    assert t2["assigned_gpus"] == [0, 1]

    # Verify cluster is now 100% utilized (6/6 GPUs allocated)
    cluster_full = (await api_client.get("/api/v1/cluster")).json()
    assert cluster_full["summary"]["used_gpus"] == 6
    assert cluster_full["summary"]["free_gpus"] == 0

    # 3. Submit 1-GPU task -> insufficient resources -> enters QUEUED
    r3 = await api_client.post("/api/v1/tasks", json={"name": "agent-infer-1g", "gpu_count": 1})
    assert r3.status_code == 201
    t3 = r3.json()["task"]
    assert t3["status"] == "QUEUED"
    assert t3["assigned_node"] is None
    assert t3["assigned_gpus"] == []
    assert t3["queue_reason"] is not None and "不足" in t3["queue_reason"]

    # 4. Complete first task (4-GPU on node-a) -> releases 4 GPUs & auto-schedules t3!
    comp = await api_client.post(f"/api/v1/tasks/{t1['task_id']}/complete")
    assert comp.status_code == 200
    comp_body = comp.json()
    assert comp_body["task"]["status"] == "COMPLETED"
    assert comp_body["released_gpus"] == 4
    assert comp_body["scheduled_task_ids"] == [t3["task_id"]]

    # Verify t3 is now RUNNING on node-a and cluster free GPUs = 3 (node-a: 3 free, node-b: 0 free)
    t3_detail = (await api_client.get(f"/api/v1/tasks/{t3['task_id']}")).json()
    assert t3_detail["task"]["status"] == "RUNNING"
    assert t3_detail["task"]["assigned_node"] == "node-a"
    assert t3_detail["task"]["assigned_gpus"] == [0]
    event_types = [ev["event_type"] for ev in t3_detail["events"]]
    assert event_types == ["SUBMITTED", "SCHEDULED"]

    cluster_after = (await api_client.get("/api/v1/cluster")).json()
    assert cluster_after["summary"]["used_gpus"] == 3
    assert cluster_after["summary"]["free_gpus"] == 3


@pytest.mark.asyncio
async def test_idempotent_complete_and_cancel_never_double_release(
    api_client: AsyncClient,
) -> None:
    """Scenario 5: Repeated complete/cancel must NEVER double-free GPUs or steal active slots."""
    t1 = (await api_client.post("/api/v1/tasks", json={"name": "job-a1", "gpu_count": 2})).json()[
        "task"
    ]
    t2 = (await api_client.post("/api/v1/tasks", json={"name": "job-a2", "gpu_count": 4})).json()[
        "task"
    ]
    t3 = (
        await api_client.post("/api/v1/tasks", json={"name": "job-queued", "gpu_count": 2})
    ).json()["task"]

    assert t1["status"] == "RUNNING" and t1["assigned_node"] == "node-b"
    assert t2["status"] == "RUNNING" and t2["assigned_node"] == "node-a"
    assert t3["status"] == "QUEUED"

    # First completion of t1 frees node-b (2 GPUs), which immediately schedules t3 onto node-b!
    first_complete = await api_client.post(f"/api/v1/tasks/{t1['task_id']}/complete")
    assert first_complete.status_code == 200
    assert first_complete.json()["released_gpus"] == 2
    assert first_complete.json()["idempotent_noop"] is False
    assert first_complete.json()["scheduled_task_ids"] == [t3["task_id"]]

    # Cluster is back to 6/6 used (t2 on node-a, t3 on node-b).
    # Repeating complete on t1 must be a safe idempotent no-op and MUST NOT touch node-b's GPUs!
    for _ in range(3):
        dup_complete = await api_client.post(f"/api/v1/tasks/{t1['task_id']}/complete")
        assert dup_complete.status_code == 200
        assert dup_complete.json()["idempotent_noop"] is True
        assert dup_complete.json()["released_gpus"] == 0

    # Cross-terminal action (canceling an already COMPLETED task) fails closed with 409
    cross_cancel = await api_client.post(f"/api/v1/tasks/{t1['task_id']}/cancel")
    assert cross_cancel.status_code == 409
    assert cross_cancel.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

    # Verify t3 on node-b and t2 on node-a still hold all 6 GPUs safely!
    snap = (await api_client.get("/api/v1/cluster")).json()
    assert snap["summary"]["used_gpus"] == 6
    assert snap["summary"]["free_gpus"] == 0

    # Submit a queued task t4, test canceling QUEUED task twice, and completing QUEUED task
    t4 = (await api_client.post("/api/v1/tasks", json={"name": "job-q4", "gpu_count": 1})).json()[
        "task"
    ]
    assert t4["status"] == "QUEUED"

    premature_complete = await api_client.post(f"/api/v1/tasks/{t4['task_id']}/complete")
    assert premature_complete.status_code == 409

    c1 = await api_client.post(f"/api/v1/tasks/{t4['task_id']}/cancel")
    assert c1.status_code == 200
    assert c1.json()["released_gpus"] == 0
    assert c1.json()["idempotent_noop"] is False

    c2 = await api_client.post(f"/api/v1/tasks/{t4['task_id']}/cancel")
    assert c2.status_code == 200
    assert c2.json()["released_gpus"] == 0
    assert c2.json()["idempotent_noop"] is True


@pytest.mark.asyncio
async def test_invalid_inputs_non_splitting_and_missing_tasks(
    api_client: AsyncClient,
) -> None:
    """Scenario 6: Invalid GPU specs, single-node cap, cross-node non-splitting, and 404s."""
    # Invalid gpu_count <= 0
    zero_resp = await api_client.post("/api/v1/tasks", json={"name": "bad-0", "gpu_count": 0})
    assert zero_resp.status_code == 400
    assert zero_resp.json()["error"]["code"] == "INVALID_GPU_COUNT"

    neg_resp = await api_client.post("/api/v1/tasks", json={"name": "bad-neg", "gpu_count": -3})
    assert neg_resp.status_code == 400

    # Non-integer / boolean gpu_count rejected by strict schema
    float_resp = await api_client.post("/api/v1/tasks", json={"name": "bad-f", "gpu_count": 1.5})
    assert float_resp.status_code == 422

    bool_resp = await api_client.post("/api/v1/tasks", json={"name": "bad-b", "gpu_count": True})
    assert bool_resp.status_code == 422

    # Blank name rejected
    blank_resp = await api_client.post("/api/v1/tasks", json={"name": "   ", "gpu_count": 1})
    assert blank_resp.status_code == 400
    assert blank_resp.json()["error"]["code"] == "EMPTY_TASK_NAME"

    # Exceeds max single-node capacity (cluster has 6 total GPUs, but max node-a is 4)
    over_node = await api_client.post("/api/v1/tasks", json={"name": "bad-5g", "gpu_count": 5})
    assert over_node.status_code == 400
    assert over_node.json()["error"]["code"] == "EXCEEDS_MAX_NODE_GPUS"

    # Missing task operations -> 404
    for method, path in [
        ("GET", "/api/v1/tasks/task-9999"),
        ("POST", "/api/v1/tasks/task-9999/complete"),
        ("POST", "/api/v1/tasks/task-9999/cancel"),
    ]:
        resp = await api_client.request(method, path)
        assert resp.status_code == 404
        assert resp.json()["error"]["code"] == "TASK_NOT_FOUND"

    # Cross-node fragmentation: 1 free GPU on node-b + 1 free GPU on node-a (2 total free)
    # Order: 1-GPU goes to node-b (Best-Fit: 2-1=1 < 4-1=3), then 3-GPU goes to node-a (4-3=1).
    # Submitting a 2-GPU task MUST NOT split across nodes -> must enter QUEUED!
    await api_client.post("/api/v1/tasks", json={"name": "occupy-b1", "gpu_count": 1})
    await api_client.post("/api/v1/tasks", json={"name": "occupy-a3", "gpu_count": 3})

    frag_resp = await api_client.post(
        "/api/v1/tasks", json={"name": "cannot-split-2g", "gpu_count": 2}
    )
    assert frag_resp.status_code == 201
    frag_task = frag_resp.json()["task"]
    assert frag_task["status"] == "QUEUED"
    assert frag_task["assigned_node"] is None
    assert "跨节点碎片受限" in frag_task["queue_reason"]

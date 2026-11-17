#!/usr/bin/env python3
"""健康状态因果顺序的确定性单元测试（不需要启动服务）。

直接构造 Gateway，用可控的 FakeClient 精确编排探测与故障的返回顺序，
验证：
  1. 故障前发起、故障后才返回的「成功探测」不能推翻故障；
  2. 同节点多轮探测乱序时，旧轮次结论（无论成功/失败）不能覆盖新轮次；
  3. 故障后新发起并成功的探测可以恢复接流；
  4. resume 之前发起的旧探测不能把节点重新置为健康；
  5. 选路只接受「健康且未排空」的节点，状态快照与选路一致。

运行：
  PYLIBS=/tmp/pylibs python3 tests/interleave_unit_test.py
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import sys
from collections import deque
from types import SimpleNamespace

PYLIBS = os.environ.get("PYLIBS", "/tmp/pylibs")
if PYLIBS and os.path.isdir(PYLIBS):
    sys.path.insert(0, PYLIBS)
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "gateway"))

spec = importlib.util.spec_from_file_location(
    "gateway_app", os.path.join(ROOT, "gateway", "app.py")
)
gw_app = importlib.util.module_from_spec(spec)
assert spec.loader is not None
# dataclass 在解析注解时会回查 sys.modules，必须先登记模块
sys.modules[spec.name] = gw_app
spec.loader.exec_module(gw_app)

NodeState = gw_app.NodeState
Gateway = gw_app.Gateway

import httpx  # noqa: E402

passed = 0
failed = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global passed, failed
    if cond:
        passed += 1
        print(f"  [PASS] {name}")
    else:
        failed += 1
        print(f"  [FAIL] {name} {detail}")


class Gate:
    def __init__(self, status: int = 200, exc: BaseException | None = None) -> None:
        self.status = status
        self.exc = exc
        self.entered = asyncio.Event()
        self.release = asyncio.Event()


class FakeClient:
    """按调用顺序发放 Gate，让测试精确控制每次探测何时返回、返回什么。"""

    def __init__(self) -> None:
        self.gates: deque[Gate] = deque()

    def add(self, status: int = 200, exc: BaseException | None = None) -> Gate:
        gate = Gate(status, exc)
        self.gates.append(gate)
        return gate

    async def get(self, url: str, timeout: float | None = None):
        if not self.gates:
            raise AssertionError(f"未预期的探测请求: {url}")
        gate = self.gates.popleft()
        gate.entered.set()
        await gate.release.wait()
        if gate.exc is not None:
            raise gate.exc
        return SimpleNamespace(status_code=gate.status)


def make_gateway(*names: str) -> Gateway:
    nodes = [NodeState(name, f"http://{name}.test") for name in names]
    gw = Gateway(nodes)
    gw.client = FakeClient()
    return gw


async def start_probe(gw: Gateway, node: NodeState, gate: Gate):
    task = asyncio.create_task(gw.probe_one(node))
    await asyncio.wait_for(gate.entered.wait(), 1.0)
    return task


async def test_stale_success_cannot_override_failure() -> None:
    print("== 1. 故障前发起的成功探测，故障后返回不能推翻故障 ==")
    gw = make_gateway("node1")
    node = gw.nodes[0]
    gate = gw.client.add(200)
    task = await start_probe(gw, node, gate)

    await gw.mark_unhealthy(node, "上游返回 HTTP 500")
    gate.release.set()
    result = await task

    check("节点保持不健康", node.healthy is False, str(result))
    check("旧探测被判定为丢弃", result["applied"] is False, str(result))
    check("丢弃原因是 epoch 变化", "epoch" in (result["discard_reason"] or ""), str(result))
    check("丢弃计数 +1", node.probes_discarded == 1, str(node.probes_discarded))
    check("健康原因仍是请求失败", node.health_reason.startswith("请求失败"), node.health_reason)
    check("状态快照 eligible=False", node.snapshot()["eligible"] is False)


async def test_highest_round_stale_after_failure() -> None:
    print("== 2. 故障发生时已有更高轮次探测在途，其成功结论仍须作废 ==")
    gw = make_gateway("node1")
    node = gw.nodes[0]
    g1 = gw.client.add(200)
    t1 = await start_probe(gw, node, g1)
    g2 = gw.client.add(200)
    t2 = await start_probe(gw, node, g2)
    check("两轮探测轮次递增", node.probe_round == 2, str(node.probe_round))

    # 两轮都发起于故障之前；故障随后发生
    await gw.mark_unhealthy(node, "上游返回 HTTP 500")
    g2.release.set()
    r2 = await t2
    check("轮次更新的旧探测也被 epoch 拦截", r2["applied"] is False, str(r2))
    check("没有任何探测结论被采纳", node.last_applied_probe_round == 0, str(node.last_applied_probe_round))
    check("节点保持不健康", node.healthy is False)

    g1.release.set()
    r1 = await t1
    check("更早轮次同样被丢弃", r1["applied"] is False, str(r1))
    check("丢弃计数为 2", node.probes_discarded == 2, str(node.probes_discarded))


async def test_out_of_order_newer_failure_wins() -> None:
    print("== 3. 多轮探测乱序：旧的成功结论不能覆盖更新的失败结论 ==")
    gw = make_gateway("node1")
    node = gw.nodes[0]
    g_old = gw.client.add(200)
    t_old = await start_probe(gw, node, g_old)
    g_new = gw.client.add(503)
    t_new = await start_probe(gw, node, g_new)

    g_new.release.set()
    r_new = await t_new
    check("新轮次失败结论被采纳", r_new["applied"] is True and node.healthy is False, str(r_new))
    applied_round = node.last_applied_probe_round

    g_old.release.set()
    r_old = await t_old
    check("旧轮次成功结论被丢弃", r_old["applied"] is False, str(r_old))
    check("丢弃原因是轮次过旧", "旧轮次" in (r_old["discard_reason"] or ""), str(r_old))
    check("健康状态仍为不健康", node.healthy is False)
    check("已采纳轮次不被回退", node.last_applied_probe_round == applied_round, str(node.last_applied_probe_round))
    check("最近结论仍记录旧探测（便于排障）", node.last_attempt_ok is True)
    check("但该结论 applied=False", node.last_attempt_applied is False)


async def test_out_of_order_newer_success_wins() -> None:
    print("== 4. 多轮探测乱序：旧的失败结论不能覆盖更新的成功结论 ==")
    gw = make_gateway("node1")
    node = gw.nodes[0]
    g_old = gw.client.add(exc=httpx.ConnectError("old probe boom"))
    t_old = await start_probe(gw, node, g_old)
    g_new = gw.client.add(200)
    t_new = await start_probe(gw, node, g_new)

    g_new.release.set()
    r_new = await t_new
    check("新轮次成功结论被采纳", r_new["applied"] is True and node.healthy is True, str(r_new))

    g_old.release.set()
    r_old = await t_old
    check("旧轮次失败结论被丢弃", r_old["applied"] is False, str(r_old))
    check("节点保持健康可用", node.healthy is True and node.can_serve() is True)
    check("失败尝试仍可在状态中看到", node.last_attempt_ok is False and node.last_attempt_applied is False)


async def test_fresh_success_after_failure_recovers() -> None:
    print("== 5. 故障后新发起并成功的探测可恢复接流 ==")
    gw = make_gateway("node1")
    node = gw.nodes[0]
    await gw.mark_unhealthy(node, "上游返回 HTTP 500")
    check("前置条件：不健康", node.healthy is False)

    gate = gw.client.add(200)
    task = await start_probe(gw, node, gate)
    gate.release.set()
    result = await task
    check("新探测结论被采纳", result["applied"] is True, str(result))
    check("节点恢复健康", node.healthy is True)
    check("节点重新可接流", node.snapshot()["eligible"] is True)
    picked = await gw.pick_node()
    check("选路立即能选中该节点", picked is node, str(picked))
    await gw.release_node(node, True)


async def test_resume_discards_pre_resume_probe() -> None:
    print("== 6. resume 之前发起的旧成功探测不能恢复接流 ==")
    gw = make_gateway("node1")
    node = gw.nodes[0]
    await gw.drain(node, 0)
    check("前置条件：节点排空中", node.draining is True)

    g_old = gw.client.add(200)
    t_old = await start_probe(gw, node, g_old)

    g_resume = gw.client.add(503)
    resume_task = asyncio.create_task(gw.resume(node))
    await asyncio.wait_for(g_resume.entered.wait(), 1.0)
    g_resume.release.set()
    await resume_task
    check("resume 清除了排空", node.draining is False)
    check("resume 自身的失败探测使节点不可接流", node.healthy is False)

    g_old.release.set()
    r_old = await t_old
    check("resume 之前的成功探测被丢弃", r_old["applied"] is False, str(r_old))
    check("丢弃原因是 epoch 变化", "epoch" in (r_old["discard_reason"] or ""), str(r_old))
    check("节点仍不健康且不接流", node.healthy is False and node.can_serve() is False)

    gate = gw.client.add(200)
    task = await start_probe(gw, node, gate)
    gate.release.set()
    await task
    check("resume 之后新发起的成功探测恢复接流", node.healthy is True and node.can_serve() is True)


async def test_pick_node_and_snapshot_consistency() -> None:
    print("== 7. 选路与状态快照一致：排空节点永不接新请求 ==")
    gw = make_gateway("node1", "node2")
    n1, n2 = gw.nodes
    n1.healthy = True
    n2.healthy = True
    n2.draining = True

    picked = await gw.pick_node()
    check("轮询跳过排空节点", picked is n1, str(picked))
    await gw.release_node(n1, True)
    picked = await gw.pick_node()
    check("重复选路仍只有 node1", picked is n1, str(picked))
    await gw.release_node(n1, True)
    snapshot = {n.name: n.snapshot() for n in gw.nodes}
    check("状态快照 eligible 与实际选路一致",
          snapshot["node1"]["eligible"] is True
          and snapshot["node2"]["eligible"] is False
          and snapshot["node2"]["draining"] is True,
          str(snapshot))

    n1.healthy = False
    check("全部不可接流时选路返回 None", await gw.pick_node() is None)

    n1.healthy = True
    n1.draining = True
    check("健康但排空同样不被选中", await gw.pick_node() is None)


async def main() -> int:
    await test_stale_success_cannot_override_failure()
    await test_highest_round_stale_after_failure()
    await test_out_of_order_newer_failure_wins()
    await test_out_of_order_newer_success_wins()
    await test_fresh_success_after_failure_recovers()
    await test_resume_discards_pre_resume_probe()
    await test_pick_node_and_snapshot_consistency()
    print(f"\n==== 结果: {passed} passed, {failed} failed ====")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

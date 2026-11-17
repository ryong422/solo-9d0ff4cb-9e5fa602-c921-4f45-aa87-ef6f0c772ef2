"""HTTP 入口网关（FastAPI + httpx）。

职责：
  * 仅转发 GET 请求到上游，按轮询（round-robin）选择「健康且未排空」的节点；
  * 周期性主动探测上游，探测结论只影响健康标志，绝不改动人工排空标志；
  * 健康状态按因果顺序收敛：故障前发起、故障后才返回的旧探测不能推翻故障；
    同节点多轮探测乱序返回时，旧轮次结论不能覆盖新轮次结论；
  * 提供排空 / 恢复 / 状态管理 API；所有节点都不可接流时返回 503；
  * 排空期间新请求不再进入该节点，已在途的请求继续等待原响应返回；
  * 排空 API 阻塞到在途请求全部结束后才报告 drained=true；
  * 超时 / 连接错误 / 5xx 不虚报成功，并同步刷新健康状态，在途计数靠 try/finally 保证准确。
"""
from __future__ import annotations

import asyncio
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Optional

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

# ----------------------------- 配置 -----------------------------

UPSTREAMS_RAW = os.environ.get(
    "UPSTREAMS",
    "node1=http://upstream1:8000,node2=http://upstream2:8000",
)
PROBE_INTERVAL = float(os.environ.get("PROBE_INTERVAL", "2.0"))
PROBE_TIMEOUT = float(os.environ.get("PROBE_TIMEOUT", "1.5"))
REQUEST_TIMEOUT = float(os.environ.get("REQUEST_TIMEOUT", "15.0"))
DRAIN_DEFAULT_TIMEOUT = float(os.environ.get("DRAIN_DEFAULT_TIMEOUT", "30.0"))

# 透传响应时需要剥离的逐跳（hop-by-hop）头
_HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "content-length",
    "content-encoding",
}


def _parse_upstreams(raw: str) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        name, _, url = item.partition("=")
        if not _:
            raise ValueError(f"非法 UPSTREAMS 条目: {item!r}，应为 name=url")
        out.append((name.strip(), url.strip().rstrip("/")))
    if not out:
        raise ValueError("至少需要配置一个上游节点")
    return out


# ----------------------------- 节点状态 -----------------------------

@dataclass
class NodeState:
    name: str
    base_url: str
    # 健康标志：只由「被采纳的探测结论」和请求失败降级写入
    healthy: bool = False
    # 排空标志：只由人工 drain/resume 写入，探测永不触碰
    draining: bool = False
    inflight: int = 0
    rr_hits: int = 0
    success_count: int = 0
    failure_count: int = 0

    # ---- 健康状态的因果顺序控制 ----
    # health_epoch：每次「权威健康事件」递增（请求失败降级、resume 重置）。
    # 探测在发起时记录 epoch；完成时 epoch 已变，说明探测发起后发现了更新的
    # 故障/重置，旧探测结论必须丢弃，绝不允许它把节点重新置为健康。
    health_epoch: int = 0
    # probe_round：同节点每发起一轮探测就分配一个严格递增的序号。
    # 只有轮次大于「已采纳轮次」的结论才能落地，防止多轮探测乱序返回时
    # 早发起的旧结论覆盖后发起的新结论。
    probe_round: int = 0
    last_applied_probe_round: int = 0

    # 最近一次「已采纳」的探测结论（真正驱动 healthy 的结论）
    last_probe_at: Optional[float] = None
    last_probe_ok: Optional[bool] = None
    last_probe_detail: str = "尚未探测"
    # 最近一次完成的探测尝试（无论是否被采纳），用于排障
    last_attempt_at: Optional[float] = None
    last_attempt_ok: Optional[bool] = None
    last_attempt_detail: str = "尚未探测"
    last_attempt_round: int = 0
    last_attempt_applied: Optional[bool] = None
    probes_started: int = 0
    probes_applied: int = 0
    probes_discarded: int = 0
    last_discarded_at: Optional[float] = None
    last_discarded_detail: str = ""

    # 最近一次权威健康事件，便于状态 API 解释「为什么当前不接流」
    health_reason: str = "等待首次探测"
    last_failure_at: Optional[float] = None
    last_failure_detail: str = ""
    last_change_at: float = field(default_factory=time.time)

    def can_serve(self) -> bool:
        return self.healthy and not self.draining

    def snapshot(self) -> dict:
        return {
            "name": self.name,
            "base_url": self.base_url,
            "healthy": self.healthy,
            "draining": self.draining,
            "eligible": self.can_serve(),
            "health_reason": self.health_reason,
            "health_epoch": self.health_epoch,
            "probe_round": self.probe_round,
            "inflight": self.inflight,
            "rr_hits": self.rr_hits,
            "success_count": self.success_count,
            "failure_count": self.failure_count,
            "last_probe_at": self.last_probe_at,
            "last_probe_ok": self.last_probe_ok,
            "last_probe_detail": self.last_probe_detail,
            "last_applied_probe_round": self.last_applied_probe_round,
            "last_attempt_at": self.last_attempt_at,
            "last_attempt_ok": self.last_attempt_ok,
            "last_attempt_detail": self.last_attempt_detail,
            "last_attempt_round": self.last_attempt_round,
            "last_attempt_applied": self.last_attempt_applied,
            "probes_started": self.probes_started,
            "probes_applied": self.probes_applied,
            "probes_discarded": self.probes_discarded,
            "last_discarded_at": self.last_discarded_at,
            "last_discarded_detail": self.last_discarded_detail,
            "last_failure_at": self.last_failure_at,
            "last_failure_detail": self.last_failure_detail,
        }


class Gateway:
    def __init__(self, nodes: list[NodeState]) -> None:
        self.nodes = nodes
        self._by_name = {n.name: n for n in nodes}
        # 一把条件变量保护所有节点状态；请求结束 / 排空等待都在其上通知
        self.cond = asyncio.Condition()
        self._rr = 0
        self.client: Optional[httpx.AsyncClient] = None
        self._probe_task: Optional[asyncio.Task] = None

    def get(self, name: str) -> Optional[NodeState]:
        return self._by_name.get(name)

    async def pick_node(self) -> Optional[NodeState]:
        """轮询选取健康且未排空的节点，并立即登记在途计数。"""
        async with self.cond:
            n = len(self.nodes)
            for offset in range(n):
                idx = (self._rr + offset) % n
                node = self.nodes[idx]
                if node.can_serve():
                    self._rr = (idx + 1) % n
                    node.inflight += 1
                    node.rr_hits += 1
                    return node
            return None

    async def release_node(self, node: NodeState, ok: bool) -> None:
        async with self.cond:
            node.inflight -= 1
            if ok:
                node.success_count += 1
            else:
                node.failure_count += 1
            # 在途归零可能让 drain 等待者满足条件
            self.cond.notify_all()

    async def mark_unhealthy(self, node: NodeState, detail: str) -> None:
        """请求失败时的即时降级；只改健康标志，不动 draining。

        这是一次「权威健康事件」：递增 health_epoch，使所有在此刻之前发起的
        探测结论作废。故障前发出、故障后才返回的旧探测（尤其成功探测）因此
        无法把节点重新置为健康。
        """
        async with self.cond:
            node.health_epoch += 1
            node.healthy = False
            node.health_reason = f"请求失败: {detail}"
            node.last_failure_at = time.time()
            node.last_failure_detail = detail
            node.last_change_at = time.time()

    async def probe_one(self, node: NodeState) -> dict:
        """对单个节点做主动探测。

        结论能否落地由两把「因果顺序」尺子决定：
          * epoch：发起后若出现更新的权威健康事件（请求失败 / resume），丢弃。
            典型场景是故障前发出、故障后才返回的旧成功探测。
          * round：同节点并发/多轮探测乱序返回时，只接受轮次更新的结论；
            典型场景是先发起的慢探测晚于后一次探测返回。
        成功只置 healthy=True，绝不解除 draining。
        """
        assert self.client is not None
        async with self.cond:
            node.probe_round += 1
            round_id = node.probe_round
            epoch_at_start = node.health_epoch
            node.probes_started += 1

        try:
            resp = await self.client.get(
                f"{node.base_url}/", timeout=PROBE_TIMEOUT
            )
            ok = resp.status_code < 500
            detail = f"HTTP {resp.status_code}"
        except httpx.TimeoutException as exc:
            ok, detail = False, f"探测超时: {type(exc).__name__}"
        except httpx.RequestError as exc:
            ok, detail = False, f"探测连接错误: {type(exc).__name__}: {str(exc)[:100]}"
        except Exception as exc:  # 探测失败不能让调度循环崩溃
            ok, detail = False, f"探测异常: {type(exc).__name__}: {str(exc)[:100]}"

        async with self.cond:
            finished_at = time.time()
            node.last_attempt_at = finished_at
            node.last_attempt_ok = ok
            node.last_attempt_detail = detail
            node.last_attempt_round = round_id

            discard_reason: Optional[str] = None
            if epoch_at_start != node.health_epoch:
                discard_reason = (
                    f"探测发起后出现了更新的健康事件"
                    f"（epoch {epoch_at_start} -> {node.health_epoch}）"
                )
            elif round_id <= node.last_applied_probe_round:
                discard_reason = (
                    f"旧轮次探测晚到（round {round_id} <= "
                    f"已采纳 {node.last_applied_probe_round}）"
                )

            if discard_reason is not None:
                node.last_attempt_applied = False
                node.probes_discarded += 1
                node.last_discarded_at = finished_at
                node.last_discarded_detail = f"{detail}；{discard_reason}"
            else:
                node.last_attempt_applied = True
                node.probes_applied += 1
                # 采纳轮次只增不减：慢探测在途时周期探测可能已推进到更大轮次
                node.last_applied_probe_round = max(
                    node.last_applied_probe_round, round_id
                )
                node.healthy = ok
                node.last_probe_at = finished_at
                node.last_probe_ok = ok
                node.last_probe_detail = detail
                node.health_reason = f"探测结论: {detail}"
                node.last_change_at = finished_at
                # 注意：这里刻意不修改 node.draining

            return {
                "round": round_id,
                "epoch": epoch_at_start,
                "ok": ok,
                "detail": detail,
                "applied": node.last_attempt_applied,
                "discard_reason": discard_reason,
            }

    async def probe_all(self) -> list[dict]:
        results = await asyncio.gather(*(self.probe_one(n) for n in self.nodes))
        return [{"node": n.name, **r} for n, r in zip(self.nodes, results)]

    async def _probe_loop(self) -> None:
        while True:
            try:
                await self.probe_all()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # 探测循环本身不能崩
                print(f"[probe-loop] unexpected error: {exc!r}")
            await asyncio.sleep(PROBE_INTERVAL)

    async def drain(
        self, node: NodeState, timeout: Optional[float]
    ) -> tuple[bool, int]:
        """置排空标志并等待在途清零。返回 (是否排空完成, 剩余在途数)。"""
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else loop.time() + max(timeout, 0.0)
        async with self.cond:
            node.draining = True
            node.last_change_at = time.time()
            while node.inflight > 0:
                if deadline is None:
                    await self.cond.wait()
                    continue
                remaining = deadline - loop.time()
                if remaining <= 0:
                    return False, node.inflight
                # asyncio.Condition.wait 不支持 timeout，用 wait_for 限时等待
                try:
                    await asyncio.wait_for(self.cond.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    pass  # 回到循环重新计算剩余时间 / 在途数
            return True, 0

    async def resume(self, node: NodeState) -> None:
        """恢复接流：先清排空并保守置为不健康，再立即探测，由探测决定能否接流。"""
        async with self.cond:
            node.draining = False
            # 恢复不绕过故障探测：探测结论出来前一律不接流，杜绝状态窗口。
            # 同时递增 epoch，使 resume 之前发起的探测（可能是旧的成功结论）
            # 一律作废；只有 resume 之后发起并完成的探测才有资格恢复接流。
            node.health_epoch += 1
            node.healthy = False
            node.health_reason = "恢复接流，等待重新探测确认"
            node.last_change_at = time.time()
        await self.probe_one(node)


# ----------------------------- 应用生命周期 -----------------------------

gateway = Gateway([NodeState(name, url) for name, url in _parse_upstreams(UPSTREAMS_RAW)])


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with httpx.AsyncClient() as client:
        gateway.client = client
        # 启动先做一轮探测，避免把流量打到未知状态的节点
        await gateway.probe_all()
        gateway._probe_task = asyncio.create_task(gateway._probe_loop())
        try:
            yield
        finally:
            if gateway._probe_task:
                gateway._probe_task.cancel()
                try:
                    await gateway._probe_task
                except asyncio.CancelledError:
                    pass


app = FastAPI(
    title="http-entry-gateway",
    version="1.0.0",
    description=(
        "仅转发 GET 的入口网关：轮询健康且未排空的上游，支持排空/恢复/状态管理，"
        "无可接流节点时返回 503。"
    ),
    lifespan=lifespan,
)


# ----------------------------- 转发接口 -----------------------------

@app.get("/", tags=["meta"])
async def root() -> dict:
    return {
        "service": "http-entry-gateway",
        "proxy": "GET /proxy/{path} 仅支持 GET",
        "admin": [
            "GET  /admin/status",
            "POST /admin/nodes/{name}/drain?timeout=",
            "POST /admin/nodes/{name}/resume",
            "POST /admin/probe",
        ],
    }


@app.get("/proxy/{path:path}", tags=["proxy"])
async def proxy(path: str, request: Request) -> Response:
    node = await gateway.pick_node()
    if node is None:
        return JSONResponse(
            status_code=503,
            content={
                "error": "no_eligible_upstream",
                "detail": "当前没有健康且未排空的上游节点可接流",
            },
        )

    target_url = f"{node.base_url}/{path}"
    ok = False
    try:
        try:
            upstream_resp = await gateway.client.request(
                "GET",
                target_url,
                params=request.query_params,
                timeout=REQUEST_TIMEOUT,
            )
        except httpx.TimeoutException as exc:
            await gateway.mark_unhealthy(node, f"请求超时 {type(exc).__name__}")
            return JSONResponse(
                status_code=504,
                content={"error": "upstream_timeout", "node": node.name},
            )
        except httpx.RequestError as exc:
            await gateway.mark_unhealthy(
                node, f"{type(exc).__name__}: {str(exc)[:100]}"
            )
            return JSONResponse(
                status_code=502,
                content={"error": "upstream_unreachable", "node": node.name},
            )

        # 5xx 视为上游故障：如实透传状态码并降级，绝不虚报成功
        if upstream_resp.status_code >= 500:
            await gateway.mark_unhealthy(
                node, f"上游返回 HTTP {upstream_resp.status_code}"
            )

        ok = upstream_resp.status_code < 500
        headers = {
            k: v
            for k, v in upstream_resp.headers.items()
            if k.lower() not in _HOP_BY_HOP
        }
        headers["X-Gateway"] = "http-entry-gateway"
        headers["X-Upstream-Node"] = node.name
        return Response(
            content=upstream_resp.content,
            status_code=upstream_resp.status_code,
            headers=headers,
            media_type=upstream_resp.headers.get("content-type"),
        )
    finally:
        # 无论成功、失败还是取消，在途计数都必须准确归还
        await gateway.release_node(node, ok)


# 非 GET 方法访问转发路径：FastAPI 自动返回 405 Method Not Allowed


# ----------------------------- 管理接口 -----------------------------

@app.get("/admin/status", tags=["admin"])
async def admin_status() -> dict:
    async with gateway.cond:
        return {
            "probe_interval": PROBE_INTERVAL,
            "request_timeout": REQUEST_TIMEOUT,
            "nodes": [n.snapshot() for n in gateway.nodes],
            "eligible_nodes": [n.name for n in gateway.nodes if n.can_serve()],
        }


@app.post("/admin/nodes/{name}/drain", tags=["admin"])
async def admin_drain(name: str, timeout: Optional[float] = DRAIN_DEFAULT_TIMEOUT):
    """排空节点：立即停止分配新请求，并阻塞等待在途请求全部结束。

    只有在途数归零才返回 drained=true；超时仍有在途请求时返回 202，
    drained=false 且节点继续保持排空状态。
    """
    node = gateway.get(name)
    if node is None:
        return JSONResponse(status_code=404, content={"error": "unknown_node", "name": name})

    drained, inflight = await gateway.drain(node, timeout)
    body = {
        "node": name,
        "draining": True,
        "drained": drained,
        "inflight": inflight,
        "detail": "在途请求已全部结束" if drained else "等待在途请求结束超时，节点仍处于排空中",
    }
    return JSONResponse(status_code=200 if drained else 202, content=body)


@app.post("/admin/nodes/{name}/resume", tags=["admin"])
async def admin_resume(name: str):
    node = gateway.get(name)
    if node is None:
        return JSONResponse(status_code=404, content={"error": "unknown_node", "name": name})

    await gateway.resume(node)
    snap = node.snapshot()
    return {
        "node": name,
        "draining": False,
        "healthy": snap["healthy"],
        "eligible": snap["eligible"],
        "last_probe_detail": snap["last_probe_detail"],
        "detail": "已解除排空；是否可接流以健康探测结论为准",
    }


@app.post("/admin/probe", tags=["admin"])
async def admin_probe() -> dict:
    """手动触发一轮探测。

    探测不会改变任何节点的排空标志。返回每个节点本轮探测的轮次、结论以及
    是否被采纳；若结论晚于更新的健康事件或更晚轮次，会被标记 applied=false。
    """
    probes = await gateway.probe_all()
    async with gateway.cond:
        return {
            "probes": probes,
            "nodes": [n.snapshot() for n in gateway.nodes],
        }

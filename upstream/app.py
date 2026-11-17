"""模拟上游服务：可产生慢请求、可被手动置为故障模式。

管理接口（仅用于测试/演练，不经过网关）：
  GET  /control/state            查看当前模式、探测延迟与在途请求数
  POST /control/mode?mode=...    切换模式: healthy | slow | error | hang
  POST /control/probe_delay?seconds=N
                                 让健康端点延迟 N 秒返回；返回值以「请求进入时」
                                 的模式为准，用于构造「故障前发起、故障后才返回」
                                 或「同节点多轮探测乱序返回」的真实交错。

业务接口:
  GET  /slow?seconds=N            延迟 N 秒后返回（慢请求）
  GET  /echo                      回显请求信息
  GET  /flaky                     按当前模式返回 200 或 500
  GET  /                          健康信息
"""
from __future__ import annotations

import asyncio
import time

from contextlib import asynccontextmanager

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse

# 节点运行模式（演示用的全局状态）
_mode = "healthy"
_probe_delay = 0.0
_inflight = 0
_started = time.time()
_node_id = "unknown"


@asynccontextmanager
async def lifespan(app: FastAPI):
    import os

    global _node_id
    _node_id = os.environ.get("NODE_ID", "unknown")
    yield


app = FastAPI(title="mock-upstream", version="1.0.0", lifespan=lifespan)


@app.get("/")
async def root() -> JSONResponse:
    """健康端点：如实反映节点模式。

    探测延迟只作用于本端点：返回值在「请求进入时」就已按当时的模式决定，
    延迟发生在决定之后、返回之前。因此可以真实构造：
      * 故障前发起的探测（进入时 healthy，200）在故障被发现之后才返回；
      * 同节点两轮探测，先发起的一轮被延迟，后发起的一轮先返回。
    当前模式应查 /control/state（该接口不受模式与延迟影响）。
    """
    mode_at_entry = _mode
    delay = _probe_delay
    if delay > 0:
        await asyncio.sleep(delay)
    if mode_at_entry == "error":
        return JSONResponse(
            status_code=503,
            content={"node": _node_id, "mode_at_entry": mode_at_entry,
                     "inflight": _inflight, "probe_delay": delay,
                     "error": "upstream in error mode"},
        )
    if mode_at_entry == "hang":
        await asyncio.sleep(120)
    return JSONResponse(
        status_code=200,
        content={
            "node": _node_id,
            "mode_at_entry": mode_at_entry,
            "inflight": _inflight,
            "probe_delay": delay,
            "uptime": round(time.time() - _started, 2),
        },
    )


@app.get("/echo")
async def echo(request: Request) -> dict:
    return {
        "node": _node_id,
        "path": "/echo",
        "query_params": dict(request.query_params),
        "headers": {k: v for k, v in request.headers.items()},
    }


@app.get("/slow")
async def slow(seconds: float = Query(2.0, ge=0, le=60)) -> JSONResponse:
    """慢请求：用于验证排空期间在途请求不被截断。"""
    global _inflight
    _inflight += 1
    started = time.time()
    try:
        await asyncio.sleep(seconds)
        if _mode == "error":
            return JSONResponse(
                status_code=500,
                content={"node": _node_id, "error": "upstream in error mode"},
            )
        return JSONResponse(
            status_code=200,
            content={
                "node": _node_id,
                "path": "/slow",
                "slept": round(time.time() - started, 3),
                "requested": seconds,
            },
        )
    finally:
        _inflight -= 1


@app.get("/flaky")
async def flaky() -> JSONResponse:
    """按模式返回：error -> 500；hang -> 挂起（由网关超时兜底）；其余 -> 200。"""
    if _mode == "error":
        return JSONResponse(
            status_code=500,
            content={"node": _node_id, "error": "upstream in error mode"},
        )
    if _mode == "hang":
        # 挂足够久，让网关的请求超时先触发
        await asyncio.sleep(120)
    return JSONResponse(status_code=200, content={"node": _node_id, "ok": True})


@app.get("/control/state")
async def control_state() -> dict:
    return {
        "node": _node_id,
        "mode": _mode,
        "probe_delay": _probe_delay,
        "inflight": _inflight,
    }


@app.post("/control/mode")
async def set_mode(mode: str = Query(..., pattern="^(healthy|slow|error|hang)$")) -> dict:
    global _mode
    old = _mode
    _mode = mode
    return {"node": _node_id, "previous_mode": old, "mode": _mode}


@app.post("/control/probe_delay")
async def set_probe_delay(
    seconds: float = Query(0.0, ge=0, le=30)
) -> dict:
    """设置健康端点的响应延迟（只影响 GET /，不影响业务/控制接口）。"""
    global _probe_delay
    old = _probe_delay
    _probe_delay = seconds
    return {"node": _node_id, "previous_probe_delay": old, "probe_delay": _probe_delay}

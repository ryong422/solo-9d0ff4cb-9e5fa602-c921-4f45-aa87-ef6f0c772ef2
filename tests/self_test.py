#!/usr/bin/env python3
"""网关本地自测（不依赖 docker，使用 stdlib + 三个 uvicorn 子进程）。

覆盖关键场景：
  1.  轮询分发
  2.  状态 API
  3.  空闲节点排空 -> 立即 drained=true
  4.  排空后新请求不进入该节点
  5.  有在途慢请求时排空 -> 等在途结束才完成，且原响应可取回
  6.  全部不可接流 -> 503
  7.  上游 5xx -> 不虚报成功、节点降级、在途归零
  8.  探测成功不解除排空（交错核心）
  9.  恢复不绕过故障探测（交错核心）
  10. 仅 GET：POST 转发路径返回 405
  11. /docs 可打开
  12. 排空等待超时 -> 202，在途数准确
  13. 上游挂起 -> 网关请求超时 504，不虚报成功、在途归零
  14. 多并发在途请求排空
  15. 未知节点 -> 404
  16. 真实交错：故障前发起、故障后返回的 200 探测不能推翻故障
  17. 真实交错：同节点多轮探测乱序，旧成功结论不能覆盖新失败结论
  18. 排空节点始终不接新流，健康节点照常接流，状态 API 与选路一致
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

PYLIBS = os.environ.get("PYLIBS", "/tmp/pylibs")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PYTHON = sys.executable

GW_PORT = 19080
U1_PORT = 19081
U2_PORT = 19082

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


def http(method: str, url: str, timeout: float = 20.0, data: bytes | None = None):
    """返回 (status, headers, body_text)。4xx/5xx 不抛异常。"""
    req = urllib.request.Request(url, method=method, data=data)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers), resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read().decode()


def jget(url: str, timeout: float = 20.0):
    status, _, body = http("GET", url, timeout)
    return status, json.loads(body)


def wait_ready(url: str, timeout: float = 25.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            status, _, _ = http("GET", url, timeout=2)
            if status == 200:
                return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


def spawn(module_dir: str, port: int, extra_env: dict | None = None):
    # -I 隔离模式会忽略 PYTHONPATH 且不含 cwd，故用 runpy 包装器显式注入依赖与应用目录
    launcher = (
        "import sys,runpy,os;"
        f"sys.path[:0]=[{PYLIBS!r}, os.getcwd()];"
        "sys.argv=['uvicorn']+sys.argv[1:];"
        "runpy.run_module('uvicorn', run_name='__main__')"
    )
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    env.update(extra_env or {})
    proc = subprocess.Popen(
        [PYTHON, "-I", "-c", launcher, "app:app",
         "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"],
        cwd=module_dir,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    return proc


def kill(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        try:
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=8)
        except Exception:
            proc.kill()


def node_status(node: str) -> dict:
    status, body = jget(f"http://127.0.0.1:{GW_PORT}/admin/status")
    assert status == 200
    return next(n for n in body["nodes"] if n["name"] == node)


def set_mode(port: int, mode: str) -> None:
    status, _, body = http("POST", f"http://127.0.0.1:{port}/control/mode?mode={mode}")
    assert status == 200, body


def set_probe_delay(port: int, seconds: float) -> None:
    status, _, body = http(
        "POST", f"http://127.0.0.1:{port}/control/probe_delay?seconds={seconds}"
    )
    assert status == 200, body


def wait_until(pred, timeout: float, interval: float = 0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = pred()
        if value:
            return value
        time.sleep(interval)
    return pred()


def main() -> int:
    procs = []
    try:
        print("== 启动两个上游和网关 ==")
        u1 = spawn(os.path.join(ROOT, "upstream"), U1_PORT, {"NODE_ID": "node1"})
        u2 = spawn(os.path.join(ROOT, "upstream"), U2_PORT, {"NODE_ID": "node2"})
        procs = [u1, u2]
        assert wait_ready(f"http://127.0.0.1:{U1_PORT}/")
        assert wait_ready(f"http://127.0.0.1:{U2_PORT}/")

        gw_env = {
            "UPSTREAMS": f"node1=http://127.0.0.1:{U1_PORT},node2=http://127.0.0.1:{U2_PORT}",
            "PROBE_INTERVAL": "1",
            # 探测超时设得较长：默认 1s 会把构造交错的「慢探测」提前判超时
            "PROBE_TIMEOUT": "4",
            "REQUEST_TIMEOUT": "15",
            "DRAIN_DEFAULT_TIMEOUT": "10",
        }
        gw = spawn(os.path.join(ROOT, "gateway"), GW_PORT, gw_env)
        procs.append(gw)
        assert wait_ready(f"http://127.0.0.1:{GW_PORT}/docs"), "网关启动失败"
        time.sleep(1.2)  # 等首轮探测结果稳定

        # 1. 轮询分发
        print("== 1. 轮询分发 ==")
        seen = []
        for _ in range(4):
            status, body = jget(f"http://127.0.0.1:{GW_PORT}/proxy/echo")
            assert status == 200, body
            seen.append(body["node"])
        check("4 个请求在两节点间交替", seen == ["node1", "node2", "node1", "node2"], str(seen))
        st = node_status("node1")
        check("rr_hits 各 2 次", st["rr_hits"] == 2, str(st))
        check("在途计数已归零", st["inflight"] == 0, str(st))

        # 2. 状态 API 内容
        print("== 2. 状态 API ==")
        status, body = jget(f"http://127.0.0.1:{GW_PORT}/admin/status")
        check("两节点均健康", all(n["healthy"] for n in body["nodes"]))
        check("两节点均未排空", all(not n["draining"] for n in body["nodes"]))
        check("eligible 含两节点", sorted(body["eligible_nodes"]) == ["node1", "node2"])

        # 3. 空闲节点排空立即完成
        print("== 3. 空闲节点排空 ==")
        status, _, body = http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node1/drain?timeout=5")
        b = json.loads(body)
        check("排空返回 200", status == 200, body)
        check("drained=true", b.get("drained") is True, body)
        check("inflight=0", b.get("inflight") == 0, body)
        st = node_status("node1")
        check("状态显示 draining", st["draining"] is True and st["eligible"] is False)

        # 4. 排空后新请求不进入 node1
        print("== 4. 排空后新请求只去 node2 ==")
        nodes = set()
        for _ in range(3):
            status, body = jget(f"http://127.0.0.1:{GW_PORT}/proxy/echo")
            nodes.add(body["node"])
        check("新请求全部落在 node2", nodes == {"node2"}, str(nodes))

        # 5. 在途慢请求 + 排空交错：排空等在途结束，原响应可取回
        print("== 5. 在途慢请求期间排空 node2 ==")
        result = {}

        def slow_call():
            result["status"], _, result["body"] = http(
                "GET", f"http://127.0.0.1:{GW_PORT}/proxy/slow?seconds=3", timeout=20
            )

        t = threading.Thread(target=slow_call)
        t.start()
        # 等到请求确实进入 node2
        inflight_seen = 0
        deadline = time.time() + 5
        while time.time() < deadline:
            st2 = node_status("node2")
            inflight_seen = max(inflight_seen, st2["inflight"])
            if st2["inflight"] == 1:
                break
            time.sleep(0.1)
        check("慢请求已进入 node2 且 inflight=1", inflight_seen == 1, str(st2))

        drain_started = time.time()
        status, _, body = http(
            "POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node2/drain?timeout=10"
        )
        drain_elapsed = time.time() - drain_started
        b = json.loads(body)
        t.join(timeout=20)
        check("排空请求被在途请求阻塞约 3s", drain_elapsed >= 2.5, f"{drain_elapsed:.2f}s")
        check("排空最终成功 drained=true", status == 200 and b.get("drained") is True, body)
        check("慢请求原响应成功取回 200", result.get("status") == 200, str(result))
        check("响应来自 node2 且内容完整",
              json.loads(result["body"]).get("node") == "node2"
              and json.loads(result["body"]).get("slept", 0) >= 2.5,
              result.get("body"))
        check("结束后两节点在途均为 0",
              all(node_status(n)["inflight"] == 0 for n in ("node1", "node2")))

        # 6. 两节点都排空 -> 503
        print("== 6. 无可用节点返回 503 ==")
        status, _, body = http("GET", f"http://127.0.0.1:{GW_PORT}/proxy/echo")
        check("返回 503", status == 503, body)
        check("503 原因可解释", json.loads(body).get("error") == "no_eligible_upstream", body)

        # 7. 上游 5xx：不虚报成功 + 节点降级 + 在途归零
        print("== 7. 上游故障 (5xx) ==")
        # 先恢复 node1 以便发请求（node2 仍排空）
        status, _, _ = http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node1/resume")
        assert status == 200
        set_mode(U1_PORT, "error")
        time.sleep(1.3)  # 等周期性探测先发现故障
        st = node_status("node1")
        check("探测已将 node1 标记为不健康", st["healthy"] is False, str(st))
        status, _, body = http("GET", f"http://127.0.0.1:{GW_PORT}/proxy/flaky")
        check("无健康节点时返回 503 而非虚假 200", status == 503, body)
        # 临时恢复健康标志位才能真正打到 5xx（模拟请求路径上的失败降级）
        set_mode(U1_PORT, "healthy")
        time.sleep(1.3)
        st = node_status("node1")
        check("探测恢复后 node1 健康", st["healthy"] is True, str(st))
        set_mode(U1_PORT, "error")  # 不等待探测，让请求先撞上 5xx
        status, _, body = http("GET", f"http://127.0.0.1:{GW_PORT}/proxy/flaky")
        check("5xx 状态如实返回", status == 500, f"status={status} body={body}")
        time.sleep(0.3)
        st = node_status("node1")
        check("请求失败后节点即时降级", st["healthy"] is False, str(st))
        check("失败后在途计数仍归零", st["inflight"] == 0, str(st))

        # 8. 交错核心：探测成功不得解除排空
        print("== 8. 探测成功不解除排空 ==")
        set_mode(U1_PORT, "healthy")
        # node1 当前未排空，先排空，再让周期性探测持续成功
        status, _, _ = http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node1/drain?timeout=3")
        assert status == 200
        time.sleep(2.5)  # 跨越至少 2 轮探测，上游为 healthy，探测必然成功
        st = node_status("node1")
        check("多轮探测成功后排空标志仍在", st["draining"] is True, str(st))
        check("探测成功只更新健康位", st["healthy"] is True and st["eligible"] is False, str(st))

        # 9. 交错核心：恢复不绕过故障探测
        print("== 9. 恢复不绕过故障探测 ==")
        set_mode(U1_PORT, "error")
        time.sleep(1.3)  # 探测确认故障
        st_before = node_status("node1")
        check("恢复前 node1 不健康", st_before["healthy"] is False, str(st_before))
        status, _, body = http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node1/resume")
        b = json.loads(body)
        check("resume 清除排空但节点仍不可接流",
              status == 200 and b["draining"] is False and b["eligible"] is False, body)
        st = node_status("node1")
        check("draining=False 且 healthy=False",
              st["draining"] is False and st["healthy"] is False, str(st))
        # 故障节点上请求不会被分配：node2 仍排空 -> 503
        status, _, _ = http("GET", f"http://127.0.0.1:{GW_PORT}/proxy/echo")
        check("故障节点不会被轮询选中 (503)", status == 503)
        # 上游恢复后经探测自动回到可接流
        set_mode(U1_PORT, "healthy")
        time.sleep(1.5)
        st = node_status("node1")
        check("探测恢复后节点重新 eligible", st["eligible"] is True, str(st))
        status, body = jget(f"http://127.0.0.1:{GW_PORT}/proxy/echo")
        check("流量恢复进入 node1", status == 200 and body["node"] == "node1")

        # 10. 仅 GET 转发
        print("== 10. 非 GET 方法被拒 ==")
        status, _, body = http("POST", f"http://127.0.0.1:{GW_PORT}/proxy/echo", data=b"x")
        check("POST 转发路径返回 405", status == 405, f"status={status}")

        # 11. /docs 可打开
        print("== 11. /docs 与 openapi.json ==")
        status, _, body = http("GET", f"http://127.0.0.1:{GW_PORT}/docs")
        check("/docs 返回 200", status == 200 and "swagger" in body.lower())
        status, body = jget(f"http://127.0.0.1:{GW_PORT}/openapi.json")
        paths = body["paths"]
        check("openapi 含管理与转发接口",
              "/admin/nodes/{name}/drain" in paths and "/proxy/{path}" in paths)

        # 12. 排空等待超时：202 + 在途准确
        print("== 12. 排空超时返回 202 ==")
        result12 = {}

        def slow_call12():
            result12["status"], _, result12["body"] = http(
                "GET", f"http://127.0.0.1:{GW_PORT}/proxy/slow?seconds=4", timeout=15
            )

        t12 = threading.Thread(target=slow_call12)
        t12.start()
        deadline = time.time() + 5
        while time.time() < deadline and node_status("node1")["inflight"] != 1:
            time.sleep(0.1)
        status, _, body = http(
            "POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node1/drain?timeout=1"
        )
        b = json.loads(body)
        check("短超时排空返回 202", status == 202, body)
        check("drained=false 且 inflight=1", b.get("drained") is False and b.get("inflight") == 1, body)
        t12.join(timeout=15)
        check("在途慢请求仍拿到完整 200", result12.get("status") == 200, str(result12))
        time.sleep(0.3)
        # 在途归零后再次排空（节点已在排空中）应立即完成
        status, _, body = http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node1/drain?timeout=3")
        b = json.loads(body)
        check("在途归零后排空立即完成", status == 200 and b["drained"] is True, body)

        # 13. 请求超时：重启网关为短超时，上游 hang（探测与业务请求都会挂住）
        print("== 13. 上游挂起 -> 网关 504 超时 ==")
        kill(gw)
        procs.remove(gw)
        short_env = dict(gw_env)
        short_env["REQUEST_TIMEOUT"] = "1"
        gw = spawn(os.path.join(ROOT, "gateway"), GW_PORT, short_env)
        procs.append(gw)
        assert wait_ready(f"http://127.0.0.1:{GW_PORT}/docs")
        set_mode(U1_PORT, "healthy")
        # 等首轮探测把 node1 标记为健康可接流（网关重启后状态全清）
        deadline = time.time() + 8
        while time.time() < deadline and not node_status("node1")["eligible"]:
            time.sleep(0.2)
        check("重启后 node1 经探测恢复可接流", node_status("node1")["eligible"] is True)
        # 切 hang 后立即发请求：赶在下一轮周期探测摘掉它之前验证网关自身的请求超时
        set_mode(U1_PORT, "hang")
        t0 = time.time()
        status, _, body = http("GET", f"http://127.0.0.1:{GW_PORT}/proxy/flaky", timeout=8)
        elapsed = time.time() - t0
        if status == 503:
            # 探测抢先把节点摘掉，则手动恢复后重试一次，确保覆盖请求超时路径
            set_mode(U1_PORT, "healthy")
            deadline = time.time() + 6
            while time.time() < deadline and not node_status("node1")["eligible"]:
                time.sleep(0.2)
            set_mode(U1_PORT, "hang")
            t0 = time.time()
            status, _, body = http("GET", f"http://127.0.0.1:{GW_PORT}/proxy/flaky", timeout=8)
            elapsed = time.time() - t0
        check("挂起请求在约 1s 内返回 504", status == 504 and elapsed < 4,
              f"status={status} elapsed={elapsed:.1f}s body={body}")
        check("未虚报成功", status != 200)
        time.sleep(0.3)
        st = node_status("node1")
        check("超时后在途计数准确归零", st["inflight"] == 0, str(st))
        check("超时后节点被标记不健康", st["healthy"] is False, str(st))
        set_mode(U1_PORT, "healthy")

        # 14. 多个并发在途请求：排空须等全部结束，在途计数全程准确
        print("== 14. 多并发在途请求排空 ==")
        # 恢复正常请求超时并重启网关（清空场景 13 的短超时与节点状态）
        kill(gw)
        procs.remove(gw)
        gw = spawn(os.path.join(ROOT, "gateway"), GW_PORT, gw_env)
        procs.append(gw)
        assert wait_ready(f"http://127.0.0.1:{GW_PORT}/docs")
        deadline = time.time() + 8
        while time.time() < deadline and not node_status("node1")["eligible"]:
            time.sleep(0.2)
        check("重启后 node1 可接流", node_status("node1")["eligible"] is True)
        # 先排空 node2，把流量集中到 node1
        status, _, _ = http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node2/drain?timeout=5")
        assert status == 200
        results14 = []

        def slow_call14(idx: int):
            s, _, b = http("GET", f"http://127.0.0.1:{GW_PORT}/proxy/slow?seconds=3", timeout=20)
            results14.append((idx, s, b))

        threads = [threading.Thread(target=slow_call14, args=(i,)) for i in range(4)]
        for th in threads:
            th.start()
        deadline = time.time() + 5
        while time.time() < deadline and node_status("node1")["inflight"] < 4:
            time.sleep(0.1)
        st = node_status("node1")
        check("4 个在途请求计数准确", st["inflight"] == 4, str(st))
        t0 = time.time()
        status, _, body = http(
            "POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node1/drain?timeout=15"
        )
        elapsed = time.time() - t0
        b = json.loads(body)
        for th in threads:
            th.join(timeout=20)
        check("排空阻塞到全部 4 个在途请求结束", elapsed >= 2.5 and b.get("drained") is True,
              f"elapsed={elapsed:.1f}s body={body}")
        check("4 个慢请求全部取回完整 200",
              len(results14) == 4 and all(s == 200 for _, s, _ in results14),
              str(results14))
        check("全部结束后在途归零", node_status("node1")["inflight"] == 0)

        # 15. 未知节点管理接口返回 404
        print("== 15. 未知节点 404 ==")
        status, _, body = http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/ghost/drain")
        check("排空未知节点返回 404", status == 404, body)
        status, _, body = http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/ghost/resume")
        check("恢复未知节点返回 404", status == 404, body)

        # 16. 真实网络交错 A：故障前发起的成功探测，故障后才返回
        print("== 16. 故障前发起、故障后返回的成功探测不能推翻故障 ==")
        # 清场：两节点恢复健康并解除排空，只留 node1 可接流以便精确控制
        set_mode(U1_PORT, "healthy")
        set_probe_delay(U1_PORT, 0)
        set_mode(U2_PORT, "healthy")
        set_probe_delay(U2_PORT, 0)
        http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node1/resume")
        http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node2/drain?timeout=5")
        wait_until(lambda: node_status("node1")["eligible"], 6)
        check("前置条件：node1 可接流", node_status("node1")["eligible"] is True)
        rounds_before = node_status("node1")["probes_started"]

        # 1) 在节点 healthy 时让探测变慢，等一轮「200 但未返回」的探测在途
        set_probe_delay(U1_PORT, 3)
        wait_until(lambda: node_status("node1")["probes_started"] > rounds_before, 3)
        check("慢探测已在途", node_status("node1")["probes_started"] > rounds_before)
        # 2) 探测还挂在路上时上游进入故障；由真实业务请求（500）先发现故障。
        #    probe_delay 只作用于健康端点，业务请求不受影响，因此能稳定复现
        #    「请求失败摘除节点 -> 旧探测随后才返回 200」的真实顺序。
        set_mode(U1_PORT, "error")
        status, body = jget(f"http://127.0.0.1:{GW_PORT}/proxy/flaky")
        check("故障请求如实返回 500（不虚报成功）",
              status == 500, f"status={status} body={body}")
        st = node_status("node1")
        check("请求失败后 node1 立即降级", st["healthy"] is False, str(st))
        check("降级原因可解释", st["health_reason"].startswith("请求失败"), st["health_reason"])

        # 3) 等那条故障前发起的慢探测返回 200；它必须被丢弃
        wait_until(lambda: node_status("node1")["probes_discarded"] >= 1, 6)
        st = node_status("node1")
        check("旧的成功探测被丢弃", st["probes_discarded"] >= 1, str(st))
        check("节点仍不健康", st["healthy"] is False, str(st))
        check("节点仍不可接流", st["eligible"] is False, str(st))
        check("丢弃结局清晰可查",
              st["last_discarded_detail"] and "epoch" in st["last_discarded_detail"],
              str(st.get("last_discarded_detail")))
        status, _ = jget(f"http://127.0.0.1:{GW_PORT}/proxy/echo")
        check("旧探测返回后流量仍不进入故障节点 (503)", status == 503, str(status))

        # 4) 澄清旧探测的干扰后再让上游修好：故障后新发起的探测可恢复接流
        set_probe_delay(U1_PORT, 0)
        set_mode(U1_PORT, "healthy")
        wait_until(lambda: node_status("node1")["eligible"], 8)
        st = node_status("node1")
        check("故障后新探测成功 -> 节点恢复接流", st["eligible"] is True, str(st))
        st2 = node_status("node1")
        check("恢复来自故障之后采纳的探测",
              st2["last_probe_ok"] is True
              and st2["last_applied_probe_round"] > 0
              and st2["last_attempt_applied"] is True, str(st2))
        status, body = jget(f"http://127.0.0.1:{GW_PORT}/proxy/echo")
        check("流量重新进入 node1", status == 200 and body["node"] == "node1")

        # 17. 真实网络交错 B：同节点多轮探测乱序返回，旧结论不得覆盖新结论
        print("== 17. 同节点多轮探测乱序：旧成功结论不能覆盖新失败结论 ==")
        set_probe_delay(U1_PORT, 0)
        rounds_before = node_status("node1")["probes_started"]
        discarded_before = node_status("node1")["probes_discarded"]
        # 让下一轮探测变慢（进入时 healthy -> 将会 200，但 3s 后才返回）；
        # PROBE_TIMEOUT=4s，确保它不会先被判超时
        set_probe_delay(U1_PORT, 3)
        wait_until(lambda: node_status("node1")["probes_started"] > rounds_before, 3)
        slow_round = node_status("node1")["probe_round"]
        check("慢轮探测已在途", node_status("node1")["probes_started"] > rounds_before)
        # 慢轮仍挂在路上时上游故障；手动探测是更新的一轮，会先返回失败结论
        set_mode(U1_PORT, "error")
        set_probe_delay(U1_PORT, 0)
        status2, _, probe_raw = http(
            "POST", f"http://127.0.0.1:{GW_PORT}/admin/probe", timeout=10
        )
        probe_body = json.loads(probe_raw)
        check("手动探测返回逐节点结论",
              status2 == 200 and "probes" in probe_body, str(probe_body)[:300])
        pnode = next(p for p in probe_body["probes"] if p["node"] == "node1")
        check("手动探测本次发现故障", pnode["ok"] is False, str(pnode))
        applied_round = node_status("node1")["last_applied_probe_round"]
        # 等那条更早发起、更晚返回的 200 慢探测落地：它必须因轮次过旧被丢弃
        wait_until(
            lambda: node_status("node1")["probes_discarded"] > discarded_before
            and "旧轮次探测晚到" in node_status("node1")["last_discarded_detail"],
            8,
        )
        st = node_status("node1")
        check("晚到的旧成功探测被丢弃",
              st["probes_discarded"] > discarded_before
              and "旧轮次探测晚到" in st["last_discarded_detail"],
              str(st["last_discarded_detail"]))
        check("旧结论未覆盖新结论（仍不健康）", st["healthy"] is False, str(st))
        check("已采纳轮次只增不减",
              st["last_applied_probe_round"] >= applied_round > slow_round, str(st))
        check("状态 API 与实际选路一致：eligible=False",
              st["eligible"] is False
              and "node1" not in jget(f"http://127.0.0.1:{GW_PORT}/admin/status")[1]["eligible_nodes"],
              str(st))
        status, _ = jget(f"http://127.0.0.1:{GW_PORT}/proxy/echo")
        check("乱序探测后选路仍避开故障节点 (503)", status == 503, str(status))

        # 18. 排空节点永不接新请求；其他健康节点照常接流；状态 API 一致
        print("== 18. 排空节点不接新流，健康节点照常接流 ==")
        set_probe_delay(U1_PORT, 0)
        set_mode(U1_PORT, "healthy")
        set_mode(U2_PORT, "healthy")
        # node2 解除排空并恢复健康（node1 已在场景 17 末尾恢复），随后再次排空 node2
        http("POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node2/resume")
        wait_until(lambda: node_status("node2")["eligible"], 6)
        check("node2 恢复可接流", node_status("node2")["eligible"] is True)
        wait_until(lambda: node_status("node1")["eligible"], 6)
        check("前置条件：node1 健康可接流", node_status("node1")["eligible"] is True)
        status, _, body = http(
            "POST", f"http://127.0.0.1:{GW_PORT}/admin/nodes/node2/drain?timeout=5"
        )
        check("node2 排空完成", status == 200, body)
        seen = set()
        for _ in range(6):
            status, payload = jget(f"http://127.0.0.1:{GW_PORT}/proxy/echo")
            assert status == 200, payload
            seen.add(payload["node"])
        check("排空节点始终不接新请求", "node2" not in seen, str(seen))
        check("健康未排空节点照常接流", seen == {"node1"}, str(seen))
        _, status_body = jget(f"http://127.0.0.1:{GW_PORT}/admin/status")
        snap = {n["name"]: n for n in status_body["nodes"]}
        check("状态 API eligible 与实际选路一致",
              status_body["eligible_nodes"] == ["node1"]
              and snap["node1"]["eligible"] is True
              and snap["node2"]["eligible"] is False
              and snap["node2"]["draining"] is True,
              str(status_body))
        check("被排空节点在途为 0 且健康状态未被构建动作污染",
              snap["node2"]["inflight"] == 0, str(snap["node2"]))
        # 探测成功仍不解除排空（多轮后复查）
        time.sleep(2.2)
        snap = {n["name"]: n for n in jget(f"http://127.0.0.1:{GW_PORT}/admin/status")[1]["nodes"]}
        check("多轮探测成功后排空依旧保持",
              snap["node2"]["draining"] is True
              and snap["node2"]["healthy"] is True
              and snap["node2"]["eligible"] is False,
              str(snap["node2"]))
        status, payload = jget(f"http://127.0.0.1:{GW_PORT}/proxy/echo")
        check("排空节点即使探测健康也不接流", status == 200 and payload["node"] == "node1")

        print(f"\n==== 结果: {passed} passed, {failed} failed ====")
        return 1 if failed else 0

    finally:
        for p in procs:
            kill(p)


if __name__ == "__main__":
    sys.exit(main())

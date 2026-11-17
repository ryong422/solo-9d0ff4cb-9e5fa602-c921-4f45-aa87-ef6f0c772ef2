# HTTP 入口网关（支持优雅排空 / 健康探测 / 轮询转发）

滚动更新场景下的入口网关：运维人员先排空待停机实例，使新请求不再进入，
同时保证在途长请求完整取回原响应，全部结束后才报告排空完成。

技术栈：**FastAPI + httpx**，由 **Docker Compose** 启动 1 个网关 + 2 个可模拟
慢请求 / 故障的上游。

## 目录结构

```
.
├── docker-compose.yml      # 编排：gateway + upstream1 + upstream2
├── gateway/
│   ├── app.py              # 网关：仅转发 GET、轮询、探测、排空/恢复/状态
│   ├── requirements.txt
│   └── Dockerfile
├── upstream/
│   ├── app.py              # 模拟上游：slow / flaky / 故障模式 / 探测延迟控制
│   ├── requirements.txt
│   └── Dockerfile
└── tests/
    ├── self_test.py        # 本地端到端自测（18 组场景，82 项断言）
    └── interleave_unit_test.py  # 确定性交错单测（7 组场景，40 项断言）
```

## 一键启动

```bash
docker compose up --build
# 网关:        http://localhost:18080
# 上游 node1:  http://localhost:18081
# 上游 node2:  http://localhost:18082
# 交互文档:    http://localhost:18080/docs
```

网关环境变量（见 `docker-compose.yml`）：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `UPSTREAMS` | `node1=http://upstream1:8000,node2=http://upstream2:8000` | 上游列表 `name=url` |
| `PROBE_INTERVAL` | `2.0` | 周期探测间隔（秒） |
| `PROBE_TIMEOUT` | `1.5` | 探测超时（秒）；compose 中设为 4 以演示慢探测交错 |
| `REQUEST_TIMEOUT` | `15.0` | 转发请求超时（秒） |
| `DRAIN_DEFAULT_TIMEOUT` | `30.0` | 排空 API 默认等待上限（秒） |

## API 一览（均可在 /docs 直接操作）

转发（仅 GET）：

```
GET /proxy/{path}      # 轮询转发到健康且未排空的节点，透传查询串与响应
                       # 无可用节点 -> 503；上游超时 -> 504；连不上 -> 502
                       # 非 GET 方法 -> 405
```

管理：

```
GET  /admin/status                     # 全部节点健康/排空/在途/计数/探测因果信息
POST /admin/nodes/{name}/drain?timeout=# 排空：立即停接新流，阻塞到在途清零
                                       #   在途归零 -> 200 drained=true
                                       #   超时仍有在途 -> 202 drained=false
POST /admin/nodes/{name}/resume        # 恢复：清排空，立即探测，由探测决定能否接流
POST /admin/probe                      # 手动触发一轮探测，返回每节点本轮是否被采纳
```

上游模拟控制（演练用，直连上游端口，不经过网关）：

```
GET  /control/state                # 查看模式、探测延迟与在途数
POST /control/mode?mode=           # healthy | slow | error | hang
POST /control/probe_delay?seconds= # 让健康端点延迟 N 秒返回（构造探测交错）
GET  /slow?seconds=N               # 慢请求（验证在途不被截断）
GET  /flaky                        # 按模式返回 200 / 500 / 挂起
GET  /                             # 健康端点（error->503, hang->挂起）
```

## 典型演练

```bash
# 1. 发一个慢请求（10 秒），在另一终端立刻排空 node2
curl "http://localhost:18080/proxy/slow?seconds=10" &
curl -X POST "http://localhost:18080/admin/nodes/node2/drain?timeout=30"
# 现象：drain 请求阻塞，约 10 秒后才返回 drained=true；慢请求拿到完整 200

# 2. 让 node1 进入故障模式，观察探测自动摘除
curl -X POST "http://localhost:18081/control/mode?mode=error"
sleep 3
curl http://localhost:18080/admin/status      # node1 healthy=false

# 3. 故障未消除时恢复 node1：不会绕过探测，节点仍不可接流
curl -X POST http://localhost:18080/admin/nodes/node1/resume
# eligible=false；上游修好后经周期探测自动恢复接流

# 4. 探测与故障的交错（发布事故复现）：故障前发起的探测不能推翻之后的故障
curl -X POST "http://localhost:18081/control/probe_delay?seconds=3"  # 探测变慢
# 等一轮「慢探测」发出后（/admin/status 的 probes_started 增加），立刻让 node1 故障
curl -X POST "http://localhost:18081/control/mode?mode=error"
curl "http://localhost:18080/proxy/flaky"        # 请求失败 -> 节点立即摘除，真实返回 500
curl -X POST "http://localhost:18080/admin/probe" # 或等那条慢探测自己返回 200
curl http://localhost:18080/admin/status
# 现象：probes_discarded>0，last_discarded_detail 说明「探测发起后出现了更新的健康事件」；
#       healthy=false、eligible=false，流量不会回到故障节点。
# 修好上游后：curl -X POST "http://localhost:18081/control/mode?mode=healthy"
# 故障之后新发起的探测成功 -> 自动恢复接流。

# 5. 同节点多轮探测乱序：旧结论不能覆盖新结论
# 同上让一轮探测变慢，在途时让上游故障并 POST /admin/probe（更新的一轮先返回失败）；
# 慢探测 3 秒后返回 200，但被判定「旧轮次探测晚到」丢弃，节点保持不健康。
```

## 关键设计与并发正确性

- **两个独立标志位**：`healthy` 只由「被采纳的探测结论」与请求失败降级写入；
  `draining` 只由人工 drain/resume 写入。因此**探测成功永不解除排空**，
  两者交错互不串改；选路只接受 `healthy && !draining`，状态 API 的
  `eligible/eligible_nodes` 直接用同一函数 `can_serve()` 计算。
- **健康状态的因果顺序（两把尺子）**：
  - `health_epoch`：请求失败降级、`resume` 都会递增。探测在**发起时**记录
    epoch，返回时若 epoch 已变，说明发起之后又发现了更新的故障/重置，
    该结论（哪怕 HTTP 200）一律丢弃。这修复了「故障前发起的健康探测在故障后
    返回 200，把请求送回故障节点」。
  - `probe_round`：同节点每发起一轮探测分配严格递增序号，只有轮次大于
    「已采纳轮次」的结论才能落地；慢探测晚于后一轮返回时不会覆盖新结论。
    已采纳轮次只增不减。
  - 只有**故障之后新发起**并**成功完成**的探测才能恢复接流；被丢弃的探测
    仍记录在 `last_attempt_*`、`probes_discarded`、`last_discarded_detail` 里，
    便于值班排障。
- **恢复不绕过故障探测**：`resume` 先清排空、递增 epoch、保守置 `healthy=false`，
  再做一次真实探测；恢复之前发起的旧探测会被 epoch 拦截。
- **轮询 + 原子登记**：在同一把 `asyncio.Condition` 锁内完成选节点与
  `inflight += 1`，保证"选中即可接流、计数即生效"。
- **在途计数可靠**：转发用 `try/finally` 归还计数，成功、5xx、超时、连接错误、
  客户端取消都会准确递减；排空等待在条件变量上，请求一结束即被唤醒。
- **排空语义**：置位后新请求立即绕过该节点；已在途请求不被取消，继续等待并
  透传原响应；只有 `inflight` 归零才返回 `drained=true`。
- **不虚报成功**：5xx 如实透传并即时降级；超时返回 504、连接错误返回 502，
  均标记失败并刷新健康状态，绝不返回虚假 200。

## 自测

```bash
# 无需 docker；需本地具备 fastapi/uvicorn/httpx（可 pip install 到独立目录）
PYLIBS=/tmp/pylibs python3 tests/self_test.py            # 端到端，82 项断言
PYLIBS=/tmp/pylibs python3 tests/interleave_unit_test.py # 确定性交错，40 项断言
```

`tests/self_test.py` 覆盖 18 组场景：轮询/状态/排空（空闲、单在途、多并发在途、
超时 202）、503/504/502、探测成功不解除排空、恢复不绕过故障探测、405、/docs，
以及本次新增的真实网络交错：
- 场景 16：上游故障前发起、故障后才返回的 **200 探测**不得推翻故障（节点保持
  不可接流、流量返回 503），故障后的新探测成功则恢复接流；
- 场景 17：同节点两轮探测乱序，**晚到的旧成功结论**被丢弃，节点保持不健康；
- 场景 18：排空节点多轮探测健康也始终不接新请求，健康节点照常接流，状态 API
  与实际选路一致。

`tests/interleave_unit_test.py` 用可控 FakeClient 精确编排返回顺序，确定性复现
全部交错（不依赖 sleep 竞态），包含「旧成功不能覆盖新失败」「旧失败不能覆盖
新成功」「resume 前的旧探测不能恢复接流」等。

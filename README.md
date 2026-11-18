# 推理平台副本调度值班台

值班员用于在两台共享推理节点上安排模型副本，核心目标是**避免加载超时后重复占用显存**。
FastAPI + SQLite 实现，Docker Compose 一键启动 1 个调度平台 + 2 台可注入故障的本地节点。

## 一、快速启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

| 服务 | 端口 | 说明 |
| --- | --- | --- |
| platform | 8000 | 调度平台（网页 + REST API + 后台轮询/健康监测） |
| node-a | 9101 | 模拟节点 A，固定显存 8192MB |
| node-b | 9102 | 模拟节点 B，固定显存 8192MB |

首次启动的节点工作凭据由 Compose 注入（见 `.env.example`；可直接 `cp .env.example .env` 后修改）。
平台与节点使用同一组 `NODE_A_CREDENTIAL` / `NODE_B_CREDENTIAL` 对齐初始凭据，
**轮换之后以 SQLite / 节点状态文件为准，重启不会回退到这里的初始值**。
不使用 Docker 时的本地运行方式：

```bash
pip install -r requirements.txt
# 终端 1/2：两个节点（NODE_STATE_FILE 让轮换结果跨节点重启保留）
NODE_ID=node-a NODE_NAME=模拟节点A CAPACITY_MB=8192 \
  NODE_CREDENTIAL=local-node-a-initial-cred-6f1c2a NODE_STATE_FILE=data/node-a-state.json \
  uvicorn node.simulator:app --port 9101
NODE_ID=node-b NODE_NAME=模拟节点B CAPACITY_MB=8192 \
  NODE_CREDENTIAL=local-node-b-initial-cred-9b7e40 NODE_STATE_FILE=data/node-b-state.json \
  uvicorn node.simulator:app --port 9102
# 终端 3：调度平台
PLATFORM_NODES="node-a|模拟节点A|http://127.0.0.1:9101|8192,node-b|模拟节点B|http://127.0.0.1:9102|8192" \
PLATFORM_NODE_CREDENTIALS="node-a|local-node-a-initial-cred-6f1c2a,node-b|local-node-b-initial-cred-9b7e40" \
  uvicorn app.main:app --port 8000
```

## 二、网页操作

- **提交部署**：模型名、每副本显存（MB）、副本数（1～2）。
- **节点账本**：实时显示每台节点容量、已预留、剩余显存与在线状态，
  以及**工作凭据轮换状态**（初始 / 轮换中 / 已轮换 / 轮换待核）、版本号、凭据指纹与待核原因；
  每台节点有独立的“轮换凭据 / 核实凭据”按钮。
- **部署列表**：每个部署的副本分配（节点、epoch、状态、错误原因）与事件流水。
- **故障注入**：对每台节点一键切换 正常 / 延迟 / 失败(503) / 失联(挂起超时)，
  “下次加载失败”“迟到回执”“扣留加载 / 放行加载”“重置节点”。
  “扣留加载 + 放行加载”用于复现**轮换生效后才送达的旧凭据请求**。
- **手动对账 / 重试**：部署行内按钮；页面 2 秒自动刷新。

## 三、核心调度规则（与需求逐条对应）

1. **副本分散**：同一部署的 2 个副本必须落在不同节点（按剩余显存降序选节点）。
2. **全部确认才可用**：所有副本都被节点确认 `loaded` 后部署才标记 `AVAILABLE`。
3. **并发不超额预留**：预留检查与插入在同一个 SQLite 写事务内串行执行，
   显存账本只统计仍占用的副本（`PENDING/LOADING/LOADED/TIMEOUT/UNVERIFIED/RELEASING`），
   不足时整个部署返回 409，不会产生半分配。
4. **超时/失联保留占用待核**：
   - 传输层错误（超时、连接失败）→ 节点真实状态不可知 → 副本转 `TIMEOUT`，**显存继续占用**；
   - 显式 HTTP 失败（4xx/5xx）→ 节点确认未占用 → 副本转 `LOAD_FAILED` 并释放预留。
5. **恢复对账**：节点恢复后由健康监测或业务调用成功联动触发自动对账，也可手动对账：
   - 节点无残留 → 副本确认 `RELEASED`，显存才可重新分配；
   - 节点其实已加载 → 同一 epoch 内补确认（合法，不算复活）；
   - 节点仍持有旧加载 → 重新下发卸载，直到确认释放；
   - 对账时节点仍失联 → 保持待核并在原因/备注中说明，绝不擅自释放。
6. **迟到回执不复活旧副本**：副本带 `epoch` 标识；重试开启新 epoch，
   节点侧与调度器侧都只接受当前 epoch 的状态，旧 epoch 回执被丢弃。
7. **失败可重试**：仅 `FAILED` 部署允许重试，重试前校验旧副本全部不再占显存，
   旧副本记录保留为终态用于审计。
8. **节点工作凭据**：
   - 平台向节点**加载 / 查询 / 卸载**时必须携带 `X-Node-Credential`，节点校验为其当前凭据才执行；
   - 轮换由网页单节点触发（也可 `POST /api/nodes/{id}/rotate`）；节点原子切换后旧凭据立即失效，
     **轮换生效后才送达的旧凭据请求返回 401 且不执行**；
   - 轮换前的在途加载可能继续完成：加载调用返回 401 / 超时等回执不明时，副本转待核并
     **保留显存**，平台用新凭据核实节点上是否真有该副本后才决定补确认或释放，
     绝不“仅因旧请求被拒”就释放显存；
   - 加载请求仍在途时，轮询查询到的 `unknown` 不视为“未生效”（避免误释放）；
   - 已加载副本轮换后仍可查询/卸载（后续请求使用新凭据），其他节点不受影响；
   - 凭据账本只存 SQLite，初始值仅在首次建行时写入；轮换中途崩溃会保留“待切换新凭据”，
     重启后按同一版本幂等核实，**旧凭据不会复活**；节点侧持久化当前凭据与吊销哈希，
     节点重启同样拒绝旧凭据；
   - 轮换回执不明时状态为“轮换待核”，网页显示原因，且禁止自动再次生成凭据以免猜测。

## 四、状态机

部署：`PENDING（调度中）→ AVAILABLE（可用）/ FAILED（失败可重试）/ UNVERIFIED（待核）`

副本：
`PENDING → LOADING → LOADED`；异常分支 `TIMEOUT/UNVERIFIED → RELEASING → RELEASED`，
显式失败为 `LOAD_FAILED`（终态，不占显存）。

## 五、REST API 摘要

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| POST | `/api/deployments` | 提交部署 `{model_name, mem_per_replica_mb, replica_count}` |
| GET | `/api/deployments` / `/api/deployments/{id}` | 部署列表/详情（含副本与事件） |
| POST | `/api/deployments/{id}/retry` | 失败部署重试（新 epoch） |
| POST | `/api/deployments/{id}/reconcile` | 手动对账，返回逐条处置说明 |
| GET | `/api/nodes` | 节点显存账本、在线状态与凭据轮换状态 |
| POST | `/api/nodes/{id}/rotate` | 单节点轮换工作凭据（可选 `{new_credential}`，默认随机生成） |
| POST | `/api/nodes/{id}/credential/verify` | 核实轮换结果（回执不明/重启后） |
| GET | `/api/credentials` | 各节点凭据版本、状态与指纹（不含明文） |
| POST | `/api/nodes/{id}/control` | 故障注入（mode/延迟/load_fail/hold_loads 等） |
| POST | `/api/nodes/{id}/reset` | 重置节点模拟器 |
| GET | `/api/events` | 最近事件流水 |

## 六、自测

```bash
pip install -r requirements.txt pytest pytest-asyncio
pytest -q
```

`tests/test_platform.py` 基于 ASGI 传输同时拉起调度器与两台独立节点，覆盖：
完整部署流程、并发超额预留、显式失败释放与重试、失联超时保留占用、
恢复对账撤销旧加载并确认释放、迟到回执不复活旧 epoch、对账失败保持待核并说明原因。

`tests/test_credentials.py` 覆盖凭据轮换：
旧凭据对加载/查询/卸载一律 401 且不执行、另一节点不受影响、
已加载副本轮换后仍可查询/卸载、**轮换生效后才送达的旧请求被拒且显存待核、
新凭据核实后才释放**、轮换前受理的加载在轮换后补确认、
平台重启不回退初始凭据、轮换与对账交错时的待核原因、节点重启后吊销仍生效。

## 七、目录结构

```
app/            调度平台
  config.py     环境配置（节点、初始凭据、超时、轮询间隔）
  db.py         SQLite 访问层（WAL + 写锁事务）
  models.py     状态常量与中文映射
  node_client.py 节点 HTTP 客户端（携带工作凭据；区分传输失败/凭据被拒/显式失败）
  credentials.py 凭据账本与单节点轮换状态机（安装/核实/待核）
  service.py    调度核心：预留/加载/超时/对账/重试/健康监测
  main.py       FastAPI 入口、后台任务、轮换与故障注入接口
  static/index.html 值班网页
node/
  simulator.py  节点模拟器（凭据校验、轮换、状态持久化、延迟/失败/失联/扣留加载）
tests/          端到端自测
docker-compose.yml / Dockerfile / .env.example
```

## 八、关键环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PLATFORM_NODES` | 两台 8192MB 节点 | `id|名称|url|容量MB`，逗号分隔 |
| `PLATFORM_NODE_CREDENTIALS` | 各节点开发默认值 | 初始凭据 `id|凭据`，逗号分隔；仅首次建库时生效 |
| `PLATFORM_DB` | `data/platform.db` | SQLite 路径 |
| `NODE_CREDENTIAL` | `dev-cred-<id>` | 节点初始工作凭据 |
| `NODE_STATE_FILE` | 未设置（不持久化） | 节点凭据状态文件；设置后重启仍拒绝已吊销凭据 |
| `NODE_CALL_TIMEOUT` | `1.5` 秒 | 单次节点 HTTP 调用超时 |
| `LOAD_TIMEOUT` | `30` 秒 | 等待加载确认上限，超时转待核 |
| `POLL_INTERVAL` / `HEALTH_INTERVAL` | `1` / `10` 秒 | 轮询与健康探测间隔 |

## 九、已知边界

- 节点模拟器的 `/control`、`/reset`、`/health` 属于带外管理口，不带工作凭据
  （与数据面凭据轮换解耦）；真实节点应把它们放在独立管理网络。
- 平台 SQLite 与节点状态文件需一同保留：若只丢失平台数据库而节点已轮换，
  平台无法凭空恢复新凭据（不会尝试猜测或回退），相关副本会保持待核并显示“凭据被拒”，
  需恢复数据库或重置该节点后重新部署。
- 轮换只保证“凭据版本”层面的一致性；节点上的模拟副本不随轮换清理，
  这正对应真实节点上已加载模型继续驻留显存的语义。

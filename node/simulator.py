"""本地推理节点模拟器（应用工厂，每个节点拥有独立状态）。

模拟能力：
- 固定显存容量（仅作信息上报，调度器以自身账本为准做预留）
- 可配置加载/卸载延迟、回执延迟（模拟慢节点与迟到回执）
- 故障模式：normal / slow（高延迟）/ fail（HTTP 503 故障）/ unreachable（超时失联）
- load_fail：加载请求直接返回 500
- hold_loads：扣留加载请求直到放行，用来模拟“轮换生效后才送达”的迟到请求
- 每条副本记录带 epoch，旧 epoch 的迟到回调不会覆盖新状态（防复活）

工作凭据：
- 加载/查询/卸载必须携带 `X-Node-Credential`，与节点当前凭据一致才执行；
- `POST /admin/rotate` 用当前凭据换取新凭据，节点原子切换；旧凭据随即失效；
- 已受理的加载任务不受轮换影响（可能继续完成），但轮换后到达的旧凭据请求一律 401；
- 配置 NODE_STATE_FILE 时把当前凭据与吊销记录落盘，节点重启不会复活旧凭据。
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import time
from typing import Any, Dict

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

CREDENTIAL_HEADER = "X-Node-Credential"


class ControlBody(BaseModel):
    mode: str | None = Field(None, pattern="^(normal|slow|fail|unreachable)$")
    load_delay: float | None = Field(None, ge=0, le=60)
    unload_delay: float | None = Field(None, ge=0, le=60)
    ack_delay: float | None = Field(None, ge=0, le=60)
    load_fail: bool | None = None
    hold_loads: bool | None = None


class RotateBody(BaseModel):
    new_credential: str = Field(min_length=8, max_length=256)
    version: int = Field(ge=2)


def _sha(credential: str) -> str:
    return hashlib.sha256(credential.encode("utf-8")).hexdigest()


def _load_state(path: str) -> dict[str, Any] | None:
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and data.get("credential"):
            return data
    except (OSError, ValueError):
        return None
    return None


def _save_state(path: str, data: dict[str, Any]) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, path)


def create_app(
    node_id: str,
    name: str,
    capacity_mb: int,
    default_load_delay: float = 0.4,
    default_unload_delay: float = 0.2,
    unreachable_sleep: float = 3600.0,
    initial_credential: str | None = None,
    state_file: str | None = None,
) -> FastAPI:
    app = FastAPI(title=f"节点模拟器 {node_id}")

    # rid -> {model, mem_mb, epoch, status: loading|loaded|unloaded|failed}
    replicas: Dict[str, Dict[str, Any]] = {}
    control: Dict[str, Any] = {
        "mode": "normal",
        "load_delay": default_load_delay,
        "unload_delay": default_unload_delay,
        "ack_delay": 0.0,
        "load_fail": False,
        "hold_loads": False,
    }
    tasks: set[asyncio.Task] = set()

    # held loads are gated before credential checks, so a request can be
    # "already on the wire" while the credential rotates underneath it.
    hold_event = asyncio.Event()
    hold_event.set()

    credential_state: Dict[str, Any] = {
        "credential": initial_credential or f"dev-cred-{node_id}",
        "version": 1,
        "rotated_at": None,
        # 只保留已吊销凭据的哈希，防止把旧凭据再次设为新凭据
        "revoked": [],
    }
    if state_file:
        persisted = _load_state(state_file)
        if persisted:
            credential_state["credential"] = str(persisted["credential"])
            credential_state["version"] = int(persisted.get("version", 1))
            credential_state["rotated_at"] = persisted.get("rotated_at")
            credential_state["revoked"] = list(persisted.get("revoked", []))

    def save_credential_state() -> None:
        if not state_file:
            return
        _save_state(state_file, {
            "node_id": node_id,
            **credential_state,
        })

    def check_credential(presented: str | None) -> bool:
        return bool(presented) and hmac.compare_digest(
            str(presented), str(credential_state["credential"])
        )

    def auth_error() -> JSONResponse:
        return JSONResponse(
            {"detail": "工作凭据无效或已轮换", "node_id": node_id,
             "credential_version": credential_state["version"]},
            status_code=401,
        )

    def schedule(delay: float, coro):
        task = asyncio.create_task(coro)
        tasks.add(task)
        task.add_done_callback(tasks.discard)
        return task

    @app.middleware("http")
    async def fault_middleware(request: Request, call_next):
        path = request.url.path
        # 控制、轮换与带外健康通道在任何故障模式下都保持可用（模拟独立管理网口），
        # 否则健康监测无法观测到“失联 -> 恢复”的状态边沿，轮换也无法在数据面故障时完成
        if path in ("/control", "/reset", "/health", "/docs", "/openapi.json",
                    "/admin/rotate", "/auth/status"):
            return await call_next(request)

        mode = control["mode"]
        if mode == "unreachable":
            # 模拟数据面失联：挂起不响应，直到客户端超时（真实服务器下中间件抛异常
            # 会被兜底成 500，无法区分于显式故障；长挂起才能稳定复现超时语义）。
            # unreachable_sleep<=0 时退化为直接抛连接异常（ASGI 测试传输用）。
            if unreachable_sleep <= 0:
                raise ConnectionError(f"节点 {node_id} 模拟失联：连接被拒绝")
            await asyncio.sleep(unreachable_sleep)
            raise ConnectionError(f"节点 {node_id} 模拟失联：无响应后连接中断")
        if mode == "fail":
            return JSONResponse({"detail": f"节点 {node_id} 处于故障模式"}, status_code=503)
        if mode == "slow":
            await asyncio.sleep(max(control["load_delay"], 1.5))
        if control.get("hold_loads") and path.startswith("/models/") and path.endswith("/load"):
            # 请求已到达但尚未处理；放行后才会做凭据检查
            held["count"] += 1
            try:
                await hold_event.wait()
            finally:
                held["count"] -= 1
        return await call_next(request)

    held = {"count": 0}

    @app.get("/health")
    async def health():
        # 健康端点反映数据面故障模式：
        # unreachable -> 长挂起直至探测超时（与数据面失联语义一致）；
        # fail -> 503 显式故障；控制通道(/control /reset)始终独立可用
        if control["mode"] == "unreachable":
            if unreachable_sleep <= 0:
                raise ConnectionError(f"节点 {node_id} 健康探测失败：数据面失联")
            await asyncio.sleep(unreachable_sleep)
            raise ConnectionError(f"节点 {node_id} 健康探测失败：数据面失联")
        if control["mode"] == "fail":
            return JSONResponse(
                {"node_id": node_id, "name": name, "status": "error",
                 "capacity_mb": capacity_mb, "mode": control["mode"]}, status_code=503)
        return {
            "node_id": node_id, "name": name, "status": "online",
            "capacity_mb": capacity_mb, "mode": control["mode"],
            "credential_version": credential_state["version"], "ts": time.time(),
        }

    @app.get("/auth/status")
    async def auth_status(request: Request):
        """带外核实：持有当前凭据者可读取节点凭据版本。"""
        if not check_credential(request.headers.get(CREDENTIAL_HEADER)):
            return auth_error()
        return {
            "node_id": node_id,
            "credential_version": credential_state["version"],
            "rotated_at": credential_state["rotated_at"],
            "revoked_count": len(credential_state["revoked"]),
        }

    @app.post("/admin/rotate")
    async def rotate_credential(body: RotateBody, request: Request):
        presented = request.headers.get(CREDENTIAL_HEADER)
        current = str(credential_state["credential"])
        current_version = int(credential_state["version"])

        # 幂等重放：上一轮其实已切换但回执丢失，持新凭据再来一次直接成功
        if (check_credential(presented) and body.new_credential == current
                and body.version == current_version):
            return {
                "node_id": node_id, "rotated": True, "already": True,
                "credential_version": current_version,
                "rotated_at": credential_state["rotated_at"],
            }

        if check_credential(presented):
            if body.version != current_version + 1:
                return JSONResponse(
                    {"detail": f"凭据版本必须为 {current_version + 1}", "node_id": node_id},
                    status_code=409,
                )
            new_hash = _sha(body.new_credential)
            if body.new_credential == current or new_hash in credential_state["revoked"]:
                return JSONResponse(
                    {"detail": "新凭据不得复用当前或已吊销凭据", "node_id": node_id},
                    status_code=409,
                )
            credential_state["revoked"].append(_sha(current))
            credential_state["credential"] = body.new_credential
            credential_state["version"] = body.version
            credential_state["rotated_at"] = time.time()
            save_credential_state()
            return {
                "node_id": node_id, "rotated": True, "already": False,
                "credential_version": body.version,
                "rotated_at": credential_state["rotated_at"],
            }

        return auth_error()

    async def finish_load(rid: str, epoch: int, delay: float):
        await asyncio.sleep(delay)
        rec = replicas.get(rid)
        # 关键：仅当记录仍属于本次 epoch 且仍在 loading 时才落地，迟到回调不复活旧副本
        if rec and rec["epoch"] == epoch and rec["status"] == "loading":
            rec["status"] = "loaded"

    async def finish_unload(rid: str, epoch: int, delay: float):
        await asyncio.sleep(delay)
        rec = replicas.get(rid)
        if rec and rec["epoch"] == epoch and rec["status"] != "unloaded":
            rec["status"] = "unloaded"

    @app.post("/models/{model_name}/load")
    async def load(model_name: str, request: Request):
        if not check_credential(request.headers.get(CREDENTIAL_HEADER)):
            return auth_error()
        params = request.query_params
        rid = params.get("replica")
        epoch = int(params.get("epoch", "1"))
        mem_mb = int(params.get("mem_mb", "0"))
        if not rid:
            return JSONResponse({"detail": "缺少 replica 参数"}, status_code=400)

        if control["load_fail"]:
            replicas[rid] = {
                "model": model_name, "mem_mb": mem_mb, "epoch": epoch, "status": "failed",
            }
            await asyncio.sleep(control["ack_delay"])
            return JSONResponse(
                {"detail": "节点模拟加载失败", "replica": rid}, status_code=500
            )

        existing = replicas.get(rid)
        if existing and existing["epoch"] == epoch and existing["status"] == "loaded":
            return {"replica": rid, "epoch": epoch, "status": "loaded"}

        # 同一 rid 的新 epoch 直接覆盖，节点已“忘记”旧副本
        replicas[rid] = {
            "model": model_name, "mem_mb": mem_mb, "epoch": epoch, "status": "loading",
        }
        schedule(control["load_delay"], finish_load(rid, epoch, control["load_delay"]))
        await asyncio.sleep(control["ack_delay"])
        return JSONResponse(
            {"replica": rid, "epoch": epoch, "status": "loading"}, status_code=202
        )

    @app.post("/models/{model_name}/unload")
    async def unload(model_name: str, request: Request):
        if not check_credential(request.headers.get(CREDENTIAL_HEADER)):
            return auth_error()
        rid = request.query_params.get("replica")
        epoch = int(request.query_params.get("epoch", "1"))
        rec = replicas.get(rid)
        if not rec or rec["epoch"] != epoch:
            # 节点已无该 epoch 的记录（重启/已释放），对账时可直接视为不存在
            return {"replica": rid, "epoch": epoch, "status": "unknown"}
        if rec["status"] in ("loaded", "loading"):
            rec["status"] = "unloading"
            schedule(control["unload_delay"],
                     finish_unload(rid, epoch, control["unload_delay"]))
        await asyncio.sleep(control["ack_delay"])
        return JSONResponse(
            {"replica": rid, "epoch": epoch, "status": "unloading"}, status_code=202
        )

    @app.get("/models/by-replica/{rid}")
    async def query_replica(rid: str, request: Request, epoch: int = 1):
        if not check_credential(request.headers.get(CREDENTIAL_HEADER)):
            return auth_error()
        rec = replicas.get(rid)
        if not rec or rec["epoch"] != epoch:
            return JSONResponse(
                {"replica": rid, "epoch": epoch, "status": "unknown"}, status_code=404
            )
        return {"replica": rid, "epoch": epoch, **rec}

    @app.get("/state")
    async def full_state():
        return {"node_id": node_id, "control": control, "replicas": replicas,
                "held_loads": held["count"],
                "credential_version": credential_state["version"]}

    @app.post("/control")
    async def set_control(body: ControlBody):
        for key, value in body.model_dump(exclude_none=True).items():
            control[key] = value
        if body.hold_loads is not None:
            if body.hold_loads:
                hold_event.clear()
            else:
                hold_event.set()
        return {"node_id": node_id, "control": control}

    @app.post("/reset")
    async def reset():
        replicas.clear()
        control.update(
            mode="normal",
            load_delay=default_load_delay,
            unload_delay=default_unload_delay,
            ack_delay=0.0,
            load_fail=False,
            hold_loads=False,
        )
        hold_event.set()
        return {"node_id": node_id, "reset": True}

    # 暴露内部句柄，供测试直接检查/重置
    app.state.replicas = replicas
    app.state.control = control
    app.state.credential_state = credential_state
    app.state.held = held
    app.state.hold_event = hold_event
    return app


# uvicorn node.simulator:app 入口：单节点容器按环境变量构建
_NODE_ID = os.environ.get("NODE_ID", "node-a")
app = create_app(
    node_id=_NODE_ID,
    name=os.environ.get("NODE_NAME", "模拟节点"),
    capacity_mb=int(os.environ.get("CAPACITY_MB", "8192")),
    default_load_delay=float(os.environ.get("DEFAULT_LOAD_DELAY", "0.4")),
    default_unload_delay=float(os.environ.get("DEFAULT_UNLOAD_DELAY", "0.2")),
    unreachable_sleep=float(os.environ.get("UNREACHABLE_SLEEP", "3600")),
    initial_credential=os.environ.get("NODE_CREDENTIAL", f"dev-cred-{_NODE_ID}"),
    state_file=os.environ.get("NODE_STATE_FILE") or None,
)

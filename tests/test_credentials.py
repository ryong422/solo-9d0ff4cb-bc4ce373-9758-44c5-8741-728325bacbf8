"""节点工作凭据轮换自测。

覆盖：
- 轮换后旧凭据被节点拒绝，已加载副本仍可用新凭据查询/卸载；
- 轮换前受理的加载在轮换后完成：回执不明时保留显存，用新凭据核实后才定状态；
- 轮换与加载/对账交错、平台重启后旧凭据不复活；
- 故障注入“扣留加载”让请求在轮换生效后才送达，被 401 拒绝且不执行；
- 网页所需的轮换状态与待核原因字段。
"""
from __future__ import annotations

import asyncio
import os

import httpx
import pytest

from conftest import TEST_DIR
from app import config, service               # noqa: E402
from node import simulator                    # noqa: E402
from app.main import app as platform_app      # noqa: E402


def initial_credential(node_id: str) -> str:
    return config.INITIAL_CREDENTIALS[node_id]


class RoutingTransport(httpx.AsyncBaseTransport):
    def __init__(self, sim_a, sim_b):
        self._a = httpx.ASGITransport(app=sim_a)
        self._b = httpx.ASGITransport(app=sim_b)
        self._p = httpx.ASGITransport(app=platform_app)

    async def handle_async_request(self, request):
        host = request.url.host
        if host == "testnode-a":
            return await self._a.handle_async_request(request)
        if host == "testnode-b":
            return await self._b.handle_async_request(request)
        return await self._p.handle_async_request(request)


def make_sims(state_dir=None):
    def sub(nid):
        path = None
        if state_dir:
            path = os.path.join(state_dir, f"{nid}.json")
        return simulator.create_app(
            nid, f"模拟节点{nid[-1].upper()}", 8192, 0.3, 0.15,
            unreachable_sleep=0,
            initial_credential=initial_credential(nid),
            state_file=path,
        )
    return sub("node-a"), sub("node-b")


async def install_transport(client, sim_a, sim_b):
    transport = RoutingTransport(sim_a, sim_b)
    client._transport = transport
    await service.node_client.close()
    service.node_client._client = httpx.AsyncClient(
        base_url="http://platform", transport=transport, timeout=1.0
    )


@pytest.fixture
async def env():
    os.makedirs(TEST_DIR, exist_ok=True)
    db_path = config.DB_PATH
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(db_path + suffix)
        except FileNotFoundError:
            pass
    from app import db as db_mod
    db_mod._conn = None
    service.init_db()
    sims = list(make_sims())
    client = httpx.AsyncClient(base_url="http://platform", timeout=10)
    await install_transport(client, *sims)

    async def poll_loop():
        while True:
            await service.poll_loading()
            await service.poll_releasing()
            await asyncio.sleep(0.2)

    poller = asyncio.create_task(poll_loop())
    yield client, sims, poller
    poller.cancel()
    await service.node_client.close()
    await client.aclose()


async def wait_for(client, dep_id, statuses, timeout=12.0):
    deadline = asyncio.get_event_loop().time() + timeout
    last = None
    while asyncio.get_event_loop().time() < deadline:
        last = (await client.get(f"/api/deployments/{dep_id}")).json()
        if last["status"] in statuses:
            return last
        await asyncio.sleep(0.2)
    raise AssertionError(f"部署未进入 {statuses}，最后={last['status']} / {last['reason']}")


async def node_direct(sim_app, credential, path, method="GET", **kw):
    transport = httpx.ASGITransport(app=sim_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://sim") as c:
        return await c.request(method, path, headers={"X-Node-Credential": credential}, **kw)


async def submit(client, model, mem=512, replicas=1):
    r = await client.post("/api/deployments", json={
        "model_name": model, "mem_per_replica_mb": mem, "replica_count": replicas})
    assert r.status_code == 201, r.text
    return r.json()["id"]


@pytest.mark.asyncio
async def test_01_rotation_blocks_old_credential(env):
    client, (sim_a, sim_b), _ = env
    creds = (await client.get("/api/credentials")).json()
    a = next(c for c in creds if c["node_id"] == "node-a")
    assert a["credential_version"] == 1 and a["state"] == "IDLE"
    assert "credential" not in a  # 不暴露明文

    # 初始旧凭据可以查询
    r = await node_direct(sim_a, initial_credential("node-a"), "/models/by-replica/x")
    assert r.status_code == 404

    resp = await client.post("/api/nodes/node-a/rotate", json={})
    assert resp.status_code == 200, resp.text
    rot = resp.json()["rotation"]
    assert rot["state"] == "ACTIVE" and rot["credential_version"] == 2
    assert rot["credential_fingerprint"]

    # 旧凭据对加载/查询/卸载一律 401，且请求不被执行
    r_old = await node_direct(sim_a, initial_credential("node-a"), "/models/by-replica/x")
    assert r_old.status_code == 401
    new_cred = sim_a.state.credential_state["credential"]
    assert new_cred != initial_credential("node-a")
    r_new = await node_direct(sim_a, new_cred, "/models/by-replica/x")
    assert r_new.status_code == 404
    r_load_old = await node_direct(
        sim_a, initial_credential("node-a"), "/models/m/load", method="POST",
        params={"replica": "late-rid", "epoch": 1, "mem_mb": 128})
    assert r_load_old.status_code == 401
    assert "late-rid" not in sim_a.state.replicas  # 未执行
    # 完全不带凭据同样拒绝
    r_no_cred = await node_direct(
        sim_a, "", "/models/m/load", method="POST",
        params={"replica": "no-cred-rid", "epoch": 1, "mem_mb": 128})
    assert r_no_cred.status_code == 401
    assert "no-cred-rid" not in sim_a.state.replicas
    r_unload_old = await node_direct(
        sim_a, initial_credential("node-a"), "/models/m/unload", method="POST",
        params={"replica": "late-rid", "epoch": 1})
    assert r_unload_old.status_code == 401

    # 另一节点不受影响
    r_b = await node_direct(sim_b, initial_credential("node-b"), "/models/by-replica/x")
    assert r_b.status_code == 404
    b = next(c for c in (await client.get("/api/credentials")).json()
             if c["node_id"] == "node-b")
    assert b["state"] == "IDLE" and b["credential_version"] == 1


@pytest.mark.asyncio
async def test_02_loaded_replica_survives_rotation(env):
    client, _, _ = env
    dep_id = await submit(client, "svc", mem=1024, replicas=2)
    dep = await wait_for(client, dep_id, {"AVAILABLE"})
    a_rep = next(r for r in dep["replicas"] if r["node_id"] == "node-a")

    # 轮换后已加载副本仍可查询（对账）并用新凭据卸载
    resp = await client.post("/api/nodes/node-a/rotate", json={})
    assert resp.json()["rotation"]["state"] == "ACTIVE"

    rec = (await client.post(f"/api/deployments/{dep_id}/reconcile")).json()
    # 节点上确实仍持有该副本，账本与节点一致，不产生释放
    a_now = next(r for r in rec["replicas"] if r["node_id"] == "node-a")
    assert a_now["status"] == "LOADED"
    assert any("一致" in n or "已加载" in n or "正常" in n for n in rec["reconcile_notes"])

    # 卸载经由新凭据完成
    sim_app = client._transport._a.app
    assert a_rep["id"] in sim_app.state.replicas
    r = await node_direct(sim_app, sim_app.state.credential_state["credential"],
                          f"/models/svc/unload",
                          method="POST",
                          params={"replica": a_rep["id"], "epoch": a_rep["epoch"]})
    assert r.status_code == 202


@pytest.mark.asyncio
async def test_03_late_request_after_rotation_is_rejected(env):
    """轮换生效后才送达的旧凭据加载请求被拒且不执行，显存待核，核实后才释放。"""
    client, (sim_a, sim_b), _ = env
    # 先让两台节点各占 4096，使后续 1024 的单副本按稳定排序落到 node-a
    f1 = await submit(client, "filler-1", mem=4096, replicas=1)
    await wait_for(client, f1, {"AVAILABLE"})
    f2 = await submit(client, "filler-2", mem=4096, replicas=1)
    await wait_for(client, f2, {"AVAILABLE"})
    # 扣留发往 node-a 的加载请求
    await client.post("/api/nodes/node-a/control", json={"hold_loads": True})

    dep_id = await submit(client, "late", mem=1024, replicas=1)
    # 加载请求已被扣留，节点尚未执行，调度器处于 LOADING
    for _ in range(60):
        d = (await client.get(f"/api/deployments/{dep_id}")).json()
        if d["replicas"][0]["status"] == "LOADING" and sim_a.state.held["count"] == 1:
            break
        await asyncio.sleep(0.1)
    else:
        raise AssertionError(
            f"加载请求未被扣留（状态={d['replicas'][0]['status']}，"
            f"held={sim_a.state.held['count']}，节点={d['replicas'][0]['node_id']}）")

    # 请求在途期间轮询查询会看到 unknown，但绝不能据此释放显存
    await asyncio.sleep(1.0)
    d = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert d["replicas"][0]["status"] == "LOADING", d["replicas"][0]

    # 在请求仍被扣留时轮换：新凭据生效，旧凭据吊销
    resp = await client.post("/api/nodes/node-a/rotate", json={})
    assert resp.json()["rotation"]["state"] == "ACTIVE"

    # 放行：这个“轮换前发出、轮换后送达”的请求携带旧凭据，必须 401 且不创建副本
    await client.post("/api/nodes/node-a/control", json={"hold_loads": False})
    rid = (await client.get(f"/api/deployments/{dep_id}")).json()["replicas"][0]["id"]
    await asyncio.sleep(0.6)
    assert rid not in sim_a.state.replicas

    # 调度器不能据此释放显存：转待核并保留占用
    dep = await wait_for(client, dep_id, {"UNVERIFIED"})
    assert "凭据" in dep["replicas"][0]["last_error"]
    book = (await client.get("/api/nodes")).json()
    a = next(n for n in book if n["node_id"] == "node-a")
    assert a["used_mb"] == 4096 + 1024  # 已有填充 + 待核副本，都保留占用

    # 对账用新凭据核实节点确实没有该副本 -> 才能确认释放
    rec = (await client.post(f"/api/deployments/{dep_id}/reconcile")).json()
    a_rep = next(r for r in rec["replicas"] if r["node_id"] == "node-a")
    assert a_rep["status"] == "RELEASED"
    book = (await client.get("/api/nodes")).json()
    a = next(n for n in book if n["node_id"] == "node-a")
    assert a["used_mb"] == 4096


@pytest.mark.asyncio
async def test_04_inflight_load_before_rotation_keeps_vram_then_confirms(env):
    """轮换前已受理的加载可继续完成：回执不明保留占用，新凭据核实后才确认。"""
    client, (sim_a, sim_b), _ = env
    sim_app = sim_a
    # 直接构造：节点在旧凭据下已经受理并加载完成，但平台账本处于 TIMEOUT
    dep_id = await submit(client, "inflight", mem=777, replicas=1)
    dep = await wait_for(client, dep_id, {"AVAILABLE"})
    rid = dep["replicas"][0]["id"]
    # 人为让账本“丢失回执”：副本转待核（模拟轮换期间回执不明）
    from app import models
    from app import db as db_mod
    with db_mod.tx() as conn:
        service._set_replica(conn, rid, models.REP_TIMEOUT, error="轮换期间回执不明")
        service._evaluate(conn, dep_id)
    book = (await client.get("/api/nodes")).json()
    assert next(n for n in book if n["node_id"] == "node-a")["used_mb"] == 777

    # 轮换；旧凭据请求若此刻才送达会被拒，但节点上已有加载不会被清理
    assert (await client.post("/api/nodes/node-a/rotate", json={})).json()[
        "rotation"]["state"] == "ACTIVE"
    assert rid in sim_app.state.replicas

    # 用新凭据核实：副本其实已加载 -> 补确认，而不是因旧请求被拒而释放
    rec = (await client.post(f"/api/deployments/{dep_id}/reconcile")).json()
    a_rep = next(r for r in rec["replicas"] if r["node_id"] == "node-a")
    assert a_rep["status"] == "LOADED"
    dep = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert dep["status"] == "AVAILABLE"


@pytest.mark.asyncio
async def test_05_platform_restart_does_not_revive_old_credential(env):
    client, (sim_a, sim_b), _ = env
    assert (await client.post("/api/nodes/node-b/rotate", json={})).json()[
        "rotation"]["state"] == "ACTIVE"
    new_cred = sim_b.state.credential_state["credential"]

    # 模拟平台重启：清空连接、重新 init_db（凭据必须从 SQLite 读回，不能回到初始值）
    from app import db as db_mod
    await service.node_client.close()
    db_mod._conn = None
    service.init_db()
    await install_transport(client, sim_a, sim_b)

    b = next(c for c in (await client.get("/api/credentials")).json()
             if c["node_id"] == "node-b")
    assert b["state"] == "ACTIVE" and b["credential_version"] == 2
    # 旧凭据仍被节点拒绝
    r_old = await node_direct(sim_b, initial_credential("node-b"), "/models/by-replica/x")
    assert r_old.status_code == 401
    # 平台用新凭据仍能正常业务调用
    dep_id = await submit(client, "after-restart", mem=256, replicas=2)
    dep = await wait_for(client, dep_id, {"AVAILABLE"})
    assert all(r["status"] == "LOADED" for r in dep["replicas"])
    assert new_cred


@pytest.mark.asyncio
async def test_06_rotation_during_reconcile_and_unresolved_state(env):
    """轮换与对账交错：凭据不符时对账保留占用并说明原因，不误释放。"""
    client, (sim_a, sim_b), _ = env
    dep_id = await submit(client, "interleave", mem=640, replicas=1)
    dep = await wait_for(client, dep_id, {"AVAILABLE"})
    rid = dep["replicas"][0]["id"]

    # 让平台账本持有错误凭据（模拟轮换只在节点侧完成、平台回执不明）
    sim_app = sim_a
    from app import db as db_mod, models
    with db_mod.tx() as conn:
        service._set_replica(conn, rid, models.REP_UNVERIFIED, error="演练：待核")
        service._evaluate(conn, dep_id)
    with db_mod.tx() as conn:
        conn.execute("UPDATE node_credentials SET credential=?,rotation_state=? WHERE node_id=?",
                     ("wrong-credential", models.CRED_UNRESOLVED, "node-a"))
        conn.execute("UPDATE node_credentials SET rotation_error=? WHERE node_id=?",
                     ("平台持有错误凭据，需核实", "node-a"))

    rec = (await client.post(f"/api/deployments/{dep_id}/reconcile")).json()
    assert rec["status"] == "UNVERIFIED"
    assert any("凭据" in n for n in rec["reconcile_notes"])
    book = (await client.get("/api/nodes")).json()
    assert next(n for n in book if n["node_id"] == "node-a")["used_mb"] == 640

    # UNRESOLVED 状态网页可见待核原因，且拒绝自动再次轮换（禁止猜测）
    a = next(c for c in (await client.get("/api/credentials")).json()
             if c["node_id"] == "node-a")
    assert a["state"] == "UNRESOLVED" and "凭据" in (a["rotation_error"] or "")
    r = await client.post("/api/nodes/node-a/rotate", json={})
    assert r.status_code == 409

    # 核实：旧凭据其实有效、版本为 1 -> 回到可用状态
    with db_mod.tx() as conn:
        conn.execute("UPDATE node_credentials SET credential=?,rotation_state=?,"
                     "rotation_error=NULL WHERE node_id=?",
                     (initial_credential("node-a"), models.CRED_PENDING_INSTALL, "node-a"))
    v = (await client.post("/api/nodes/node-a/credential/verify")).json()["rotation"]
    assert v["state"] in {"ACTIVE", "PENDING_INSTALL"}  # 节点仍是 v1 -> 待重试/已确认
    assert v["credential_version"] == 1 or v["state"] == "PENDING_INSTALL"


@pytest.mark.asyncio
async def test_08_resume_pending_rotation_after_crash(env):
    """轮换调用后平台崩溃：已持久化待切换凭据；重启核实后不得回退旧凭据。"""
    client, (sim_a, sim_b), _ = env
    from app import credentials, db as db_mod, models

    # 模拟“节点已切换、平台还没记账就崩溃”的现场：
    # 节点侧执行一次真实轮换，平台账本只留下 PENDING_INSTALL + 待切换凭据。
    new_cred = "pending-cred-for-crash-recovery"
    r = await node_direct(
        sim_a, initial_credential("node-a"), "/admin/rotate", method="POST",
        json={"new_credential": new_cred, "version": 2})
    assert r.status_code == 200
    with db_mod.tx() as conn:
        conn.execute(
            "UPDATE node_credentials SET pending_credential=?,pending_version=?,"
            "rotation_state=? WHERE node_id=?",
            (new_cred, 2, models.CRED_PENDING_INSTALL, "node-a"))
    # 平台账本此刻仍认为旧凭据有效（模拟崩溃前状态）
    with db_mod.tx() as conn:
        conn.execute("UPDATE node_credentials SET rotation_error=? WHERE node_id=?",
                     ("模拟：轮换调用后平台崩溃", "node-a"))

    # 重启收尾：用待切换凭据核实 -> ACTIVE；旧凭据未复活
    notes = await credentials.resume_pending()
    assert any("node-a" in n for n in notes)
    a = next(c for c in (await client.get("/api/credentials")).json()
             if c["node_id"] == "node-a")
    assert a["state"] == "ACTIVE" and a["credential_version"] == 2
    r_old = await node_direct(sim_a, initial_credential("node-a"), "/models/by-replica/x")
    assert r_old.status_code == 401
    # 平台业务调用使用新凭据，能正常部署
    dep_id = await submit(client, "after-crash", mem=128, replicas=1)
    dep = await wait_for(client, dep_id, {"AVAILABLE"})
    assert dep["replicas"][0]["status"] == "LOADED"


@pytest.mark.asyncio
async def test_09_rotate_then_unload_loaded_replica_via_api(env):
    """轮换后通过平台正常卸载已加载副本（查询与卸载都必须带新凭据）。"""
    client, (sim_a, sim_b), _ = env
    dep_id = await submit(client, "unload-me", mem=2048, replicas=1)
    dep = await wait_for(client, dep_id, {"AVAILABLE"})
    rep = dep["replicas"][0]
    node_id = rep["node_id"]
    sim_app = sim_a if node_id == "node-a" else sim_b

    assert (await client.post(f"/api/nodes/{node_id}/rotate", json={})).json()[
        "rotation"]["state"] == "ACTIVE"
    # 节点侧仍持有已加载副本，平台用新凭据查询能得到一致结果
    rec = (await client.post(f"/api/deployments/{dep_id}/reconcile")).json()
    assert next(r for r in rec["replicas"] if r["node_id"] == node_id)["status"] == "LOADED"

    # 平台服务层的卸载调用也应带新凭据成功
    from app import models
    from app import db as db_mod
    with db_mod.tx() as conn:
        service._set_replica(conn, rep["id"], models.REP_RELEASING, error="演练：卸载")
    await service.poll_releasing()
    deadline = asyncio.get_event_loop().time() + 10
    while asyncio.get_event_loop().time() < deadline:
        cur = (await client.get(f"/api/deployments/{dep_id}")).json()
        if next(r for r in cur["replicas"] if r["id"] == rep["id"])["status"] == "RELEASED":
            break
        await service.poll_releasing()
        await asyncio.sleep(0.2)
    cur = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert next(r for r in cur["replicas"] if r["id"] == rep["id"])["status"] == "RELEASED"
    assert sim_app.state.replicas[rep["id"]]["status"] == "unloaded"


@pytest.mark.asyncio
async def test_07_node_restart_persists_revocation(env):
    client, sims, _ = env
    sim_a, sim_b = sims
    state_dir = os.path.join(TEST_DIR, "nodestate")
    # 用持久化状态文件重建节点，轮换后重启节点也不能复活旧凭据
    from app import db as db_mod
    fresh_a, fresh_b = make_sims(state_dir)
    sims[0], sims[1] = fresh_a, fresh_b
    await install_transport(client, fresh_a, fresh_b)

    resp = await client.post("/api/nodes/node-a/rotate", json={})
    assert resp.json()["rotation"]["state"] == "ACTIVE"
    new_cred = fresh_a.state.credential_state["credential"]

    # 重启节点：从状态文件恢复
    restarted_a, _ = make_sims(state_dir)
    assert restarted_a.state.credential_state["credential"] == new_cred
    assert restarted_a.state.credential_state["version"] == 2
    r_old = await node_direct(restarted_a, initial_credential("node-a"), "/models/by-replica/x")
    assert r_old.status_code == 401
    r_new = await node_direct(restarted_a, new_cred, "/models/by-replica/x")
    assert r_new.status_code == 404

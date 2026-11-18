"""节点工作凭据账本与单节点轮换流程。

安全目标：
1. 平台向节点下发加载/查询/卸载时，必须证明持有该节点**当前**凭据；
   轮换生效后才送达的旧凭据请求由节点 401 拒绝且不执行。
2. 轮换前的在途加载可能仍会完成：凭据被拒/回执不明时**保留显存待核**，
   等新凭据生效后再核实副本，不能仅因旧请求被拒就释放显存。
3. 轮换与加载、对账交错，或平台/节点重启后，旧凭据不得复活：
   - 平台账本只从 SQLite 读取；初始凭据只在节点凭据行首次插入时使用；
   - 节点侧轮换结果与吊销哈希持久化，重启后旧凭据仍被拒。
4. 已加载副本在轮换后仍可用（节点只校验凭据，不随轮换清理副本），
   后续查询/卸载使用新凭据即可。

轮换状态机（每节点独立）：
  IDLE --rotate--> PENDING_INSTALL --节点确认新凭据--> ACTIVE
                          |--冲突/状态不明--> UNRESOLVED --核实--> ACTIVE
  ACTIVE --rotate--> PENDING_INSTALL ...
  任一状态都允许再次发起轮换；未决的新凭据在重试时复用（版本号幂等），
  避免节点已切换后平台又生成第三个凭据。
"""
from __future__ import annotations

import asyncio
import hashlib
import secrets
from typing import Any

from fastapi import HTTPException

from . import config, db, models, node_client

# 同一节点的轮换/核实串行化：并发点击不能同时生成两个新凭据
_LOCKS: dict[str, tuple[asyncio.AbstractEventLoop, asyncio.Lock]] = {}


def _node_lock(node_id: str) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    entry = _LOCKS.get(node_id)
    if entry is None or entry[0] is not loop:
        entry = (loop, asyncio.Lock())
        _LOCKS[node_id] = entry
    return entry[1]


def _new_credential() -> str:
    return secrets.token_urlsafe(32)


def _hash(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def ensure_rows(conn) -> None:
    """为每个已配置节点建立凭据行；已存在的行绝不覆盖（防止重启复活旧凭据）。"""
    from .service import now
    for n in config.NODES:
        conn.execute(
            "INSERT OR IGNORE INTO node_credentials(node_id,credential,version,rotated_at,"
            "pending_credential,pending_version,rotation_state,rotation_error,"
            "rotation_started_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (n.node_id, config.INITIAL_CREDENTIALS[n.node_id], 1, None,
             None, None, models.CRED_IDLE, None, None, now()),
        )


def _row(node_id: str) -> dict[str, Any]:
    row = db.query_one("SELECT * FROM node_credentials WHERE node_id=?", (node_id,))
    if not row:
        raise HTTPException(404, "节点不存在")
    return dict(row)


# 供 node_client 注入：所有业务调用在此读取账本当前凭据
def credential_provider(node_id: str) -> str:
    row = db.query_one("SELECT credential FROM node_credentials WHERE node_id=?", (node_id,))
    if not row:
        return config.INITIAL_CREDENTIALS.get(node_id, "")
    return row["credential"]


def credential_summary(node_id: str) -> dict[str, Any]:
    row = _row(node_id)
    version = row["version"]
    return {
        "node_id": node_id,
        "credential_version": version,
        "state": row["rotation_state"],
        "state_cn": models.CRED_STATE_CN.get(row["rotation_state"], row["rotation_state"]),
        "badge": models.CRED_STATE_BADGE.get(row["rotation_state"], "secondary"),
        "rotated_at": row["rotated_at"],
        "rotation_started_at": row["rotation_started_at"],
        "rotation_error": row["rotation_error"],
        "pending_version": row["pending_version"],
        # 只暴露凭据指纹，绝不返回明文
        "credential_fingerprint": _hash(row["credential"])[:12],
    }


def node_book_extra(node_id: str) -> dict[str, Any]:
    try:
        return credential_summary(node_id)
    except HTTPException:
        return {}


async def rotate(node_id: str, requested: str | None = None) -> dict[str, Any]:
    """单节点轮换：先记账，再让节点切换，最后用新凭据核实。

    关键顺序：待切换的新凭据先持久化到 SQLite（PENDING_INSTALL），再调用节点；
    这样即使平台在调用途中崩溃，重启后仍能拿同一新凭据完成核实，
    不会出现“节点已换、平台不记得新凭据”的失联状态。
    """
    if node_id not in config.NODE_MAP:
        raise HTTPException(404, "节点不存在")
    async with _node_lock(node_id):
        return await _rotate_locked(node_id, requested)


async def _rotate_locked(node_id: str, requested: str | None) -> dict[str, Any]:
    from .service import log_event, now

    row = _row(node_id)
    state = row["rotation_state"]

    if state == models.CRED_PENDING_INSTALL and row["pending_credential"]:
        # 上一次轮换未完成：复用同一新凭据与版本，重试是幂等的
        new_credential = row["pending_credential"]
        new_version = int(row["pending_version"])
    else:
        if state == models.CRED_UNRESOLVED:
            raise HTTPException(
                409, "该节点上次轮换结果未核实，请先调用『核实凭据』确认节点状态后再轮换")
        current = row["credential"]
        if requested:
            new_credential = requested.strip()
            if _hash(new_credential) == _hash(current):
                raise HTTPException(400, "新凭据不能与当前凭据相同")
        else:
            new_credential = _new_credential()
        new_version = int(row["version"]) + 1
        with db.tx() as conn:
            conn.execute(
                "UPDATE node_credentials SET pending_credential=?,pending_version=?,"
                "rotation_state=?,rotation_error=?,rotation_started_at=?,updated_at=? "
                "WHERE node_id=?",
                (new_credential, new_version, models.CRED_PENDING_INSTALL, None,
                 now(), now(), node_id),
            )
            log_event(conn, "CRED_ROTATE_START",
                      f"{node_id} 发起凭据轮换：v{row['version']} -> v{new_version}，"
                      f"新凭据指纹 {_hash(new_credential)[:12]}（尚未在节点生效）",
                      node_id=node_id)
        row = _row(node_id)

    node = config.NODE_MAP[node_id]
    old_credential = row["credential"]
    result = await node_client.rotate(node.base_url, old_credential,
                                      new_credential, new_version)

    if result.ok:
        data = result.data or {}
        confirmed_version = int(data.get("credential_version", new_version))
        with db.tx() as conn:
            if data.get("already"):
                # 之前其实已切换，只是回执丢失；现在确认节点就是新凭据
                conn.execute(
                    "UPDATE node_credentials SET rotation_state=?,rotation_error=?,"
                    "updated_at=? WHERE node_id=?",
                    (models.CRED_UNRESOLVED,
                     "节点此前已切换为新凭据（幂等重放），需用新凭据核实后转已轮换",
                     now(), node_id),
                )
                log_event(conn, "CRED_ROTATE_REPLAY",
                          f"{node_id} 节点已持有新凭据 v{confirmed_version}，等待核实",
                          node_id=node_id)
            else:
                conn.execute(
                    "UPDATE node_credentials SET credential=?,version=?,rotated_at=?,"
                    "pending_credential=NULL,pending_version=NULL,rotation_state=?,"
                    "rotation_error=?,updated_at=? WHERE node_id=?",
                    (new_credential, confirmed_version, now(), models.CRED_ACTIVE,
                     None, now(), node_id),
                )
                log_event(conn, "CRED_ROTATE_INSTALLED",
                          f"{node_id} 新凭据 v{confirmed_version} 已在节点生效，旧凭据即时失效",
                          node_id=node_id)
    elif result.uncertain:
        # 节点可能已经切换也可能没有：保留待切换凭据，禁止回退，等待核实
        with db.tx() as conn:
            conn.execute(
                "UPDATE node_credentials SET rotation_state=?,rotation_error=?,updated_at=? "
                "WHERE node_id=?",
                (models.CRED_UNRESOLVED,
                 f"{result.error}；节点可能已切换，禁止用旧凭据继续，请核实", now(), node_id),
            )
            log_event(conn, "CRED_ROTATE_UNCERTAIN",
                      f"{node_id} 轮换回执不明：{result.error}；保留待核", node_id=node_id)
    else:
        # 节点明确拒绝（409/4xx）：凭据未切换，保留旧凭据与待切换信息供重试
        with db.tx() as conn:
            conn.execute(
                "UPDATE node_credentials SET rotation_state=?,rotation_error=?,updated_at=? "
                "WHERE node_id=?",
                (models.CRED_PENDING_INSTALL, result.error, now(), node_id),
            )
            log_event(conn, "CRED_ROTATE_REJECTED",
                      f"{node_id} 轮换被节点拒绝：{result.error}", node_id=node_id)

    return await _verify_locked(node_id)


async def verify(node_id: str) -> dict[str, Any]:
    """用当前账本凭据核实轮换结果，决定是否切换/回退。

    - 持旧凭据能读到节点版本 v：节点未切换 -> 保持待切换，可重试；
    - 持新凭据（pending）能读到节点版本 v+1：切换成功 -> ACTIVE；
    - 两者都不行/版本不符：UNRESOLVED，要求人工，绝不猜测释放。
    """
    if node_id not in config.NODE_MAP:
        raise HTTPException(404, "节点不存在")
    async with _node_lock(node_id):
        return await _verify_locked(node_id)


async def _verify_locked(node_id: str) -> dict[str, Any]:
    from .service import log_event, now

    row = _row(node_id)
    node = config.NODE_MAP[node_id]
    state = row["rotation_state"]

    if state not in (models.CRED_PENDING_INSTALL, models.CRED_UNRESOLVED):
        return credential_summary(node_id)

    pending = row["pending_credential"]
    pending_version = row["pending_version"]
    old_credential = row["credential"]

    # 1) 先试待切换的新凭据
    new_check: node_client.CallResult | None = None
    if pending:
        new_check = await node_client.auth_status(node.base_url, pending)
        if new_check.ok and int((new_check.data or {}).get("credential_version", -1)) == int(pending_version):
            with db.tx() as conn:
                conn.execute(
                    "UPDATE node_credentials SET credential=?,version=?,rotated_at=?,"
                    "pending_credential=NULL,pending_version=NULL,rotation_state=?,"
                    "rotation_error=?,updated_at=? WHERE node_id=?",
                    (pending, int(pending_version), now(), models.CRED_ACTIVE,
                     None, now(), node_id),
                )
                log_event(conn, "CRED_ROTATE_CONFIRMED",
                          f"{node_id} 已用新凭据核实 v{pending_version} 生效，旧凭据吊销",
                          node_id=node_id)
            return credential_summary(node_id)

    # 2) 再试旧凭据：仍能读到旧版本 -> 节点未切换，保留待切换可重试
    old_check = await node_client.auth_status(node.base_url, old_credential)
    if old_check.ok:
        actual = int((old_check.data or {}).get("credential_version", -1))
        if actual == int(row["version"]):
            with db.tx() as conn:
                conn.execute(
                    "UPDATE node_credentials SET rotation_state=?,rotation_error=?,updated_at=? "
                    "WHERE node_id=?",
                    (models.CRED_PENDING_INSTALL,
                     f"节点仍使用 v{actual}，新凭据尚未生效，可重试轮换",
                     now(), node_id),
                )
                log_event(conn, "CRED_ROTATE_NOT_APPLIED",
                          f"{node_id} 仍为 v{actual}，轮换未生效", node_id=node_id)
        else:
            with db.tx() as conn:
                conn.execute(
                    "UPDATE node_credentials SET rotation_state=?,rotation_error=?,updated_at=? "
                    "WHERE node_id=?",
                    (models.CRED_UNRESOLVED,
                     f"节点报告版本 v{actual}，与平台 v{row['version']} 不一致，需人工核查",
                     now(), node_id),
                )
                log_event(conn, "CRED_ROTATE_MISMATCH",
                          f"{node_id} 版本不一致：节点 v{actual} / 平台 v{row['version']}",
                          node_id=node_id)
        return credential_summary(node_id)

    if new_check and (new_check.transport_failed or old_check.transport_failed):
        with db.tx() as conn:
            conn.execute(
                "UPDATE node_credentials SET rotation_state=?,rotation_error=?,updated_at=? "
                "WHERE node_id=?",
                (models.CRED_UNRESOLVED,
                 f"节点不可达，无法核实轮换结果：{(new_check or old_check).error}",
                 now(), node_id),
            )
            log_event(conn, "CRED_ROTATE_BLOCKED",
                      f"{node_id} 不可达，轮换结果保持待核", node_id=node_id)
        return credential_summary(node_id)

    # 两种凭据都被拒：节点已被第三方轮换或状态异常，禁止猜测
    with db.tx() as conn:
        conn.execute(
            "UPDATE node_credentials SET rotation_state=?,rotation_error=?,updated_at=? "
            "WHERE node_id=?",
            (models.CRED_UNRESOLVED,
             "旧凭据与新凭据均被节点拒绝，需人工核对节点实际凭据",
             now(), node_id),
        )
        log_event(conn, "CRED_ROTATE_UNRESOLVED",
                  f"{node_id} 新旧凭据均被拒，禁止自动回退", node_id=node_id)
    return credential_summary(node_id)


def all_credentials() -> list[dict[str, Any]]:
    rows = db.query("SELECT node_id FROM node_credentials ORDER BY node_id")
    return [credential_summary(r["node_id"]) for r in rows]


async def resume_pending() -> list[str]:
    """启动时收尾未完成的轮换：按账本里已持久化的待切换凭据核实。

    平台在轮换调用途中崩溃时，节点可能已切换也可能没有；重启后必须用
    同一待切换凭据去核实，而不是回退初始凭据（那样旧凭据就“复活”了）。
    """
    notes: list[str] = []
    for row in db.query(
        "SELECT node_id,rotation_state FROM node_credentials ORDER BY node_id"
    ):
        if row["rotation_state"] not in (models.CRED_PENDING_INSTALL,
                                         models.CRED_UNRESOLVED):
            continue
        summary = await verify(row["node_id"])
        notes.append(f"{row['node_id']}: {summary['state_cn']}"
                     + (f"（{summary['rotation_error']}）" if summary.get("rotation_error") else ""))
    return notes

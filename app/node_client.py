"""节点 HTTP 客户端：所有节点交互的统一出口。

工作凭据：
- 加载 / 查询 / 卸载 / 轮换核实均携带 `X-Node-Credential`，证明平台持有该节点当前凭据；
- 凭据在请求构造时从平台账本读取，轮换后新请求自动使用新凭据；
- 轮换前构造、轮换生效后才送达的旧请求会被节点 401 拒绝，且不会被执行。

错误分类（决定显存处置语义）：
- 传输层异常（超时/连接失败/协议异常）：节点真实状态未知 -> 保留占用待核
- 401：平台与节点凭据不一致，节点未执行本次请求，但也不能据此认定节点无残留
  -> 保留占用，用当前凭据重新核实后才可决定
- 其他显式 HTTP 错误（4xx/5xx）：节点明确表达拒绝/失败 -> 确认未占用，可释放预留
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

import httpx

from . import config

CREDENTIAL_HEADER = "X-Node-Credential"


def _default_credential(node_id: str) -> str:
    return config.INITIAL_CREDENTIALS.get(node_id, f"dev-cred-{node_id}")


# 由 service.init_db() 注入：从持久化账本读取节点当前凭据。
CREDENTIAL_PROVIDER: Callable[[str], str] = _default_credential


def credential_for(base_url: str) -> str:
    """按 base_url 找到节点并取当前凭据。"""
    for node in config.NODES:
        if node.base_url == base_url:
            return CREDENTIAL_PROVIDER(node.node_id)
    return ""


@dataclass
class CallResult:
    ok: bool
    status_code: int = 0
    data: Any = None
    error: str = ""
    timed_out: bool = False
    connect_error: bool = False  # 传输层问题：节点状态未知，必须保留占用
    auth_failed: bool = False    # 节点拒绝凭据：本次请求未执行，但仍需核实后才能释放

    @property
    def transport_failed(self) -> bool:
        """节点状态不可知（超时或连接异常），调用方须保留占用。"""
        return self.timed_out or self.connect_error

    @property
    def uncertain(self) -> bool:
        """不能据此释放显存的失败：传输失败或凭据被拒。"""
        return self.transport_failed or self.auth_failed

    @property
    def failed(self) -> bool:
        return not self.ok


_client: httpx.AsyncClient | None = None


async def client() -> httpx.AsyncClient:
    global _client
    if _client is None or _client.is_closed:
        _client = httpx.AsyncClient(timeout=config.CALL_TIMEOUT)
    return _client


async def close() -> None:
    global _client
    if _client and not _client.is_closed:
        await _client.aclose()
    _client = None


def _auth_result(r: httpx.Response) -> CallResult:
    detail = ""
    try:
        detail = r.json().get("detail", "")
    except Exception:
        detail = r.text[:200]
    return CallResult(
        False, r.status_code,
        error=f"节点拒绝工作凭据(HTTP {r.status_code}): {detail}；保留占用，需用当前凭据核实",
        auth_failed=True,
    )


async def health(base_url: str) -> CallResult:
    """健康通道不带凭据（带外管理口），仅反映节点存活与数据面模式。"""
    try:
        c = await client()
        r = await c.get(f"{base_url}/health")
        if r.status_code == 200:
            return CallResult(True, 200, r.json())
        return CallResult(False, r.status_code, error=f"HTTP {r.status_code}")
    except httpx.TimeoutException:
        return CallResult(False, timed_out=True, error="健康探测超时（节点失联）")
    except (httpx.HTTPError, OSError) as exc:
        return CallResult(False, connect_error=True,
                          error=f"连接异常: {exc.__class__.__name__}")


async def auth_status(base_url: str, credential: str) -> CallResult:
    """用指定凭据核实节点当前凭据版本（轮换收尾/冲突检测）。"""
    try:
        c = await client()
        r = await c.get(f"{base_url}/auth/status",
                        headers={CREDENTIAL_HEADER: credential})
        if r.status_code == 200:
            return CallResult(True, 200, r.json())
        if r.status_code == 401:
            return _auth_result(r)
        return CallResult(False, r.status_code, error=f"凭据核实被拒(HTTP {r.status_code})")
    except httpx.TimeoutException:
        return CallResult(False, timed_out=True, error="凭据核实超时（节点失联）")
    except (httpx.HTTPError, OSError) as exc:
        return CallResult(False, connect_error=True,
                          error=f"凭据核实连接失败: {exc.__class__.__name__}")


async def rotate(base_url: str, credential: str, new_credential: str,
                 version: int) -> CallResult:
    try:
        c = await client()
        r = await c.post(
            f"{base_url}/admin/rotate",
            headers={CREDENTIAL_HEADER: credential},
            json={"new_credential": new_credential, "version": version},
        )
        if r.status_code == 200:
            return CallResult(True, 200, r.json())
        if r.status_code == 401:
            return _auth_result(r)
        detail = ""
        try:
            detail = r.json().get("detail", "")
        except Exception:
            detail = r.text[:200]
        return CallResult(False, r.status_code,
                          error=f"轮换被节点拒绝(HTTP {r.status_code}): {detail}")
    except httpx.TimeoutException:
        return CallResult(False, timed_out=True,
                          error="轮换调用超时，节点是否已切换未知")
    except (httpx.HTTPError, OSError) as exc:
        return CallResult(False, connect_error=True,
                          error=f"轮换连接失败，节点是否已切换未知: {exc.__class__.__name__}")


async def load(base_url: str, model_name: str, replica_id: str, epoch: int, mem_mb: int) -> CallResult:
    try:
        c = await client()
        r = await c.post(
            f"{base_url}/models/{model_name}/load",
            params={"replica": replica_id, "epoch": epoch, "mem_mb": mem_mb},
            headers={CREDENTIAL_HEADER: credential_for(base_url)},
        )
        if r.status_code in (202, 200):
            return CallResult(True, r.status_code, r.json())
        if r.status_code == 401:
            return _auth_result(r)
        detail = ""
        try:
            detail = r.json().get("detail", "")
        except Exception:
            detail = r.text[:200]
        # 节点明确拒绝：确认未占用其显存
        return CallResult(False, r.status_code, error=f"加载被节点拒绝(HTTP {r.status_code}): {detail}")
    except httpx.TimeoutException:
        # 调用在途失联：节点可能已加载也可能没有，必须保留占用待核
        return CallResult(False, timed_out=True,
                          error="加载调用超时，节点状态未知（保留占用待核）")
    except (httpx.HTTPError, OSError) as exc:
        return CallResult(False, connect_error=True,
                          error=f"连接失败（节点失联，状态未知，保留占用待核）: {exc.__class__.__name__}")


async def unload(base_url: str, model_name: str, replica_id: str, epoch: int) -> CallResult:
    try:
        c = await client()
        r = await c.post(
            f"{base_url}/models/{model_name}/unload",
            params={"replica": replica_id, "epoch": epoch},
            headers={CREDENTIAL_HEADER: credential_for(base_url)},
        )
        if r.status_code in (202, 200):
            return CallResult(True, r.status_code, r.json())
        if r.status_code == 401:
            return _auth_result(r)
        return CallResult(False, r.status_code, error=f"卸载被拒(HTTP {r.status_code})")
    except httpx.TimeoutException:
        return CallResult(False, timed_out=True,
                          error="卸载调用超时（保持释放中，待对账确认）")
    except (httpx.HTTPError, OSError) as exc:
        return CallResult(False, connect_error=True,
                          error=f"连接失败（保持释放中，待对账确认）: {exc.__class__.__name__}")


async def query_replica(base_url: str, replica_id: str, epoch: int) -> CallResult:
    try:
        c = await client()
        r = await c.get(
            f"{base_url}/models/by-replica/{replica_id}",
            params={"epoch": epoch},
            headers={CREDENTIAL_HEADER: credential_for(base_url)},
        )
        if r.status_code == 200:
            return CallResult(True, 200, r.json())
        if r.status_code == 401:
            return _auth_result(r)
        if r.status_code == 404:
            return CallResult(True, 404, {"status": "unknown"})
        return CallResult(False, r.status_code, error=f"查询被拒(HTTP {r.status_code})")
    except httpx.TimeoutException:
        return CallResult(False, timed_out=True, error="查询超时（节点失联，继续待核）")
    except (httpx.HTTPError, OSError) as exc:
        return CallResult(False, connect_error=True,
                          error=f"连接失败（节点失联，继续待核）: {exc.__class__.__name__}")

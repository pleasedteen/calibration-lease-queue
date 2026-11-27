"""队列服务 / 工作进程 / 测试驱动共用的 HTTP JSON 工具。

只依赖 Python 标准库，保证组件可以用 ``python -I`` 直接启动，
不需要安装任何第三方包。
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from typing import Any, Dict, Optional, Tuple


class HttpError(Exception):
    """HTTP 错误响应。保留状态码和服务端返回的 JSON 错误体。"""

    def __init__(self, status: int, payload: Any):
        self.status = status
        self.payload = payload
        super().__init__(f"HTTP {status}: {payload}")


def request_json(
    method: str,
    url: str,
    body: Optional[Dict[str, Any]] = None,
    *,
    timeout: float = 10.0,
    raise_on_error: bool = True,
) -> Tuple[int, Any]:
    """发起一次 JSON HTTP 请求，返回 ``(状态码, 解析后的 JSON)``。

    ``raise_on_error=False`` 时 4xx/5xx 不抛异常，调用方自行判断状态码；
    连接类错误仍然抛出（测试里用它判断服务是否可达）。
    """
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            status = resp.status
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        status = exc.code
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else None
        except (ValueError, UnicodeDecodeError):
            payload = {"error": "unparseable error response", "raw": raw.decode("utf-8", "replace")}
        if raise_on_error:
            raise HttpError(status, payload)
        return status, payload
    if not raw:
        return status, None
    return status, json.loads(raw.decode("utf-8"))


def wait_until(
    check,
    *,
    timeout: float,
    interval: float = 0.1,
    message: str = "condition not reached",
):
    """轮询直到 ``check()`` 返回真值或超时，返回最后一次真值。"""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = check()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{message} (after {timeout:.1f}s), last={last!r}")


def wait_port_closed(url: str, timeout: float = 5.0) -> None:
    """等待一个 HTTP 端口拒绝连接（用于确认进程已退出）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            request_json("GET", url, timeout=2.0, raise_on_error=False)
        except OSError:
            return
        time.sleep(0.1)
    raise AssertionError(f"service at {url} is still accepting connections")

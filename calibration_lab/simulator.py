"""本地仪器模拟器。

每台仪器被建模为一个独立的“校准代理”：

* 同一台仪器同一时刻只接受一项校准，忙时启动返回 409；
* 校准一旦启动就由模拟器自己的线程跑，发起它的工作进程退出也会继续；
* 结果保存在模拟器本地文件（``simulator_state.json``），模拟器重启后
  已完成的结果仍可通过 ``GET /instruments/{id}/result?attempt_id=`` 取回，
  仍在运行的校准继续占用仪器；
* ``mode=timed`` 时校准按 ``duration`` 自动结束（演示/普通运行）；
* ``mode=manual`` 时校准只能由测试调用
  ``POST /instruments/{id}/finish`` 结束——这是“测试能控制校准何时结束”
  的入口，可选择成功或失败以及回执内容。

启动示例::

    python -I simulator.py --port 8100 --state-dir ./data/sim \
        --instruments INST-A,INST-B,INST-C --mode manual
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional

STATE_FILE = "simulator_state.json"


class Instrument:
    """单台仪器的状态机，自带锁。"""

    def __init__(self, instrument_id: str, mode: str, timed_duration: float,
                 on_persist=None):
        self.instrument_id = instrument_id
        self.mode = mode  # manual | timed
        self.timed_duration = timed_duration
        self.lock = threading.RLock()
        # 当前运行中的校准；没有运行时为 None
        self.current: Optional[Dict[str, Any]] = None
        # attempt_id -> 已完成校准的回执
        self.results: Dict[str, Dict[str, Any]] = {}
        # 历史完成的 attempt 列表，方便人工排查
        self.history: List[str] = []
        # 状态变化后的持久化回调（由 Simulator 注入，保证定时器线程也能落盘）
        self.on_persist = on_persist

    def _persist(self) -> None:
        if self.on_persist is not None:
            self.on_persist()

    @staticmethod
    def _public_current(current: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        """对外视图：剔除不可序列化的 timer 等内部字段。"""
        if current is None:
            return None
        return {k: v for k, v in current.items() if k != "timer"}

    def to_public(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "instrument_id": self.instrument_id,
                "state": "busy" if self.current else "idle",
                "current_attempt": self._public_current(self.current),
                "completed_attempts": list(self.history),
            }

    def start(self, attempt_id: str, request_id: str, duration: Optional[float]) -> Dict[str, Any]:
        with self.lock:
            if self.current is not None:
                raise BusyError(self.instrument_id, self.current["attempt_id"])
            started_at = time.time()
            self.current = {
                "attempt_id": attempt_id,
                "request_id": request_id,
                "started_at": started_at,
                "mode": self.mode,
            }
            effective_duration = self.timed_duration if duration is None else duration
            if self.mode == "timed":
                timer = threading.Timer(
                    max(0.05, effective_duration),
                    self._auto_finish,
                    args=(attempt_id,),
                )
                timer.daemon = True
                self.current["timer"] = timer
                timer.start()
            return self._public_current(self.current)

    def finish(
        self,
        attempt_id: str,
        *,
        success: bool,
        result: Optional[Dict[str, Any]] = None,
        error: Optional[str] = None,
    ) -> Dict[str, Any]:
        with self.lock:
            current = self.current
            if current is None:
                raise StateError(f"instrument {self.instrument_id} is idle, nothing to finish")
            if current["attempt_id"] != attempt_id:
                raise StateError(
                    f"attempt {attempt_id} is not running on {self.instrument_id}; "
                    f"running attempt is {current['attempt_id']}"
                )
            return self._finish_locked(
                current,
                success=success,
                result=result,
                error=error,
                finished_at=time.time(),
            )

    def _auto_finish(self, attempt_id: str) -> None:
        with self.lock:
            current = self.current
            if current is None or current["attempt_id"] != attempt_id:
                return
            self._finish_locked(
                current,
                success=True,
                result={
                    "measurements": {"gain": 1.0, "offset": 0.0},
                    "note": "auto-finished timed calibration",
                },
                error=None,
                finished_at=time.time(),
            )
        # 定时器线程不经过 Simulator 的请求包装，需自行触发持久化
        self._persist()

    def _finish_locked(
        self,
        current: Dict[str, Any],
        *,
        success: bool,
        result: Optional[Dict[str, Any]],
        error: Optional[str],
        finished_at: float,
    ) -> Dict[str, Any]:
        timer = current.get("timer")
        if timer is not None:
            timer.cancel()
        receipt = {
            "instrument_id": self.instrument_id,
            "attempt_id": current["attempt_id"],
            "request_id": current["request_id"],
            "success": bool(success),
            "result": result if success and result is not None else (result if success else None),
            "error": None if success else (error or "calibration failed"),
            "started_at": current["started_at"],
            "finished_at": finished_at,
        }
        self.results[current["attempt_id"]] = receipt
        self.history.append(current["attempt_id"])
        self.current = None
        return dict(receipt)

    def get_result(self, attempt_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            receipt = self.results.get(attempt_id)
            return dict(receipt) if receipt else None

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "instrument_id": self.instrument_id,
                "mode": self.mode,
                "timed_duration": self.timed_duration,
                "current": {
                    k: v for k, v in (self.current or {}).items() if k != "timer"
                } if self.current else None,
                "results": self.results,
                "history": self.history,
            }

    def restore(self, snap: Dict[str, Any]) -> None:
        with self.lock:
            self.mode = snap.get("mode", self.mode)
            self.timed_duration = snap.get("timed_duration", self.timed_duration)
            self.results = dict(snap.get("results", {}))
            self.history = list(snap.get("history", []))
            current = snap.get("current")
            if current:
                # 重启后校准仍视为在跑，继续占用仪器；手动模式等待 finish，
                # 定时模式按剩余时间重新挂一个定时器（测试只使用手动模式重启）。
                current = dict(current)
                if self.mode == "timed":
                    remaining = self.timed_duration - (time.time() - current["started_at"])
                    timer = threading.Timer(
                        max(0.05, remaining),
                        self._auto_finish,
                        args=(current["attempt_id"],),
                    )
                    timer.daemon = True
                    current["timer"] = timer
                    timer.start()
                self.current = current
            else:
                self.current = None


class BusyError(Exception):
    def __init__(self, instrument_id: str, running_attempt: str):
        self.instrument_id = instrument_id
        self.running_attempt = running_attempt
        super().__init__(f"instrument {instrument_id} is busy with attempt {running_attempt}")


class StateError(Exception):
    pass


class Simulator:
    """仪器集合 + JSON 状态持久化。"""

    def __init__(
        self,
        instrument_ids: List[str],
        state_dir: str,
        mode: str,
        timed_duration: float,
    ):
        os.makedirs(state_dir, exist_ok=True)
        self.state_path = os.path.join(state_dir, STATE_FILE)
        self.mode = mode
        self.timed_duration = timed_duration
        self.global_lock = threading.Lock()
        self.instruments: Dict[str, Instrument] = {
            iid: Instrument(iid, mode, timed_duration, on_persist=self._persist_from_timer)
            for iid in instrument_ids
        }
        self._restore()

    # ---------- 持久化 ----------
    def _persist_locked(self) -> None:
        payload = {
            "mode": self.mode,
            "timed_duration": self.timed_duration,
            "instruments": [inst.snapshot() for inst in self.instruments.values()],
        }
        tmp = self.state_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, self.state_path)

    def _persist_from_timer(self) -> None:
        """定时器线程入口：与请求线程共用同一把全局锁再落盘。"""
        with self.global_lock:
            self._persist_locked()

    def _restore(self) -> None:
        if not os.path.exists(self.state_path):
            return
        with open(self.state_path, "r", encoding="utf-8") as fh:
            payload = json.load(fh)
        for snap in payload.get("instruments", []):
            inst = self.instruments.get(snap["instrument_id"])
            if inst is not None:
                inst.restore(snap)

    def _with_persist(self, fn):
        with self.global_lock:
            out = fn()
            self._persist_locked()
            return out

    # ---------- 业务操作 ----------
    def list_instruments(self) -> List[Dict[str, Any]]:
        with self.global_lock:
            return [inst.to_public() for inst in self.instruments.values()]

    def status(self, instrument_id: str) -> Dict[str, Any]:
        inst = self._require(instrument_id)
        return inst.to_public()

    def start_calibration(
        self,
        instrument_id: str,
        attempt_id: str,
        request_id: str,
        duration: Optional[float],
    ) -> Dict[str, Any]:
        inst = self._require(instrument_id)
        return self._with_persist(lambda: inst.start(attempt_id, request_id, duration))

    def finish_calibration(
        self,
        instrument_id: str,
        attempt_id: str,
        *,
        success: bool,
        result: Optional[Dict[str, Any]],
        error: Optional[str],
    ) -> Dict[str, Any]:
        inst = self._require(instrument_id)
        return self._with_persist(
            lambda: inst.finish(attempt_id, success=success, result=result, error=error)
        )

    def result(self, instrument_id: str, attempt_id: str) -> Optional[Dict[str, Any]]:
        inst = self._require(instrument_id)
        return inst.get_result(attempt_id)

    def _require(self, instrument_id: str) -> Instrument:
        try:
            return self.instruments[instrument_id]
        except KeyError:
            raise NotFoundError(f"unknown instrument {instrument_id}")


class NotFoundError(Exception):
    pass


def make_handler(sim: Simulator):
    class Handler(BaseHTTPRequestHandler):
        server_version = "CalibSim/1.0"

        def log_message(self, fmt, *args):  # 安静一点；测试驱动单独收集日志
            if os.environ.get("SIM_HTTP_LOG"):
                super().log_message(fmt, *args)

        def _send(self, status: int, payload: Any) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> Dict[str, Any]:
            length = int(self.headers.get("Content-Length") or 0)
            if length == 0:
                return {}
            raw = self.rfile.read(length)
            if not raw:
                return {}
            return json.loads(raw.decode("utf-8"))

        def do_GET(self):  # noqa: N802 (标准库命名)
            try:
                path = self.path.split("?", 1)[0]
                if path == "/health":
                    self._send(200, {"status": "ok", "time": time.time()})
                    return
                if path == "/instruments":
                    self._send(200, {"instruments": sim.list_instruments()})
                    return
                parts = [p for p in path.split("/") if p]
                # /instruments/{id}
                if len(parts) == 2 and parts[0] == "instruments":
                    self._send(200, sim.status(parts[1]))
                    return
                # /instruments/{id}/result?attempt_id=...
                if len(parts) == 3 and parts[0] == "instruments" and parts[2] == "result":
                    query = self._query()
                    attempt_id = query.get("attempt_id")
                    if not attempt_id:
                        self._send(400, {"error": "attempt_id query parameter is required"})
                        return
                    receipt = sim.result(parts[1], attempt_id)
                    if receipt is None:
                        self._send(404, {"error": "no result for attempt", "attempt_id": attempt_id})
                    else:
                        self._send(200, receipt)
                    return
                self._send(404, {"error": "unknown path", "path": path})
            except NotFoundError as exc:
                self._send(404, {"error": str(exc)})
            except Exception as exc:  # pragma: no cover - 防御性
                self._send(500, {"error": f"simulator internal error: {exc}"})

        def do_POST(self):  # noqa: N802
            try:
                path = self.path.split("?", 1)[0]
                parts = [p for p in path.split("/") if p]
                body = self._read_json()
                # /instruments/{id}/calibrations
                if len(parts) == 3 and parts[0] == "instruments" and parts[2] == "calibrations":
                    attempt_id = body.get("attempt_id") or f"sim-{uuid.uuid4().hex[:12]}"
                    request_id = body.get("request_id")
                    if not request_id:
                        self._send(400, {"error": "request_id is required"})
                        return
                    duration = body.get("duration")
                    try:
                        info = sim.start_calibration(parts[1], attempt_id, request_id, duration)
                    except BusyError as exc:
                        self._send(
                            409,
                            {
                                "error": "instrument busy",
                                "instrument_id": exc.instrument_id,
                                "running_attempt": exc.running_attempt,
                            },
                        )
                        return
                    self._send(201, {"calibration": info})
                    return
                # /instruments/{id}/finish —— 测试专用的手动结束入口
                if len(parts) == 3 and parts[0] == "instruments" and parts[2] == "finish":
                    attempt_id = body.get("attempt_id")
                    if not attempt_id:
                        self._send(400, {"error": "attempt_id is required"})
                        return
                    success = bool(body.get("success", True))
                    receipt = sim.finish_calibration(
                        parts[1],
                        attempt_id,
                        success=success,
                        result=body.get("result"),
                        error=body.get("error"),
                    )
                    self._send(200, {"receipt": receipt})
                    return
                self._send(404, {"error": "unknown path", "path": path})
            except NotFoundError as exc:
                self._send(404, {"error": str(exc)})
            except StateError as exc:
                self._send(409, {"error": str(exc)})
            except (ValueError, json.JSONDecodeError) as exc:
                self._send(400, {"error": f"bad request: {exc}"})
            except Exception as exc:  # pragma: no cover - 防御性
                self._send(500, {"error": f"simulator internal error: {exc}"})

        def _query(self) -> Dict[str, str]:
            from urllib.parse import parse_qs, urlparse

            qs = urlparse(self.path).query
            return {k: v[-1] for k, v in parse_qs(qs).items()}

    return Handler


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="本地仪器模拟器")
    parser.add_argument("--port", type=int, default=8100)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument(
        "--state-dir",
        default="./data/simulator",
        help="模拟器状态文件目录（重启后运行中的校准与结果保留）",
    )
    parser.add_argument(
        "--instruments",
        default="INST-A,INST-B,INST-C",
        help="逗号分隔的仪器 ID 列表",
    )
    parser.add_argument(
        "--mode",
        choices=["manual", "timed"],
        default="manual",
        help="manual=测试手动 finish；timed=按 duration 自动结束",
    )
    parser.add_argument("--timed-duration", type=float, default=5.0)
    args = parser.parse_args(argv)

    instrument_ids = [x.strip() for x in args.instruments.split(",") if x.strip()]
    if not instrument_ids:
        parser.error("--instruments 至少需要一台仪器")
    sim = Simulator(instrument_ids, args.state_dir, args.mode, args.timed_duration)
    httpd = ThreadingHTTPServer((args.host, args.port), make_handler(sim))
    httpd.daemon_threads = True
    actual_port = httpd.server_address[1]
    print(
        f"[simulator] listening on http://{args.host}:{actual_port} "
        f"instruments={instrument_ids} mode={args.mode} state={sim.state_path}",
        flush=True,
    )
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

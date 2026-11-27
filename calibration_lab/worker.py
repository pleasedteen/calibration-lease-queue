"""校准工作进程。

工作循环
--------
1. ``POST /requests/claim`` 向队列领取请求（可能拿到新任务或过期重领任务）。
2. 领取后先问仪器模拟器 ``GET /instruments/{id}``：

   * 仪器空闲 → 调用模拟器启动校准，拿到 ``attempt_id`` 对应的仪器校准句柄；
   * 仪器忙碌（说明上一个进程启动的校准还在跑）→ 不启动新校准，
     直接等待这台仪器当前校准结束——这正是“领取过期后等仪器空闲，
     其他进程重新执行/接管未完成请求”的体现。
3. 后台守护线程按租约的 1/3 周期持续续约；只要续约成功，慢校准不受时间限制。
4. 轮询模拟器直到校准结束，拿到仪器回执，再
   ``POST /requests/{id}/complete`` 回报队列。
5. 如果租约丢失（被别的进程重领），本进程的回执会被队列拒绝，
   工作进程记录后跳过，绝不再改动该请求。

进程退出（SIGTERM/SIGKILL）只会停止续约与轮询；仪器模拟器上的校准
由模拟器自己的线程继续运行，校准占用的仪器与执行位仍保留在队列状态中。

启动示例::

    python -I worker.py --queue http://127.0.0.1:8080 \
        --simulator http://127.0.0.1:8100 --worker-id worker-1
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
import threading
import time
import uuid
from typing import Any, Dict, Optional

# 兼容 python -I：部分构建的隔离模式不自动把脚本目录加入 sys.path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import HttpError, request_json  # noqa: E402

# 队列短暂不可用（例如重启）时的重试节奏
RETRY_AFTER_ERROR = 1.0
# 没有可领取任务时的轮询间隔
IDLE_POLL = 0.5
# 等待仪器校准结束的轮询间隔
INSTRUMENT_POLL = 0.2


class LeaseLost(Exception):
    """续约失败：租约已过期或被其他进程接管。"""


class Worker:
    def __init__(
        self,
        queue_url: str,
        simulator_url: str,
        worker_id: str,
        lease_seconds: float,
        instruments: Optional[list],
    ):
        self.queue_url = queue_url.rstrip("/")
        self.simulator_url = simulator_url.rstrip("/")
        self.worker_id = worker_id
        self.lease_seconds = lease_seconds
        self.instruments = instruments
        self.stop_event = threading.Event()
        self.renew_stop: Optional[threading.Event] = None
        self.renew_thread: Optional[threading.Thread] = None
        self._transient_count = 0

    def _log_transient(self, where: str, exc: Exception) -> None:
        """连接类错误日志限流：前 3 次全打，之后每 20 次打一次（含累计数）。"""
        self._transient_count += 1
        if self._transient_count <= 3 or self._transient_count % 20 == 0:
            print(
                f"[worker {self.worker_id}] {where} transient error (#{self._transient_count}): {exc}",
                flush=True,
            )

    def request(self, method: str, path: str, body: Optional[Dict[str, Any]] = None, **kwargs):
        return request_json(method, f"{self._base(path)}", body, **kwargs)

    def _base(self, path: str) -> str:
        if path.startswith("http://") or path.startswith("https://"):
            return path
        return f"{self.queue_url}/{path.lstrip('/')}"

    # ---------------- 主循环 ----------------
    def run(self) -> None:
        print(f"[worker {self.worker_id}] started, queue={self.queue_url} sim={self.simulator_url}", flush=True)
        while not self.stop_event.is_set():
            try:
                status, payload = self.request(
                    "POST",
                    "/requests/claim",
                    {
                        "worker_id": self.worker_id,
                        "lease_seconds": self.lease_seconds,
                        "instruments": self.instruments,
                    },
                    raise_on_error=False,
                )
                if status != 200:
                    print(f"[worker {self.worker_id}] claim failed status={status} payload={payload}", flush=True)
                    time.sleep(RETRY_AFTER_ERROR)
                    continue
                req = payload.get("request")
                if not req:
                    self.stop_event.wait(IDLE_POLL)
                    continue
                self.handle_request(req)
            except (OSError, HttpError) as exc:
                # 队列重启等短暂故障：稍后继续，不退出
                self._log_transient("claim", exc)
                self.stop_event.wait(RETRY_AFTER_ERROR)
        print(f"[worker {self.worker_id}] stopped", flush=True)

    # ---------------- 处理一条请求 ----------------
    def handle_request(self, req: Dict[str, Any]) -> None:
        request_id = req["id"]
        instrument_id = req["instrument_id"]
        attempt_id = req["attempt_id"]
        mode = req.get("_claim_mode", "new")
        print(
            f"[worker {self.worker_id}] {mode} request {request_id} instrument={instrument_id} "
            f"attempt={attempt_id} (attempts={req['attempts']})",
            flush=True,
        )

        # 启动续约
        self.renew_stop = threading.Event()
        self.renew_thread = threading.Thread(
            target=self._renew_loop,
            args=(request_id, attempt_id),
            name=f"renew-{request_id}",
            daemon=True,
        )
        self.renew_thread.start()

        try:
            receipt = self._drive_calibration(req)
        except LeaseLost as exc:
            print(f"[worker {self.worker_id}] lease lost for {request_id}: {exc}; giving up attempt {attempt_id}", flush=True)
            return
        finally:
            assert self.renew_stop is not None
            self.renew_stop.set()
            if self.renew_thread is not None:
                self.renew_thread.join(timeout=2.0)

        # 回报；被拒绝（迟到回执/状态已变）时只记录，不做任何修改
        try:
            status, payload = self.request(
                "POST",
                f"/requests/{request_id}/complete",
                {
                    "attempt_id": attempt_id,
                    "success": receipt["success"],
                    "result": receipt.get("result"),
                    "error": receipt.get("error"),
                },
                raise_on_error=False,
            )
        except OSError as exc:
            print(f"[worker {self.worker_id}] complete call failed for {request_id}: {exc}", flush=True)
            return

        if status == 200:
            print(
                f"[worker {self.worker_id}] reported {request_id} -> {payload['request']['state']}",
                flush=True,
            )
        else:
            print(
                f"[worker {self.worker_id}] receipt REJECTED for {request_id} attempt={attempt_id} "
                f"status={status} payload={payload}（请求状态与结果保持不变）",
                flush=True,
            )

    def _drive_calibration(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """在仪器上驱动/接管一项校准，返回仪器回执。

        三种情形：

        * 仪器空闲 —— 用本次 attempt 启动校准；
        * 仪器忙且正在跑的就是本 attempt（例如本进程在轮询间隙重启过、
          模拟器仍保留状态）—— 直接等自己的回执；
        * 仪器忙且跑的是别的 attempt（旧进程留下的校准）—— 不能再启动，
          等待旧校准结束后，用本 attempt 重新启动一次，即“重新执行”。
        """
        request_id = req["id"]
        instrument_id = req["instrument_id"]
        attempt_id = req["attempt_id"]

        status, sim_status = request_json(
            "GET", f"{self.simulator_url}/instruments/{instrument_id}", timeout=5.0
        )
        running = sim_status.get("current_attempt")

        if running is None:
            self._start_on_instrument(instrument_id, attempt_id, request_id)
        elif running.get("attempt_id") == attempt_id:
            print(
                f"[worker {self.worker_id}] instrument {instrument_id} already running our "
                f"attempt {attempt_id}; attaching",
                flush=True,
            )
        else:
            print(
                f"[worker {self.worker_id}] instrument {instrument_id} busy with foreign attempt "
                f"{running.get('attempt_id')}; waiting until it is idle",
                flush=True,
            )
            self._wait_until_instrument_idle(instrument_id)
            # 再次确认租约仍有效（等待可能很久），无效则由续约线程收尾
            if self.renew_stop is not None and self.renew_stop.is_set():
                raise LeaseLost("lease lost while waiting for instrument")
            self._start_on_instrument(instrument_id, attempt_id, request_id)

        return self._wait_for_receipt(instrument_id, attempt_id)

    def _start_on_instrument(self, instrument_id: str, attempt_id: str, request_id: str) -> None:
        status, payload = request_json(
            "POST",
            f"{self.simulator_url}/instruments/{instrument_id}/calibrations",
            {"attempt_id": attempt_id, "request_id": request_id},
            raise_on_error=False,
        )
        if status == 409:
            # 竞态：另一进程刚好启动了校准；转为等待空闲后再由本 attempt 启动
            print(f"[worker {self.worker_id}] start raced on {instrument_id}; waiting idle", flush=True)
            self._wait_until_instrument_idle(instrument_id)
            if self.renew_stop is not None and self.renew_stop.is_set():
                raise LeaseLost("lease lost while waiting for instrument")
            status2, payload2 = request_json(
                "POST",
                f"{self.simulator_url}/instruments/{instrument_id}/calibrations",
                {"attempt_id": attempt_id, "request_id": request_id},
                raise_on_error=False,
            )
            if status2 != 201:
                raise RuntimeError(f"simulator start failed after race: {status2} {payload2}")
            return
        if status != 201:
            raise RuntimeError(f"simulator start failed: {status} {payload}")
        print(
            f"[worker {self.worker_id}] started calibration on {instrument_id} attempt={attempt_id}",
            flush=True,
        )

    def _wait_until_instrument_idle(self, instrument_id: str) -> None:
        while not self.stop_event.is_set():
            if self.renew_stop is not None and self.renew_stop.is_set():
                raise LeaseLost("renewer stopped")
            try:
                _, sim_status = request_json(
                    "GET", f"{self.simulator_url}/instruments/{instrument_id}", timeout=5.0
                )
            except OSError as exc:
                print(f"[worker {self.worker_id}] simulator poll error: {exc}", flush=True)
                time.sleep(RETRY_AFTER_ERROR)
                continue
            if sim_status.get("current_attempt") is None:
                return
            time.sleep(INSTRUMENT_POLL)
        raise LeaseLost("worker stopping")

    def _wait_for_receipt(self, instrument_id: str, attempt_id: str) -> Dict[str, Any]:
        while not self.stop_event.is_set():
            if self.renew_stop is not None and self.renew_stop.is_set():
                # 续约线程发现租约丢失
                raise LeaseLost("renewer stopped")
            try:
                status, payload = request_json(
                    "GET",
                    f"{self.simulator_url}/instruments/{instrument_id}/result?attempt_id={attempt_id}",
                    timeout=5.0,
                    raise_on_error=False,
                )
            except OSError as exc:
                print(f"[worker {self.worker_id}] simulator poll error: {exc}", flush=True)
                time.sleep(RETRY_AFTER_ERROR)
                continue
            if status == 200:
                return payload
            # 404 = 校准尚未结束
            time.sleep(INSTRUMENT_POLL)
        raise LeaseLost("worker stopping")

    # ---------------- 续约 ----------------
    def _renew_loop(self, request_id: str, attempt_id: str) -> None:
        interval = max(0.5, self.lease_seconds / 3.0)
        assert self.renew_stop is not None
        while not self.renew_stop.is_set() and not self.stop_event.is_set():
            if self.renew_stop.wait(interval):
                return
            try:
                status, payload = self.request(
                    "POST",
                    f"/requests/{request_id}/renew",
                    {"attempt_id": attempt_id, "lease_seconds": self.lease_seconds},
                    raise_on_error=False,
                )
            except OSError as exc:
                # 队列重启窗口：下一轮再试；若期间租约过期，队列会在恢复后拒绝
                self._log_transient("renew", exc)
                continue
            if status != 200:
                print(
                    f"[worker {self.worker_id}] renew rejected for {request_id} "
                    f"attempt={attempt_id}: {payload}",
                    flush=True,
                )
                self.renew_stop.set()
                return

    # ---------------- 信号 ----------------
    def request_stop(self, signum=None, _frame=None) -> None:
        print(f"[worker {self.worker_id}] signal {signum} received, stopping after current step", flush=True)
        self.stop_event.set()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="校准工作进程")
    parser.add_argument("--queue", default="http://127.0.0.1:8080")
    parser.add_argument("--simulator", default="http://127.0.0.1:8100")
    parser.add_argument("--worker-id", default=f"worker-{uuid.uuid4().hex[:8]}")
    parser.add_argument("--lease-seconds", type=float, default=10.0)
    parser.add_argument(
        "--instruments",
        default=None,
        help="可选，逗号分隔：只领取这些仪器的请求；默认全部",
    )
    args = parser.parse_args(argv)

    instruments = None
    if args.instruments:
        instruments = [x.strip() for x in args.instruments.split(",") if x.strip()]

    worker = Worker(
        queue_url=args.queue,
        simulator_url=args.simulator,
        worker_id=args.worker_id,
        lease_seconds=args.lease_seconds,
        instruments=instruments,
    )
    signal.signal(signal.SIGTERM, worker.request_stop)
    signal.signal(signal.SIGINT, worker.request_stop)
    worker.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

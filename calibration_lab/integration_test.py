"""本地集成测试驱动（无需第三方依赖，python -I 直接运行）。

用真实子进程启动队列服务、仪器模拟器和多个工作进程，在 80 秒内跑完
以下场景并打印可读结果：

1. 提交上限：未完成请求达上限后提交得到 503 + 可重试提示；完成一个后可再提交。
2. 非队头阻塞 + 执行位上限：忙碌仪器的积压不挡空闲仪器；全局运行数不超过上限。
3. 迟到/伪造回执：旧 attempt 的续约、完成回执以及伪造 attempt 一律 409，
   请求状态与已确认结果不被修改。
4. 工作进程退出：worker 被 SIGKILL 后仪器上的校准继续，租约过期后可被重领完成。
5. 队列强制重启：重启后已确认结果仍可查、QUEUED 继续处理、RUNNING 继续占仪器/执行位。
6. 端到端清理：所有请求进入终态，结果内容正确。

用法::

    python -I integration_test.py            # 一条命令跑全部
    python -I integration_test.py --verbose  # 打印更多观测细节
"""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

# 兼容 python -I：部分构建的隔离模式不自动把脚本目录加入 sys.path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import HttpError, request_json, wait_until, wait_port_closed  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))

# 测试用时序参数（秒）。整体预算控制在 80 秒以内，留足余量。
SHORT_LEASE = 3.0       # 真实 worker 使用的短租约，用于验证过期/重领
DRIVER_LEASE = 300.0    # 测试直接驱动队列时使用的长租约，避免误触发过期逻辑
CLAIM_POLL = 0.1
OBSERVE_WINDOW = 1.2
# 各场景等待上限
WAIT_FAST = 10.0
WAIT_SLOW = 30.0

INSTRUMENTS = [f"INST-{i}" for i in range(1, 7)]  # INST-1 .. INST-6


class Failure(AssertionError):
    pass


def _pick_free_port() -> int:
    """选一个当前空闲端口；队列重启时复用同一端口，worker 才能自动接回。"""
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def check(cond: bool, message: str) -> None:
    if not cond:
        raise Failure(message)


class TestHarness:
    def __init__(self, verbose: bool):
        self.verbose = verbose
        self.tmpdir = tempfile.mkdtemp(prefix="caliblab-it-")
        self.qport: Optional[int] = _pick_free_port()
        self.sport: Optional[int] = None
        self.queue_url = ""
        self.sim_url = ""
        self.procs: List[subprocess.Popen] = []
        self.workers: List[subprocess.Popen] = []
        self.queue_proc: Optional[subprocess.Popen] = None
        self.queue_db = os.path.join(self.tmpdir, "queue", "queue.db")
        self.sim_dir = os.path.join(self.tmpdir, "simulator")
        self.checks_passed = 0
        self.facts: List[str] = []

    # ---------- 进程管理 ----------
    def _start(self, cmd: List[str], logname: str) -> subprocess.Popen:
        # 追加模式：队列重启后历史日志仍保留在同一文件中
        path = os.path.join(self.tmpdir, logname)
        initial_size = os.path.getsize(path) if os.path.exists(path) else 0
        log = open(path, "a", encoding="utf-8")
        proc = subprocess.Popen(
            cmd,
            cwd=HERE,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=dict(os.environ, PYTHONUNBUFFERED="1"),
        )
        self.procs.append(proc)
        proc._log_initial_size = initial_size  # type: ignore[attr-defined]
        return proc

    def start_queue(self, max_unfinished: int, max_slots: int, lease: float) -> subprocess.Popen:
        # 固定端口：首次与重启都使用 self.qport，worker 在重启窗口后可直接连回
        proc = self._start(
            [
                sys.executable,
                "-I",
                "queue_service.py",
                "--port",
                str(self.qport),
                "--db",
                self.queue_db,
                "--max-unfinished",
                str(max_unfinished),
                "--max-execution-slots",
                str(max_slots),
                "--lease-seconds",
                str(lease),
            ],
            "queue.log",
        )
        self._wait_listening(
            proc, "queue.log", r"\[queue\] listening on http://127\.0\.0\.1:(\d+)"
        )
        self.queue_url = f"http://127.0.0.1:{self.qport}"
        self.queue_proc = proc
        return proc

    def start_simulator(self) -> subprocess.Popen:
        proc = self._start(
            [
                sys.executable,
                "-I",
                "simulator.py",
                "--port",
                "0",
                "--state-dir",
                self.sim_dir,
                "--instruments",
                ",".join(INSTRUMENTS),
                "--mode",
                "manual",
            ],
            "simulator.log",
        )
        self.sport = self._wait_listening(proc, "simulator.log",
                                          r"\[simulator\] listening on http://127\.0\.0\.1:(\d+)")
        self.sim_url = f"http://127.0.0.1:{self.sport}"
        return proc

    def start_worker(self, worker_id: str, lease: float = SHORT_LEASE) -> subprocess.Popen:
        proc = self._start(
            [
                sys.executable,
                "-I",
                "worker.py",
                "--queue",
                self.queue_url,
                "--simulator",
                self.sim_url,
                "--worker-id",
                worker_id,
                "--lease-seconds",
                str(lease),
            ],
            f"{worker_id}.log",
        )
        self.workers.append(proc)
        return proc

    def _wait_listening(self, proc: subprocess.Popen, logname: str, pattern: str, timeout: float = 10.0) -> int:
        import re

        rx = re.compile(pattern)
        path = os.path.join(self.tmpdir, logname)
        initial_size = getattr(proc, "_log_initial_size", 0)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                with open(path, encoding="utf-8") as fh:
                    fh.seek(initial_size)
                    raise Failure(f"进程提前退出 {proc.args} rc={proc.returncode}:\n{fh.read()}")
            if os.path.exists(path) and os.path.getsize(path) > initial_size:
                with open(path, encoding="utf-8") as fh:
                    fh.seek(initial_size)
                    text = fh.read()
                m = rx.search(text)
                if m:
                    return int(m.group(1))
            time.sleep(0.05)
        raise Failure(f"等待服务监听超时: {logname}")

    def stop_proc(self, proc: subprocess.Popen, sig: int = signal.SIGTERM) -> None:
        if proc.poll() is None:
            proc.send_signal(sig)

    def kill_queue_hard(self) -> None:
        proc = self.queue_proc
        assert proc is not None
        self.stop_proc(proc, sig=signal.SIGKILL)
        proc.wait(timeout=10)
        wait_port_closed(self.queue_url + "/health", timeout=5.0)

    def cleanup(self) -> None:
        for proc in reversed(self.procs):
            if proc.poll() is None:
                proc.terminate()
        for proc in reversed(self.procs):
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

    # ---------- HTTP 便捷封装 ----------
    def api(self, method: str, path: str, body: Optional[Dict[str, Any]] = None, **kw):
        return request_json(method, f"{self.queue_url}{path}", body, **kw)

    def sim(self, method: str, path: str, body: Optional[Dict[str, Any]] = None, **kw):
        return request_json(method, f"{self.sim_url}{path}", body, **kw)

    def submit(self, instrument: str, payload: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        status, body = self.api(
            "POST",
            "/requests",
            {"instrument_id": instrument, "payload": payload or {"job": uuid.uuid4().hex[:8]}},
        )
        check(status == 201, f"提交应返回 201，实际 {status} {body}")
        return body["request"]

    def get_req(self, request_id: str) -> Dict[str, Any]:
        status, body = self.api("GET", f"/requests/{request_id}")
        check(status == 200, f"查询 {request_id} 失败: {status} {body}")
        return body["request"]

    def finish_instrument(self, instrument: str, attempt_id: str, *, success: bool = True,
                          result: Optional[Dict[str, Any]] = None, error: Optional[str] = None) -> Dict[str, Any]:
        body: Dict[str, Any] = {"attempt_id": attempt_id, "success": success}
        if result is not None:
            body["result"] = result
        if error is not None:
            body["error"] = error
        status, payload = self.sim("POST", f"/instruments/{instrument}/finish", body)
        check(status == 200, f"模拟器 finish 失败: {status} {payload}")
        return payload["receipt"]

    def start_on_instrument(self, claimed: Dict[str, Any]) -> None:
        """在模拟器上为已领取的请求启动校准（测试直接驱动队列时使用）。"""
        status, payload = self.sim(
            "POST",
            f"/instruments/{claimed['instrument_id']}/calibrations",
            {"attempt_id": claimed["attempt_id"], "request_id": claimed["id"]},
            raise_on_error=False,
        )
        check(status == 201, f"模拟器启动校准失败: {status} {payload}")

    def complete_request(self, request_id: str, attempt_id: str, *, success: bool = True,
                         result: Optional[Dict[str, Any]] = None, error: Optional[str] = None) -> Dict[str, Any]:
        body: Dict[str, Any] = {"attempt_id": attempt_id, "success": success}
        if result is not None:
            body["result"] = result
        if error is not None:
            body["error"] = error
        status, payload = self.api("POST", f"/requests/{request_id}/complete", body)
        check(status == 200, f"回报失败: {status} {payload}")
        return payload["request"]

    def expect_state(self, request_id: str, state: str, timeout: float = WAIT_FAST) -> Dict[str, Any]:
        row = wait_until(
            lambda: (lambda r: r if r and r["state"] == state else None)(
                self._safe_get(request_id)
            ),
            timeout=timeout,
            message=f"{request_id} 未在 {timeout}s 内进入 {state}",
        )
        return row

    def _safe_get(self, request_id: str) -> Optional[Dict[str, Any]]:
        try:
            return self.get_req(request_id)
        except (OSError, HttpError):
            return None

    def note(self, fact: str) -> None:
        self.facts.append(fact)
        if self.verbose:
            print(f"    · {fact}")

    def ok(self, message: str) -> None:
        self.checks_passed += 1
        print(f"  ✓ {message}")


def section(title: str) -> None:
    print(f"\n=== {title} ===")


def run(h: TestHarness) -> None:
    # 服务配置：未完成上限 10、执行位 2、短租约 3 秒
    h.start_simulator()
    h.start_queue(max_unfinished=10, max_slots=2, lease=SHORT_LEASE)
    h.note(f"临时目录: {h.tmpdir}")
    h.note(f"队列: {h.queue_url}  模拟器: {h.sim_url}  租约={SHORT_LEASE}s 执行位=2 未完成上限=10")

    # ------------------------------------------------------------------
    section("场景 1：提交上限，满了明确返回可重试错误")
    # 先占 10 个未完成名额（全发到 INST-1，它们会排队）
    cap_ids = [h.submit("INST-1", {"seq": i}) for i in range(10)]
    status, body = h.api(
        "POST",
        "/requests",
        {"instrument_id": "INST-2", "payload": {"seq": 99}},
        raise_on_error=False,
    )
    check(status == 503, f"队列满应返回 503，实际 {status}")
    check(body.get("retryable") is True, "503 响应应带 retryable=true")
    check("retry_after_seconds" in body and body["limit"] == 10, "503 响应应带 limit 与 retry_after_seconds")
    h.ok(f"第 7 条提交被拒：HTTP 503，提示「{body.get('hint')}」")

    # 手动领取并完成一条，腾出名额后提交应成功
    status, claim = h.api("POST", "/requests/claim",
                          {"worker_id": "cap-driver", "lease_seconds": DRIVER_LEASE})
    first = claim["request"]
    check(first is not None and first["id"] == cap_ids[0]["id"], "应按 FIFO 领取最早请求")
    h.start_on_instrument(first)
    h.finish_instrument("INST-1", first["attempt_id"], result={"gain": 1.0})
    comp = h.complete_request(first["id"], first["attempt_id"], result={"gain": 1.0})
    check(comp["state"] == "SUCCEEDED", "手动完成后应为 SUCCEEDED")
    extra = h.submit("INST-2", {"seq": 100})
    h.ok("完成一条腾出名额后，新提交成功（201）")

    # ------------------------------------------------------------------
    section("场景 2：非队头阻塞 + 执行位上限")
    # 当前队列：INST-1 还有 9 条 QUEUED（cap_ids[1..9]，其中下一条会被 c1 领走），
    # INST-2 有 1 条 QUEUED(extra)。
    # 用直接 claim 驱动（不起 worker，避免它们自动 finish 不了 manual 校准而占满名额）。
    c1 = h.api("POST", "/requests/claim", {"worker_id": "w-A", "lease_seconds": DRIVER_LEASE})[1]["request"]
    check(c1["instrument_id"] == "INST-1" and c1["_claim_mode"] == "new", "第一条领取 INST-1")
    h.start_on_instrument(c1)
    c2 = h.api("POST", "/requests/claim", {"worker_id": "w-B", "lease_seconds": DRIVER_LEASE})[1]["request"]
    check(c2 is not None and c2["instrument_id"] == "INST-2" and c2["id"] == extra["id"],
          "INST-1 忙时，队尾的 INST-2 请求必须能越过积压开工（非队头阻塞）")
    h.start_on_instrument(c2)
    h.ok("忙碌仪器(INST-1)的积压没有挡住空闲仪器(INST-2)开工")

    # 执行位已满（2）：无可领取工作
    status, c3 = h.api("POST", "/requests/claim", {"worker_id": "w-C", "lease_seconds": DRIVER_LEASE})
    check(c3["request"] is None, f"执行位占满时不应再领到新任务，实际 {c3}")
    snap = h.api("GET", "/snapshot")[1]
    check(snap["counts"].get("RUNNING", 0) == 2, "全局 RUNNING 数必须等于执行位上限 2")
    h.ok("全局同时运行校准数受执行位上限约束（RUNNING=2，再领返回无任务）")

    # 完成 INST-2 那条，释放执行位；INST-1 仍忙，下一个能开的还是…… INST-1 不能开，
    # 而 INST-1 的剩余 QUEUED 都在忙仪器上，所以没有可新开任务（直到 INST-1 结束）。
    h.finish_instrument("INST-2", c2["attempt_id"], result={"channel": "B"})
    h.complete_request(c2["id"], c2["attempt_id"], result={"channel": "B"})
    status, c4 = h.api("POST", "/requests/claim", {"worker_id": "w-C", "lease_seconds": DRIVER_LEASE})
    check(c4["request"] is None, "唯一空闲执行位但候选仪器都忙时，不应错误开工")
    h.ok("仪器互斥生效：INST-1 未空闲前，其积压请求不会被第二次领取")

    # 结束 INST-1 校准并回报，随后积压可以继续
    h.finish_instrument("INST-1", c1["attempt_id"], result={"channel": "A1"})
    h.complete_request(c1["id"], c1["attempt_id"], result={"channel": "A1"})
    drained: List[str] = []

    def drain_one():
        cl = h.api("POST", "/requests/claim", {"worker_id": "drain", "lease_seconds": DRIVER_LEASE})[1]["request"]
        if not cl:
            return False
        h.start_on_instrument(cl)
        h.finish_instrument(cl["instrument_id"], cl["attempt_id"], result={"drained": cl["id"][-6:]})
        h.complete_request(cl["id"], cl["attempt_id"], result={"drained": cl["id"][-6:]})
        drained.append(cl["id"])
        return True

    # 剩余：cap_ids[2..9] 共 8 条（first 与 c1 已各消费一条）
    for _ in range(8):
        check(drain_one(), "积压请求应能依次领取并完成")
    h.ok(f"积压全部清空（{len(drained)} 条），提交上限恢复可用")

    # ------------------------------------------------------------------
    section("场景 3：迟到/伪造回执一律拒绝，且不改动状态与结果")
    r = h.submit("INST-3", {"case": "late-receipt"})
    cl = h.api("POST", "/requests/claim", {"worker_id": "w-late", "lease_seconds": SHORT_LEASE})[1]["request"]
    check(cl["id"] == r["id"], "应领取到迟到回执测试请求")
    h.start_on_instrument(cl)
    old_attempt = cl["attempt_id"]
    h.finish_instrument("INST-3", old_attempt, result={"value": 42})

    # 3a. 故意等租约过期，旧 attempt 续约被拒
    time.sleep(SHORT_LEASE + 0.5)
    status, body = h.api("POST", f"/requests/{r['id']}/renew",
                         {"attempt_id": old_attempt, "lease_seconds": SHORT_LEASE},
                         raise_on_error=False)
    check(status == 409, f"过期 attempt 续约应 409，实际 {status}")
    h.ok("租约过期后，旧 attempt 的续约被拒绝（409）")

    # 3b. 旧 attempt 的完成回执被拒，状态仍是 RUNNING
    status, body = h.api("POST", f"/requests/{r['id']}/complete",
                         {"attempt_id": old_attempt, "success": True, "result": {"value": 42}},
                         raise_on_error=False)
    check(status == 409, f"过期回执应 409，实际 {status}")
    row = h.get_req(r["id"])
    check(row["state"] == "RUNNING" and row["result"] is None,
          "迟到回执被拒后请求必须仍是 RUNNING 且无结果")
    h.ok("迟到完成回执被拒绝（409），请求状态/结果未被修改")

    # 3c. 伪造的 attempt_id 也被拒
    fake = "ATT-fake-" + uuid.uuid4().hex[:8]
    status, body = h.api("POST", f"/requests/{r['id']}/complete",
                         {"attempt_id": fake, "success": False, "error": "forged"},
                         raise_on_error=False)
    check(status == 409, f"伪造 attempt 回执应 409，实际 {status}")
    h.ok("伪造 attempt_id 的回执被拒绝（409）")

    # 3d. 等仪器空闲后重新领取（新 attempt），重新执行并成功完成
    cl2 = wait_until(
        lambda: h.api("POST", "/requests/claim",
                      {"worker_id": "w-takeover", "lease_seconds": DRIVER_LEASE})[1]["request"],
        timeout=WAIT_FAST,
        message="过期请求应可被重新领取",
    )
    check(cl2["id"] == r["id"] and cl2["attempt_id"] != old_attempt, "重领应生成新 attempt_id")
    check(cl2["_claim_mode"] == "reclaim", "应标记为 reclaim")
    check(cl2["attempts"] == 2, f"attempts 应累计为 2，实际 {cl2['attempts']}")
    h.ok(f"仪器空闲后请求被其他进程重新领取（新 attempt，attempts=2）")
    h.start_on_instrument(cl2)
    h.finish_instrument("INST-3", cl2["attempt_id"], result={"value": 42, "retry": True})
    done = h.complete_request(r["id"], cl2["attempt_id"], result={"value": 42, "retry": True})
    check(done["state"] == "SUCCEEDED", "新 attempt 回报后应 SUCCEEDED")

    # 3e. 终态之后再来的任何回执都被拒，结果不变
    status, body = h.api("POST", f"/requests/{r['id']}/complete",
                         {"attempt_id": old_attempt, "success": False, "error": "late after done"},
                         raise_on_error=False)
    check(status == 409, "终态后的迟到回执应 409")
    final_row = h.get_req(r["id"])
    check(final_row["state"] == "SUCCEEDED" and final_row["result"] == {"value": 42, "retry": True},
          "终态后的迟到回执不得改动已确认结果")
    h.ok("请求完成后，旧 attempt 再报失败也被拒绝，已确认结果保持不变")

    # ------------------------------------------------------------------
    section("场景 4：工作进程被强杀，仪器校准继续，租约过期后可接管")
    # 起两个真实 worker
    w1 = h.start_worker("worker-1")
    w2 = h.start_worker("worker-2")
    r2 = h.submit("INST-4", {"case": "worker-exit"})
    # 等某个 worker 领到并在 INST-4 上启动校准
    running = wait_until(
        lambda: (lambda row: row if row and row["state"] == "RUNNING" else None)(h._safe_get(r2["id"])),
        timeout=WAIT_FAST,
        message="请求未进入 RUNNING",
    )
    first_attempt = running["attempt_id"]
    owner = running["claimed_by"]
    # 等模拟器确认校准已在仪器上启动
    wait_until(
        lambda: (lambda s: s if s and (s.get("current_attempt") or {}).get("attempt_id") == first_attempt else None)(
            h.sim("GET", "/instruments/INST-4")[1]
        ),
        timeout=WAIT_FAST,
        message="模拟器上未观察到校准启动",
    )
    h.note(f"{owner} 领取 {r2['id']}（attempt={first_attempt}）并已在 INST-4 启动校准")

    # 强杀持有它的 worker（SIGKILL，模拟进程崩溃/机器掉电）
    owner_proc = next(p for p in h.workers if owner in " ".join(p.args))
    owner_proc.send_signal(signal.SIGKILL)
    owner_proc.wait(timeout=5)
    h.ok(f"工作进程 {owner} 已被 SIGKILL")
    time.sleep(OBSERVE_WINDOW)
    sim_state = h.sim("GET", "/instruments/INST-4")[1]
    check(sim_state["state"] == "busy"
          and (sim_state.get("current_attempt") or {}).get("attempt_id") == first_attempt,
          "worker 退出后仪器上的校准必须继续运行（仍 busy）")
    h.ok("worker 退出后，仪器模拟器上的校准仍在继续（仪器仍被占用）")

    # 租约过期后，另一个 worker 应自动重领并接管；手动结束仪器校准后请求完成
    # 先等队列里出现新的 attempt_id（reclaim）
    reclaimed = wait_until(
        lambda: (lambda row: row if row and row["state"] == "RUNNING"
                 and row["attempt_id"] != first_attempt else None)(h._safe_get(r2["id"])),
        timeout=SHORT_LEASE + WAIT_FAST,
        message="租约过期后未被其他 worker 重领",
    )
    new_attempt = reclaimed["attempt_id"]
    h.ok(f"租约过期后由 {reclaimed['claimed_by']} 重新领取（attempt {first_attempt} -> {new_attempt}）")

    # 旧 attempt 的迟到回执此时必须被拒
    status, body = h.api("POST", f"/requests/{r2['id']}/complete",
                         {"attempt_id": first_attempt, "success": True, "result": {"stale": True}},
                         raise_on_error=False)
    check(status == 409, "重领后旧 attempt 回执应 409")
    h.ok("重领后旧进程的迟到回执被拒绝（409），不影响当前执行")

    # 让仪器上的校准结束（注意：仪器上跑的仍是旧 attempt 的校准，
    # 新 worker 在等它空闲后会用 new_attempt 重新启动一次）
    h.finish_instrument("INST-4", first_attempt, result={"phase": "old-run-finished"})
    # worker 观察到空闲后以 new_attempt 重启校准
    wait_until(
        lambda: (lambda s: s if s and (s.get("current_attempt") or {}).get("attempt_id") == new_attempt else None)(
            h.sim("GET", "/instruments/INST-4")[1]
        ),
        timeout=WAIT_FAST,
        message="接管 worker 未用新 attempt 重新启动校准",
    )
    h.ok("接管 worker 等仪器空闲后用新 attempt 重新执行校准")
    h.finish_instrument("INST-4", new_attempt, result={"phase": "retry-finished", "value": 7})
    done = h.expect_state(r2["id"], "SUCCEEDED", timeout=WAIT_FAST)
    check(done["result"] == {"phase": "retry-finished", "value": 7}, "最终结果应来自重试执行")
    h.ok("慢/中断校准经重领后正常完成，最终结果可查")

    # ------------------------------------------------------------------
    section("场景 5：队列服务强制关闭并重启")
    # 再补两个 worker，保证重启前后有空闲工作进程
    h.start_worker("worker-3")
    h.start_worker("worker-4")
    # 制造：1 个 RUNNING（持续续约中）、2 个 QUEUED；另有前面已 SUCCEEDED 的样本 r
    rr = h.submit("INST-5", {"case": "restart-running"})
    rq1 = h.submit("INST-6", {"case": "restart-queued-1"})
    rq2 = h.submit("INST-6", {"case": "restart-queued-2"})
    running_before = wait_until(
        lambda: (lambda row: row if row and row["state"] == "RUNNING" else None)(h._safe_get(rr["id"])),
        timeout=WAIT_FAST,
        message="重启前 RUNNING 请求未建立",
    )
    run_attempt = running_before["attempt_id"]
    # 等模拟器上校准真正启动
    wait_until(
        lambda: (lambda s: s if s and (s.get("current_attempt") or {}).get("attempt_id") == run_attempt else None)(
            h.sim("GET", "/instruments/INST-5")[1]
        ),
        timeout=WAIT_FAST,
        message="INST-5 校准未启动",
    )
    # 等两条 QUEUED 稳定排队（INST-6 空闲，worker 可能已领走第一条，
    # 这里只记录提交时的 id，终态按 id 追踪即可）
    known_done = h.get_req(r["id"])
    check(known_done["state"] == "SUCCEEDED", "前置：应存在一个 SUCCEEDED 请求")
    before_snap = h.api("GET", "/snapshot")[1]
    running_count_before = before_snap["counts"].get("RUNNING", 0)
    h.note(f"重启前快照 counts={before_snap['counts']}")

    h.kill_queue_hard()
    h.ok("队列服务已被 SIGKILL 强制关闭（端口不再接受连接）")

    # 重启：同样的 db、同样的参数（端口重新分配）
    restarted = h.start_queue(max_unfinished=10, max_slots=2, lease=SHORT_LEASE)
    h.api("GET", "/health")
    h.ok("队列服务已重启并恢复健康")

    # 5a. 已确认结果仍可查
    again = h.get_req(r["id"])
    check(again["state"] == "SUCCEEDED" and again["result"] == known_done["result"],
          "重启后已确认结果必须原样可查")
    h.ok("重启后已确认的 SUCCEEDED 结果仍可查询且内容一致")

    # 5b. RUNNING 仍是 RUNNING，继续占用仪器与执行位
    rr_after = h.get_req(rr["id"])
    check(rr_after["state"] == "RUNNING", "重启后 RUNNING 请求必须保持 RUNNING")
    snap_after = h.api("GET", "/snapshot")[1]
    check(snap_after["counts"].get("RUNNING", 0) >= 1, "重启后 RUNNING 仍占用执行位")
    sim5 = h.sim("GET", "/instruments/INST-5")[1]
    check(sim5["state"] == "busy", "重启期间仪器上的校准仍在运行并继续占用仪器")
    h.ok(
        f"重启后校准继续占用仪器 INST-5 与执行位"
        f"（队列 RUNNING={snap_after['counts'].get('RUNNING', 0)}，模拟器 state=busy）"
    )

    # 5c. 未确认的请求继续处理：结束 INST-5 上的校准。
    # 若租约在重启窗口过期，worker 会以新 attempt 重领并在仪器空闲后重跑；
    # 两种路径都必须收敛到 SUCCEEDED。
    def drive_instrument_to_success(request_id: str, instrument: str) -> Dict[str, Any]:
        """manual 模式下推动一条在仪器上的请求走到 SUCCEEDED。

        每轮：若仪器正忙就结束当前校准，然后等 worker 回报（或重领后重跑）。
        租约在重启窗口过期时最多经历“结束旧校准 -> worker 重领重跑 -> 再结束”两轮。
        """
        last_row: Optional[Dict[str, Any]] = None
        for _ in range(4):
            last_row = h.get_req(request_id)
            if last_row["state"] in ("SUCCEEDED", "FAILED"):
                return last_row
            sim_state = h.sim("GET", f"/instruments/{instrument}")[1]
            cur = sim_state.get("current_attempt")
            if cur is not None:
                h.finish_instrument(instrument, cur["attempt_id"],
                                    result={"finished_by": "driver", "instrument": instrument})
            # worker 要么直接回报，要么等空闲后用新 attempt 重启；轮询等待
            try:
                return wait_until(
                    lambda: (lambda x: x if x and x["state"] in ("SUCCEEDED", "FAILED") else None)(
                        h._safe_get(request_id)
                    ),
                    timeout=8.0,
                    interval=0.1,
                    message=f"{request_id} 未收敛到终态",
                )
            except AssertionError:
                continue
        raise Failure(f"{request_id} 多次驱动后仍未到终态，最后状态={last_row and last_row['state']}")

    rr_done = drive_instrument_to_success(rr["id"], "INST-5")
    check(rr_done["state"] == "SUCCEEDED", f"重启前的 RUNNING 请求应继续处理至成功，实际 {rr_done['state']}")
    h.ok("重启前在跑的校准重启后继续处理，最终 SUCCEEDED")

    q1_done = drive_instrument_to_success(rq1["id"], "INST-6")
    q2_done = drive_instrument_to_success(rq2["id"], "INST-6")
    check(q1_done["state"] == "SUCCEEDED" and q2_done["state"] == "SUCCEEDED",
          "重启前排队的请求重启后应全部处理成功")
    h.ok("重启前 QUEUED 的请求在重启后被 worker 继续领取并完成")

    # ------------------------------------------------------------------
    section("场景 6：慢校准——只要持续续约就能正常完成（不被重领）")
    # 由空闲 worker 领取，测试故意让校准持续超过 2 个租约周期再结束
    rslow = h.submit("INST-1", {"case": "slow-calibration"})
    slow = wait_until(
        lambda: (lambda row: row if row and row["state"] == "RUNNING" else None)(h._safe_get(rslow["id"])),
        timeout=WAIT_FAST,
        message="慢校准请求未进入 RUNNING",
    )
    slow_attempt = slow["attempt_id"]
    # 跨过两个完整租约周期（租约 3s，worker 每 1s 续约一次）
    time.sleep(SHORT_LEASE * 2 + 1.0)
    mid = h.get_req(rslow["id"])
    check(mid["state"] == "RUNNING" and mid["attempt_id"] == slow_attempt,
          "持续续约期间请求必须保持 RUNNING 且 attempt 不被替换")
    check(mid["lease_active"] is True, "租约应持续有效")
    h.ok(f"校准已运行 {SHORT_LEASE * 2 + 1:.0f}s（>{2 * SHORT_LEASE:.0f}s 租约周期），"
         "持续续约后仍由同一 attempt 执行")
    # 结束仪器校准，worker 回报成功
    h.finish_instrument("INST-1", slow_attempt, result={"slow": True, "elapsed_lease_cycles": 2})
    slow_done = h.expect_state(rslow["id"], "SUCCEEDED", timeout=WAIT_FAST)
    check(slow_done["result"] == {"slow": True, "elapsed_lease_cycles": 2}, "慢校准结果应正确回报")
    h.ok("慢校准在续约保护下正常完成，最终结果可查")

    # ------------------------------------------------------------------
    section("场景 7：端到端最终校验")
    all_rows = h.api("GET", "/requests")[1]["requests"]
    states: Dict[str, int] = {}
    for row in all_rows:
        states[row["state"]] = states.get(row["state"], 0) + 1
    check(states.get("QUEUED", 0) == 0 and states.get("RUNNING", 0) == 0,
          f"测试结束时不应残留未完成请求，实际 {states}")
    check(states.get("SUCCEEDED", 0) == len(all_rows), f"所有请求都应成功，实际 {states}")
    # 仪器全部回到空闲
    for inst in h.sim("GET", "/instruments")[1]["instruments"]:
        check(inst["state"] == "idle", f"仪器 {inst['instrument_id']} 测试结束时应空闲")
    h.ok(f"全部 {len(all_rows)} 条请求均为 SUCCEEDED，{len(INSTRUMENTS)} 台仪器全部空闲")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    h = TestHarness(verbose=args.verbose)
    started = time.monotonic()
    print("硬件实验室校准队列 —— 本地集成测试")
    print(f"Python {sys.version.split()[0]} | 临时数据目录 {h.tmpdir}")
    try:
        run(h)
    except Failure as exc:
        print(f"\n❌ 测试失败: {exc}")
        _dump_logs(h)
        h.cleanup()
        return 1
    except Exception as exc:
        import traceback
        print(f"\n❌ 测试异常: {type(exc).__name__}: {exc}")
        traceback.print_exc()
        _dump_logs(h)
        h.cleanup()
        return 1
    finally:
        pass

    elapsed = time.monotonic() - started
    print(f"\n{'=' * 60}")
    print(f"全部通过：{h.checks_passed} 项检查 ✓  用时 {elapsed:.1f}s（预算 80s）")
    print(f"日志与数据保留在: {h.tmpdir}")
    h.cleanup()
    return 0


def _dump_logs(h: TestHarness) -> None:
    print("\n--- 进程日志摘要 ---")
    for name in sorted(os.listdir(h.tmpdir)):
        if not name.endswith(".log"):
            continue
        path = os.path.join(h.tmpdir, name)
        print(f"\n### {name}")
        try:
            with open(path, encoding="utf-8") as fh:
                lines = fh.readlines()
            for line in lines[-40:]:
                print(line.rstrip())
        except OSError:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
